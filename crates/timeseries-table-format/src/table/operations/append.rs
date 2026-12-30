//! Append pipeline for `TimeSeriesTable`.
//!
//! This module contains the core append implementation plus the public
//! wrappers. It is responsible for:
//! - loading/deriving segment metadata and logical schema,
//! - adopting the first schema or normalizing into the registered schema,
//! - computing segment coverage, detecting overlaps, and writing coverage sidecars,
//! - optimistic commit to the transaction log and in-memory state update.
//!   Keep new append-time invariants here so the flow remains centralized.

pub(super) mod error;
mod keep_existing;
mod keep_new;
mod range;
mod retry;
mod writer;

/// Report returned by [`TimeSeriesTable::append_keep_existing`].
pub use AppendCommitReport as KeepExistingAppendReport;
use keep_existing::KeepExistingFilter;
pub use range::{RangeChangeError, RangeChangeReport};
pub use writer::AppendWriter;

use error::AppendError;

use std::{collections::BTreeMap, marker::PhantomData, path::Path, time::Instant};

use arrow::{
    array::{RecordBatch as ArrowRecordBatch, RecordBatchIterator, RecordBatchReader},
    datatypes::SchemaRef,
    error::ArrowError,
};
use parquet::arrow::ArrowWriter as ParquetArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use snafu::prelude::*;
use uuid::Uuid;

use crate::{
    coverage::serde::{coverage_to_bytes, entity_coverage_to_bytes},
    coverage::{
        Coverage, EntityCoverage,
        index_interval::index_interval_for_id,
        io::{CoverageSidecarError, write_coverage_sidecar_new_bytes},
        layout::{
            coverage_file_id_for_attempt, segment_coverage_id_v2, segment_coverage_key,
            segment_entity_coverage_id_v1, table_coverage_id_v2, table_entity_coverage_id_v1,
            table_snapshot_key,
        },
    },
    formats::parquet::{
        compute_segment_entity_coverage,
        coverage::compute_segment_coverage,
        logical_schema_from_parquet,
        segment_meta::{SegmentMetaReport, segment_meta_from_parquet},
    },
    metadata::{
        logical_schema::LogicalSchema,
        schema_compat::{ensure_index_spec_matches_schema, ensure_schema_fields_match_by_name},
        segments::SegmentEntityLayout,
    },
    storage,
    table::{TableError, TimeSeriesTable},
    transaction_log::{
        LogAction, SegmentMeta, TableState, checked_next_version, table_state::TableCoveragePointer,
    },
};

use self::error::{
    ArrowInputSnafu, ArrowToLogicalSchemaSnafu, GeneratedSegmentSchemaCompatibilitySnafu,
    ParquetWriteSnafu,
};
use crate::batch_schema::{BatchSchemaAlignment, MissingColumnPolicy};

/// How an append handles a key already stored for an entity and index interval.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExistingRowPolicy {
    /// Fail the commit if a stored key overlaps.
    #[default]
    Reject,
    /// Skip input rows whose keys already exist, even if their payloads differ.
    KeepExisting,
    /// Replace stored rows whose keys appear in the input.
    KeepNew,
}

fn classify_entity_layout(
    segment_path: &str,
    coverage: &EntityCoverage,
) -> Result<SegmentEntityLayout, AppendError> {
    let first_identity = coverage
        .iter()
        .next()
        .map(|(identity, _)| identity)
        .ok_or_else(|| AppendError::EmptySegmentEntityCoverage {
            segment_path: segment_path.to_string(),
        })?;

    if let Some((identity, _)) = coverage.iter().find(|(_, coverage)| coverage.is_empty()) {
        return Err(AppendError::EntityWithoutIndexCoverage {
            segment_path: segment_path.to_string(),
            identity: identity.clone(),
        });
    }

    Ok(if coverage.identity_count() == 1 {
        SegmentEntityLayout::Single(first_identity.clone())
    } else {
        SegmentEntityLayout::Mixed
    })
}

fn ensure_existing_segments_have_coverage(state: &TableState) -> Result<(), AppendError> {
    for seg in state.segments.values() {
        if seg.coverage_path.is_none() {
            return Err(AppendError::ExistingSegmentMissingCoverageMetadata {
                segment_path: seg.path.clone(),
            });
        }
    }

    Ok(())
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

struct AppendTelemetry {
    operation: &'static str,
    // A reader callback may start another write inside an outer append.
    // Only the instrumented append entry point binds its own span.
    span: tracing::Span,
    track_input_counts: bool,
    append_started: Instant,
    phase_started: Instant,
    phase: &'static str,
    last_completed_phase: Option<&'static str>,
    batches_consumed: u64,
    rows_consumed: u64,
    failed_phase_duration_ms: Option<u64>,
    cleanup_duration_ms: u64,
    cleanup_outcome: Option<&'static str>,
}

impl AppendTelemetry {
    fn for_operation(operation: &'static str) -> Self {
        Self {
            operation,
            ..Self::for_current_subscriber()
        }
    }

    fn for_current_subscriber() -> Self {
        let tracing_enabled = tracing::enabled!(
            target: "timeseries_table_format::table::append",
            tracing::Level::INFO
        ) || tracing::enabled!(
            target: "timeseries_table_format::table::append",
            tracing::Level::DEBUG
        );
        // Python receives tracing's log fallback when no subscriber is installed.
        let log_enabled = log::log_enabled!(
            target: "timeseries_table_format::table::append",
            log::Level::Info
        ) || log::log_enabled!(
            target: "timeseries_table_format::table::append",
            log::Level::Debug
        );
        Self::new(tracing_enabled || log_enabled)
    }

    fn new(track_input_counts: bool) -> Self {
        let now = Instant::now();
        Self {
            operation: "append",
            span: tracing::Span::none(),
            track_input_counts,
            append_started: now,
            phase_started: now,
            phase: "source_schema_preparation",
            last_completed_phase: None,
            batches_consumed: 0,
            rows_consumed: 0,
            failed_phase_duration_ms: None,
            cleanup_duration_ms: 0,
            cleanup_outcome: None,
        }
    }

    fn start_phase(&mut self, phase: &'static str) {
        self.phase = phase;
        self.phase_started = Instant::now();
    }

    fn complete_phase(&mut self) {
        tracing::debug!(
            name: "table.append",
            target: "timeseries_table_format::table::append",
            operation = self.operation,
            phase = self.phase,
            duration_ms = elapsed_ms(self.phase_started),
            outcome = "succeeded",
            "Completed write phase"
        );
        self.last_completed_phase = Some(self.phase);
    }

    fn record_batch(&mut self, batch: &ArrowRecordBatch) {
        if !self.track_input_counts {
            return;
        }
        self.batches_consumed = self.batches_consumed.saturating_add(1);
        self.rows_consumed = self
            .rows_consumed
            .saturating_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
    }

    fn record_cleanup(&mut self, started: Instant, error: &AppendError) {
        let phase_duration_ms = u64::try_from(
            started
                .saturating_duration_since(self.phase_started)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        self.failed_phase_duration_ms
            .get_or_insert(phase_duration_ms);
        self.cleanup_duration_ms = self.cleanup_duration_ms.saturating_add(elapsed_ms(started));
        if self.cleanup_outcome != Some("failed") {
            self.cleanup_outcome = Some(if matches!(error, AppendError::Rollback { .. }) {
                "failed"
            } else {
                "succeeded"
            });
        }
    }

    fn record_failure(&self, error: &AppendError) {
        let outcome = if matches!(error, AppendError::CommitAmbiguous { .. }) {
            "ambiguous"
        } else {
            "failed"
        };
        let last_completed_phase = self.last_completed_phase.unwrap_or("none");
        let phase_duration_ms = self
            .failed_phase_duration_ms
            .unwrap_or_else(|| elapsed_ms(self.phase_started));
        let span = &self.span;
        span.record("outcome", outcome);
        span.record("failed_phase", self.phase);
        span.record("last_completed_phase", last_completed_phase);
        span.record("batches_consumed", self.batches_consumed);
        span.record("rows_consumed", self.rows_consumed);

        let (cleanup_duration_ms, cleanup_outcome, retained_path) =
            if let Some(cleanup_outcome) = self.cleanup_outcome {
                (Some(self.cleanup_duration_ms), Some(cleanup_outcome), None)
            } else if let AppendError::CommitAmbiguous { segment_path, .. } = error {
                (None, Some("not_attempted"), Some(segment_path.as_str()))
            } else {
                (None, None, None)
            };
        if let Some(cleanup_outcome) = cleanup_outcome {
            span.record("cleanup_outcome", cleanup_outcome);
        }
        tracing::debug!(
            name: "table.append",
            target: "timeseries_table_format::table::append",
            operation = self.operation,
            phase = self.phase,
            last_completed_phase,
            duration_ms = phase_duration_ms,
            total_duration_ms = elapsed_ms(self.append_started),
            batches_consumed = self.batches_consumed,
            rows_consumed = self.rows_consumed,
            cleanup_duration_ms,
            cleanup_outcome,
            retained_path,
            outcome,
            "Write phase failed"
        );
    }

    fn record_result<T>(&self, result: &Result<T, AppendError>) {
        let span = &self.span;
        span.record("batches_consumed", self.batches_consumed);
        span.record("rows_consumed", self.rows_consumed);
        if let Err(error) = result {
            self.record_failure(error);
        }
    }
}

/// Marker used to distinguish reader inputs from materialized batch inputs.
///
/// This type exists only to keep the blanket [`RecordBatchReader`]
/// implementation disjoint from the direct batch implementations.
#[doc(hidden)]
pub struct RecordBatchReaderSourceKind;

/// Compression used for Parquet segments written by append.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParquetCompression {
    /// Write Parquet pages without compression.
    Uncompressed,
    /// Use Snappy compression.
    Snappy,
    /// Use Zstandard compression with its standard level.
    #[default]
    Zstd,
}

impl From<ParquetCompression> for Compression {
    fn from(value: ParquetCompression) -> Self {
        match value {
            ParquetCompression::Uncompressed => Self::UNCOMPRESSED,
            ParquetCompression::Snappy => Self::SNAPPY,
            ParquetCompression::Zstd => Self::ZSTD(Default::default()),
        }
    }
}

impl ParquetCompression {
    /// Return the canonical lowercase compression name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Uncompressed => "uncompressed",
            Self::Snappy => "snappy",
            Self::Zstd => "zstd",
        }
    }
}

const DEFAULT_MAX_ROWS_PER_ROW_GROUP: usize = 1024 * 1024;
const DEFAULT_MAX_BYTES_PER_ROW_GROUP: usize = 128 * 1024 * 1024;
const DEFAULT_COMMIT_RETRIES: u32 = 3;

/// Physical settings fixed for the lifetime of an [`AppendWriter`].
///
/// Defaults match [`AppendRequest`]: Zstandard compression, 1,048,576 rows and
/// 128 MiB estimated encoded bytes per row group. The byte limit is not a strict
/// process-memory ceiling; a single oversized value may exceed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendWriterOptions {
    /// Compression used for every pending segment.
    pub compression: ParquetCompression,
    /// Maximum rows per row group. Zero is rejected before creating a writer.
    pub max_rows_per_row_group: usize,
    /// Maximum estimated encoded bytes per row group. Zero is rejected.
    pub max_bytes_per_row_group: usize,
}

impl Default for AppendWriterOptions {
    fn default() -> Self {
        Self {
            compression: ParquetCompression::default(),
            max_rows_per_row_group: DEFAULT_MAX_ROWS_PER_ROW_GROUP,
            max_bytes_per_row_group: DEFAULT_MAX_BYTES_PER_ROW_GROUP,
        }
    }
}

impl AppendWriterOptions {
    fn from_source<S, SourceKind>(source: &S) -> Self
    where
        S: IntoRecordBatchReader<SourceKind>,
    {
        Self {
            compression: source.effective_compression().unwrap_or_default(),
            max_rows_per_row_group: source
                .effective_max_rows_per_row_group()
                .unwrap_or(DEFAULT_MAX_ROWS_PER_ROW_GROUP),
            max_bytes_per_row_group: source
                .effective_max_bytes_per_row_group()
                .unwrap_or(DEFAULT_MAX_BYTES_PER_ROW_GROUP),
        }
    }

    fn validate(self) -> Result<Self, AppendError> {
        if self.max_rows_per_row_group == 0 {
            return Err(AppendError::InvalidMaxRowsPerRowGroup {
                max_rows_per_row_group: 0,
            });
        }
        if self.max_bytes_per_row_group == 0 {
            return Err(AppendError::InvalidMaxBytesPerRowGroup {
                max_bytes_per_row_group: 0,
            });
        }
        Ok(self)
    }

    pub(crate) fn writer_properties(self) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(self.compression.into())
            .set_max_row_group_row_count(Some(self.max_rows_per_row_group))
            .set_max_row_group_bytes(Some(self.max_bytes_per_row_group))
            .build()
    }
}

// Sidecars, an optional Parquet file and the coverage pointer share a single
// publication boundary. Only a definite failure permits removing staged files.
struct SegmentChanges<'a> {
    next_version: u64,
    operation: &'static str,
    replacements: keep_new::ReplacementPlan,
    addition: Option<(SegmentMeta, &'a mut storage::FileCleanupGuard)>,
    updated_meta: Option<crate::TableMeta>,
    commit_metadata: BTreeMap<String, String>,
    snapshot: Vec<u8>,
}

struct PendingAppendSegment {
    relative_path: String,
    data_guard: storage::FileCleanupGuard,
    writer: ParquetArrowWriter<storage::OutputSink>,
    settings: AppendWriterOptions,
    rows_written: u64,
}

// Keep file ownership across definite publication failures.
struct FinishedAppendSegment {
    relative_path: String,
    data_guard: storage::FileCleanupGuard,
    settings: AppendWriterOptions,
    prepared: Option<PreparedAppendSegment>,
    commit_metadata: BTreeMap<String, String>,
}

struct PreparedAppendSegment {
    meta: SegmentMeta,
    report: SegmentMetaReport,
    schema: LogicalSchema,
    global_coverage: Option<Coverage>,
    entity_coverage: Option<EntityCoverage>,
}

impl FinishedAppendSegment {
    async fn rollback(
        mut self,
        table: &TimeSeriesTable,
        source: AppendError,
        telemetry: &mut AppendTelemetry,
    ) -> AppendError {
        table
            .rollback_append_output(&self.relative_path, &mut self.data_guard, source, telemetry)
            .await
    }
}

impl PendingAppendSegment {
    async fn new(
        table: &TimeSeriesTable,
        schema: SchemaRef,
        settings: AppendWriterOptions,
        telemetry: &mut AppendTelemetry,
    ) -> Result<Self, AppendError> {
        let relative_path = format!(
            "{}/{}.parquet",
            storage::layout::APPEND_DATA_DIR,
            Uuid::new_v4()
        );
        telemetry
            .span
            .record("segment_path", relative_path.as_str());
        let mut data_guard = storage::FileCleanupGuard::new_disarmed(
            table.location().as_ref(),
            Path::new(&relative_path),
        )
        .map_err(AppendError::from)?;
        let sink =
            storage::open_new_output_sink(table.location().as_ref(), Path::new(&relative_path))
                .await
                .map_err(AppendError::from)?;
        let writer =
            match ParquetArrowWriter::try_new(sink, schema, Some(settings.writer_properties()))
                .context(ParquetWriteSnafu)
            {
                Ok(writer) => writer,
                Err(source) => {
                    return Err(table
                        .rollback_append_output(&relative_path, &mut data_guard, source, telemetry)
                        .await);
                }
            };
        Ok(Self {
            relative_path,
            data_guard,
            writer,
            settings,
            rows_written: 0,
        })
    }

    fn write(&mut self, batch: &ArrowRecordBatch) -> Result<(), AppendError> {
        self.writer.write(batch).context(ParquetWriteSnafu)?;
        self.rows_written = self.rows_written.saturating_add(batch.num_rows() as u64);
        Ok(())
    }

    async fn abort(self, table: &TimeSeriesTable) -> Result<(), AppendError> {
        let Self {
            relative_path,
            writer,
            ..
        } = self;
        drop(writer);
        storage::remove_file_if_exists(table.location().as_ref(), Path::new(&relative_path))
            .await
            .map_err(|error| AppendError::Cleanup {
                cleanup_errors: vec![error],
            })
    }

    async fn rollback(
        self,
        table: &TimeSeriesTable,
        source: AppendError,
        telemetry: &mut AppendTelemetry,
    ) -> AppendError {
        let Self {
            relative_path,
            mut data_guard,
            writer,
            ..
        } = self;
        drop(writer);
        table
            .rollback_append_output(&relative_path, &mut data_guard, source, telemetry)
            .await
    }

    async fn finish(
        self,
        table: &TimeSeriesTable,
        commit_metadata: BTreeMap<String, String>,
        telemetry: &mut AppendTelemetry,
    ) -> Result<FinishedAppendSegment, AppendError> {
        let Self {
            relative_path,
            mut data_guard,
            writer,
            settings,
            ..
        } = self;
        let result = async {
            telemetry.start_phase("writer_finalize_and_sync");
            let sink = writer.into_inner().context(ParquetWriteSnafu)?;
            sink.finish().await.map_err(AppendError::from)?;
            telemetry.complete_phase();
            Ok(())
        }
        .await;
        if let Err(source) = result {
            return Err(table
                .rollback_append_output(&relative_path, &mut data_guard, source, telemetry)
                .await);
        }
        data_guard.arm();
        Ok(FinishedAppendSegment {
            relative_path,
            data_guard,
            settings,
            prepared: None,
            commit_metadata,
        })
    }
}

/// Outcome of one append commit, including input rows skipped by its policy.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AppendCommitReport {
    /// Published segment, or `None` when this commit had no rows to publish.
    pub appended_segment: Option<AppendReport>,
    /// Input rows skipped because their keys were already stored.
    pub rows_skipped: u64,
}

/// Result of one successfully committed append operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AppendReport {
    /// Table version used as the optimistic commit base.
    pub starting_version: u64,
    /// Version created by the successful append commit.
    pub committed_version: u64,
    /// Canonical table-relative path of the committed Parquet segment.
    pub segment_path: String,
    /// Logical rows recorded in the committed segment metadata.
    pub row_count: u64,
    /// Row groups recorded in the completed Parquet footer.
    pub row_group_count: usize,
    /// Completed Parquet segment size in bytes.
    pub file_size_bytes: u64,
    /// Effective Parquet compression setting used by this append.
    pub compression: ParquetCompression,
    /// Effective maximum rows per output row group.
    pub max_rows_per_row_group: usize,
    /// Effective maximum estimated encoded bytes per output row group.
    pub max_bytes_per_row_group: usize,
}

/// Convert an Arrow batch source into a schema-bearing [`RecordBatchReader`].
///
/// Implementations preserve non-`Send` readers. The `SourceKind` parameter is an
/// inference-only coherence marker and should not normally be specified by
/// callers.
pub trait IntoRecordBatchReader<SourceKind = RecordBatchReaderSourceKind> {
    /// Reader produced from this source.
    type Reader: RecordBatchReader;

    /// Return a per-append Parquet compression override, when configured.
    #[doc(hidden)]
    fn effective_compression(&self) -> Option<ParquetCompression> {
        None
    }

    /// Return a per-append Parquet row-group limit, when configured.
    #[doc(hidden)]
    fn effective_max_rows_per_row_group(&self) -> Option<usize> {
        None
    }

    /// Return a per-append Parquet row-group byte limit, when configured.
    #[doc(hidden)]
    fn effective_max_bytes_per_row_group(&self) -> Option<usize> {
        None
    }

    /// Return a per-append retry budget, including zero to disable retries.
    #[doc(hidden)]
    fn effective_commit_retries(&self) -> Option<u32> {
        None
    }

    /// Take the user metadata for this append's commit.
    #[doc(hidden)]
    fn take_commit_metadata(&mut self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }

    /// Convert this source without collecting its batches.
    fn into_record_batch_reader(self) -> Result<Self::Reader, AppendError>;
}

/// One Arrow source plus writer and commit settings for a single append.
///
/// Pass the source directly to [`TimeSeriesTable::append`] to use Zstandard
/// compression and row groups bounded by 1,048,576 rows and 128 MiB estimated
/// encoded bytes. Wrap it in `AppendRequest` only when one append needs an
/// explicit override. Compatible concurrent appends are retried up to three
/// times by default; use [`Self::commit_retries`] with zero for strict version
/// checking. A nested request inherits each setting from its source unless
/// the outer request replaces it.
#[derive(Debug)]
#[must_use = "an append request has no effect until passed to TimeSeriesTable::append"]
pub struct AppendRequest<S> {
    source: S,
    compression: Option<ParquetCompression>,
    max_rows_per_row_group: Option<usize>,
    max_bytes_per_row_group: Option<usize>,
    commit_retries: Option<u32>,
    commit_metadata: Option<BTreeMap<String, String>>,
}

impl<S> AppendRequest<S> {
    /// Create a request without adding writer or commit overrides.
    ///
    /// If `source` already carries overrides, this request inherits each one
    /// until the corresponding builder method replaces it.
    pub fn new(source: S) -> Self {
        Self {
            source,
            compression: None,
            max_rows_per_row_group: None,
            max_bytes_per_row_group: None,
            commit_retries: None,
            commit_metadata: None,
        }
    }

    /// Set Parquet compression for this append.
    pub fn compression(mut self, compression: ParquetCompression) -> Self {
        self.compression = Some(compression);
        self
    }

    /// Limit output Parquet row groups to this many rows for this append.
    ///
    /// This controls rows, not bytes, input batches, or source-file row-group
    /// boundaries, and replaces any limit already carried by the source. Zero
    /// is rejected by [`TimeSeriesTable::append`] before the source is inspected
    /// or consumed.
    pub fn max_rows_per_row_group(mut self, max_rows_per_row_group: usize) -> Self {
        self.max_rows_per_row_group = Some(max_rows_per_row_group);
        self
    }

    /// Limit output Parquet row groups to this many estimated encoded bytes.
    ///
    /// This is not a strict process-memory ceiling, and a single oversized value
    /// may exceed it. Zero is rejected by [`TimeSeriesTable::append`] before the
    /// source is inspected or consumed.
    pub fn max_bytes_per_row_group(mut self, max_bytes_per_row_group: usize) -> Self {
        self.max_bytes_per_row_group = Some(max_bytes_per_row_group);
        self
    }

    /// Attach string key-value metadata to the commit that publishes this append.
    ///
    /// The combined UTF-8 size of the keys and values may be at most 64 KiB.
    /// An explicit map replaces any metadata carried by the source.
    pub fn commit_metadata(mut self, metadata: BTreeMap<String, String>) -> Self {
        self.commit_metadata = Some(metadata);
        self
    }

    /// Limit additional commit attempts after a confirmed version conflict.
    ///
    /// By default, a pending segment can retry up to three times across compatible
    /// concurrent appends. Keep-new can replace keys added by those appends.
    /// If keep-existing skips every row, it checks this handle's version once
    /// and returns a conflict if the table has advanced, regardless of the budget.
    /// Use zero when the input depends on values read from this handle's snapshot.
    /// See [`AppendWriter::commit_with_retry`] for eligibility and cleanup rules.
    pub fn commit_retries(mut self, max_retries: u32) -> Self {
        self.commit_retries = Some(max_retries);
        self
    }
}

// Wrapping `SourceKind` in `PhantomData` keeps this impl disjoint from direct source
// implementations while preserving inference without another public marker type.
#[doc(hidden)]
impl<S, SourceKind> IntoRecordBatchReader<PhantomData<SourceKind>> for AppendRequest<S>
where
    S: IntoRecordBatchReader<SourceKind>,
{
    type Reader = S::Reader;

    fn effective_compression(&self) -> Option<ParquetCompression> {
        self.compression
            .or_else(|| self.source.effective_compression())
    }

    fn effective_max_rows_per_row_group(&self) -> Option<usize> {
        self.max_rows_per_row_group
            .or_else(|| self.source.effective_max_rows_per_row_group())
    }

    fn effective_max_bytes_per_row_group(&self) -> Option<usize> {
        self.max_bytes_per_row_group
            .or_else(|| self.source.effective_max_bytes_per_row_group())
    }

    fn effective_commit_retries(&self) -> Option<u32> {
        self.commit_retries
            .or_else(|| self.source.effective_commit_retries())
    }

    fn take_commit_metadata(&mut self) -> BTreeMap<String, String> {
        self.commit_metadata
            .take()
            .unwrap_or_else(|| self.source.take_commit_metadata())
    }

    fn into_record_batch_reader(self) -> Result<Self::Reader, AppendError> {
        self.source.into_record_batch_reader()
    }
}

impl<R> IntoRecordBatchReader<RecordBatchReaderSourceKind> for R
where
    R: RecordBatchReader,
{
    type Reader = R;

    fn into_record_batch_reader(self) -> Result<Self::Reader, AppendError> {
        Ok(self)
    }
}

impl IntoRecordBatchReader<ArrowRecordBatch> for ArrowRecordBatch {
    type Reader = Box<dyn RecordBatchReader + Send>;

    fn into_record_batch_reader(self) -> Result<Self::Reader, AppendError> {
        let schema = self.schema();
        Ok(Box::new(RecordBatchIterator::new(
            std::iter::once(Ok(self)),
            schema,
        )))
    }
}

impl IntoRecordBatchReader<Vec<ArrowRecordBatch>> for Vec<ArrowRecordBatch> {
    type Reader = Box<dyn RecordBatchReader + Send>;

    fn into_record_batch_reader(self) -> Result<Self::Reader, AppendError> {
        let schema = self
            .first()
            .map(ArrowRecordBatch::schema)
            .ok_or(AppendError::EmptyInput)?;
        Ok(Box::new(RecordBatchIterator::new(
            self.into_iter().map(Ok::<_, ArrowError>),
            schema,
        )))
    }
}

impl TimeSeriesTable {
    async fn read_append_snapshot<T>(
        &self,
        read: impl Future<Output = Result<T, AppendError>>,
    ) -> Result<T, AppendError> {
        self.log
            .check_writer_snapshot_retained(self.state.version)
            .await?;
        let result = read.await;
        if result.is_err() {
            // Vacuum can expire this snapshot and unlink its files during the read.
            self.log
                .check_writer_snapshot_retained(self.state.version)
                .await?;
        }
        result
    }

    async fn rollback_created_artifacts(
        &self,
        created_paths: &[String],
        source: AppendError,
    ) -> AppendError {
        let (source, mut cleanup_errors) = match source {
            AppendError::Rollback {
                source,
                cleanup_errors,
            } => (source, cleanup_errors),
            source => (Box::new(source), Vec::new()),
        };
        for path in created_paths.iter().rev() {
            if let Err(error) =
                storage::remove_file_if_exists(self.location().as_ref(), Path::new(path)).await
            {
                cleanup_errors.push(error);
            }
        }

        if cleanup_errors.is_empty() {
            *source
        } else {
            AppendError::Rollback {
                source,
                cleanup_errors,
            }
        }
    }

    async fn rollback_append_output(
        &self,
        relative_path: &String,
        data_guard: &mut storage::FileCleanupGuard,
        source: AppendError,
        telemetry: &mut AppendTelemetry,
    ) -> AppendError {
        let cleanup_started = Instant::now();
        let error = self
            .rollback_created_artifacts(std::slice::from_ref(relative_path), source)
            .await;
        telemetry.record_cleanup(cleanup_started, &error);
        data_guard.disarm();
        error
    }

    fn build_append_schema_alignment(
        &self,
        incoming_schema: SchemaRef,
    ) -> Result<BatchSchemaAlignment, AppendError> {
        ensure_existing_segments_have_coverage(&self.state)?;

        match self.state.table_meta.logical_schema.as_ref() {
            None if self.state.version == 1 => {
                let incoming_logical_schema =
                    LogicalSchema::try_from_arrow_schema(incoming_schema.as_ref())
                        .context(ArrowToLogicalSchemaSnafu)?;
                ensure_index_spec_matches_schema(&incoming_logical_schema, &self.index)
                    .map_err(AppendError::from)?;
                Ok(BatchSchemaAlignment::for_schema_adoption(incoming_schema))
            }
            None => Err(AppendError::MissingCanonicalTableSchema {
                version: self.state.version,
            }),
            Some(table_schema) => {
                ensure_index_spec_matches_schema(table_schema, &self.index)
                    .map_err(AppendError::from)?;
                let alignment = BatchSchemaAlignment::for_ingestion(
                    incoming_schema,
                    table_schema,
                    &self.index,
                    MissingColumnPolicy::from_table_requirements(&self.state.table_meta),
                )
                .map_err(AppendError::from)?;
                Ok(alignment)
            }
        }
    }

    async fn publish_generated_parquet_segment(
        &mut self,
        segment: &mut FinishedAppendSegment,
        next_version: u64,
        existing_rows: ExistingRowPolicy,
        telemetry: &mut AppendTelemetry,
    ) -> Result<AppendReport, AppendError> {
        self.publish_segment(segment, next_version, existing_rows, None, telemetry)
            .await
    }

    async fn publish_segment(
        &mut self,
        segment: &mut FinishedAppendSegment,
        next_version: u64,
        existing_rows: ExistingRowPolicy,
        removal: Option<range::Removal>,
        telemetry: &mut AppendTelemetry,
    ) -> Result<AppendReport, AppendError> {
        let operation = if removal.is_some() {
            "replace_range"
        } else {
            "append"
        };
        let relative_path = segment.relative_path.as_str();
        let writer_settings = segment.settings;
        let rel_path = Path::new(relative_path);
        let expected_version = self.state.version;

        // 0) Coverage readiness checks.
        telemetry.start_phase("segment_validation");
        ensure_existing_segments_have_coverage(&self.state)?;

        // 1) Segment meta + schema.
        let prepared = match &mut segment.prepared {
            Some(prepared) => prepared,
            slot => {
                let (meta, report) =
                    segment_meta_from_parquet(self.location(), rel_path, &self.index)
                        .await
                        .map_err(AppendError::from)?;
                let schema = logical_schema_from_parquet(self.location(), rel_path)
                    .await
                    .map_err(AppendError::from)?;
                slot.insert(PreparedAppendSegment {
                    meta,
                    report,
                    schema,
                    global_coverage: None,
                    entity_coverage: None,
                })
            }
        };
        let mut segment_meta = prepared.meta.clone();
        let meta_report = &prepared.report;
        let row_count = meta_report.row_count;
        let file_size_bytes = meta_report.file_size_bytes;
        let span = telemetry.span.clone();
        span.record("row_count", row_count);
        span.record("file_size_bytes", file_size_bytes);

        let segment_schema = &prepared.schema;
        ensure_index_spec_matches_schema(segment_schema, &self.index).context(
            GeneratedSegmentSchemaCompatibilitySnafu {
                segment_path: relative_path.to_string(),
            },
        )?;

        // 2) Schema behavior (return maybe_updated_meta, but do NOT build actions yet).
        //
        // - logical_schema == None && version == 1:
        //     first write after create(): adopt this segment's schema.
        // - logical_schema == None && version != 1:
        //     table is in a bad state for v0.1: return an error.
        // - logical_schema == Some(..): enforce no schema evolution by field name.
        let maybe_table_schema = self.state.table_meta.logical_schema.as_ref();

        let maybe_updated_meta = match maybe_table_schema {
            None if expected_version == 1 => {
                let mut updated_meta = self.state.table_meta.clone();
                updated_meta.logical_schema = Some(segment_schema.clone());
                updated_meta.enable_schema_features();
                Some(updated_meta)
            }
            None => {
                return Err(AppendError::MissingCanonicalTableSchema {
                    version: expected_version,
                });
            }
            Some(table_schema) => {
                ensure_schema_fields_match_by_name(table_schema, segment_schema, &self.index)
                    .context(GeneratedSegmentSchemaCompatibilitySnafu {
                        segment_path: relative_path.to_string(),
                    })?;
                None
            }
        };
        telemetry.complete_phase();

        let has_entity_columns = !self.index.entity_columns.is_empty();

        // 3-5) Load, compute, and compare coverage using the entity-column mode.
        telemetry.start_phase("coverage_and_overlap");
        let mut replacements = keep_new::ReplacementPlan::default();
        let (seg_cov_bytes, new_snap_cov_bytes, entity_layout) = if has_entity_columns {
            let mut table_cov = self
                .read_append_snapshot(self.load_entity_coverage_with_recovery::<AppendError>())
                .await?;

            let segment_cov = match &mut prepared.entity_coverage {
                Some(coverage) => coverage,
                slot => slot.insert(
                    compute_segment_entity_coverage(self.location(), rel_path, &self.index)
                        .await
                        .map_err(AppendError::from)?,
                ),
            };
            let entity_layout = classify_entity_layout(relative_path, segment_cov)?;
            if let Some(removal) = &removal {
                removal.validate_input(&segment_meta, &entity_layout, segment_cov.cardinality())?;
                removal.subtract_entity(&mut table_cov)?;
            }

            if existing_rows == ExistingRowPolicy::KeepNew {
                replacements = self
                    .read_append_snapshot(self.plan_segment_replacements(
                        &segment_meta,
                        keep_new::IncomingCoverage::ByEntity(segment_cov),
                        segment_cov.intersection_cardinality(&table_cov),
                    ))
                    .await?;
            } else if let Some((identity, index_interval_id)) =
                segment_cov.first_overlapping_identity_and_interval_id(&table_cov)
            {
                let example_index_interval =
                    index_interval_for_id(&self.index.kind, index_interval_id)
                        .map_err(AppendError::from)?;
                return Err(AppendError::PersistedIndexIntervalOverlap {
                    segment_path: relative_path.to_string(),
                    overlap_count: segment_cov.intersection_cardinality(&table_cov),
                    example_identity: Some(identity.clone()),
                    example_index_interval_id: index_interval_id,
                    example_index_interval: Box::new(example_index_interval),
                });
            }

            let seg_bytes = entity_coverage_to_bytes(segment_cov)
                .map_err(CoverageSidecarError::from)
                .map_err(AppendError::from)?;
            table_cov.union_inplace(segment_cov);
            let snapshot_bytes = entity_coverage_to_bytes(&table_cov)
                .map_err(CoverageSidecarError::from)
                .map_err(AppendError::from)?;
            (seg_bytes, snapshot_bytes, entity_layout)
        } else {
            let mut table_cov = self
                .read_append_snapshot(self.load_global_coverage_with_recovery::<AppendError>())
                .await?;

            let segment_cov = match &mut prepared.global_coverage {
                Some(coverage) => coverage,
                slot => slot.insert(
                    compute_segment_coverage(self.location(), rel_path, &self.index)
                        .await
                        .map_err(AppendError::from)?,
                ),
            };

            if let Some(removal) = &removal {
                removal.validate_input(
                    &segment_meta,
                    &SegmentEntityLayout::NotApplicable,
                    u128::from(segment_cov.cardinality()),
                )?;
                removal.subtract_global(&mut table_cov)?;
            }
            if existing_rows == ExistingRowPolicy::KeepNew {
                replacements = self
                    .read_append_snapshot(self.plan_segment_replacements(
                        &segment_meta,
                        keep_new::IncomingCoverage::Global(segment_cov),
                        u128::from(segment_cov.intersection_cardinality(&table_cov)),
                    ))
                    .await?;
            } else {
                let overlap = segment_cov.intersect(&table_cov);
                if let Some(example_index_interval_id) = overlap.present().min() {
                    let example_index_interval =
                        index_interval_for_id(&self.index.kind, example_index_interval_id)
                            .map_err(AppendError::from)?;
                    return Err(AppendError::PersistedIndexIntervalOverlap {
                        segment_path: relative_path.to_string(),
                        overlap_count: u128::from(overlap.cardinality()),
                        example_identity: None,
                        example_index_interval_id,
                        example_index_interval: Box::new(example_index_interval),
                    });
                }
            }

            let seg_bytes = coverage_to_bytes(segment_cov)
                .map_err(CoverageSidecarError::from)
                .map_err(AppendError::from)?;
            table_cov.union_inplace(segment_cov);
            let snapshot_bytes = coverage_to_bytes(&table_cov)
                .map_err(CoverageSidecarError::from)
                .map_err(AppendError::from)?;
            (
                seg_bytes,
                snapshot_bytes,
                SegmentEntityLayout::NotApplicable,
            )
        };
        let entity_layout_name = match &entity_layout {
            SegmentEntityLayout::NotApplicable => "not_applicable",
            SegmentEntityLayout::Single(_) => "single",
            SegmentEntityLayout::Mixed => "mixed",
            SegmentEntityLayout::Sorted { .. } => "sorted",
        };
        span.record("entity_layout", entity_layout_name);
        span.record("row_group_count", meta_report.row_group_count);
        telemetry.complete_phase();

        // 6) Give this append private sidecar paths, then write them before commit.
        telemetry.start_phase("sidecar_write");
        let attempt_id = Uuid::new_v4();
        let segment_content_id = if has_entity_columns {
            segment_entity_coverage_id_v1(&self.index, &seg_cov_bytes)
        } else {
            segment_coverage_id_v2(&self.index, &seg_cov_bytes)
        };
        let segment_file_id = coverage_file_id_for_attempt(&segment_content_id, &attempt_id);
        let seg_cov_path = segment_coverage_key(&segment_file_id)
            .map_err(CoverageSidecarError::from)
            .map_err(AppendError::from)?;

        if let Some(change) = removal {
            replacements = change.plan;
        }
        segment_meta.coverage_path = Some(seg_cov_path.clone());
        segment_meta.entity_layout = entity_layout;
        replacements.sidecars.push((seg_cov_path, seg_cov_bytes));
        let new_version = self
            .publish_changes(
                SegmentChanges {
                    next_version,
                    operation,
                    replacements,
                    addition: Some((segment_meta, &mut segment.data_guard)),
                    updated_meta: maybe_updated_meta,
                    commit_metadata: segment.commit_metadata.clone(),
                    snapshot: new_snap_cov_bytes,
                },
                telemetry,
                |source| AppendError::CommitAmbiguous {
                    segment_path: relative_path.to_owned(),
                    source: Box::new(source),
                },
            )
            .await?;

        span.record("committed_version", new_version);
        span.record("outcome", "succeeded");
        let row_group_statistics = meta_report.row_group_statistics;
        tracing::info!(
            name: "table.append",
            target: "timeseries_table_format::table::append",
            operation,
            expected_version,
            committed_version = new_version,
            row_count,
            batches_consumed = telemetry.batches_consumed,
            row_group_count = meta_report.row_group_count,
            row_group_rows_min = row_group_statistics.rows.min,
            row_group_rows_median = row_group_statistics.rows.median,
            row_group_rows_max = row_group_statistics.rows.max,
            row_group_compressed_bytes_min = row_group_statistics.compressed_bytes.min,
            row_group_compressed_bytes_median = row_group_statistics.compressed_bytes.median,
            row_group_compressed_bytes_max = row_group_statistics.compressed_bytes.max,
            row_group_uncompressed_bytes_min = row_group_statistics.uncompressed_bytes.min,
            row_group_uncompressed_bytes_median = row_group_statistics.uncompressed_bytes.median,
            row_group_uncompressed_bytes_max = row_group_statistics.uncompressed_bytes.max,
            file_size_bytes,
            entity_layout = entity_layout_name,
            compression = writer_settings.compression.as_str(),
            max_rows_per_row_group = writer_settings.max_rows_per_row_group,
            max_bytes_per_row_group = writer_settings.max_bytes_per_row_group,
            total_duration_ms = elapsed_ms(telemetry.append_started),
            outcome = "succeeded",
            "Appended Parquet segment"
        );
        Ok(AppendReport {
            starting_version: expected_version,
            committed_version: new_version,
            segment_path: relative_path.to_string(),
            row_count,
            row_group_count: meta_report.row_group_count,
            file_size_bytes,
            compression: writer_settings.compression,
            max_rows_per_row_group: writer_settings.max_rows_per_row_group,
            max_bytes_per_row_group: writer_settings.max_bytes_per_row_group,
        })
    }

    // On an uncertain commit the log has already disarmed the artifact
    // guards. Let the caller describe what it preserved, even for deletions
    // with no new Parquet file.
    async fn publish_changes<E: From<AppendError>>(
        &mut self,
        changes: SegmentChanges<'_>,
        telemetry: &mut AppendTelemetry,
        ambiguous: impl FnOnce(crate::transaction_log::CommitError) -> E,
    ) -> Result<u64, E> {
        let SegmentChanges {
            next_version,
            operation,
            mut replacements,
            mut addition,
            updated_meta: mut maybe_updated_meta,
            commit_metadata,
            snapshot: new_snap_cov_bytes,
        } = changes;
        let expected_version = self.state.version;
        let attempt_id = Uuid::new_v4();
        let snapshot_content_id = if !self.index.entity_columns.is_empty() {
            table_entity_coverage_id_v1(&self.index, &new_snap_cov_bytes)
        } else {
            table_coverage_id_v2(&self.index, &new_snap_cov_bytes)
        };
        let snapshot_file_id = coverage_file_id_for_attempt(&snapshot_content_id, &attempt_id);
        let snapshot_path = table_snapshot_key(next_version, &snapshot_file_id)
            .map_err(CoverageSidecarError::from)
            .map_err(AppendError::from)?;

        replacements
            .sidecars
            .push((snapshot_path.clone(), new_snap_cov_bytes));
        let mut created_sidecars = Vec::new();
        let mut sidecar_guards = Vec::<storage::FileCleanupGuard>::new();
        for (path, bytes) in replacements.sidecars {
            let mut guard =
                storage::FileCleanupGuard::new_disarmed(self.location().as_ref(), Path::new(&path))
                    .map_err(AppendError::from)?;
            if let Err(source) =
                write_coverage_sidecar_new_bytes(self.location(), Path::new(&path), &bytes).await
            {
                if source.storage_cleanup_failed() {
                    created_sidecars.push(path);
                }
                let cleanup_started = Instant::now();
                let error = self
                    .rollback_created_artifacts(&created_sidecars, source.into())
                    .await;
                telemetry.record_cleanup(cleanup_started, &error);
                for guard in &mut sidecar_guards {
                    guard.disarm();
                }
                return Err(error.into());
            }
            guard.arm();
            sidecar_guards.push(guard);
            created_sidecars.push(path);
        }
        telemetry.complete_phase();

        // 7) Build actions and atomically publish the commit.
        let mut actions = Vec::new();
        let feature = crate::metadata::protocol::DELETION_VECTORS_FEATURE;
        let table_meta = &self.state.table_meta;
        if !replacements.masked.is_empty()
            && !(table_meta.required_reader_features().contains(feature)
                && table_meta.required_writer_features().contains(feature))
        {
            let meta = maybe_updated_meta.get_or_insert_with(|| self.state.table_meta.clone());
            meta.required_reader_features.insert(feature.into());
            meta.required_writer_features.insert(feature.into());
        }
        if let Some(updated_meta) = maybe_updated_meta.clone() {
            actions.push(LogAction::UpdateTableMeta(updated_meta));
        }

        for path in &replacements.removed {
            actions.push(LogAction::RemoveSegment { path: path.clone() });
        }
        for masked in &replacements.masked {
            actions.push(LogAction::RemoveSegment {
                path: masked.path.clone(),
            });
            actions.push(LogAction::AddSegment(masked.clone()));
        }
        if let Some((segment, _)) = &addition {
            actions.push(LogAction::AddSegment(segment.clone()));
        }
        actions.push(LogAction::UpdateTableCoverage {
            index_kind: self.index.kind.clone(),
            coverage_path: snapshot_path.clone(),
        });

        telemetry.start_phase("transaction_commit");
        let new_version = match self
            .log
            .publish_commit(
                expected_version,
                operation,
                actions,
                commit_metadata,
                || {
                    if let Some((_, guard)) = &mut addition {
                        guard.disarm();
                    }
                    for guard in &mut sidecar_guards {
                        guard.disarm();
                    }
                },
            )
            .await
        {
            Ok(version) => version,
            Err(source) if source.may_have_committed() => return Err(ambiguous(source)),
            Err(source) => {
                let error = AppendError::from(source);
                let cleanup_started = Instant::now();
                let error = self
                    .rollback_created_artifacts(&created_sidecars, error)
                    .await;
                telemetry.record_cleanup(cleanup_started, &error);
                for guard in &mut sidecar_guards {
                    guard.disarm();
                }
                return Err(error.into());
            }
        };
        telemetry.complete_phase();

        // OCC invariant: a successful transaction commit must return
        // the same "next" version we predicted when constructing `snapshot_path`.
        // If this ever diverges, it indicates a severe bug between snapshot path
        // construction and the transaction log implementation, so we panic rather
        // than continuing with an inconsistent in-memory state.
        assert_eq!(
            new_version, next_version,
            "transaction log returned unexpected version: expected {}, got {}",
            next_version, new_version
        );

        // 8) Update in-memory state.
        self.state.version = new_version;

        if let Some(updated_meta) = maybe_updated_meta {
            self.state.table_meta = updated_meta
        }

        for path in replacements.removed {
            self.state.segments.remove(&path);
        }
        for masked in replacements.masked {
            self.state.segments.insert(masked.path.clone(), masked);
        }
        if let Some((segment, _)) = addition {
            self.state.segments.insert(segment.path.clone(), segment);
        }

        // Also update the snapshot pointer in state.
        self.state.table_coverage = Some(TableCoveragePointer {
            index_kind: self.index.kind.clone(),
            coverage_path: snapshot_path,
            version: new_version,
        });

        Ok(new_version)
    }

    /// Check whether this client supports appending to the current table.
    ///
    /// Higher-level wrappers can call this before inspecting or converting an
    /// append input. [`Self::append`] repeats the check before writing.
    pub fn ensure_append_supported(&self) -> Result<(), TableError> {
        self.check_append_support()
            .context(crate::table::error::AppendSnafu)
    }

    fn check_append_support(&self) -> Result<(), AppendError> {
        self.location().storage().ensure_writable()?;
        self.ensure_write_compatible().map_err(AppendError::from)
    }

    /// Start a caller-driven append writer with default physical settings and reject overlaps.
    ///
    /// Validates writer features, physical settings, version capacity, and the
    /// declared schema before creating any artifacts. The writer mutably borrows
    /// this handle; use a second handle to read while it is open.
    ///
    /// Pending rows become visible when the writer publishes the new version.
    /// After an interruption, reopen the table and check history and coverage
    /// before replaying the input.
    ///
    /// ```
    /// # use arrow::{array::RecordBatch, datatypes::SchemaRef};
    /// # use timeseries_table_format::prelude::*;
    /// # async fn write_segments(
    /// #     table: &mut TimeSeriesTable, schema: SchemaRef, batches: &[RecordBatch],
    /// # ) -> Result<(), TableError> {
    /// let mut writer: AppendWriter<'_> = table.writer(schema)?;
    /// for batch in batches {
    ///     writer.write(batch).await?;
    ///     if let Some(report) = writer.commit().await? {
    ///         println!("Committed version {}", report.committed_version);
    ///     }
    /// }
    /// writer.abort().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn writer(&mut self, schema: SchemaRef) -> Result<AppendWriter<'_>, TableError> {
        self.writer_with(schema, AppendWriterOptions::default())
    }

    /// Start an append writer that rejects overlaps, with physical settings fixed for its lifetime.
    ///
    /// Performs the same checks as [`Self::writer`] before creating artifacts.
    /// Rows are neither visible nor durable until [`AppendWriter::commit`]
    /// succeeds. Recovery after a process stops is by reopening and querying
    /// coverage for missing intervals.
    pub fn writer_with(
        &mut self,
        schema: SchemaRef,
        options: AppendWriterOptions,
    ) -> Result<AppendWriter<'_>, TableError> {
        self.writer_with_policy(schema, options, ExistingRowPolicy::Reject)
    }

    /// Start a writer with physical settings and an overlap policy for all its commits.
    /// Both keep policies require a non-null ordered index. Keep-existing skips every
    /// row with a stored key and requires new keys to be unique within the commit.
    /// Keep-new requires all input keys to be unique within the commit. Use [`AppendWriter::commit_with_report`] for the skipped count.
    ///
    /// ```
    /// # use arrow::record_batch::RecordBatch;
    /// # use timeseries_table_format::prelude::*;
    /// # async fn replay(table: &mut TimeSeriesTable, batch: &RecordBatch) -> Result<(), TableError> {
    /// let mut writer = table.writer_with_policy(
    ///     batch.schema(), Default::default(), ExistingRowPolicy::KeepExisting,
    /// )?;
    /// writer.write(batch).await?;
    /// let report = writer.commit_with_report().await?;
    /// println!("Skipped {} previously stored rows", report.rows_skipped);
    /// # Ok(())
    /// # }
    /// ```
    pub fn writer_with_policy(
        &mut self,
        schema: SchemaRef,
        options: AppendWriterOptions,
        policy: ExistingRowPolicy,
    ) -> Result<AppendWriter<'_>, TableError> {
        AppendWriter::new(
            self,
            schema,
            options,
            policy,
            AppendTelemetry::for_current_subscriber(),
        )
        .context(crate::table::error::AppendSnafu)
    }

    /// Append Arrow record batches into one table-managed Parquet segment.
    ///
    /// Rows need not be ordered by the table's ordered index. The source is
    /// consumed incrementally and is never collected by this method.
    /// When a registered schema exists, incoming fields are matched by name
    /// and written in registered order. Exact types and these lossless scalar
    /// widenings are accepted: `Int8 -> Int32/Int64`, `Int16 -> Int32/Int64`,
    /// `Int32 -> Int64`, `UInt8/UInt16/UInt32 -> UInt64`, and
    /// `Float32 -> Float64`.
    /// New segments use Zstandard compression and row groups bounded by
    /// 1,048,576 rows and 128 MiB estimated encoded bytes. Wrap the source in
    /// [`AppendRequest`] to override those physical settings for only this
    /// append. The returned [`AppendReport`] describes the committed segment
    /// and effective settings. Call `.committed_version` on the report when
    /// only the new table version is needed.
    ///
    /// On local storage, upgrade all concurrent writers together and keep
    /// `_timeseries_log/WRITE_LOCK` in place for crash recovery. A competing
    /// publisher receives [`crate::transaction_log::CommitError::CommitInProgress`].
    /// S3 uses conditional writes to `CURRENT`. If publication is uncertain,
    /// reopen the table and check history and coverage before replaying the input.
    ///
    /// The writer retries confirmed version conflicts up to three times for
    /// compatible, non-overlapping appends. On success this handle includes
    /// the intervening appends. To require the original
    /// snapshot version, wrap the source in [`AppendRequest`] and set
    /// [`AppendRequest::commit_retries`] to zero. Retrying preserves the input;
    /// use zero if it was computed from values read from this snapshot.
    /// Retry backoff requires the current Tokio runtime's timer to be enabled.
    pub async fn append<S, SourceKind>(&mut self, source: S) -> Result<AppendReport, TableError>
    where
        S: IntoRecordBatchReader<SourceKind>,
    {
        self.append_from_reader(source, ExistingRowPolicy::Reject)
            .await?
            .appended_segment
            .ok_or(AppendError::EmptyInput)
            .context(crate::table::error::AppendSnafu)
    }

    /// Append rows, replacing stored keys by complete entity identity and index interval.
    ///
    /// Input keys must be unique and the ordered index non-null. Fully covered
    /// segments are retired. For partial overlaps, a snapshot-bound deletion
    /// vector hides replaced physical rows in the original Parquet file.
    /// Live coverage, deletion vectors and the incoming segment publish together.
    /// As with [`Self::append`], compatible concurrent appends can be retried. A
    /// retry reevaluates replacements against the new snapshot. Use zero commit
    /// retries to require the original version.
    pub async fn append_keep_new<S, SourceKind>(
        &mut self,
        source: S,
    ) -> Result<AppendReport, TableError>
    where
        S: IntoRecordBatchReader<SourceKind>,
    {
        self.append_from_reader(source, ExistingRowPolicy::KeepNew)
            .await?
            .appended_segment
            .ok_or(AppendError::EmptyInput)
            .context(crate::table::error::AppendSnafu)
    }

    /// Append rows whose entity and ordered-index interval are absent from this snapshot.
    ///
    /// A covered key keeps its stored values, even if the input payload differs.
    /// Every occurrence of a covered key counts as a skipped row. New keys must be
    /// unique across all input batches, and the ordered index must be non-null.
    /// A full replay checks the handle's version once. If it is current, the call
    /// returns the skipped count without publishing a commit. If the table has
    /// advanced, refresh the handle and replay the input. An empty source is an error.
    pub async fn append_keep_existing<S, SourceKind>(
        &mut self,
        source: S,
    ) -> Result<KeepExistingAppendReport, TableError>
    where
        S: IntoRecordBatchReader<SourceKind>,
    {
        self.append_from_reader(source, ExistingRowPolicy::KeepExisting)
            .await
    }

    #[tracing::instrument(
        name = "table.append",
        target = "timeseries_table_format::table::append",
        level = "debug",
        skip_all,
        fields(
            expected_version = self.state.version,
            segment_path = tracing::field::Empty,
            row_count = tracing::field::Empty,
            file_size_bytes = tracing::field::Empty,
            row_group_count = tracing::field::Empty,
            batches_consumed = tracing::field::Empty,
            rows_consumed = tracing::field::Empty,
            compression = tracing::field::Empty,
            max_rows_per_row_group = tracing::field::Empty,
            max_bytes_per_row_group = tracing::field::Empty,
            committed_version = tracing::field::Empty,
            entity_layout = tracing::field::Empty,
            failed_phase = tracing::field::Empty,
            last_completed_phase = tracing::field::Empty,
            cleanup_outcome = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    async fn append_from_reader<S, SourceKind>(
        &mut self,
        mut source: S,
        existing_rows: ExistingRowPolicy,
    ) -> Result<AppendCommitReport, TableError>
    where
        S: IntoRecordBatchReader<SourceKind>,
    {
        let telemetry = AppendTelemetry {
            span: crate::operation_span("table.append"),
            ..AppendTelemetry::for_current_subscriber()
        };
        let preparation = (|| {
            self.check_append_support()?;

            let commit_metadata = source.take_commit_metadata();
            crate::transaction_log::log_store::validate_commit_metadata_size(&commit_metadata)
                .map_err(AppendError::from)?;
            let writer_settings = AppendWriterOptions::from_source(&source).validate()?;
            let span = &telemetry.span;
            span.record("compression", writer_settings.compression.as_str());
            span.record(
                "max_rows_per_row_group",
                writer_settings.max_rows_per_row_group,
            );
            span.record(
                "max_bytes_per_row_group",
                writer_settings.max_bytes_per_row_group,
            );
            checked_next_version(self.state.version).map_err(AppendError::from)?;
            let commit_retries = source
                .effective_commit_retries()
                .unwrap_or(DEFAULT_COMMIT_RETRIES);
            Ok((
                source.into_record_batch_reader()?,
                writer_settings,
                commit_retries,
                commit_metadata,
            ))
        })();
        let (reader, options, commit_retries, commit_metadata) = match preparation {
            Ok(prepared) => prepared,
            Err(error) => {
                telemetry.record_failure(&error);
                return Err(error).context(crate::table::error::AppendSnafu);
            }
        };
        let mut writer =
            AppendWriter::new(self, reader.schema(), options, existing_rows, telemetry)
                .context(crate::table::error::AppendSnafu)?;
        let append_result = async {
            writer.write_reader(reader, |_, _| Ok(())).await?;
            let report = writer.commit_inner(commit_retries, commit_metadata).await?;
            if report.appended_segment.is_none() && report.rows_skipped == 0 {
                return Err(AppendError::EmptyInput);
            }
            Ok(report)
        }
        .await;
        let append_result = match append_result {
            Ok(report) => Ok(report),
            Err(error) => Err(writer.discard(error).await),
        };
        writer.telemetry.record_result(&append_result);
        append_result.context(crate::table::error::AppendSnafu)
    }
}

#[cfg(test)]
mod tests {
    mod finished_segment;
    mod keep_existing;
    mod keep_new;
    mod range_change;
    mod retry;
    mod writer;

    use super::AppendWriterOptions as AppendWriterSettings;
    use super::*;
    use snafu::IntoError;

    use crate::coverage::io::{
        CoverageSidecarError, read_coverage_sidecar, read_entity_coverage_sidecar,
    };
    use crate::coverage::layout::{SEGMENT_COVERAGE_DIR, TABLE_SNAPSHOT_DIR};
    use crate::coverage::serde::entity_coverage_from_bytes;
    use crate::coverage::{EntityCoverage, EntityIdentity, EntityValue};
    use crate::formats::parquet::SegmentCoverageError;
    use crate::metadata::logical_schema::{
        LogicalDataType, LogicalField, LogicalSchema, LogicalTimestampUnit,
    };
    use crate::metadata::segments::SegmentEntityLayout;
    use crate::metadata::{index::IndexValue, protocol::TableProtocolError};
    use crate::storage::layout;
    use crate::storage::{StorageError, StorageLocation, TableLocation};
    use crate::table::test_util::*;
    use crate::transaction_log::{
        CommitError, IndexKind, IndexSpec, TableMeta, TimeIndexGranularity, segments::SegmentError,
    };
    use arrow::{
        array::{
            Array, ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, Int16Array,
            Int32Array, Int64Array, StringArray, TimestampMillisecondArray, UInt32Array,
            UInt64Array, new_null_array,
        },
        datatypes::{DataType, Field, Fields, Schema, TimeUnit as ArrowTimeUnit},
        record_batch::RecordBatch,
    };
    use futures::{FutureExt, StreamExt};
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
    use snafu::ErrorCompat;
    use std::cell::Cell;
    use std::collections::{BTreeMap, HashMap};
    use std::fs::File;
    use std::num::NonZeroU64;
    use std::path::PathBuf;
    use std::rc::Rc;
    use std::sync::{Arc, Weak};
    use tempfile::TempDir;
    use tracing::instrument::WithSubscriber;

    const ROW_GROUP_STATISTIC_FIELDS: [&str; 9] = [
        "row_group_rows_min",
        "row_group_rows_median",
        "row_group_rows_max",
        "row_group_compressed_bytes_min",
        "row_group_compressed_bytes_median",
        "row_group_compressed_bytes_max",
        "row_group_uncompressed_bytes_min",
        "row_group_uncompressed_bytes_median",
        "row_group_uncompressed_bytes_max",
    ];

    fn assert_no_row_group_statistics(fields: &BTreeMap<&'static str, String>) {
        for field in ROW_GROUP_STATISTIC_FIELDS {
            assert!(!fields.contains_key(field), "unexpected {field}");
        }
    }

    #[tokio::test]
    async fn pending_segment_stays_invisible_until_explicit_commit() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
        let first = timestamp_only_batch_starting_at_minute_offset(0, 1)?;
        let second = timestamp_only_batch_starting_at_minute_offset(1, 1)?;
        let mut telemetry = AppendTelemetry::new(false);
        let mut segment = PendingAppendSegment::new(
            &table,
            first.schema(),
            AppendWriterSettings::default(),
            &mut telemetry,
        )
        .await?;
        segment.write(&first)?;

        assert_eq!(data_files(temp.path())?.len(), 1);
        assert!(coverage_files(temp.path())?.is_empty());
        let before_commit = TimeSeriesTable::open(location.clone()).await?;
        assert_eq!(before_commit.state().version, 1);
        assert!(before_commit.state().segments.is_empty());

        segment.write(&second)?;
        let report = segment
            .commit_with_retry(
                &mut table,
                2,
                0,
                BTreeMap::new(),
                ExistingRowPolicy::Reject,
                &mut telemetry,
            )
            .await?;
        assert_eq!(report.starting_version, 1);
        assert_eq!(report.committed_version, 2);
        assert_eq!(report.row_count, 2);
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        assert_eq!(reopened.state().segments[&report.segment_path].row_count, 2);
        let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(
            temp.path().join(report.segment_path),
        )?)?
        .build()?
        .collect::<Result<Vec<_>, _>>()?;
        let actual = arrow::compute::concat_batches(&first.schema(), &batches)?;
        let expected = arrow::compute::concat_batches(&first.schema(), &[first, second])?;
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn dropping_pending_segment_removes_uncommitted_output() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
        let batch = timestamp_only_batch(1)?;
        let mut segment = PendingAppendSegment::new(
            &table,
            batch.schema(),
            AppendWriterSettings::default(),
            &mut AppendTelemetry::new(false),
        )
        .await?;
        segment.write(&batch)?;
        assert_eq!(data_files(temp.path())?.len(), 1);

        drop(segment);

        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 1);
        assert!(reopened.state().segments.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn nullable_omission_is_strict_by_default_and_internal_alignment_writes_full_schema()
    -> TestResult {
        let temp = TempDir::new()?;
        let mut meta = make_basic_table_meta();
        let mut fields = meta.logical_schema.as_ref().unwrap().columns().to_vec();
        fields.push(LogicalField {
            metadata: Default::default(),
            name: "label".into(),
            data_type: LogicalDataType::Bool,
            nullable: true,
        });
        meta.logical_schema = Some(LogicalSchema::new(fields)?);
        let mut table = TimeSeriesTable::create(TableLocation::local(temp.path()), meta).await?;
        let incoming = time_series_batch(vec![0, 60_000], vec!["A", "B"], vec![1.0, 2.0])?;
        let (reader, observations) =
            InstrumentedReader::new(incoming.schema(), vec![Ok(incoming.clone())]);
        assert!(
            matches!(table.append(reader).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::SchemaValidation { .. }))
        );
        assert_eq!(observations.next_calls.get(), 0);
        assert!(data_files(temp.path())?.is_empty());

        // Alignment recognizes the reader feature, but a separate unsupported
        // writer requirement must still reject public appends before input reads.
        table
            .state_mut()
            .table_meta
            .required_reader_features
            .insert("schema_add_columns".into());
        table
            .state_mut()
            .table_meta
            .required_writer_features
            .insert("schema_add_columns".into());
        let alignment = table.build_append_schema_alignment(incoming.schema())?;
        let normalized = alignment.align_batch(&incoming)?;
        assert_eq!(normalized.column(3).null_count(), 2);
        let mut writer = ArrowWriter::try_new(Vec::new(), alignment.output_schema().clone(), None)?;
        writer.write(&normalized)?;
        let bytes = bytes::Bytes::from(writer.into_inner()?);
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
        let persisted = reader.next().transpose()?.unwrap();
        assert_eq!(persisted, normalized);
        for column in 0..3 {
            assert_eq!(persisted.column(column), incoming.column(column));
        }

        let (reader, observations) = InstrumentedReader::new(incoming.schema(), vec![Ok(incoming)]);
        assert!(
            matches!(table.append(reader).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::Protocol { .. }))
        );
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, 1);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        Ok(())
    }

    use crate::table::test_util::panic_on_commit_close_dispatch;

    #[derive(Default)]
    struct ReaderObservations {
        schema_calls: Cell<usize>,
        next_calls: Cell<usize>,
        next_before_schema: Cell<bool>,
        previous_batch_alive: Cell<bool>,
    }

    struct InstrumentedReader {
        schema: SchemaRef,
        batches: std::vec::IntoIter<Result<RecordBatch, ArrowError>>,
        observations: Rc<ReaderObservations>,
        previous_array: Option<Weak<dyn arrow::array::Array>>,
    }

    impl InstrumentedReader {
        fn new(
            schema: SchemaRef,
            batches: Vec<Result<RecordBatch, ArrowError>>,
        ) -> (Self, Rc<ReaderObservations>) {
            let observations = Rc::new(ReaderObservations::default());
            (
                Self {
                    schema,
                    batches: batches.into_iter(),
                    observations: Rc::clone(&observations),
                    previous_array: None,
                },
                observations,
            )
        }

        fn one(batch: RecordBatch) -> Self {
            let (reader, _) = Self::new(batch.schema(), vec![Ok(batch)]);
            reader
        }
    }

    impl Iterator for InstrumentedReader {
        type Item = Result<RecordBatch, ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            self.observations
                .next_calls
                .set(self.observations.next_calls.get() + 1);
            if self.observations.schema_calls.get() == 0 {
                self.observations.next_before_schema.set(true);
            }
            if self
                .previous_array
                .as_ref()
                .is_some_and(|array| array.strong_count() != 0)
            {
                self.observations.previous_batch_alive.set(true);
            }

            let next = self.batches.next();
            if let Some(Ok(batch)) = &next {
                self.previous_array = Some(Arc::downgrade(batch.column(0)));
            }
            next
        }
    }

    impl RecordBatchReader for InstrumentedReader {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            self.observations
                .schema_calls
                .set(self.observations.schema_calls.get() + 1);
            Arc::clone(&self.schema)
        }
    }

    fn input_batch(values: Vec<i64>) -> Result<RecordBatch, ArrowError> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))])
    }

    fn time_series_batch(
        timestamps: Vec<i64>,
        symbols: Vec<&str>,
        prices: Vec<f64>,
    ) -> Result<RecordBatch, ArrowError> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("price", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMillisecondArray::from(timestamps)),
                Arc::new(StringArray::from(symbols)),
                Arc::new(Float64Array::from(prices)),
            ],
        )
    }

    fn binary_heavy_time_series_batch() -> Result<RecordBatch, ArrowError> {
        let payloads = (0_u64..3)
            .map(|row| {
                let mut payload = vec![0; 64 * 1_024];
                payload[..8].copy_from_slice(&row.to_le_bytes());
                payload
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![0, 60_000, 120_000])),
                Arc::new(StringArray::from(vec!["A"; 3])),
                Arc::new(BinaryArray::from_iter_values(
                    payloads.iter().map(Vec::as_slice),
                )),
            ],
        )
    }

    fn binary_heavy_table_meta() -> TableMeta {
        TableMeta::new_time_series(IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["symbol".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        })
    }

    fn timestamp_only_index() -> IndexSpec {
        IndexSpec {
            column: "ts".to_string(),
            entity_columns: Vec::new(),
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        }
    }

    fn timestamp_only_meta() -> TableMeta {
        TableMeta::new_time_series_with_schema(
            timestamp_only_index(),
            LogicalSchema::new(vec![LogicalField {
                metadata: Default::default(),
                name: "ts".to_string(),
                data_type: LogicalDataType::Timestamp {
                    unit: LogicalTimestampUnit::Millis,
                    timezone: None,
                },
                nullable: false,
            }])
            .expect("valid timestamp-only schema"),
        )
    }

    fn timestamp_only_batch(row_count: usize) -> Result<RecordBatch, ArrowError> {
        timestamp_only_batch_starting_at_minute_offset(0, row_count)
    }

    fn timestamp_only_batch_starting_at_minute_offset(
        start_minute_offset: usize,
        row_count: usize,
    ) -> Result<RecordBatch, ArrowError> {
        timestamp_only_batch_with_millis(
            (start_minute_offset..start_minute_offset + row_count)
                .map(|minute_offset| minute_offset as i64 * 60_000),
        )
    }

    fn timestamp_only_batch_with_millis(
        values: impl IntoIterator<Item = i64>,
    ) -> Result<RecordBatch, ArrowError> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(TimestampMillisecondArray::from_iter_values(
                values,
            ))],
        )
    }

    fn widening_table_meta() -> TableMeta {
        TableMeta::new_time_series_with_schema(
            IndexSpec {
                column: "seq".to_string(),
                entity_columns: vec!["device_id".to_string()],
                kind: IndexKind::UInt64 {
                    index_granularity: NonZeroU64::new(u64::from(u32::MAX) + 1).unwrap(),
                },
            },
            LogicalSchema::new(vec![
                LogicalField {
                    metadata: Default::default(),
                    name: "seq".to_string(),
                    data_type: LogicalDataType::UInt64,
                    nullable: false,
                },
                LogicalField {
                    metadata: Default::default(),
                    name: "device_id".to_string(),
                    data_type: LogicalDataType::Int32,
                    nullable: false,
                },
                LogicalField {
                    metadata: Default::default(),
                    name: "reading".to_string(),
                    data_type: LogicalDataType::Float64,
                    nullable: true,
                },
                LogicalField {
                    metadata: Default::default(),
                    name: "label".to_string(),
                    data_type: LogicalDataType::Utf8,
                    nullable: false,
                },
            ])
            .expect("valid widening target schema"),
        )
    }

    fn widening_batch(
        seq: Vec<u32>,
        device_ids: Vec<i16>,
        readings: Vec<Option<f32>>,
        labels: Vec<&str>,
    ) -> Result<RecordBatch, ArrowError> {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("label", DataType::Utf8, false),
                Field::new("reading", DataType::Float32, true).with_metadata(HashMap::from([(
                    "source_metadata".to_string(),
                    "ignored".to_string(),
                )])),
                Field::new("seq", DataType::UInt32, false),
                Field::new("device_id", DataType::Int16, false),
            ],
            HashMap::from([("source_schema_metadata".to_string(), "ignored".to_string())]),
        ));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(labels)),
                Arc::new(Float32Array::from(readings)),
                Arc::new(UInt32Array::from(seq)),
                Arc::new(Int16Array::from(device_ids)),
            ],
        )
    }

    fn declared_schema_test_meta(value_type: LogicalDataType, nullable: bool) -> TableMeta {
        TableMeta::new_time_series_with_schema(
            IndexSpec {
                column: "ts".to_string(),
                entity_columns: Vec::new(),
                kind: IndexKind::Timestamp {
                    index_granularity: TimeIndexGranularity::Minutes(1),
                    timezone: None,
                },
            },
            LogicalSchema::new(vec![
                LogicalField {
                    metadata: Default::default(),
                    name: "ts".to_string(),
                    data_type: LogicalDataType::Timestamp {
                        unit: LogicalTimestampUnit::Millis,
                        timezone: None,
                    },
                    nullable: false,
                },
                LogicalField {
                    metadata: Default::default(),
                    name: "value".to_string(),
                    data_type: value_type,
                    nullable,
                },
            ])
            .expect("valid compatibility target schema"),
        )
    }

    async fn assert_declared_schema_rejected_before_reading(
        meta: TableMeta,
        schema: SchemaRef,
        batches: Vec<Result<RecordBatch, ArrowError>>,
        expected_column: &str,
    ) -> TestResult {
        let temp = TempDir::new()?;
        let mut table = TimeSeriesTable::create(TableLocation::local(temp.path()), meta).await?;
        let state_before = table.state().clone();
        let (reader, observations) = InstrumentedReader::new(schema, batches);

        let error = table
            .append(reader)
            .await
            .expect_err("incompatible declared schema must fail");

        assert!(
            matches!(&error, TableError::Append { source } if matches!(**source, AppendError::SchemaValidation { .. }))
        );
        assert!(error.to_string().contains(expected_column));
        assert!(observations.schema_calls.get() > 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn lossy_schema_is_rejected_before_reading_or_creating_artifacts() -> TestResult {
        let temp = TempDir::new()?;
        let mut meta = timestamp_only_meta();
        meta.logical_schema = None;
        let mut table = TimeSeriesTable::create(TableLocation::local(temp.path()), meta).await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("value", DataType::Int8, true),
        ]));
        let (reader, observations) = InstrumentedReader::new(schema, Vec::new());

        assert!(
            matches!(table.append(reader).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::ArrowToLogicalSchema { .. }))
        );
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, 1);
        assert!(!temp.path().join("data").exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_unsupported_writer_features_before_input_or_artifacts() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        table
            .state
            .table_meta
            .required_writer_features
            .insert("future_writer".to_string());
        let state_before = table.state().clone();
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);

        let error = table
            .append(reader)
            .await
            .expect_err("unsupported writer feature must reject append");

        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::Protocol {
                    source: TableProtocolError::UnsupportedWriterFeatures { features },
                    ..
                } if features == ["future_writer"]),
            _ => false,
        });
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.current_version().await?, 1);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_widens_reordered_index_entity_and_data_fields_incrementally() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), widening_table_meta()).await?;
        let first = widening_batch(vec![0], vec![i16::MIN], vec![Some(f32::MIN)], vec!["first"])?;
        let second = widening_batch(vec![u32::MAX], vec![i16::MAX], vec![None], vec!["second"])?;
        let (reader, observations) =
            InstrumentedReader::new(first.schema(), vec![Ok(first), Ok(second)]);

        assert_eq!(table.append(reader).await?.committed_version, 2);
        assert!(!observations.previous_batch_alive.get());
        assert_eq!(table.state().segments.len(), 1);
        let segment = table
            .state()
            .segments
            .values()
            .next()
            .expect("committed widened segment");
        assert_eq!(segment.row_count, 2);
        assert_eq!(segment.index_min, IndexValue::UInt64(0));
        assert_eq!(segment.index_max, IndexValue::UInt64(u64::from(u32::MAX)));
        assert_eq!(segment.entity_layout, SegmentEntityLayout::Mixed);

        let expected_schema = table.state().table_meta.arrow_schema_ref()?;
        let parquet_reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(temp.path().join(&segment.path))?)?
                .build()?;
        assert_eq!(parquet_reader.schema(), expected_schema);
        for batch in parquet_reader {
            assert_eq!(batch?.schema(), expected_schema);
        }

        let state_before_overlap = table.state().clone();
        let data_before_overlap = data_files(temp.path())?;
        let coverage_before_overlap = coverage_files(temp.path())?;
        let overlap = table
            .append(widening_batch(
                vec![1],
                vec![i16::MIN],
                vec![Some(1.0)],
                vec!["overlap"],
            )?)
            .await
            .expect_err("widened entity and index coverage must still reject overlap");
        assert!(matches!(overlap, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap { .. })));
        assert_eq!(table.state(), &state_before_overlap);
        assert_eq!(data_files(temp.path())?, data_before_overlap);
        assert_eq!(coverage_files(temp.path())?, coverage_before_overlap);

        let reopened = TimeSeriesTable::open(location).await?;
        let mut stream = reopened.scan_range(0_u64, u64::from(u32::MAX) + 1).await?;
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert_eq!(batch.schema(), expected_schema);
            let seq = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("seq as UInt64");
            let device_id = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("device_id as Int32");
            let reading = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("reading as Float64");
            let label = batch
                .column(3)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("label as Utf8");
            for row in 0..batch.num_rows() {
                rows.push((
                    seq.value(row),
                    device_id.value(row),
                    (!reading.is_null(row)).then(|| reading.value(row)),
                    label.value(row).to_string(),
                ));
            }
        }
        rows.sort_by_key(|row| row.0);
        assert_eq!(
            rows,
            vec![
                (
                    0,
                    i32::from(i16::MIN),
                    Some(f64::from(f32::MIN)),
                    "first".to_string(),
                ),
                (
                    u64::from(u32::MAX),
                    i32::from(i16::MAX),
                    None,
                    "second".to_string(),
                ),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_incompatible_declared_schemas_without_artifacts() -> TestResult {
        let timestamp = || {
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            )
        };
        let cases = vec![
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![
                    timestamp(),
                    Field::new("value", DataType::Int64, false),
                ])),
                "value",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Float64, false),
                Arc::new(Schema::new(vec![
                    timestamp(),
                    Field::new("value", DataType::Int32, false),
                ])),
                "value",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![
                    Field::new(
                        "ts",
                        DataType::Timestamp(ArrowTimeUnit::Microsecond, None),
                        false,
                    ),
                    Field::new("value", DataType::Int32, false),
                ])),
                "ts",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![
                    timestamp(),
                    Field::new("value", DataType::Int32, true),
                ])),
                "value",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![timestamp()])),
                "value",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![
                    timestamp(),
                    Field::new("value", DataType::Int32, false),
                    Field::new("extra", DataType::Int32, false),
                ])),
                "extra",
            ),
            (
                declared_schema_test_meta(LogicalDataType::Int32, false),
                Arc::new(Schema::new(vec![
                    timestamp(),
                    Field::new("value", DataType::Int32, false),
                    Field::new("value", DataType::Int32, false),
                ])),
                "value",
            ),
        ];

        for (meta, schema, expected_column) in cases {
            assert_declared_schema_rejected_before_reading(
                meta,
                schema,
                Vec::new(),
                expected_column,
            )
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_positive_signed_index_without_inspecting_values() -> TestResult {
        let meta = TableMeta::new_time_series_with_schema(
            IndexSpec {
                column: "seq".to_string(),
                entity_columns: Vec::new(),
                kind: IndexKind::UInt64 {
                    index_granularity: NonZeroU64::new(1).unwrap(),
                },
            },
            LogicalSchema::new(vec![LogicalField {
                metadata: Default::default(),
                name: "seq".to_string(),
                data_type: LogicalDataType::UInt64,
                nullable: false,
            }])?,
        );
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )?;

        assert_declared_schema_rejected_before_reading(meta, schema, vec![Ok(batch)], "seq").await
    }

    #[tokio::test]
    async fn widened_batch_source_failure_rolls_back_partial_output() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), widening_table_meta())
                .await?;
        let first = widening_batch(vec![0], vec![1], vec![Some(1.0)], vec!["first"])?;
        let (reader, observations) = InstrumentedReader::new(
            first.schema(),
            vec![
                Ok(first),
                Err(ArrowError::ComputeError(
                    "injected widened source failure".to_string(),
                )),
            ],
        );

        let error = table
            .append(reader)
            .await
            .expect_err("source failure must abort widened append");

        assert!(matches!(error, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::ArrowInput { .. })));
        assert!(!observations.previous_batch_alive.get());
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    fn assert_batches<R>(reader: R, expected: &[RecordBatch]) -> TestResult
    where
        R: RecordBatchReader,
    {
        assert_eq!(reader.schema(), expected[0].schema());
        let actual = reader.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(actual, expected);
        Ok(())
    }

    #[test]
    fn into_record_batch_reader_accepts_all_required_input_forms() -> TestResult {
        let first = input_batch(vec![1, 2])?;
        let second = input_batch(vec![3])?;

        assert_batches(
            first.clone().into_record_batch_reader()?,
            std::slice::from_ref(&first),
        )?;
        assert_batches(
            vec![first.clone(), second.clone()].into_record_batch_reader()?,
            &[first.clone(), second.clone()],
        )?;

        let iterator = RecordBatchIterator::new(vec![Ok(first.clone())], first.schema());
        assert_batches(
            iterator.into_record_batch_reader()?,
            std::slice::from_ref(&first),
        )?;
        assert_batches(
            InstrumentedReader::one(first.clone()).into_record_batch_reader()?,
            std::slice::from_ref(&first),
        )?;

        let boxed: Box<dyn RecordBatchReader> = Box::new(RecordBatchIterator::new(
            vec![Ok(first.clone())],
            first.schema(),
        ));
        assert_batches(
            boxed.into_record_batch_reader()?,
            std::slice::from_ref(&first),
        )?;

        let sendable: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(second.clone())],
            second.schema(),
        ));
        assert_batches(
            sendable.into_record_batch_reader()?,
            std::slice::from_ref(&second),
        )?;
        Ok(())
    }

    #[test]
    fn into_record_batch_reader_rejects_schema_less_vec() {
        let result = Vec::<RecordBatch>::new().into_record_batch_reader();
        assert!(matches!(result, Err(AppendError::EmptyInput)));
    }

    #[test]
    fn append_writer_defaults_are_compressed_and_bounded() {
        let settings = AppendWriterSettings::default();
        let properties = settings.writer_properties();

        assert_eq!(settings.compression, ParquetCompression::Zstd);
        assert_eq!(
            properties.max_row_group_row_count(),
            Some(DEFAULT_MAX_ROWS_PER_ROW_GROUP)
        );
        assert_eq!(
            properties.max_row_group_bytes(),
            Some(DEFAULT_MAX_BYTES_PER_ROW_GROUP)
        );
    }

    #[test]
    fn append_request_nested_writer_settings_inherit_and_override() -> TestResult {
        let inner = AppendRequest::new(timestamp_only_batch(1)?)
            .compression(ParquetCompression::Snappy)
            .max_rows_per_row_group(3)
            .max_bytes_per_row_group(30);
        let inherited = AppendWriterSettings::from_source(&AppendRequest::new(inner));
        assert_eq!(
            inherited,
            AppendWriterSettings {
                compression: ParquetCompression::Snappy,
                max_rows_per_row_group: 3,
                max_bytes_per_row_group: 30,
            }
        );

        let partially_overridden = AppendWriterSettings::from_source(
            &AppendRequest::new(
                AppendRequest::new(timestamp_only_batch(1)?)
                    .compression(ParquetCompression::Snappy)
                    .max_rows_per_row_group(3)
                    .max_bytes_per_row_group(30),
            )
            .max_bytes_per_row_group(20),
        );
        assert_eq!(
            partially_overridden,
            AppendWriterSettings {
                compression: ParquetCompression::Snappy,
                max_rows_per_row_group: 3,
                max_bytes_per_row_group: 20,
            }
        );

        let overridden = AppendWriterSettings::from_source(
            &AppendRequest::new(
                AppendRequest::new(timestamp_only_batch(1)?)
                    .compression(ParquetCompression::Snappy)
                    .max_rows_per_row_group(3)
                    .max_bytes_per_row_group(30),
            )
            .compression(ParquetCompression::Zstd)
            .max_rows_per_row_group(2)
            .max_bytes_per_row_group(20),
        );
        assert_eq!(
            overridden,
            AppendWriterSettings {
                compression: ParquetCompression::Zstd,
                max_rows_per_row_group: 2,
                max_bytes_per_row_group: 20,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_default_and_explicit_compression_reach_parquet_metadata() -> TestResult {
        for (compression, expected) in [
            (None, Compression::ZSTD(Default::default())),
            (
                Some(ParquetCompression::Uncompressed),
                Compression::UNCOMPRESSED,
            ),
            (Some(ParquetCompression::Snappy), Compression::SNAPPY),
            (
                Some(ParquetCompression::Zstd),
                Compression::ZSTD(Default::default()),
            ),
        ] {
            let temp = TempDir::new()?;
            let mut table =
                TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                    .await?;
            let batch = timestamp_only_batch(1)?;

            match compression {
                Some(compression) => {
                    table
                        .append(AppendRequest::new(batch).compression(compression))
                        .await?;
                }
                None => {
                    table.append(batch).await?;
                }
            }

            let segment_path = &table
                .state()
                .segments
                .values()
                .next()
                .ok_or("missing appended segment")?
                .path;
            let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(
                temp.path().join(segment_path),
            )?)?;
            assert!(builder.metadata().row_groups().iter().all(|row_group| {
                row_group
                    .columns()
                    .iter()
                    .all(|column| column.compression() == expected)
            }));
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_byte_limit_splits_row_groups_and_preserves_values() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            TableMeta::new_time_series(timestamp_only_index()),
        )
        .await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("payload", DataType::Binary, false),
        ]));
        let payloads = [vec![1_u8; 256], vec![2_u8; 256], vec![3_u8; 256]];
        let batches = payloads
            .iter()
            .enumerate()
            .map(|(minute, payload)| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(TimestampMillisecondArray::from(vec![
                            minute as i64 * 60_000,
                        ])),
                        Arc::new(BinaryArray::from_iter_values([payload.as_slice()])),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;

        assert_eq!(
            table
                .append(
                    AppendRequest::new(batches)
                        .compression(ParquetCompression::Uncompressed)
                        .max_rows_per_row_group(100)
                        .max_bytes_per_row_group(1),
                )
                .await?
                .committed_version,
            2
        );

        let segment_path = &table
            .state()
            .segments
            .values()
            .next()
            .ok_or("missing appended segment")?
            .path;
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(temp.path().join(segment_path))?)?;
        assert_eq!(
            builder
                .metadata()
                .row_groups()
                .iter()
                .map(|row_group| row_group.num_rows())
                .collect::<Vec<_>>(),
            [1, 1, 1]
        );
        let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
        let mut actual_payloads = Vec::new();
        for batch in batches {
            let values = batch
                .column_by_name("payload")
                .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
                .ok_or("missing binary payload column")?;
            actual_payloads.extend((0..values.len()).map(|index| values.value(index).to_vec()));
        }
        assert_eq!(actual_payloads, payloads);

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_request_nested_settings_inherit_and_override() -> TestResult {
        for (inner_limit, outer_limit, expected_row_groups) in
            [(3, None, vec![3, 3, 1]), (0, Some(2), vec![2, 2, 2, 1])]
        {
            let temp = TempDir::new()?;
            let location = TableLocation::local(temp.path());
            let mut table =
                TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
            let request = AppendRequest::new(
                AppendRequest::new(vec![
                    timestamp_only_batch(2)?,
                    timestamp_only_batch_starting_at_minute_offset(2, 5)?,
                ])
                .max_rows_per_row_group(inner_limit),
            );
            let request = match outer_limit {
                Some(limit) => request.max_rows_per_row_group(limit),
                None => request,
            };

            assert_eq!(table.append(request).await?.committed_version, 2);

            let (segment_path, row_count) = table
                .state()
                .segments
                .values()
                .next()
                .map(|segment| (segment.path.clone(), segment.row_count))
                .ok_or("missing appended segment")?;
            assert_eq!(row_count, 7);
            let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(
                temp.path().join(segment_path),
            )?)?;
            let row_group_rows = builder
                .metadata()
                .row_groups()
                .iter()
                .map(|row_group| row_group.num_rows())
                .collect::<Vec<_>>();
            assert_eq!(row_group_rows, expected_row_groups);

            let reopened = TimeSeriesTable::open(location).await?;
            assert_eq!(reopened.state().version, 2);
            assert_eq!(reopened.state().segments.len(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn oversized_commit_metadata_is_rejected_before_reading_append_input() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);
        let metadata = BTreeMap::from([("k".into(), "v".repeat(64 * 1024))]);
        let request = AppendRequest::new(reader).commit_metadata(metadata);
        assert!(
            matches!(table.append(request).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::Commit {
                    source: CommitError::CommitMetadataTooLarge { .. }
                }))
        );
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn append_request_nested_zero_is_rejected_before_inspecting_source() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);
        let request = AppendRequest::new(AppendRequest::new(reader).max_rows_per_row_group(0));

        assert!(
            matches!(table.append(request).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::InvalidMaxRowsPerRowGroup {
                    max_rows_per_row_group: 0
                }))
        );
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_request_zero_byte_limit_is_rejected_before_inspecting_source() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);

        assert!(matches!(table
            .append(AppendRequest::new(reader).max_bytes_per_row_group(0))
            .await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::InvalidMaxBytesPerRowGroup {
                max_bytes_per_row_group: 0
            })));
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_request_without_overrides_matches_direct_append() -> TestResult {
        let direct_root = TempDir::new()?;
        let request_root = TempDir::new()?;
        let mut direct = TimeSeriesTable::create(
            TableLocation::local(direct_root.path()),
            make_basic_table_meta(),
        )
        .await?;
        let mut requested = TimeSeriesTable::create(
            TableLocation::local(request_root.path()),
            make_basic_table_meta(),
        )
        .await?;
        let source = vec![
            time_series_batch(vec![0], vec!["A"], vec![1.0])?,
            time_series_batch(vec![60_000], vec!["A"], vec![2.0])?,
        ];

        assert_eq!(direct.append(source.clone()).await?.committed_version, 2);
        assert_eq!(
            requested
                .append(AppendRequest::new(source))
                .await?
                .committed_version,
            2
        );

        let direct_path = &direct
            .state()
            .segments
            .values()
            .next()
            .ok_or("missing direct segment")?
            .path;
        let request_path = &requested
            .state()
            .segments
            .values()
            .next()
            .ok_or("missing requested segment")?
            .path;
        assert_eq!(
            std::fs::read(direct_root.path().join(direct_path))?,
            std::fs::read(request_root.path().join(request_path))?
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_request_rejects_zero_before_inspecting_source() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);

        assert!(matches!(table
            .append(AppendRequest::new(reader).max_rows_per_row_group(0))
            .await, Err(TableError::Append {
            source: boxed_source
        }) if matches!(*boxed_source, AppendError::InvalidMaxRowsPerRowGroup {
                max_rows_per_row_group: 0
            })));
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_version_overflow_before_inspecting_source() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                .await?;
        table.state.version = u64::MAX;
        let batch = timestamp_only_batch(1)?;
        let (reader, observations) = InstrumentedReader::new(batch.schema(), vec![Ok(batch)]);

        let error = table
            .append(reader)
            .await
            .expect_err("version overflow must fail");

        assert!(matches!(error, TableError::Append {
            source: boxed_source
        } if matches!(*boxed_source, AppendError::Commit {
                source: CommitError::VersionOverflow {
                    current_version: u64::MAX,
                    ..
                }
            })));
        assert_eq!(observations.schema_calls.get(), 0);
        assert_eq!(observations.next_calls.get(), 0);
        assert_eq!(table.state().version, u64::MAX);
        assert!(table.state().segments.is_empty());
        assert!(!temp.path().join("data").exists());
        assert!(!temp.path().join("_coverage").exists());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        assert_eq!(table.log.load_current_version().await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_report_matches_committed_segment_and_parquet_footer() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let first = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let second = time_series_batch(vec![60_000], vec!["A"], vec![2.0])?;
        let (reader, observations) =
            InstrumentedReader::new(first.schema(), vec![Ok(first), Ok(second)]);
        let report = table
            .append(
                AppendRequest::new(reader)
                    .compression(ParquetCompression::Snappy)
                    .max_rows_per_row_group(1)
                    .max_bytes_per_row_group(1_024),
            )
            .await?;

        assert_eq!(observations.next_calls.get(), 3);
        assert!(!observations.next_before_schema.get());
        assert_eq!(report.starting_version, 1);
        assert_eq!(report.committed_version, 2);
        assert_eq!(report.row_count, 2);
        assert_eq!(report.row_group_count, 2);
        assert_eq!(report.compression, ParquetCompression::Snappy);
        assert_eq!(report.max_rows_per_row_group, 1);
        assert_eq!(report.max_bytes_per_row_group, 1_024);
        assert_eq!(table.state().segments.len(), 1);
        let segment = table
            .state()
            .segments
            .get(&report.segment_path)
            .ok_or("reported segment is not committed")?;
        assert_eq!(report.row_count, segment.row_count);
        assert_eq!(
            report.file_size_bytes,
            segment.file_size.unwrap_or_default()
        );

        let segment_path = temp.path().join(&report.segment_path);
        assert_eq!(
            report.file_size_bytes,
            std::fs::metadata(&segment_path)?.len()
        );
        let parquet = ParquetRecordBatchReaderBuilder::try_new(File::open(segment_path)?)?;
        assert_eq!(report.row_group_count, parquet.metadata().num_row_groups());
        assert!(parquet.metadata().row_groups().iter().all(|row_group| {
            row_group
                .columns()
                .iter()
                .all(|column| column.compression() == Compression::SNAPPY)
        }));

        let third = time_series_batch(vec![120_000], vec!["A"], vec![3.0])?;
        let direct_report = table.append(third).await?;
        assert_eq!(direct_report.starting_version, 2);
        assert_eq!(direct_report.committed_version, 3);
        assert_eq!(direct_report.compression, ParquetCompression::Zstd);
        assert_eq!(
            direct_report.max_rows_per_row_group,
            DEFAULT_MAX_ROWS_PER_ROW_GROUP
        );
        assert_eq!(
            direct_report.max_bytes_per_row_group,
            DEFAULT_MAX_BYTES_PER_ROW_GROUP
        );
        assert_eq!(table.state().segments.len(), 2);

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 3);
        assert_eq!(
            reopened
                .state()
                .segments
                .values()
                .map(|segment| segment.row_count)
                .sum::<u64>(),
            3
        );
        Ok(())
    }

    #[tokio::test]
    async fn successful_append_reports_phases_and_footer_statistics() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), binary_heavy_table_meta())
                .await?;
        let reader = InstrumentedReader::one(binary_heavy_time_series_batch()?);
        let batches_consumed = 1;
        let expected_version = table.state().version;
        let capture = TraceCapture::default();

        let report = capture
            .run(
                table.append(
                    AppendRequest::new(reader)
                        .compression(ParquetCompression::Snappy)
                        .max_rows_per_row_group(1)
                        .max_bytes_per_row_group(1_024),
                ),
            )
            .await?;
        let committed_version = report.committed_version;
        assert_eq!(committed_version, expected_version + 1);
        assert_eq!(table.state().version, committed_version);

        let segment = table
            .state()
            .segments
            .values()
            .next()
            .ok_or("missing committed segment")?;
        let segment_path = temp.path().join(&segment.path);
        let file_size_bytes = std::fs::metadata(&segment_path)?.len();
        assert_eq!(segment.file_size, Some(file_size_bytes));
        let parquet = ParquetRecordBatchReaderBuilder::try_new(File::open(&segment_path)?)?;
        let row_group_count = parquet.metadata().row_groups().len();
        let parquet_row_count = u64::try_from(parquet.metadata().file_metadata().num_rows())?;
        let summarize = |mut values: Vec<u64>| {
            values.sort_unstable();
            assert_eq!(values.len(), 3);
            [values[0], values[1], values[2]]
        };
        let [
            row_group_rows_min,
            row_group_rows_median,
            row_group_rows_max,
        ] = summarize(
            parquet
                .metadata()
                .row_groups()
                .iter()
                .map(|row_group| u64::try_from(row_group.num_rows()))
                .collect::<Result<Vec<_>, _>>()?,
        );
        let [
            row_group_compressed_bytes_min,
            row_group_compressed_bytes_median,
            row_group_compressed_bytes_max,
        ] = summarize(
            parquet
                .metadata()
                .row_groups()
                .iter()
                .map(|row_group| u64::try_from(row_group.compressed_size()))
                .collect::<Result<Vec<_>, _>>()?,
        );
        let [
            row_group_uncompressed_bytes_min,
            row_group_uncompressed_bytes_median,
            row_group_uncompressed_bytes_max,
        ] = summarize(
            parquet
                .metadata()
                .row_groups()
                .iter()
                .map(|row_group| u64::try_from(row_group.total_byte_size()))
                .collect::<Result<Vec<_>, _>>()?,
        );
        assert_eq!(segment.row_count, parquet_row_count);
        assert!(
            row_group_uncompressed_bytes_min >= row_group_compressed_bytes_max.saturating_mul(2)
        );

        let events = capture.events();
        let phase_events = events
            .iter()
            .filter(|event| {
                event.name == "table.append"
                    && event.level == tracing::Level::DEBUG
                    && event.fields.contains_key("phase")
            })
            .collect::<Vec<_>>();
        assert_eq!(
            phase_events
                .iter()
                .map(|event| event.fields["phase"].as_str())
                .collect::<Vec<_>>(),
            [
                "source_schema_preparation",
                "source_consumption_and_parquet_write",
                "writer_finalize_and_sync",
                "segment_validation",
                "coverage_and_overlap",
                "sidecar_write",
                "transaction_commit",
            ]
        );
        for event in phase_events {
            assert_no_row_group_statistics(&event.fields);
            assert_eq!(event.target, "timeseries_table_format::table::append");
            assert_eq!(
                event.fields.get("outcome").map(String::as_str),
                Some("succeeded")
            );
            event.fields["duration_ms"].parse::<u64>()?;
        }

        let completion_events = events
            .iter()
            .filter(|event| event.name == "table.append" && event.level == tracing::Level::INFO)
            .collect::<Vec<_>>();
        assert_eq!(completion_events.len(), 1);
        let completion = completion_events[0];
        let span = captured_span(&capture, "table.append");
        assert_no_row_group_statistics(&span.fields);
        for (field, expected) in [
            ("expected_version", expected_version.to_string()),
            ("committed_version", committed_version.to_string()),
            ("row_count", parquet_row_count.to_string()),
            ("batches_consumed", batches_consumed.to_string()),
            ("row_group_count", row_group_count.to_string()),
            ("file_size_bytes", file_size_bytes.to_string()),
            ("entity_layout", "single".to_string()),
            ("compression", "snappy".to_string()),
            ("max_rows_per_row_group", "1".to_string()),
            ("max_bytes_per_row_group", "1024".to_string()),
            ("outcome", "succeeded".to_string()),
        ] {
            assert_eq!(
                completion.fields.get(field),
                Some(&expected),
                "event.{field}"
            );
            assert_eq!(span.fields.get(field), Some(&expected), "span.{field}");
        }
        for (field, expected) in [
            ("row_group_rows_min", row_group_rows_min),
            ("row_group_rows_median", row_group_rows_median),
            ("row_group_rows_max", row_group_rows_max),
            (
                "row_group_compressed_bytes_min",
                row_group_compressed_bytes_min,
            ),
            (
                "row_group_compressed_bytes_median",
                row_group_compressed_bytes_median,
            ),
            (
                "row_group_compressed_bytes_max",
                row_group_compressed_bytes_max,
            ),
            (
                "row_group_uncompressed_bytes_min",
                row_group_uncompressed_bytes_min,
            ),
            (
                "row_group_uncompressed_bytes_median",
                row_group_uncompressed_bytes_median,
            ),
            (
                "row_group_uncompressed_bytes_max",
                row_group_uncompressed_bytes_max,
            ),
        ] {
            assert_eq!(
                completion.fields.get(field),
                Some(&expected.to_string()),
                "event.{field}"
            );
        }
        completion.fields["total_duration_ms"].parse::<u64>()?;
        assert_eq!(
            span.fields.get("rows_consumed"),
            Some(&parquet_row_count.to_string())
        );
        Ok(())
    }

    #[test]
    fn disabled_append_telemetry_skips_input_counting() -> TestResult {
        let mut telemetry = AppendTelemetry::new(false);

        telemetry.record_batch(&timestamp_only_batch(1)?);

        assert_eq!(telemetry.batches_consumed, 0);
        assert_eq!(telemetry.rows_consumed, 0);
        Ok(())
    }

    #[tokio::test]
    async fn midstream_source_failure_reports_phase_and_cleanup() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let first = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let reader = InstrumentedReader::new(
            first.schema(),
            vec![
                Ok(first),
                Err(ArrowError::ComputeError(
                    "injected batch source failure".to_string(),
                )),
            ],
        )
        .0;
        let capture = TraceCapture::default();

        let error = capture
            .run(table.append(reader))
            .await
            .expect_err("source failure must fail append");
        assert!(matches!(error, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::ArrowInput { .. })));

        let events = capture.events();
        for event in &events {
            assert_no_row_group_statistics(&event.fields);
        }
        let failures = events
            .iter()
            .filter(|event| {
                event.name == "table.append"
                    && event.fields.get("outcome").map(String::as_str) == Some("failed")
            })
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1);
        let failure = failures[0];
        assert_eq!(
            failure.fields.get("phase").map(String::as_str),
            Some("source_consumption_and_parquet_write")
        );
        assert_eq!(
            failure
                .fields
                .get("last_completed_phase")
                .map(String::as_str),
            Some("source_schema_preparation")
        );
        assert_eq!(
            failure.fields.get("cleanup_outcome").map(String::as_str),
            Some("succeeded")
        );
        assert_eq!(
            failure.fields.get("batches_consumed"),
            Some(&"1".to_string())
        );
        assert_eq!(failure.fields.get("rows_consumed"), Some(&"1".to_string()));
        failure.fields["duration_ms"].parse::<u64>()?;
        failure.fields["cleanup_duration_ms"].parse::<u64>()?;
        failure.fields["total_duration_ms"].parse::<u64>()?;
        assert!(!events.iter().any(|event| {
            event.name == "table.append"
                && event.fields.get("outcome").map(String::as_str) == Some("succeeded")
                && event.fields.get("phase").map(String::as_str)
                    == Some("source_consumption_and_parquet_write")
        }));
        assert_capture_excludes(&capture, &["injected batch source failure"]);
        Ok(())
    }

    #[tokio::test]
    async fn writer_finalization_failure_reports_last_completed_phase() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                .await?;
        crate::storage::inject_output_finish_failure(temp.path().join("data"));
        let capture = TraceCapture::default();

        let error = capture
            .run(table.append(timestamp_only_batch(1)?))
            .await
            .expect_err("writer finalization must fail");
        assert!(matches!(error, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::Storage { .. })));

        let failures = capture
            .events()
            .into_iter()
            .filter(|event| {
                event.name == "table.append"
                    && event.fields.get("outcome").map(String::as_str) == Some("failed")
            })
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1);
        assert_eq!(
            failures[0].fields.get("phase").map(String::as_str),
            Some("writer_finalize_and_sync")
        );
        assert_eq!(
            failures[0]
                .fields
                .get("last_completed_phase")
                .map(String::as_str),
            Some("source_consumption_and_parquet_write")
        );
        assert_eq!(
            failures[0]
                .fields
                .get("cleanup_outcome")
                .map(String::as_str),
            Some("succeeded")
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_consumes_non_send_reader_one_batch_at_a_time() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let first = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let second = time_series_batch(vec![60_000], vec!["A"], vec![2.0])?;
        let (reader, observations) =
            InstrumentedReader::new(first.schema(), vec![Ok(first), Ok(second)]);

        assert_eq!(table.append(reader).await?.committed_version, 2);
        assert!(observations.schema_calls.get() > 0);
        assert!(!observations.next_before_schema.get());
        assert!(!observations.previous_batch_alive.get());
        assert_eq!(observations.next_calls.get(), 3);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn append_yields_while_skipping_zero_row_batches() -> TestResult {
        const BATCH_COUNT: usize = 64;

        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let zero = time_series_batch(Vec::new(), Vec::new(), Vec::new())?;
        let (reader, observations) = InstrumentedReader::new(
            zero.schema(),
            (0..BATCH_COUNT).map(|_| Ok(zero.clone())).collect(),
        );
        let mut append = Box::pin(table.append(reader));

        tokio::select! {
            biased;
            result = &mut append => panic!("append drained the reader without yielding: {result:?}"),
            () = async {
                while observations.next_calls.get() < 2 {
                    tokio::task::yield_now().await;
                }
            } => {}
        }

        assert!(observations.next_calls.get() < BATCH_COUNT);
        drop(append);
        assert_eq!(table.state().version, 1);
        assert!(!temp.path().join("data").exists());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelling_append_during_batch_reads_removes_output() -> TestResult {
        const BATCH_COUNT: usize = 64;

        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let (reader, observations) = InstrumentedReader::new(
            batch.schema(),
            (0..BATCH_COUNT).map(|_| Ok(batch.clone())).collect(),
        );
        let mut append = Box::pin(table.append(reader));

        tokio::select! {
            biased;
            result = &mut append => panic!("append drained the reader without yielding: {result:?}"),
            () = async {
                while observations.next_calls.get() < 2 {
                    tokio::task::yield_now().await;
                }
            } => {}
        }

        assert!(observations.next_calls.get() < BATCH_COUNT);
        assert_eq!(data_files(temp.path())?.len(), 1);
        drop(append);
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_empty_sources_before_creating_data() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let zero = time_series_batch(Vec::new(), Vec::new(), Vec::new())?;
        let schema = zero.schema();

        assert!(
            matches!(table.append(vec![zero.clone(), zero]).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::EmptyInput))
        );
        let empty = RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), schema);
        assert!(matches!(table.append(empty).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::EmptyInput)));
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(!temp.path().join("data").exists());

        let data = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        let leading_zero = time_series_batch(Vec::new(), Vec::new(), Vec::new())?;
        assert_eq!(
            table
                .append(vec![leading_zero, data])
                .await?
                .committed_version,
            2
        );
        assert_eq!(table.state().version, 2);
        assert_eq!(table.state().segments.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_cleans_up_after_later_schema_or_source_error() -> TestResult {
        for (configured, source_error) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let temp = TempDir::new()?;
            let mut table =
                TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                    .await?;
            let first = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
            let later = if source_error {
                Err(ArrowError::ComputeError(
                    "injected batch source failure".to_string(),
                ))
            } else {
                Ok(input_batch(vec![1])?)
            };
            let (reader, _) = InstrumentedReader::new(first.schema(), vec![Ok(first), later]);

            let result = if configured {
                table
                    .append(AppendRequest::new(reader).max_rows_per_row_group(1))
                    .await
            } else {
                table.append(reader).await
            };
            let error = result.expect_err("later batch must fail the append");
            assert!(
                matches!(error, TableError::Append {
                        source: boxed_source
                    } if matches!(*boxed_source, AppendError::ArrowInput { .. })),
                "configured={configured}, source_error={source_error}"
            );
            assert_eq!(
                table.state().version,
                1,
                "configured={configured}, source_error={source_error}"
            );
            assert!(
                table.state().segments.is_empty(),
                "configured={configured}, source_error={source_error}"
            );
            assert!(
                data_files(temp.path())?.is_empty(),
                "configured={configured}, source_error={source_error}"
            );
            assert!(
                coverage_files(temp.path())?.is_empty(),
                "configured={configured}, source_error={source_error}"
            );
            assert!(
                !temp.path().join(layout::commit_rel_path(2)).exists(),
                "configured={configured}, source_error={source_error}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_cleans_up_writer_lifecycle_failures() -> TestResult {
        #[derive(Clone, Copy, Debug)]
        enum Stage {
            Write,
            Close,
            Finish,
        }

        for stage in [Stage::Write, Stage::Close, Stage::Finish] {
            let temp = TempDir::new()?;
            let mut table =
                TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                    .await?;
            let data_dir = temp.path().join("data");
            match stage {
                Stage::Write => crate::storage::inject_output_write_failure(data_dir.clone(), 2),
                Stage::Close => crate::storage::inject_output_write_failure(data_dir.clone(), 1),
                Stage::Finish => crate::storage::inject_output_finish_failure(data_dir.clone()),
            }
            let row_count = if matches!(stage, Stage::Write) {
                parquet::file::properties::DEFAULT_MAX_ROW_GROUP_ROW_COUNT
            } else {
                1
            };

            let result = table.append(timestamp_only_batch(row_count)?).await;
            let Err(error) = result else {
                panic!("{stage:?} writer failure was not injected");
            };
            if matches!(stage, Stage::Finish) {
                assert!(
                    matches!(error, TableError::Append {
                            source: boxed_source
                        } if matches!(*boxed_source, AppendError::Storage { .. })),
                    "{stage:?}"
                );
            } else {
                assert!(
                    matches!(&error, TableError::Append { source } if matches!(**source, AppendError::ParquetWrite { .. })),
                    "{stage:?}: {error}"
                );
            }
            assert_eq!(table.state().version, 1, "{stage:?}");
            assert!(table.state().segments.is_empty(), "{stage:?}");
            assert!(data_files(temp.path())?.is_empty(), "{stage:?}");
            assert!(coverage_files(temp.path())?.is_empty(), "{stage:?}");
            assert!(
                !temp.path().join(layout::commit_rel_path(2)).exists(),
                "{stage:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_append_before_publication_removes_owned_artifacts() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let commit_path = temp.path().join(layout::commit_rel_path(2));
        let current_path = temp.path().join(layout::current_rel_path());
        let log_dir = temp.path().join(layout::log_rel_dir());
        let mut pause = crate::storage::pause_atomic_write_before_rename(current_path);
        let mut append = Box::pin(table.append(time_series_batch(vec![0], vec!["A"], vec![1.0])?));

        tokio::select! {
            () = pause.wait_until_paused() => {}
            result = &mut append => panic!("append completed before cancellation: {result:?}"),
        }

        assert!(commit_path.is_file());
        assert_eq!(crate::storage::temporary_files_in(&log_dir)?.len(), 1);
        assert_eq!(data_files(temp.path())?.len(), 1);
        assert_eq!(coverage_files(temp.path())?.len(), 2);
        let before_publication = TimeSeriesTable::open(location.clone()).await?;
        assert_eq!(before_publication.state().version, 1);
        assert!(before_publication.state().segments.is_empty());

        drop(append);
        pause.release();

        assert!(!commit_path.exists());
        assert!(crate::storage::temporary_files_in(&log_dir)?.is_empty());
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 1);
        assert!(reopened.state().segments.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn post_commit_observer_panic_preserves_owned_data_files() -> TestResult {
        let streamed_root = TempDir::new()?;
        let streamed_location = TableLocation::local(streamed_root.path());
        let mut streamed_table =
            TimeSeriesTable::create(streamed_location.clone(), make_basic_table_meta()).await?;
        let callsite_guard = panic_on_commit_close_dispatch();
        let outcome = std::panic::AssertUnwindSafe(
            streamed_table
                .append(time_series_batch(vec![0], vec!["A"], vec![1.0])?)
                .with_subscriber(panic_on_commit_close_dispatch()),
        )
        .catch_unwind()
        .await;
        drop(callsite_guard);
        assert!(outcome.is_err());
        let reopened = TimeSeriesTable::open(streamed_location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        assert!(
            reopened
                .state()
                .segments
                .values()
                .all(|segment| streamed_root.path().join(&segment.path).is_file())
        );

        Ok(())
    }

    #[tokio::test]
    async fn simultaneous_appends_publish_one_and_clean_loser() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut winner = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let mut loser = TimeSeriesTable::open(location.clone()).await?;
        let loser_state_before = loser.state().clone();
        let commit_path = temp.path().join(layout::commit_rel_path(2));
        let mut pause = crate::storage::pause_atomic_write_before_rename(
            temp.path().join(layout::current_rel_path()),
        );
        let mut winner_append =
            Box::pin(winner.append(time_series_batch(vec![0], vec!["A"], vec![1.0])?));

        tokio::select! {
            () = pause.wait_until_paused() => {}
            result = &mut winner_append => panic!("winner completed before race: {result:?}"),
        }

        let data_before = data_files(temp.path())?;
        let coverage_before = coverage_files(temp.path())?;
        let commit_before = std::fs::read(&commit_path)?;

        let loser_error = loser
            .append(time_series_batch(vec![120_000], vec!["A"], vec![2.0])?)
            .await
            .expect_err("second simultaneous writer must lose commit 2");
        assert!(matches!(loser_error, TableError::Append {
            source: boxed_source
        } if matches!(*boxed_source, AppendError::Commit {
                source: CommitError::CommitInProgress { .. },
            })));
        assert_eq!(loser.state(), &loser_state_before);

        let data_after = data_files(temp.path())?;
        assert_eq!(data_after, data_before);
        assert_eq!(coverage_files(temp.path())?, coverage_before);
        assert_eq!(std::fs::read(&commit_path)?, commit_before);

        pause.release();
        let winner_report = winner_append.await?;
        assert_eq!(winner_report.starting_version, 1);
        assert_eq!(winner_report.committed_version, 2);
        assert_eq!(winner.state().version, 2);
        assert_eq!(winner.state().segments.len(), 1);
        assert!(
            winner
                .state()
                .segments
                .contains_key(&winner_report.segment_path)
        );
        assert_eq!(
            data_files(temp.path())?,
            [temp.path().join(&winner_report.segment_path)]
        );
        assert!(!temp.path().join(layout::commit_rel_path(3)).exists());

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        assert!(
            reopened
                .state()
                .segments
                .contains_key(&winner_report.segment_path)
        );
        assert_eq!(
            reopened
                .state()
                .segments
                .values()
                .map(|segment| segment.row_count)
                .sum::<u64>(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn guarded_output_cleans_up_parquet_writer_creation_failure() -> TestResult {
        let temp = TempDir::new()?;
        let location = StorageLocation::local(temp.path());
        let path = Path::new("data/create-failure.parquet");
        let sink = storage::open_new_output_sink(&location, path).await?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "unsupported",
            DataType::Struct(arrow::datatypes::Fields::empty()),
            true,
        )]));

        assert!(ParquetArrowWriter::try_new(sink, schema, None).is_err());
        assert!(!temp.path().join(path).exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_preserves_writer_error_and_failed_cleanup_path() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                .await?;
        let data_dir = temp.path().join("data");
        crate::storage::inject_output_write_failure(data_dir.clone(), 1);
        crate::storage::inject_cleanup_failure(data_dir.clone());
        let capture = TraceCapture::default();

        let error = capture
            .run(table.append(timestamp_only_batch(1)?))
            .await
            .expect_err("writer and cleanup failures must fail append");
        let TableError::Append { source } = error else {
            panic!("unexpected error: {error}");
        };
        let AppendError::Rollback {
            source,
            cleanup_errors,
        } = *source
        else {
            panic!("unexpected append error: {source}");
        };
        assert!(matches!(*source, AppendError::ParquetWrite { .. }));
        assert_eq!(cleanup_errors.len(), 1);
        let remaining = data_files(temp.path())?;
        assert_eq!(remaining.len(), 1);
        let remaining_path = &remaining[0];
        let remaining_name = remaining_path
            .file_name()
            .expect("remaining data filename")
            .to_str()
            .expect("UTF-8 data filename");
        assert!(matches!(
            &cleanup_errors[0],
            StorageError::OtherIo { path, .. } if path.ends_with(remaining_name)
        ));
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());

        let failures = capture
            .events()
            .into_iter()
            .filter(|event| {
                event.name == "table.append"
                    && event.fields.get("outcome").map(String::as_str) == Some("failed")
            })
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1);
        for (field, expected) in [
            ("phase", "writer_finalize_and_sync"),
            (
                "last_completed_phase",
                "source_consumption_and_parquet_write",
            ),
            ("cleanup_outcome", "failed"),
        ] {
            assert_eq!(
                failures[0].fields.get(field).map(String::as_str),
                Some(expected)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_retries_cleanup_after_sidecar_write_cleanup_failure() -> TestResult {
        for sidecar_dir in [SEGMENT_COVERAGE_DIR, TABLE_SNAPSHOT_DIR] {
            let temp = TempDir::new()?;
            let mut table =
                TimeSeriesTable::create(TableLocation::local(temp.path()), timestamp_only_meta())
                    .await?;
            crate::storage::inject_write_new_failure(temp.path().join(sidecar_dir), true);

            let error = table
                .append(timestamp_only_batch(1)?)
                .await
                .expect_err("sidecar write and its first cleanup must fail");

            assert!(match error {
                TableError::Append {
                    source: boxed_source,
                } => matches!(*boxed_source, AppendError::CoverageSidecar { source } if matches!(
                    source.as_ref(),
                    CoverageSidecarError::Storage {
                        source: StorageError::CleanupFailed { .. }
                    }
                )),
                _ => false,
            });
            assert_eq!(table.state().version, 1, "{sidecar_dir}");
            assert!(table.state().segments.is_empty(), "{sidecar_dir}");
            assert!(data_files(temp.path())?.is_empty(), "{sidecar_dir}");
            assert!(coverage_files(temp.path())?.is_empty(), "{sidecar_dir}");
            assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn append_conflict_cleans_attempt_and_stays_invisible() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut winner = TimeSeriesTable::create(location.clone(), widening_table_meta()).await?;
        let mut loser = TimeSeriesTable::open(location.clone()).await?;
        let loser_state_before = loser.state().clone();

        let winner_report = winner
            .append(widening_batch(
                vec![0],
                vec![1],
                vec![Some(1.0)],
                vec!["winner"],
            )?)
            .await?;
        let data_before = data_files(temp.path())?;
        let coverage_before = coverage_files(temp.path())?;
        assert_eq!(winner_report.starting_version, 1);
        assert_eq!(winner_report.committed_version, 2);
        assert_eq!(data_before, [temp.path().join(&winner_report.segment_path)]);

        let error = loser
            .append(
                AppendRequest::new(widening_batch(
                    vec![u32::MAX],
                    vec![2],
                    vec![Some(2.0)],
                    vec!["loser"],
                )?)
                .max_rows_per_row_group(1)
                .commit_retries(0),
            )
            .await
            .expect_err("stale streaming append must conflict");

        assert!(matches!(&error, TableError::Append {
            source: boxed_source
        } if matches!(boxed_source.as_ref(), AppendError::Commit {
                source: CommitError::Conflict {
                    expected: 1,
                    found: 2,
                    ..
                }
            })));
        assert_eq!(loser.state(), &loser_state_before);
        assert_eq!(data_files(temp.path())?, data_before);
        assert_eq!(coverage_files(temp.path())?, coverage_before);
        assert!(!temp.path().join(layout::commit_rel_path(3)).exists());

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        assert_eq!(
            reopened
                .state()
                .segments
                .values()
                .next()
                .map(|segment| { temp.path().join(&segment.path) }),
            data_before.first().cloned()
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_ambiguous_commit_reports_and_preserves_generated_path() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), widening_table_meta()).await?;
        let commit_path = temp.path().join(layout::commit_rel_path(2));
        crate::storage::inject_write_new_failure(commit_path.clone(), true);
        let capture = TraceCapture::default();

        let error = capture
            .run(
                table.append(
                    AppendRequest::new(widening_batch(
                        vec![0],
                        vec![1],
                        vec![Some(1.0)],
                        vec!["ambiguous"],
                    )?)
                    .max_rows_per_row_group(1),
                ),
            )
            .await
            .expect_err("failed commit cleanup must be ambiguous");
        let TableError::Append { source } = error else {
            panic!("unexpected error: {error}");
        };
        let AppendError::CommitAmbiguous {
            segment_path,
            source,
        } = *source
        else {
            panic!("unexpected append error: {source}");
        };

        assert!(matches!(
            source.as_ref(),
            CommitError::AmbiguousOutcome { .. }
        ));
        assert_eq!(
            captured_span(&capture, "table.append").target,
            "timeseries_table_format::table::append"
        );
        assert!(segment_path.starts_with("data/"));
        assert!(temp.path().join(&segment_path).is_file());
        assert_eq!(
            data_files(temp.path())?,
            vec![temp.path().join(&segment_path)]
        );
        assert_eq!(table.state().version, 1);
        assert!(table.state().segments.is_empty());
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(commit_path.exists());
        assert_eq!(coverage_files(temp.path())?.len(), 2);
        let append_span = capture
            .spans()
            .into_iter()
            .find(|span| span.name == "table.append")
            .expect("table.append span");
        assert_no_row_group_statistics(&append_span.fields);
        assert_eq!(append_span.fields.get("segment_path"), Some(&segment_path));
        assert_eq!(
            append_span.fields.get("outcome").map(String::as_str),
            Some("ambiguous")
        );
        assert_eq!(
            append_span
                .fields
                .get("cleanup_outcome")
                .map(String::as_str),
            Some("not_attempted")
        );
        let events = capture.events();
        for event in &events {
            assert_no_row_group_statistics(&event.fields);
        }
        let failures = events
            .into_iter()
            .filter(|event| {
                event.name == "table.append"
                    && event.fields.get("outcome").map(String::as_str) == Some("ambiguous")
            })
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1);
        assert_eq!(
            failures[0].fields.get("phase").map(String::as_str),
            Some("transaction_commit")
        );
        assert_eq!(
            failures[0]
                .fields
                .get("last_completed_phase")
                .map(String::as_str),
            Some("sidecar_write")
        );
        assert_eq!(
            failures[0]
                .fields
                .get("cleanup_outcome")
                .map(String::as_str),
            Some("not_attempted")
        );
        assert_eq!(failures[0].fields.get("retained_path"), Some(&segment_path));
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 1);
        assert!(reopened.state().segments.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn append_conflict_reports_every_failed_cleanup_path() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut winner = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let mut loser = TimeSeriesTable::open(location.clone()).await?;
        winner
            .append(time_series_batch(vec![0], vec!["A"], vec![1.0])?)
            .await?;
        let data_before = data_files(temp.path())?;
        let coverage_before = coverage_files(temp.path())?;

        for dir in [
            Path::new("data"),
            Path::new(SEGMENT_COVERAGE_DIR),
            Path::new(TABLE_SNAPSHOT_DIR),
        ] {
            crate::storage::inject_cleanup_failure(temp.path().join(dir));
        }
        let error = loser
            .append(time_series_batch(vec![120_000], vec!["A"], vec![2.0])?)
            .await
            .expect_err("conflict cleanup failures must be reported");
        let message = error.to_string();

        let TableError::Append { source } = &error else {
            panic!("unexpected error: {error:?}");
        };
        let AppendError::Rollback {
            source,
            cleanup_errors,
        } = source.as_ref()
        else {
            panic!("unexpected error: {error:?}");
        };
        assert!(matches!(
            source.as_ref(),
            AppendError::Commit {
                source: CommitError::Conflict { .. }
            }
        ));
        assert_eq!(cleanup_errors.len(), 3);

        assert!(message.contains("Commit conflict"));
        let data_after = data_files(temp.path())?;
        assert_eq!(data_after.len(), data_before.len() + 1);
        let coverage_after = coverage_files(temp.path())?;
        assert_eq!(coverage_after.len(), coverage_before.len() + 2);
        let mut failed_paths = data_after
            .iter()
            .filter(|path| !data_before.contains(path))
            .cloned()
            .collect::<Vec<_>>();
        failed_paths.extend(
            coverage_after
                .keys()
                .filter(|path| !coverage_before.contains_key(*path))
                .map(|path| temp.path().join(path)),
        );
        for path in failed_paths {
            let filename = path
                .file_name()
                .expect("failed cleanup filename")
                .to_str()
                .expect("UTF-8 cleanup filename");
            assert!(
                cleanup_errors.iter().any(|error| matches!(
                    error,
                    StorageError::OtherIo { path, .. } if path.ends_with(filename)
                )),
                "missing typed cleanup failure for {}",
                path.display()
            );
            assert!(
                message.contains(filename),
                "missing cleanup diagnostic for {}",
                path.display()
            );
        }

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, 2);
        assert_eq!(reopened.state().segments.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_validates_schema_before_creating_data() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;

        assert!(
            matches!(table.append(input_batch(vec![1])?).await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::SchemaValidation { .. }))
        );
        assert_eq!(table.state().version, 1);
        assert!(!temp.path().join("data").exists());
        Ok(())
    }

    #[tokio::test]
    async fn append_removes_owned_data_after_overlap() -> TestResult {
        let temp = TempDir::new()?;
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), make_basic_table_meta())
                .await?;
        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        assert_eq!(table.append(batch.clone()).await?.committed_version, 2);

        assert!(matches!(table
                .append(AppendRequest::new(batch).max_rows_per_row_group(1))
                .await, Err(TableError::Append {
                source: boxed_source
            }) if matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap { .. })));
        assert_eq!(table.state().version, 2);
        assert_eq!(data_files(temp.path())?.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_adopts_schema_on_first_append() -> TestResult {
        let temp = TempDir::new()?;
        let mut meta = make_basic_table_meta();
        meta.logical_schema = None;
        let mut table = TimeSeriesTable::create(TableLocation::local(temp.path()), meta).await?;

        let batch = time_series_batch(vec![0], vec!["A"], vec![1.0])?;
        assert_eq!(table.append(batch).await?.committed_version, 2);
        assert!(table.state().table_meta.logical_schema.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn append_preserves_exact_schema_through_optimize() -> TestResult {
        let timezone = "America/Phoenix";
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(timezone.into())),
                false,
            ),
            Field::new("symbol", DataType::Utf8, false),
            Field::new(
                "items",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            Field::new(
                "attrs",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Binary, true),
                        ])),
                        false,
                    )),
                    true,
                ),
                true,
            ),
        ]));
        let expected = LogicalSchema::try_from_arrow_schema(&schema).expect("logical schema");
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![0, 0]).with_timezone(timezone)),
                Arc::new(StringArray::from(vec!["A", "B"])),
                new_null_array(schema.field(2).data_type(), 2),
                new_null_array(schema.field(3).data_type(), 2),
            ],
        )?;

        for has_canonical_schema in [true, false] {
            let temp = TempDir::new()?;
            let location = TableLocation::local(temp.path());
            let mut meta = TableMeta::new_time_series_with_schema(
                IndexSpec {
                    column: "ts".to_string(),
                    entity_columns: vec!["symbol".to_string()],
                    kind: IndexKind::Timestamp {
                        index_granularity: TimeIndexGranularity::Minutes(1),
                        timezone: Some(timezone.to_string()),
                    },
                },
                expected.clone(),
            );
            if !has_canonical_schema {
                meta.logical_schema = None;
            }
            let mut table = TimeSeriesTable::create(location.clone(), meta).await?;

            assert_eq!(table.append(batch.clone()).await?.committed_version, 2);
            assert_eq!(
                table.state().table_meta.logical_schema.as_ref(),
                Some(&expected)
            );

            let later_batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(
                        TimestampMillisecondArray::from(vec![120_000, 120_000])
                            .with_timezone(timezone),
                    ),
                    Arc::new(StringArray::from(vec!["A", "B"])),
                    new_null_array(schema.field(2).data_type(), 2),
                    new_null_array(schema.field(3).data_type(), 2),
                ],
            )?;
            assert_eq!(table.append(later_batch).await?.committed_version, 3);

            let report = table.optimize().await?;
            assert_eq!(report.committed_version, 4);
            assert_eq!(report.candidate_source_segments, 2);
            assert_eq!(report.replacement_segments_written, 2);
            assert_eq!(report.rows_read, 4);
            assert_eq!(report.rows_written, 4);
            assert!(
                table
                    .state()
                    .segments
                    .values()
                    .all(|segment| matches!(segment.entity_layout, SegmentEntityLayout::Single(_)))
            );
            let reopened = TimeSeriesTable::open(location).await?;
            assert_eq!(
                reopened.state().table_meta.logical_schema.as_ref(),
                Some(&expected)
            );
        }
        Ok(())
    }

    fn registered_index(kind: IndexKind) -> IndexSpec {
        IndexSpec {
            column: "ts".to_string(),
            entity_columns: Vec::new(),
            kind,
        }
    }

    fn write_single_index_parquet(
        path: &Path,
        data_type: DataType,
        values: ArrayRef,
    ) -> TestResult {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let schema = Arc::new(Schema::new(vec![Field::new("ts", data_type, false)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values])?;
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(())
    }

    fn composite_entity_batch(rows: &[(i64, &str, &str, f64)]) -> Result<RecordBatch, ArrowError> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("venue", DataType::Utf8, false),
            Field::new("price", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampMillisecondArray::from(
                    rows.iter().map(|row| row.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|row| row.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|row| row.3).collect::<Vec<_>>(),
                )),
            ],
        )
    }

    fn write_composite_entity_parquet(path: &Path, rows: &[(i64, &str, &str, f64)]) -> TestResult {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let batch = composite_entity_batch(rows)?;
        let schema = batch.schema();
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(())
    }

    fn coverage_files(root: &Path) -> std::io::Result<BTreeMap<PathBuf, Vec<u8>>> {
        let mut files = BTreeMap::new();
        for rel_dir in [
            SEGMENT_COVERAGE_DIR,
            TABLE_SNAPSHOT_DIR,
            crate::formats::parquet::deletion_vector::DIRECTORY,
        ] {
            let dir = root.join(rel_dir);
            if !dir.exists() {
                continue;
            }
            for entry in std::fs::read_dir(dir)? {
                let path = entry?.path();
                if path.is_file() {
                    files.insert(
                        path.strip_prefix(root)
                            .expect("coverage path under root")
                            .to_owned(),
                        std::fs::read(path)?,
                    );
                }
            }
        }
        Ok(files)
    }

    fn data_files(root: &Path) -> std::io::Result<Vec<PathBuf>> {
        let dir = root.join("data");
        if !dir.exists() {
            return Ok(Vec::new());
        }
        let mut pending = vec![dir];
        let mut files = Vec::new();
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(dir)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    pending.push(entry.path());
                } else {
                    files.push(entry.path());
                }
            }
        }
        files.sort();
        Ok(files)
    }

    #[test]
    fn entity_layout_classification_rejects_empty_coverage() {
        assert!(matches!(
            classify_entity_layout("data/empty.parquet", &EntityCoverage::empty()),
            Err(AppendError::EmptySegmentEntityCoverage { segment_path })
                if segment_path == "data/empty.parquet"
        ));
    }

    #[tokio::test]
    async fn duplicate_implicit_interval_rolls_back_first_append() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            TableMeta::new_time_series(timestamp_only_index()),
        )
        .await?;
        let state_before = table.state().clone();

        let error = table
            .append(timestamp_only_batch_with_millis([0, 30_000])?)
            .await
            .expect_err("duplicate implicit interval must fail");

        let message = error.to_string();
        let TableError::Append { source } = error else {
            panic!("expected append failure, got {error:?}");
        };
        let AppendError::GeneratedSegmentCoverage { source } = *source else {
            panic!("expected coverage error, got {source:?}");
        };
        match *source {
            SegmentCoverageError::DuplicateIndexInterval {
                path: segment_path,
                example_identity: None,
                example_index_interval,
            } => {
                assert!(segment_path.starts_with("data/"));
                assert!(segment_path.ends_with(".parquet"));
                assert!(message.contains(&segment_path));
                assert!(message.contains("Duplicate ordered-index interval"));
                assert!(message.contains("ordered-index interval"));
                assert_eq!(
                    example_index_interval.to_string(),
                    "[1970-01-01T00:00:00Z, 1970-01-01T00:01:00Z)"
                );
            }
            other => panic!("expected duplicate interval source, got {other:?}"),
        }
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        assert_eq!(
            TimeSeriesTable::open(location).await?.state(),
            &state_before
        );

        assert_eq!(
            table
                .append(timestamp_only_batch(1)?)
                .await?
                .committed_version,
            2
        );
        assert!(table.state().table_meta.logical_schema.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_interval_across_input_batches_is_rejected() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
        let state_before = table.state().clone();

        let error = table
            .append(
                AppendRequest::new(vec![
                    timestamp_only_batch_with_millis([0])?,
                    timestamp_only_batch_with_millis([30_000])?,
                ])
                .max_rows_per_row_group(1),
            )
            .await
            .expect_err("duplicate split across input batches and row groups must fail");

        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } =>
                matches!(*boxed_source, AppendError::GeneratedSegmentCoverage { source, .. } if matches!(source.as_ref(),
                    SegmentCoverageError::DuplicateIndexInterval {
                        example_identity: None,
                        example_index_interval,
                        ..
                    } if example_index_interval.to_string()
                        == "[1970-01-01T00:00:00Z, 1970-01-01T00:01:00Z)"
                )),
            _ => false,
        });
        assert_eq!(table.state(), &state_before);
        assert!(data_files(temp.path())?.is_empty());
        assert!(coverage_files(temp.path())?.is_empty());
        assert_eq!(
            TimeSeriesTable::open(location).await?.state(),
            &state_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn composite_identity_uses_every_component_for_duplicates() -> TestResult {
        let temp = TempDir::new()?;
        let index = IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["symbol".to_string(), "venue".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        };
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            TableMeta::new_time_series(index),
        )
        .await?;

        assert_eq!(
            table
                .append(composite_entity_batch(&[
                    (0, "A", "X", 1.0),
                    (0, "A", "Y", 2.0),
                ])?)
                .await?
                .committed_version,
            2
        );
        let state_before = table.state().clone();

        let error = table
            .append(composite_entity_batch(&[
                (60_000, "A", "Z", 3.0),
                (90_000, "A", "Z", 4.0),
            ])?)
            .await
            .expect_err("matching composite identity must be rejected");

        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } =>
                matches!(*boxed_source, AppendError::GeneratedSegmentCoverage { source, .. } if matches!(source.as_ref(),
                    SegmentCoverageError::DuplicateIndexInterval {
                        example_identity: Some(example_identity),
                        ..
                    } if example_identity.components()
                        == [EntityValue::from("A"), EntityValue::from("Z")]
                )),
            _ => false,
        });
        assert_eq!(table.state(), &state_before);
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_entity_interval_leaves_nonempty_table_unchanged() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        assert_eq!(
            table
                .append(time_series_batch(vec![0], vec!["A"], vec![1.0])?)
                .await?
                .committed_version,
            2
        );
        let state_before = table.state().clone();
        let data_before = data_files(temp.path())?;
        let coverage_before = coverage_files(temp.path())?;

        let error = table
            .append(
                AppendRequest::new(time_series_batch(
                    vec![60_000, 90_000],
                    vec!["A", "A"],
                    vec![2.0, 3.0],
                )?)
                .max_rows_per_row_group(1),
            )
            .await
            .expect_err("duplicate entity interval must fail");
        let expected_identity = EntityIdentity::try_new(vec!["A".into()])?;

        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } =>
                matches!(*boxed_source, AppendError::GeneratedSegmentCoverage { source, .. } if matches!(source.as_ref(),
                    SegmentCoverageError::DuplicateIndexInterval {
                        example_identity: Some(example_identity),
                        example_index_interval,
                        ..
                    } if example_identity == &expected_identity
                        && example_index_interval.to_string()
                            == "[1970-01-01T00:01:00Z, 1970-01-01T00:02:00Z)"
                )),
            _ => false,
        });
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.log.load_current_version().await?, 2);
        assert_eq!(data_files(temp.path())?, data_before);
        assert_eq!(coverage_files(temp.path())?, coverage_before);
        assert!(!temp.path().join(layout::commit_rel_path(3)).exists());
        assert_eq!(
            TimeSeriesTable::open(location).await?.state(),
            &state_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_updates_state_and_log() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let meta = make_basic_table_meta();

        let mut table = TimeSeriesTable::create(location.clone(), meta).await?;

        let rel_path = "data/seg1.parquet";
        let abs_path = tmp.path().join(rel_path);
        write_test_parquet(
            &abs_path,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;

        let new_version = append_parquet_fixture(&mut table, rel_path).await?;

        assert_eq!(new_version, 2);
        assert_eq!(table.state.version, 2);
        let seg = table
            .state
            .segments
            .values()
            .next()
            .expect("segment present");
        assert_eq!(seg.row_count, 1);
        assert_eq!(
            seg.entity_layout,
            SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["A".into()])?)
        );
        assert!(matches!(
            &seg.index_min,
            IndexValue::Timestamp(value) if value.timestamp_millis() == 1_000
        ));
        assert!(matches!(
            &seg.index_max,
            IndexValue::Timestamp(value) if value.timestamp_millis() == 1_000
        ));

        let commit_path = tmp.path().join(layout::commit_rel_path(2));
        assert!(commit_path.is_file());
        let current =
            tokio::fs::read_to_string(tmp.path().join(layout::current_rel_path())).await?;
        assert_eq!(current.trim(), "2");

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state, table.state);
        Ok(())
    }

    #[tokio::test]
    async fn append_without_entities_uses_global_coverage() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::Int64 {
            index_granularity: NonZeroU64::new(10).unwrap(),
        });
        let mut table =
            TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index.clone()))
                .await?;
        let rel_path = "data/int64.parquet";
        write_arrow_parquet_int_time(
            &tmp.path().join(rel_path),
            &[i64::MIN, -1, 0, i64::MAX],
            &["A", "A", "A", "A"],
            &[1.0, 2.0, 3.0, 4.0],
        )?;

        assert_eq!(append_parquet_fixture(&mut table, rel_path).await?, 2);

        let segment = table
            .state
            .segments
            .values()
            .next()
            .expect("segment present");
        assert_eq!(segment.entity_layout, SegmentEntityLayout::NotApplicable);
        assert_eq!(segment.index_min, IndexValue::Int64(i64::MIN));
        assert_eq!(segment.index_max, IndexValue::Int64(i64::MAX));
        let pointer = table.state.table_coverage.as_ref().expect("table coverage");
        assert_eq!(pointer.index_kind, index.kind);
        let persisted = read_coverage_sidecar(&location, Path::new(&pointer.coverage_path)).await?;
        let expected =
            compute_segment_coverage(&location, Path::new(&segment.path), table.index_spec())
                .await?;
        assert_eq!(persisted, expected);
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state, table.state);
        Ok(())
    }

    #[tokio::test]
    async fn int64_appends_enforce_coverage_and_exact_later_schema() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::Int64 {
            index_granularity: NonZeroU64::new(10).unwrap(),
        });
        let mut table =
            TimeSeriesTable::create(location, TableMeta::new_time_series(index)).await?;

        for (path, values) in [
            ("data/negative.parquet", &[-25, -15][..]),
            ("data/positive.parquet", &[5, 15][..]),
        ] {
            write_arrow_parquet_int_time(&tmp.path().join(path), values, &["A", "A"], &[1.0, 2.0])?;
            append_parquet_fixture(&mut table, path).await?;
        }
        assert_eq!(table.state.version, 3);

        let state_before = table.state.clone();
        let coverage_before = coverage_files(tmp.path())?;
        let overlap_path = "data/negative-overlap.parquet";
        write_arrow_parquet_int_time(&tmp.path().join(overlap_path), &[-19], &["A"], &[3.0])?;
        let overlap_error = append_parquet_fixture(&mut table, overlap_path)
            .await
            .expect_err("negative index interval overlap must fail");
        assert!(match &overlap_error {
            TableError::Append {
                source: boxed_source,
            } => matches!(boxed_source.as_ref(), AppendError::PersistedIndexIntervalOverlap {
                    example_identity: None,
                    example_index_interval,
                    ..
                } if example_index_interval.to_string() == "[-20, -10)"),
            _ => false,
        });
        assert!(
            overlap_error
                .to_string()
                .contains("example_index_interval=[-20, -10)")
        );

        let mismatch_path = "data/schema-mismatch.parquet";
        write_single_index_parquet(
            &tmp.path().join(mismatch_path),
            DataType::Int64,
            Arc::new(Int64Array::from(vec![100])),
        )?;
        assert!(matches!(append_parquet_fixture(&mut table, mismatch_path)
                .await
                .expect_err("later schema mismatch must fail"), TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::SchemaValidation { .. })));
        assert_eq!(table.state, state_before);
        assert_eq!(coverage_files(tmp.path())?, coverage_before);
        Ok(())
    }

    #[tokio::test]
    async fn append_supports_registered_uint64_index() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::UInt64 {
            index_granularity: NonZeroU64::new(10).unwrap(),
        });
        let mut table =
            TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index.clone()))
                .await?;
        let rel_path = "data/uint64.parquet";
        write_single_index_parquet(
            &tmp.path().join(rel_path),
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![0, i64::MAX as u64 + 1, u64::MAX])),
        )?;

        assert_eq!(append_parquet_fixture(&mut table, rel_path).await?, 2);

        let segment = table
            .state
            .segments
            .values()
            .next()
            .expect("segment present");
        assert_eq!(segment.index_min, IndexValue::UInt64(0));
        assert_eq!(segment.index_max, IndexValue::UInt64(u64::MAX));
        assert_eq!(
            table
                .state
                .table_meta
                .logical_schema
                .as_ref()
                .expect("schema adopted")
                .columns()[0]
                .data_type,
            LogicalDataType::UInt64
        );
        assert_eq!(
            table
                .state
                .table_coverage
                .as_ref()
                .expect("table coverage")
                .index_kind,
            index.kind
        );

        let non_overlap_path = "data/uint64-non-overlap.parquet";
        write_single_index_parquet(
            &tmp.path().join(non_overlap_path),
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![u64::MAX - 20])),
        )?;
        assert_eq!(
            append_parquet_fixture(&mut table, non_overlap_path).await?,
            3
        );

        let state_before = table.state.clone();
        let coverage_before = coverage_files(tmp.path())?;
        let overlap_path = "data/uint64-overlap.parquet";
        write_single_index_parquet(
            &tmp.path().join(overlap_path),
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![u64::MAX - 1])),
        )?;
        let overlap_error = append_parquet_fixture(&mut table, overlap_path)
            .await
            .expect_err("large uint64 index interval overlap must fail");
        assert!(match overlap_error {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap {
                    example_identity: None,
                    example_index_interval,
                    ..
                } if example_index_interval.to_string()
                == "[18446744073709551610, 18446744073709551615]"),
            _ => false,
        });
        assert_eq!(table.state, state_before);
        assert_eq!(coverage_files(tmp.path())?, coverage_before);
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state, table.state);
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_signed_data_for_uint64_index_without_mutation() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::UInt64 {
            index_granularity: NonZeroU64::new(1).unwrap(),
        });
        let mut table =
            TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
        let state_before = table.state.clone();
        let coverage_before = coverage_files(tmp.path())?;
        let rel_path = "data/signed.parquet";
        write_arrow_parquet_int_time(&tmp.path().join(rel_path), &[1], &["A"], &[1.0])?;

        let error = append_parquet_fixture(&mut table, rel_path)
            .await
            .expect_err("signed data must not append to a uint64 index");

        assert!(
            match &error {
                TableError::Append { source } =>
                    matches!(source.as_ref(), AppendError::SchemaValidation {
                            source,
                            ..
                        } if matches!(
                        source.as_ref(),
                        crate::metadata::schema_compat::SchemaCompatibilityError::IndexKindMismatch {
                            expected: "uint64",
                            actual: LogicalDataType::Int64,
                            ..
                        }
                    )),
                _ => false,
            },
            "unexpected error: {error:?}"
        );
        assert_eq!(table.state, state_before);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert_eq!(coverage_files(tmp.path())?, coverage_before);
        Ok(())
    }

    #[tokio::test]
    async fn append_records_single_layout_for_each_entity_segment() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        for (path, symbol) in [
            ("data/entity-a.parquet", "A"),
            ("data/entity-b.parquet", "B"),
        ] {
            write_test_parquet(
                &tmp.path().join(path),
                true,
                false,
                &[TestRow {
                    ts_millis: 1_000,
                    symbol,
                    price: 10.0,
                }],
            )?;
            append_parquet_fixture(&mut table, path).await?;
            let expected_layout =
                SegmentEntityLayout::Single(EntityIdentity::try_new(vec![symbol.into()])?);
            assert!(
                table
                    .state
                    .segments
                    .values()
                    .any(|segment| segment.entity_layout == expected_layout)
            );
        }

        assert_eq!(table.state.version, 3);
        let pointer = table
            .state
            .table_coverage
            .as_ref()
            .expect("table coverage pointer");
        let coverage =
            read_entity_coverage_sidecar(&location, Path::new(&pointer.coverage_path)).await?;
        assert_eq!(coverage.identity_count(), 2);
        assert_eq!(coverage.cardinality(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn append_records_mixed_layout_for_multiple_identities() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;
        let path = "data/multiple-identities.parquet";
        write_test_parquet(
            &tmp.path().join(path),
            true,
            false,
            &[
                TestRow {
                    ts_millis: 1_000,
                    symbol: "A",
                    price: 10.0,
                },
                TestRow {
                    ts_millis: 1_000,
                    symbol: "B",
                    price: 20.0,
                },
            ],
        )?;

        append_parquet_fixture(&mut table, path).await?;

        let segment = table
            .state
            .segments
            .values()
            .next()
            .expect("segment present");
        assert_eq!(segment.entity_layout, SegmentEntityLayout::Mixed);
        let coverage = read_entity_coverage_sidecar(
            &location,
            Path::new(segment.coverage_path.as_ref().expect("coverage path")),
        )
        .await?;
        assert_eq!(coverage.identity_count(), 2);
        assert_eq!(coverage.cardinality(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn numeric_entities_append_overlap_and_recover_with_exact_types() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table =
            TimeSeriesTable::create(location.clone(), make_int32_entity_table_meta()).await?;

        let negative_path = "data/negative-device.parquet";
        write_int32_entity_parquet(
            &tmp.path().join(negative_path),
            &[1_000, 61_000],
            &[-1, -1],
            &[10.0, 11.0],
        )?;
        append_parquet_fixture(&mut table, negative_path).await?;
        let negative_identity = EntityIdentity::try_new(vec![EntityValue::Int32(-1)])?;
        let negative_layout = SegmentEntityLayout::Single(negative_identity.clone());
        assert!(
            table
                .state
                .segments
                .values()
                .any(|segment| segment.entity_layout == negative_layout)
        );

        let maximum_path = "data/maximum-device.parquet";
        write_int32_entity_parquet(
            &tmp.path().join(maximum_path),
            &[1_000],
            &[i32::MAX],
            &[20.0],
        )?;
        append_parquet_fixture(&mut table, maximum_path).await?;
        let maximum_layout =
            SegmentEntityLayout::Single(EntityIdentity::try_new(vec![EntityValue::Int32(
                i32::MAX,
            )])?);
        assert!(
            table
                .state
                .segments
                .values()
                .any(|segment| segment.entity_layout == maximum_layout)
        );

        let overlap_path = "data/negative-overlap.parquet";
        write_int32_entity_parquet(&tmp.path().join(overlap_path), &[1_500], &[-1], &[12.0])?;
        let error = append_parquet_fixture(&mut table, overlap_path)
            .await
            .expect_err("same typed identity and index interval must overlap");
        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap {
                    overlap_count: 1,
                    example_identity: Some(example_identity),
                    ..
                } if example_identity == negative_identity),
            _ => false,
        });

        let snapshot = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await?;
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        assert_eq!(
            reopened
                .recover_entity_coverage_from_segments::<AppendError>()
                .await?,
            snapshot
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_preserves_composite_identity_order_in_layout() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["symbol".to_string(), "venue".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        };
        let schema = LogicalSchema::new(vec![
            LogicalField {
                metadata: Default::default(),
                name: "ts".to_string(),
                data_type: LogicalDataType::Timestamp {
                    unit: LogicalTimestampUnit::Millis,
                    timezone: None,
                },
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "symbol".to_string(),
                data_type: LogicalDataType::Utf8,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "venue".to_string(),
                data_type: LogicalDataType::Utf8,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "price".to_string(),
                data_type: LogicalDataType::Float64,
                nullable: false,
            },
        ])?;
        let mut table = TimeSeriesTable::create(
            location,
            TableMeta::new_time_series_with_schema(index, schema),
        )
        .await?;

        for (path, venue) in [
            ("data/composite-x.parquet", "X"),
            ("data/composite-y.parquet", "Y"),
        ] {
            write_composite_entity_parquet(&tmp.path().join(path), &[(1_000, "A", venue, 10.0)])?;
            append_parquet_fixture(&mut table, path).await?;
            let expected_layout = SegmentEntityLayout::Single(EntityIdentity::try_new(vec![
                "A".into(),
                venue.into(),
            ])?);
            assert!(
                table
                    .state
                    .segments
                    .values()
                    .any(|segment| segment.entity_layout == expected_layout)
            );
        }

        let overlap_path = "data/composite-x-overlap.parquet";
        write_composite_entity_parquet(&tmp.path().join(overlap_path), &[(1_500, "A", "X", 20.0)])?;
        let error = append_parquet_fixture(&mut table, overlap_path)
            .await
            .expect_err("matching composite identity and index interval must overlap");
        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap {
                    overlap_count: 1,
                    example_identity: Some(example_identity),
                    ..
                } if example_identity.components()
                == [EntityValue::from("A"), EntityValue::from("X")]),
            _ => false,
        });
        Ok(())
    }

    #[tokio::test]
    async fn entity_with_only_null_index_values_is_rejected() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(
            location,
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let state_before = table.state.clone();
        let path = "data/entity-without-index-coverage.parquet";
        write_arrow_parquet_with_unit(
            &tmp.path().join(path),
            ArrowTimeUnit::Millisecond,
            &[Some(1_000), None],
            &["A", "B"],
            &[10.0, 20.0],
        )?;

        let error = append_parquet_fixture(&mut table, path)
            .await
            .expect_err("identity without index coverage must be rejected");

        let TableError::Append { source } = error else {
            panic!("unexpected error: {error:?}");
        };
        let AppendError::EntityWithoutIndexCoverage { identity, .. } = *source else {
            panic!("unexpected append error: {source:?}");
        };
        assert_eq!(identity.components(), [EntityValue::from("B")]);
        assert_eq!(table.state, state_before);
        assert!(coverage_files(tmp.path())?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_unsupported_entity_type_without_publication() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["device_id".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        };
        let mut table =
            TimeSeriesTable::create(location, TableMeta::new_time_series(index)).await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
            Field::new("device_id", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![1_000])),
                Arc::new(BooleanArray::from(vec![true])),
            ],
        )?;
        let state_before = table.state.clone();

        let error = table
            .append(batch)
            .await
            .expect_err("Boolean entity columns must be rejected");

        assert!(match error {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::SchemaValidation {
                    ref source,
                    ..
                } if matches!(
                source.as_ref(),
                crate::metadata::schema_compat::SchemaCompatibilityError::UnsupportedEntityColumnType {
                    column,
                    actual: LogicalDataType::Bool,
                } if column == "device_id"
            )),
            _ => false,
        });
        assert_eq!(table.state, state_before);
        assert!(coverage_files(tmp.path())?.is_empty());
        assert_eq!(table.log.load_current_version().await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn append_updates_snapshot() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-auto-1.parquet";
        let rel2 = "data/seg-auto-2.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);

        write_test_parquet(
            &path1,
            true,
            false,
            &[
                TestRow {
                    ts_millis: 1_000,
                    symbol: "A",
                    price: 10.0,
                },
                TestRow {
                    ts_millis: 61_000,
                    symbol: "A",
                    price: 20.0,
                },
            ],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[
                TestRow {
                    ts_millis: 120_000,
                    symbol: "A",
                    price: 30.0,
                },
                TestRow {
                    ts_millis: 180_000,
                    symbol: "A",
                    price: 40.0,
                },
            ],
        )?;

        let v2 = append_parquet_fixture(&mut table, rel1).await?;
        let v3 = append_parquet_fixture(&mut table, rel2).await?;
        assert_eq!(v2, 2);
        assert_eq!(v3, 3);

        assert_eq!(table.state.segments.len(), 2);
        assert!(
            table
                .state
                .segments
                .values()
                .all(|segment| segment.coverage_path.is_some())
        );
        let expected_snapshot = table
            .recover_entity_coverage_from_segments::<AppendError>()
            .await?;

        let ptr = table
            .state
            .table_coverage
            .as_ref()
            .expect("table snapshot pointer present after append");
        assert_eq!(ptr.version, v3);
        assert_eq!(ptr.index_kind, table.index_spec().kind);

        let snapshot_cov =
            read_entity_coverage_sidecar(&location, Path::new(&ptr.coverage_path)).await?;

        assert_eq!(snapshot_cov, expected_snapshot);
        Ok(())
    }

    #[tokio::test]
    async fn append_rejects_overlap() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location, make_basic_table_meta()).await?;

        let rel1 = "data/seg-overlap-a.parquet";
        let rel2 = "data/seg-overlap-b.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);

        write_test_parquet(
            &path1,
            true,
            false,
            &[
                TestRow {
                    ts_millis: 1_000,
                    symbol: "B",
                    price: 10.0,
                },
                TestRow {
                    ts_millis: 1_000,
                    symbol: "A",
                    price: 20.0,
                },
                TestRow {
                    ts_millis: 61_000,
                    symbol: "A",
                    price: 30.0,
                },
            ],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[
                TestRow {
                    ts_millis: 1_500,
                    symbol: "B",
                    price: 40.0,
                },
                TestRow {
                    ts_millis: 1_500,
                    symbol: "A",
                    price: 50.0,
                },
                TestRow {
                    ts_millis: 61_500,
                    symbol: "A",
                    price: 60.0,
                },
            ],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;

        let err = append_parquet_fixture(&mut table, rel2)
            .await
            .expect_err("overlapping append should fail");

        assert!(match err {
            TableError::Append {
                source: boxed_source,
            } => matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap {
                    overlap_count: 3,
                    example_identity: Some(example_identity),
                    example_index_interval_id: 0x8000_0000_0000_0000,
                    example_index_interval,
                    ..
                } if example_identity.components() == [EntityValue::from("A")]
                && example_index_interval.to_string()
                    == "[1970-01-01T00:00:00Z, 1970-01-01T00:01:00Z)"),
            _ => false,
        });
        Ok(())
    }

    #[tokio::test]
    async fn append_snapshot_survives_reopen() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-reopen-a.parquet";
        let rel2 = "data/seg-reopen-b.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);

        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;
        append_parquet_fixture(&mut table, rel2).await?;

        let reopened = TimeSeriesTable::open(location.clone()).await?;
        let ptr = reopened
            .state()
            .table_coverage
            .as_ref()
            .expect("table snapshot pointer present after reopen");

        assert_eq!(ptr.index_kind, reopened.index_spec().kind);

        let expected = reopened
            .recover_entity_coverage_from_segments::<AppendError>()
            .await?;

        let snapshot_cov =
            read_entity_coverage_sidecar(&location, Path::new(&ptr.coverage_path)).await?;
        assert_eq!(snapshot_cov, expected);
        Ok(())
    }

    #[tokio::test]
    async fn load_snapshot_recovers_when_missing_file() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        // Append two segments so we have segment sidecars plus a table snapshot pointer.
        let rel1 = "data/seg-missing-snap-a.parquet";
        let rel2 = "data/seg-missing-snap-b.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);
        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;
        append_parquet_fixture(&mut table, rel2).await?;

        let state = table.state.clone();
        let ptr = state
            .table_coverage
            .as_ref()
            .expect("snapshot pointer present");
        let snapshot_abs = location
            .as_ref()
            .local_root()
            .expect("local test table")
            .join(&ptr.coverage_path);

        tokio::fs::remove_file(&snapshot_abs).await?;

        let recovered = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await?;

        let mut expected = EntityCoverage::empty();
        for seg in state.segments.values() {
            let cov_path = seg.coverage_path.as_ref().expect("coverage path");
            let cov = read_entity_coverage_sidecar(&location, Path::new(cov_path)).await?;
            expected.union_inplace(&cov);
        }

        assert_eq!(recovered, expected);
        Ok(())
    }

    #[tokio::test]
    async fn load_snapshot_recovers_when_corrupt_file() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-corrupt-snap-a.parquet";
        let rel2 = "data/seg-corrupt-snap-b.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);
        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;
        append_parquet_fixture(&mut table, rel2).await?;

        let state = table.state.clone();
        let ptr = state
            .table_coverage
            .as_ref()
            .expect("snapshot pointer present");
        let snapshot_abs = location
            .as_ref()
            .local_root()
            .expect("local test table")
            .join(&ptr.coverage_path);

        tokio::fs::write(&snapshot_abs, b"garbage").await?;

        let recovered = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await?;

        let mut expected = EntityCoverage::empty();
        for seg in state.segments.values() {
            let cov_path = seg.coverage_path.as_ref().expect("coverage path");
            let cov = read_entity_coverage_sidecar(&location, Path::new(cov_path)).await?;
            expected.union_inplace(&cov);
        }

        assert_eq!(recovered, expected);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_append_does_not_heal_corrupt_snapshot() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let existing = "data/existing.parquet";
        write_test_parquet(
            &tmp.path().join(existing),
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        append_parquet_fixture(&mut table, existing).await?;

        let snapshot_path = table
            .state
            .table_coverage
            .as_ref()
            .expect("snapshot pointer present")
            .coverage_path
            .clone();
        let snapshot_abs = tmp.path().join(snapshot_path);
        tokio::fs::write(&snapshot_abs, b"garbage").await?;

        let overlapping = "data/overlapping.parquet";
        write_test_parquet(
            &tmp.path().join(overlapping),
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        let err = append_parquet_fixture(&mut table, overlapping)
            .await
            .expect_err("overlap must be rejected");
        assert!(matches!(err, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::PersistedIndexIntervalOverlap { .. })));
        assert_eq!(tokio::fs::read(snapshot_abs).await?, b"garbage");
        Ok(())
    }

    #[tokio::test]
    async fn load_snapshot_errors_when_segment_missing_coverage_path() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-missing-cov-path.parquet";
        let path1 = tmp.path().join(rel1);
        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;

        let mut state = table.state.clone();
        state.table_coverage = None;

        let segment_path = state
            .segments
            .keys()
            .next()
            .expect("segment present")
            .clone();
        state
            .segments
            .get_mut(&segment_path)
            .expect("segment present")
            .coverage_path = None;

        // Overwrite table state with the modified snapshot missing coverage_path.
        table.state = state;

        let err = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await
            .expect_err("missing coverage_path should error");

        assert!(matches!(
            err,
            AppendError::ExistingSegmentMissingCoverageMetadata { .. }
        ));
        Ok(())
    }

    #[tokio::test]
    async fn load_snapshot_errors_when_segment_sidecar_corrupt() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-corrupt-sidecar.parquet";
        let rel2 = "data/seg-corrupt-sidecar-ok.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);
        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;
        append_parquet_fixture(&mut table, rel2).await?;

        let mut state = table.state.clone();
        state.table_coverage = None;
        let (corrupt_segment_path, corrupt_cov_path) = state
            .segments
            .values()
            .next()
            .map(|meta| {
                (
                    meta.path.clone(),
                    meta.coverage_path.as_ref().expect("coverage path").clone(),
                )
            })
            .expect("at least one segment");
        table.state = state;

        let corrupt_abs = location
            .as_ref()
            .local_root()
            .expect("local test table")
            .join(&corrupt_cov_path);
        tokio::fs::write(&corrupt_abs, b"not a coverage bitmap").await?;

        let err = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await
            .expect_err("corrupt sidecar should error");

        match err {
            AppendError::ExistingSegmentCoverageSidecarRead {
                segment_path,
                coverage_path,
                ..
            } => {
                assert_eq!(segment_path, corrupt_segment_path);
                assert_eq!(coverage_path, corrupt_cov_path);
            }
            other => panic!("unexpected error: {other:?}"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn entity_aware_strict_append_cleans_sidecars_without_state_mutation() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let meta = make_basic_table_meta();
        let mut winner = TimeSeriesTable::create(location.clone(), meta).await?;
        let mut loser = TimeSeriesTable::open(location.clone()).await?;
        let loser_state_before = loser.state.clone();

        let winner_path = "data/winner.parquet";
        let loser_path = "data/loser.parquet";
        write_test_parquet(
            &tmp.path().join(winner_path),
            true,
            false,
            &[TestRow {
                ts_millis: 10_000,
                symbol: "X",
                price: 100.0,
            }],
        )?;
        write_test_parquet(
            &tmp.path().join(loser_path),
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "X",
                price: 200.0,
            }],
        )?;

        assert_eq!(append_parquet_fixture(&mut winner, winner_path).await?, 2);
        let coverage_before = coverage_files(tmp.path())?;

        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(tmp.path().join(loser_path))?)?
                .build()?;
        let err = loser
            .append(AppendRequest::new(reader).commit_retries(0))
            .await
            .expect_err("expected conflict due to stale version");

        assert!(
            matches!(
                &err,
                TableError::Append { source } if matches!(
                    source.as_ref(),
                    AppendError::Commit {
                        source: CommitError::Conflict { expected: 1, found: 2, .. }
                    }
                )
            ),
            "unexpected error: {err:?}"
        );

        assert_eq!(loser.state, loser_state_before);
        assert_eq!(loser.log.load_current_version().await?, 2);
        let committed = loser.load_latest_state().await?;
        assert_eq!(committed, winner.state);
        assert_eq!(coverage_files(tmp.path())?, coverage_before);
        for bytes in coverage_before.values() {
            entity_coverage_from_bytes(bytes)?;
        }
        assert!(!tmp.path().join(layout::commit_rel_path(3)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn stale_int64_append_cleans_only_its_writer_owned_sidecars() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::Int64 {
            index_granularity: NonZeroU64::new(10).unwrap(),
        });
        let mut winner =
            TimeSeriesTable::create(location.clone(), TableMeta::new_time_series(index)).await?;
        let mut loser = TimeSeriesTable::open(location).await?;
        let winner_path = "data/writer-owned-winner.parquet";
        let loser_path = "data/writer-owned-loser.parquet";

        write_arrow_parquet_int_time(&tmp.path().join(winner_path), &[0], &["X"], &[100.0])?;
        write_arrow_parquet_int_time(&tmp.path().join(loser_path), &[100], &["X"], &[200.0])?;

        append_parquet_fixture(&mut winner, winner_path).await?;
        let coverage_before = coverage_files(tmp.path())?;

        let err = append_parquet_fixture(&mut loser, loser_path)
            .await
            .expect_err("stale append should conflict");

        assert!(matches!(err, TableError::Append {
            source: boxed_source
        } if matches!(*boxed_source, AppendError::Commit {
                source: CommitError::Conflict { .. }
            })));
        assert_eq!(coverage_files(tmp.path())?, coverage_before);
        Ok(())
    }

    #[tokio::test]
    async fn ambiguous_int64_commit_retains_writer_owned_sidecars() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let index = registered_index(IndexKind::Int64 {
            index_granularity: NonZeroU64::new(10).unwrap(),
        });
        let mut table =
            TimeSeriesTable::create(location, TableMeta::new_time_series(index)).await?;
        let state_before = table.state.clone();
        let coverage_before = coverage_files(tmp.path())?;
        let segment_path = "data/ambiguous.parquet";

        write_arrow_parquet_int_time(&tmp.path().join(segment_path), &[10], &["X"], &[100.0])?;

        let commit_path = tmp.path().join(layout::commit_rel_path(2));
        crate::storage::inject_write_new_failure(commit_path.clone(), true);

        let err = append_parquet_fixture(&mut table, segment_path)
            .await
            .expect_err("failed commit cleanup should make the outcome ambiguous");

        assert!(
            match &err {
                TableError::Append {
                    source: boxed_source,
                } => matches!(boxed_source.as_ref(), AppendError::CommitAmbiguous {
                        source,
                        ..
                    } if matches!(source.as_ref(), CommitError::AmbiguousOutcome { .. })),
                _ => false,
            },
            "unexpected error: {err:?}"
        );
        assert_eq!(table.state, state_before);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(commit_path.exists());
        assert_eq!(coverage_files(tmp.path())?.len(), coverage_before.len() + 2);
        Ok(())
    }

    #[tokio::test]
    async fn entity_sidecar_cleanup_failures_preserve_error_and_reverse_order() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let table = TimeSeriesTable::create(location, make_basic_table_meta()).await?;
        let sidecars = [
            format!("{SEGMENT_COVERAGE_DIR}/first-stuck.roar"),
            format!("{TABLE_SNAPSHOT_DIR}/second-stuck.roar"),
        ];
        for sidecar in &sidecars {
            tokio::fs::create_dir_all(tmp.path().join(sidecar)).await?;
        }
        let example_index_interval_id =
            crate::coverage::index_interval::index_interval_id_for_value(
                &table.index.kind,
                &IndexValue::Timestamp(utc_datetime(1970, 1, 1, 0, 0, 0)),
            )?;
        let source = AppendError::PersistedIndexIntervalOverlap {
            segment_path: "data/failed.parquet".to_string(),
            overlap_count: 1,
            example_identity: Some(EntityIdentity::try_new(vec!["A".into()])?),
            example_index_interval_id,
            example_index_interval: Box::new(index_interval_for_id(
                &table.index.kind,
                example_index_interval_id,
            )?),
        };
        let err = table.rollback_created_artifacts(&sidecars, source).await;
        let message = err.to_string();

        assert!(matches!(
            err,
            AppendError::Rollback {
                source,
                cleanup_errors,
            } if matches!(
                *source,
                AppendError::PersistedIndexIntervalOverlap { .. }
            )
                && cleanup_errors.len() == 2
                && matches!(
                    &cleanup_errors[0],
                    StorageError::OtherIo { path, .. } if path.ends_with("second-stuck.roar")
                )
                && matches!(
                    &cleanup_errors[1],
                    StorageError::OtherIo { path, .. } if path.ends_with("first-stuck.roar")
                )
        ));
        assert!(message.contains("data/failed.parquet"));
        assert!(message.contains("first-stuck.roar"));
        assert!(message.contains("second-stuck.roar"));
        Ok(())
    }

    #[tokio::test]
    async fn append_fails_when_existing_segment_missing_coverage_path() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-missing-cov.parquet";
        let rel2 = "data/seg-next.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);

        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;

        // Simulate legacy/bad state: drop coverage_path on the existing segment.
        let seg = table
            .state
            .segments
            .values_mut()
            .next()
            .expect("segment present");
        seg.coverage_path = None;

        let err = append_parquet_fixture(&mut table, rel2)
            .await
            .expect_err("append should fail when existing segment lacks coverage");

        assert!(matches!(err, TableError::Append {
                source: boxed_source
            } if matches!(*boxed_source, AppendError::ExistingSegmentMissingCoverageMetadata { .. })));
        Ok(())
    }

    #[tokio::test]
    // Unlike load_snapshot_recovers_when_missing_file (which exercises recovery when
    // the pointer exists but the snapshot file is gone), this covers the case where
    // the in-memory pointer itself is missing while segments exist, and append
    // must rebuild + rewrite the pointer as part of the append flow.
    async fn append_recovers_when_table_snapshot_pointer_missing() -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_basic_table_meta()).await?;

        let rel1 = "data/seg-no-pointer-a.parquet";
        let rel2 = "data/seg-no-pointer-b.parquet";
        let path1 = tmp.path().join(rel1);
        let path2 = tmp.path().join(rel2);

        write_test_parquet(
            &path1,
            true,
            false,
            &[TestRow {
                ts_millis: 1_000,
                symbol: "A",
                price: 10.0,
            }],
        )?;
        write_test_parquet(
            &path2,
            true,
            false,
            &[TestRow {
                ts_millis: 120_000,
                symbol: "A",
                price: 20.0,
            }],
        )?;

        append_parquet_fixture(&mut table, rel1).await?;

        // Simulate missing snapshot pointer while segments exist.
        table.state.table_coverage = None;

        append_parquet_fixture(&mut table, rel2).await?;

        // Snapshot pointer should be restored after a successful append.
        let ptr = table
            .state
            .table_coverage
            .as_ref()
            .expect("snapshot pointer restored");

        let cov = read_entity_coverage_sidecar(&location, Path::new(&ptr.coverage_path)).await?;

        let mut expected = EntityCoverage::empty();
        for seg in table.state.segments.values() {
            let path = seg.coverage_path.as_ref().expect("coverage path");
            let seg_cov = read_entity_coverage_sidecar(&location, Path::new(path)).await?;
            expected.union_inplace(&seg_cov);
        }

        assert_eq!(cov, expected);
        Ok(())
    }

    #[tokio::test]
    async fn generated_segment_metadata_failure_preserves_source_cleans_data_and_allows_retry()
    -> TestResult {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location, timestamp_only_meta()).await?;
        let state_before = table.state().clone();
        let segment_path = "data/corrupt-generated.parquet";
        tokio::fs::create_dir_all(tmp.path().join("data")).await?;
        tokio::fs::write(tmp.path().join(segment_path), b"not parquet data").await?;

        let mut data_guard = storage::FileCleanupGuard::new_disarmed(
            table.location().as_ref(),
            Path::new(segment_path),
        )?;
        data_guard.arm();
        let mut telemetry = AppendTelemetry::new(false);
        let mut segment = FinishedAppendSegment {
            relative_path: segment_path.into(),
            data_guard,
            settings: AppendWriterSettings::default(),
            prepared: None,
            commit_metadata: BTreeMap::new(),
        };
        let source = table
            .publish_generated_parquet_segment(
                &mut segment,
                2,
                ExistingRowPolicy::Reject,
                &mut telemetry,
            )
            .await
            .expect_err("corrupt generated Parquet must fail metadata loading");
        let source = segment.rollback(&table, source, &mut telemetry).await;
        let error = crate::table::error::AppendSnafu.into_error(source);

        assert!(match &error {
            TableError::Append {
                source: boxed_source,
            } =>
                matches!(boxed_source.as_ref(), AppendError::SegmentMetadata { source, .. } if matches!(source.as_ref(), SegmentError::Metadata { .. })),
            _ => false,
        });
        assert!(error.to_string().contains(segment_path));
        assert!(ErrorCompat::backtrace(&error).is_some());
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.log.load_current_version().await?, 1);
        assert!(!tmp.path().join(segment_path).exists());
        assert!(data_files(tmp.path())?.is_empty());
        assert!(coverage_files(tmp.path())?.is_empty());

        assert_eq!(
            table
                .append(timestamp_only_batch(1)?)
                .await?
                .committed_version,
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn append_missing_or_corrupt_segment_sidecar_preserves_source_and_rolls_back()
    -> TestResult {
        #[derive(Debug, Clone, Copy)]
        enum Damage {
            Missing,
            Corrupt,
        }

        for damage in [Damage::Missing, Damage::Corrupt] {
            let tmp = TempDir::new()?;
            let location = TableLocation::local(tmp.path());
            let mut table =
                TimeSeriesTable::create(location.clone(), timestamp_only_meta()).await?;
            assert_eq!(
                table
                    .append(timestamp_only_batch(1)?)
                    .await?
                    .committed_version,
                2
            );

            let (segment_path, coverage_path) = table
                .state()
                .segments
                .values()
                .next()
                .map(|segment| {
                    (
                        segment.path.clone(),
                        segment.coverage_path.clone().expect("coverage path"),
                    )
                })
                .expect("committed segment");
            let coverage_abs = tmp.path().join(&coverage_path);
            let original_coverage = tokio::fs::read(&coverage_abs).await?;
            match damage {
                Damage::Missing => tokio::fs::remove_file(&coverage_abs).await?,
                Damage::Corrupt => {
                    tokio::fs::write(&coverage_abs, b"not a coverage sidecar").await?
                }
            }
            table.state.table_coverage = None;

            let state_before = table.state().clone();
            let data_before = data_files(tmp.path())?;
            let coverage_before = coverage_files(tmp.path())?;
            let error = table
                .append(timestamp_only_batch_starting_at_minute_offset(2, 1)?)
                .await
                .expect_err("damaged segment sidecar must fail append recovery");

            let TableError::Append { source } = &error else {
                panic!("unexpected {damage:?} error: {error:?}");
            };
            let AppendError::ExistingSegmentCoverageSidecarRead {
                segment_path: actual_segment_path,
                coverage_path: actual_coverage_path,
                source,
            } = source.as_ref()
            else {
                panic!("unexpected {damage:?} error: {error:?}");
            };
            assert_eq!(actual_segment_path, &segment_path);
            assert_eq!(actual_coverage_path, &coverage_path);
            let sidecar_source = source.as_ref();
            match damage {
                Damage::Missing => assert!(matches!(
                    sidecar_source,
                    CoverageSidecarError::Storage {
                        source: StorageError::NotFound { .. }
                    }
                )),
                Damage::Corrupt => {
                    assert!(matches!(sidecar_source, CoverageSidecarError::Codec { .. }))
                }
            }
            assert!(ErrorCompat::backtrace(&error).is_some());
            assert_eq!(table.state(), &state_before, "{damage:?}");
            assert_eq!(data_files(tmp.path())?, data_before, "{damage:?}");
            assert_eq!(coverage_files(tmp.path())?, coverage_before, "{damage:?}");

            tokio::fs::write(&coverage_abs, &original_coverage).await?;
            assert_eq!(
                table
                    .append(timestamp_only_batch_starting_at_minute_offset(2, 1)?)
                    .await?
                    .committed_version,
                3,
                "{damage:?}"
            );
        }
        Ok(())
    }
}
