//! Staging rewritten Parquet segments.

mod sort;
mod spill;

use std::{
    collections::{HashMap, HashSet},
    io::Write,
    path::Path,
};

use arrow::{
    array::UInt32Array,
    compute::{SortOptions, sort_to_indices, take_record_batch},
    datatypes::SchemaRef,
    error::ArrowError,
    record_batch::RecordBatch,
};
use futures::{Stream, StreamExt, TryStreamExt, stream, stream::BoxStream};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        async_reader::ParquetRecordBatchStreamBuilder,
    },
    errors::ParquetError,
    file::properties::WriterProperties,
};
use snafu::{Backtrace, Snafu};
use uuid::Uuid;

use crate::{
    batch_schema::{BatchSchemaAlignment, MissingColumnPolicy},
    coverage::{
        Coverage, EntityCoverage, EntityIdentity,
        io::{
            CoverageSidecarError, read_coverage_sidecar, read_entity_coverage_sidecar,
            write_coverage_sidecar_new_bytes,
        },
        layout::{
            coverage_file_id_for_attempt, segment_coverage_key, segment_entity_coverage_id_v1,
        },
        serde::{CoverageCodecError, entity_coverage_to_bytes},
    },
    formats::parquet::{
        INSPECTION_BATCH_SIZE, SegmentCoverageError, compute_segment_coverage,
        compute_segment_entity_coverage,
        deletion_vector::with_visible_rows,
        entity_coverage::{EntityCoverageAccumulator, entity_arrays, entity_identity_at},
        logical_schema_from_parquet,
        segment_meta::inspect_segment,
    },
    metadata::{
        index::{IndexSpec, IndexSpecError},
        logical_schema::LogicalSchema,
        schema_compat::{
            SchemaCompatibilityError, ensure_index_spec_matches_schema,
            ensure_schema_fields_match_by_name, validate_file_metadata,
        },
        segments::{FileFormat, SegmentEntityLayout, SegmentMeta, SegmentMetaError},
    },
    storage::{
        FileCleanupGuard, OutputSink, StorageError, TableLocation,
        ensure_canonical_relative_storage_path,
        layout::{
            ENTITY_REWRITE_DATA_DIR, SORTED_ENTITY_REWRITE_DATA_DIR, SORTED_MAINTENANCE_DATA_DIR,
        },
        open_new_rewrite_output, open_parquet_reader,
    },
    table::AppendWriterOptions,
    transaction_log::segments::SegmentError,
};

#[cfg(test)]
const MAX_OPEN_WRITERS: usize = 1;
// Budget for buffered rows and positions. Readers, writers, and metadata use separate memory.
const MIXED_BATCH_CACHE_BYTES: usize = 128 * 1024 * 1024;
pub(crate) const ENTITY_REWRITE_TARGET_BYTES: usize = 1 << 30;
// Allow for row positions and the capacity of their map and vectors.
const CACHE_BYTES_PER_ROW: usize = 128;

/// One staged entity replacement and its verified exact coverage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedEntityReplacement {
    /// First complete identity materialized in this replacement.
    #[cfg(test)]
    pub identity: EntityIdentity,
    /// Metadata derived from the completed staged Parquet file.
    pub meta: SegmentMeta,
    /// Exact coverage derived from the completed staged Parquet file.
    #[cfg(test)]
    pub coverage: EntityCoverage,
}

/// Completed staged rewrite whose private objects are now caller-owned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedEntityRewrite {
    /// First committed source segment read without modification.
    #[cfg(test)]
    pub source_path: String,
    /// Verified replacements in canonical identity order.
    pub replacements: Vec<StagedEntityReplacement>,
    /// Visible source rows decoded during splitting. Excludes scratch reads.
    #[cfg(test)]
    pub rows_read: u64,
    /// Logical source rows written across all replacements.
    #[cfg(test)]
    pub rows_written: u64,
    /// Complete identities materialized in canonical order.
    pub materialized_identities: Vec<EntityIdentity>,
}

/// Failure while staging a mixed segment rewrite.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum EntityRewriteError {
    /// The committed source or table metadata violates the rewrite contract.
    #[snafu(display("Invalid mixed-segment rewrite input: {reason}"))]
    InvalidInput {
        /// Inconsistent input detail.
        reason: String,
        /// Backtrace captured at the invalid rewrite boundary.
        backtrace: Backtrace,
    },

    /// A completed staged output violates a rewrite invariant.
    #[snafu(display("Invalid staged entity rewrite output: {reason}"))]
    InvalidOutput {
        /// Failed output invariant.
        reason: String,
        /// Backtrace captured at the failed rewrite invariant.
        backtrace: Backtrace,
    },

    /// A source or sidecar path failed table-relative storage validation.
    #[snafu(display("Invalid {description} path {path:?}: {source}"))]
    InvalidPath {
        /// Role of the rejected path in the rewrite.
        description: &'static str,
        /// Rejected path.
        path: String,
        /// Structured storage path validation failure.
        #[snafu(source(from(StorageError, Box::new)), backtrace)]
        source: Box<StorageError>,
    },

    /// The rewrite received an invalid ordered-index specification.
    #[snafu(display("Invalid rewrite ordered-index specification: {source}"))]
    IndexSpecValidation {
        /// Complete ordered-index validation failure.
        source: IndexSpecError,
        /// Backtrace captured at the rewrite boundary.
        backtrace: Backtrace,
    },

    /// The table schema is incompatible with its ordered-index specification.
    #[snafu(display("Rewrite table schema validation failed: {source}"))]
    TableSchemaValidation {
        /// Complete schema compatibility failure.
        #[snafu(source(from(SchemaCompatibilityError, Box::new)), backtrace)]
        source: Box<SchemaCompatibilityError>,
    },

    /// A source or replacement segment schema is incompatible with the table schema.
    #[snafu(display("Rewrite segment schema validation failed for {path}: {source}"))]
    SegmentSchemaValidation {
        /// Source or staged replacement path.
        path: String,
        /// Complete schema compatibility failure.
        #[snafu(source(from(SchemaCompatibilityError, Box::new)), backtrace)]
        source: Box<SchemaCompatibilityError>,
    },

    /// Persisted source segment metadata violates the registered ordered-index domain.
    #[snafu(display("Invalid rewrite source metadata: {source}"))]
    SegmentMetadataValidation {
        /// Complete segment metadata validation failure.
        #[snafu(source(from(SegmentMetaError, Box::new)), backtrace)]
        source: Box<SegmentMetaError>,
    },

    /// Segment metadata or schema inspection failed.
    #[snafu(display("Failed to inspect Parquet segment: {source}"))]
    SegmentInspection {
        /// Existing Parquet inspection failure.
        #[snafu(source, backtrace)]
        source: SegmentError,
    },

    /// Exact entity coverage inspection failed.
    #[snafu(display("Failed to inspect exact entity coverage: {source}"))]
    CoverageInspection {
        /// Existing entity coverage inspection failure.
        #[snafu(source, backtrace)]
        source: SegmentCoverageError,
    },

    /// Coverage sidecar access failed.
    #[snafu(display("Failed to access entity coverage sidecar: {source}"))]
    CoverageSidecar {
        /// Existing coverage sidecar failure.
        #[snafu(source, backtrace)]
        source: CoverageSidecarError,
    },

    /// Entity coverage serialization failed.
    #[snafu(display("Failed to serialize staged entity coverage: {source}"))]
    CoverageSerialization {
        /// Existing coverage codec failure.
        #[snafu(source, backtrace)]
        source: CoverageCodecError,
    },

    /// Storage access failed.
    #[snafu(display("Entity rewrite storage failure: {source}"))]
    Storage {
        /// Existing storage failure.
        #[snafu(source, backtrace)]
        source: StorageError,
    },

    /// Parquet streaming or writing failed.
    #[snafu(display("Parquet rewrite failure at {path}: {source}"))]
    Parquet {
        /// Table-relative source or output path.
        path: String,
        /// Existing Parquet failure.
        source: ParquetError,
        /// Diagnostic backtrace.
        backtrace: Backtrace,
    },

    /// Taking, aligning, or spilling a complete record batch failed.
    #[snafu(display("Arrow batch processing failed for {path}: {source}"))]
    Arrow {
        /// Table-relative source path.
        path: String,
        /// Existing Arrow failure.
        source: ArrowError,
        /// Diagnostic backtrace.
        backtrace: Backtrace,
    },

    /// Rewrite failed and one or more private objects could not be removed.
    #[snafu(display(
        "{source}; staged-object rollback also failed: [{}]",
        cleanup_errors
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    ))]
    Cleanup {
        /// Primary rewrite failure.
        #[snafu(source, backtrace)]
        source: Box<EntityRewriteError>,
        /// Typed cleanup failure for every private object that could not be removed.
        cleanup_errors: Vec<StorageError>,
    },
}

struct SinkWriter(OutputSink);

impl Write for SinkWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.writer().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.writer().flush()
    }
}

fn invalid_input(reason: impl Into<String>) -> EntityRewriteError {
    EntityRewriteError::InvalidInput {
        reason: reason.into(),
        backtrace: Backtrace::capture(),
    }
}

fn invalid_output(reason: impl Into<String>) -> EntityRewriteError {
    EntityRewriteError::InvalidOutput {
        reason: reason.into(),
        backtrace: Backtrace::capture(),
    }
}

fn validate_rewrite_path(path: &str, description: &'static str) -> Result<(), EntityRewriteError> {
    ensure_canonical_relative_storage_path(path).map_err(|source| EntityRewriteError::InvalidPath {
        description,
        path: path.to_string(),
        source: Box::new(source),
    })
}

pub(crate) type RewriteFileGuards = Vec<(String, FileCleanupGuard)>;

pub(crate) fn cleanup_rewrite_files(files: &mut RewriteFileGuards) -> Vec<StorageError> {
    let mut errors = Vec::new();
    while let Some((_, mut guard)) = files.pop() {
        if let Err(error) = guard.remove_staged_file() {
            errors.push(error);
        }
        // Explicit rollback reports unlink failures to the caller.
        guard.disarm();
    }
    errors
}

async fn rewrite_metadata(
    location: &TableLocation,
    source_path: &str,
) -> Result<ArrowReaderMetadata, EntityRewriteError> {
    let mut metadata_file = open_parquet_reader(location.as_ref(), Path::new(source_path))
        .await
        .map_err(|source| EntityRewriteError::Storage { source })?;
    ArrowReaderMetadata::load_async(&mut metadata_file, ArrowReaderOptions::default())
        .await
        .map_err(|source| EntityRewriteError::Parquet {
            path: source_path.to_string(),
            source,
            backtrace: Backtrace::capture(),
        })
}

/// A partition can coexist with its children or with the runs produced while
/// sorting it. Allow two copies even when the input may fit in the row cache.
pub(crate) async fn rewrite_spill_estimate(
    location: &TableLocation,
    path: &str,
    schema: &arrow::datatypes::Schema,
) -> Result<u64, EntityRewriteError> {
    use arrow::datatypes::DataType;

    // Parquet's uncompressed size still includes dictionary encoding. Account
    // for the Arrow buffers written to IPC, including fields added since the
    // source was written. Nested payloads rely on the footer size estimate.
    let overflow = || invalid_input(format!("spill size overflow in {path}"));
    let width = schema.fields().iter().try_fold(0_u64, |total, field| {
        let bytes = match field.data_type() {
            DataType::Boolean => 1,
            DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => 4,
            DataType::LargeUtf8 => 8,
            DataType::FixedSizeBinary(size) => u64::try_from(*size).map_err(|_| overflow())?,
            other => other.primitive_width().unwrap_or(0) as u64,
        };
        total.checked_add(bytes).ok_or_else(overflow)
    })?;
    let metadata = rewrite_metadata(location, path).await?;
    let mut bytes = 0_u64;
    for group in metadata.metadata().row_groups() {
        let encoded = u64::try_from(group.total_byte_size())
            .map_err(|_| invalid_input(format!("negative row group size in {path}")))?;
        let rows = u64::try_from(group.num_rows())
            .map_err(|_| invalid_input(format!("negative row count in {path}")))?;
        let mut decoded = rows.checked_mul(width).ok_or_else(overflow)?;
        for column in group.columns() {
            if let Some(size) = column.unencoded_byte_array_data_bytes() {
                let size = u64::try_from(size)
                    .map_err(|_| invalid_input(format!("negative byte array size in {path}")))?;
                decoded = decoded.checked_add(size).ok_or_else(overflow)?;
            }
        }
        bytes = bytes
            .checked_add(encoded.max(decoded))
            .ok_or_else(overflow)?;
    }
    bytes.checked_mul(2).ok_or_else(overflow)
}

async fn visible_rewrite_batches(
    location: &TableLocation,
    source: &SegmentMeta,
    alignment: Option<&BatchSchemaAlignment>,
) -> Result<
    (
        SchemaRef,
        impl Stream<Item = Result<RecordBatch, EntityRewriteError>> + use<>,
    ),
    EntityRewriteError,
> {
    let source_path = source.path.as_str();
    let source_rel = Path::new(source_path);
    let metadata = rewrite_metadata(location, source_path).await?;
    if let Some(alignment) = alignment {
        validate_file_metadata(alignment.output_schema(), metadata.schema()).map_err(|source| {
            EntityRewriteError::SegmentSchemaValidation {
                path: source_path.to_string(),
                source: Box::new(source),
            }
        })?;
    }
    let schema = alignment.map_or_else(
        || metadata.schema().clone(),
        |alignment| alignment.output_schema().clone(),
    );

    let source_file = open_parquet_reader(location.as_ref(), source_rel)
        .await
        .map_err(|source| EntityRewriteError::Storage { source })?;
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(source_file, metadata);
    let selection = source
        .visible_row_selection(location)
        .await
        .map_err(|source| EntityRewriteError::CoverageSidecar { source })?;
    let reader = with_visible_rows(builder.with_batch_size(INSPECTION_BATCH_SIZE), selection)
        .and_then(|builder| builder.build())
        .map_err(|source| EntityRewriteError::Parquet {
            path: source_path.to_string(),
            source,
            backtrace: Backtrace::capture(),
        })?;
    let source_path = source.path.clone();
    Ok((
        schema,
        reader.map(move |batch| {
            batch.map_err(|source| EntityRewriteError::Parquet {
                path: source_path.clone(),
                source,
                backtrace: Backtrace::capture(),
            })
        }),
    ))
}

struct RewriteParquetFile {
    path: String,
    writer: ArrowWriter<SinkWriter>,
    rows: u64,
}

impl RewriteParquetFile {
    async fn open(
        location: &TableLocation,
        path: &str,
        created_paths: &mut RewriteFileGuards,
        schema: SchemaRef,
        properties: WriterProperties,
    ) -> Result<Self, EntityRewriteError> {
        let (sink, guard) =
            open_new_rewrite_output(location.as_ref(), Path::new(path), created_paths.is_empty())
                .await
                .map_err(|source| EntityRewriteError::Storage { source })?;
        created_paths.push((path.to_owned(), guard));
        let writer = ArrowWriter::try_new(SinkWriter(sink), schema, Some(properties))
            .map_err(|source| Self::parquet_error(path, source))?;
        Ok(Self {
            path: path.to_owned(),
            writer,
            rows: 0,
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), EntityRewriteError> {
        self.rows = self
            .rows
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| invalid_output("rows-written counter overflow"))?;
        self.writer
            .write(batch)
            .map_err(|source| Self::parquet_error(&self.path, source))
    }

    fn reached_target(&mut self, limit: usize) -> Result<bool, EntityRewriteError> {
        if self
            .writer
            .bytes_written()
            .saturating_add(self.writer.in_progress_size())
            >= limit
        {
            self.writer
                .flush()
                .map_err(|source| Self::parquet_error(&self.path, source))?;
        }
        Ok(self.writer.bytes_written() >= limit)
    }

    async fn finish(self) -> Result<(String, u64), EntityRewriteError> {
        let sink = self
            .writer
            .into_inner()
            .map_err(|source| Self::parquet_error(&self.path, source))?
            .0;
        sink.finish()
            .await
            .map_err(|source| EntityRewriteError::Storage { source })?;
        Ok((self.path, self.rows))
    }

    fn parquet_error(path: &str, source: ParquetError) -> EntityRewriteError {
        EntityRewriteError::Parquet {
            path: path.to_owned(),
            source,
            backtrace: Backtrace::capture(),
        }
    }
}

async fn write_rewrite_batches(
    location: &TableLocation,
    output_path: &str,
    created_paths: &mut RewriteFileGuards,
    schema: SchemaRef,
    batches: &mut RewriteBatches<'_>,
    target_bytes: Option<usize>,
) -> Result<u64, EntityRewriteError> {
    let properties = if target_bytes.is_some() {
        AppendWriterOptions::default().writer_properties()
    } else {
        WriterProperties::builder()
            .set_max_row_group_bytes(Some(MIXED_BATCH_CACHE_BYTES))
            .build()
    };
    let mut file =
        RewriteParquetFile::open(location, output_path, created_paths, schema, properties).await?;
    while let Some(batch) = batches.next().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        file.write(&batch)?;
        if let Some(limit) = target_bytes
            && file.reached_target(limit)?
        {
            break;
        }
    }
    Ok(file.finish().await?.1)
}

fn align_rewrite_batch(
    batch: RecordBatch,
    alignment: Option<&BatchSchemaAlignment>,
    path: &str,
) -> Result<RecordBatch, EntityRewriteError> {
    match alignment {
        Some(alignment) => {
            alignment
                .align_batch(&batch)
                .map_err(|source| EntityRewriteError::Arrow {
                    path: path.to_owned(),
                    source,
                    backtrace: Backtrace::capture(),
                })
        }
        None => Ok(batch),
    }
}

/// Validate the physical source against its committed metadata and prepare schema alignment.
async fn validate_source_file(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &SegmentMeta,
    policy: MissingColumnPolicy,
    canonical_order: bool,
) -> Result<(Option<BatchSchemaAlignment>, u64), EntityRewriteError> {
    index
        .validate()
        .map_err(|source| EntityRewriteError::IndexSpecValidation {
            source,
            backtrace: Backtrace::capture(),
        })?;
    ensure_index_spec_matches_schema(table_schema, index).map_err(|source| {
        EntityRewriteError::TableSchemaValidation {
            source: Box::new(source),
        }
    })?;
    if source.format != FileFormat::Parquet {
        return Err(invalid_input("source is not Parquet"));
    }
    validate_rewrite_path(&source.path, "source segment")?;
    source.validate_bounds(&index.kind).map_err(|source| {
        EntityRewriteError::SegmentMetadataValidation {
            source: Box::new(source),
        }
    })?;
    let coverage_path = source
        .coverage_path
        .as_deref()
        .ok_or_else(|| invalid_input("source has no committed coverage sidecar"))?;
    validate_rewrite_path(coverage_path, "source coverage")?;

    let needs_alignment = canonical_order
        || policy == MissingColumnPolicy::FillNullableWithNull
        || table_schema.has_metadata();
    let alignment = if needs_alignment {
        let reader = open_parquet_reader(location.as_ref(), Path::new(&source.path))
            .await
            .map_err(|source| EntityRewriteError::Storage { source })?;
        let builder = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|error| EntityRewriteError::Parquet {
                path: source.path.clone(),
                source: error,
                backtrace: Backtrace::capture(),
            })?;
        let file_schema = builder.schema().clone();
        // The reader's schema describes decoded batches; retain the full footer too.
        let reader = builder
            .build()
            .map_err(|error| EntityRewriteError::Parquet {
                path: source.path.clone(),
                source: error,
                backtrace: Backtrace::capture(),
            })?;
        let alignment = BatchSchemaAlignment::for_historical_segment(
            reader.schema().clone(),
            table_schema,
            index,
            policy,
        )
        .map_err(|error| EntityRewriteError::SegmentSchemaValidation {
            path: source.path.clone(),
            source: Box::new(error),
        })?;
        validate_file_metadata(alignment.output_schema(), &file_schema).map_err(|error| {
            EntityRewriteError::SegmentSchemaValidation {
                path: source.path.clone(),
                source: Box::new(error),
            }
        })?;
        Some(alignment)
    } else {
        let source_schema = logical_schema_from_parquet(location, Path::new(&source.path))
            .await
            .map_err(|source| EntityRewriteError::SegmentInspection { source })?;
        ensure_schema_fields_match_by_name(table_schema, &source_schema, index).map_err(
            |error| EntityRewriteError::SegmentSchemaValidation {
                path: source.path.clone(),
                source: Box::new(error),
            },
        )?;
        None
    };

    let null_index_bounds = matches!(
        source.entity_layout,
        SegmentEntityLayout::Single(_) | SegmentEntityLayout::Sorted { .. }
    )
    .then_some(source);
    let (actual_meta, report) =
        inspect_segment(location, Path::new(&source.path), index, null_index_bounds)
            .await
            .map_err(|source| EntityRewriteError::SegmentInspection { source })?;
    let file_size_matches = source
        .file_size
        .is_none_or(|expected| actual_meta.file_size == Some(expected));
    if actual_meta.index_min != source.index_min
        || actual_meta.index_max != source.index_max
        || actual_meta.row_count
            != source
                .deletion_vector
                .as_ref()
                .map_or(source.row_count, |v| v.physical_row_count)
        || !file_size_matches
    {
        return Err(invalid_input(format!(
            "source metadata does not match the committed Parquet file at {}",
            source.path
        )));
    }

    Ok((alignment, report.file_size_bytes))
}

async fn read_committed_entity_coverage(
    location: &TableLocation,
    index: &IndexSpec,
    source: &SegmentMeta,
) -> Result<EntityCoverage, EntityRewriteError> {
    if index.entity_columns.is_empty() || source.entity_layout == SegmentEntityLayout::NotApplicable
    {
        return Err(invalid_input("expected an entity-indexed source"));
    }
    let coverage_path = source
        .coverage_path
        .as_deref()
        .ok_or_else(|| invalid_input("missing source coverage path"))?;
    let committed_coverage = read_entity_coverage_sidecar(location, Path::new(coverage_path))
        .await
        .map_err(|source| EntityRewriteError::CoverageSidecar { source })?;
    if !source
        .entity_layout
        .matches_entity_coverage(&committed_coverage)
    {
        return Err(invalid_input(
            "source coverage disagrees with its entity layout",
        ));
    }
    for (identity, _) in committed_coverage.iter() {
        if identity.components().len() != index.entity_columns.len() {
            return Err(invalid_input(format!(
                "source identity {identity:?} has {} components, expected {}",
                identity.components().len(),
                index.entity_columns.len()
            )));
        }
    }

    Ok(committed_coverage)
}

pub(crate) struct PreparedEntitySource<'a> {
    pub(crate) source: &'a SegmentMeta,
    pub(crate) coverage: EntityCoverage,
    pub(crate) file_size: u64,
    alignment: Option<BatchSchemaAlignment>,
}

pub(crate) async fn prepare_entity_source<'a>(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &'a SegmentMeta,
    policy: MissingColumnPolicy,
    canonical_order: bool,
) -> Result<PreparedEntitySource<'a>, EntityRewriteError> {
    let (alignment, file_size) = validate_source_file(
        location,
        table_schema,
        index,
        source,
        policy,
        canonical_order,
    )
    .await?;
    let coverage = read_committed_entity_coverage(location, index, source).await?;
    Ok(PreparedEntitySource {
        source,
        coverage,
        file_size,
        alignment,
    })
}

struct BufferedMixedRows<'a> {
    batches: Vec<RecordBatch>,
    positions: HashMap<&'a EntityIdentity, Vec<(usize, usize)>>,
}

type RewriteBatches<'a> = BoxStream<'a, Result<RecordBatch, EntityRewriteError>>;

impl<'a> BufferedMixedRows<'a> {
    fn new(
        batches: Vec<RecordBatch>,
        identities: impl Iterator<Item = &'a EntityIdentity>,
        source_path: &str,
        index: &IndexSpec,
    ) -> Result<Self, EntityRewriteError> {
        let mut positions: HashMap<_, Vec<_>> = identities.map(|key| (key, Vec::new())).collect();
        for (batch_index, batch) in batches.iter().enumerate() {
            let entities = entity_arrays(batch, source_path, &index.entity_columns)
                .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
            for row in 0..batch.num_rows() {
                let identity = entity_identity_at(&entities, row, source_path)
                    .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
                positions
                    .get_mut(&identity)
                    .ok_or_else(|| {
                        invalid_input("source row has no committed entity in this partition")
                    })?
                    .push((batch_index, row));
            }
        }
        Ok(Self { batches, positions })
    }

    fn sorted_entity_batch(
        &self,
        identity: &EntityIdentity,
        index_column: &str,
        path: &str,
    ) -> Result<RecordBatch, EntityRewriteError> {
        let positions = &self.positions[identity];
        if positions.is_empty() {
            return Err(invalid_input("buffered entity has no rows to sort"));
        }
        let mut batches = Vec::new();
        let mut local_positions = Vec::with_capacity(positions.len());
        for rows in positions.chunk_by(|left, right| left.0 == right.0) {
            let local_batch = batches.len();
            batches.push(&self.batches[rows[0].0]);
            local_positions.extend(rows.iter().map(|&(_, row)| (local_batch, row)));
        }
        let batch = sort::gather_rows(&batches, &local_positions, path)?;
        sort::sort_batch(&batch, index_column, path)
    }
}

fn take_rewrite_rows(
    batch: &RecordBatch,
    rows: impl Iterator<Item = u32>,
    path: &str,
) -> Result<RecordBatch, EntityRewriteError> {
    let indices = UInt32Array::from_iter_values(rows);
    take_record_batch(batch, &indices).map_err(|source| EntityRewriteError::Arrow {
        path: path.to_owned(),
        source,
        backtrace: Backtrace::capture(),
    })
}

async fn buffer_rewrite_batches(
    input: &mut RewriteBatches<'_>,
    cache_bytes: usize,
) -> Result<(Vec<RecordBatch>, bool), EntityRewriteError> {
    let mut batches = Vec::new();
    let mut bytes = 0usize;
    while let Some(batch) = input.next().await {
        let batch = batch?;
        bytes = bytes
            .saturating_add(batch.get_array_memory_size())
            .saturating_add(batch.num_rows().saturating_mul(CACHE_BYTES_PER_ROW));
        batches.push(batch);
        if bytes > cache_bytes {
            return Ok((batches, false));
        }
    }
    Ok((batches, true))
}

async fn inspect_replacement(
    location: &TableLocation,
    output: &Path,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    written: u64,
    null_index_bounds: Option<&SegmentMeta>,
) -> Result<SegmentMeta, EntityRewriteError> {
    let schema = logical_schema_from_parquet(location, output)
        .await
        .map_err(|source| EntityRewriteError::SegmentInspection { source })?;
    ensure_schema_fields_match_by_name(table_schema, &schema, index).map_err(|source| {
        EntityRewriteError::SegmentSchemaValidation {
            path: output.display().to_string(),
            source: Box::new(source),
        }
    })?;
    let (meta, _) = inspect_segment(location, output, index, null_index_bounds)
        .await
        .map_err(|source| EntityRewriteError::SegmentInspection { source })?;
    if written == 0 || meta.row_count != written {
        return Err(invalid_output(format!(
            "replacement {} contains {} rows after writing {written}",
            output.display(),
            meta.row_count
        )));
    }
    Ok(meta)
}

fn checked_source_batches<'a>(
    batches: impl Stream<Item = Result<RecordBatch, EntityRewriteError>> + Send + 'a,
    prepared: &'a PreparedEntitySource<'_>,
    index: &'a IndexSpec,
) -> RewriteBatches<'a> {
    stream::try_unfold(
        (
            batches.boxed(),
            prepared.source.row_count,
            EntityCoverageAccumulator::default(),
        ),
        move |(mut batches, remaining, mut coverage)| async move {
            let Some(batch) = batches.try_next().await? else {
                if remaining != 0 {
                    return Err(invalid_input(format!(
                        "decoded too few rows from {}",
                        prepared.source.path
                    )));
                }
                if coverage.finish() != prepared.coverage {
                    return Err(invalid_input(format!(
                        "committed source coverage does not match the source Parquet rows at {}",
                        prepared.source.path
                    )));
                }
                return Ok(None);
            };
            let remaining = remaining
                .checked_sub(batch.num_rows() as u64)
                .ok_or_else(|| {
                    invalid_input(format!(
                        "decoded too many rows from {}",
                        prepared.source.path
                    ))
                })?;
            coverage
                .add_batch(&batch, &prepared.source.path, index)
                .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
            let batch =
                align_rewrite_batch(batch, prepared.alignment.as_ref(), &prepared.source.path)?;
            tokio::task::yield_now().await;
            Ok(Some((batch, (batches, remaining, coverage))))
        },
    )
    .boxed()
}

pub(crate) enum RewriteTarget<'a> {
    Single(usize),
    Sorted {
        target_bytes: usize,
        dedicated_entities: HashSet<&'a EntityIdentity>,
    },
}

pub(crate) async fn stage_entity_rewrite(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    sources: &[PreparedEntitySource<'_>],
    created_paths: &mut RewriteFileGuards,
    target: RewriteTarget<'_>,
) -> Result<StagedEntityRewrite, EntityRewriteError> {
    rewrite_sources::<MIXED_BATCH_CACHE_BYTES>(
        location,
        table_schema,
        index,
        sources,
        Uuid::new_v4(),
        created_paths,
        target,
    )
    .await
}

fn source_coverage_overlaps(accumulated: &EntityCoverage, source: &EntityCoverage) -> bool {
    source.iter().any(|(identity, coverage)| {
        let Some(previous) = accumulated.get(identity) else {
            return false;
        };
        let source = coverage.present();
        let Some((first, last)) = source.min().zip(source.max()) else {
            return false;
        };
        let previous = previous.present();
        // Seek into the accumulated keys so small sources need not scan the history.
        let mut candidates = previous.iter();
        candidates.advance_to(first);
        candidates.next().is_some_and(|key| key <= last)
            && source.iter().any(|key| previous.contains(key))
    })
}

async fn rewrite_sources<const CACHE_BYTES: usize>(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    sources: &[PreparedEntitySource<'_>],
    attempt_id: Uuid,
    created_paths: &mut RewriteFileGuards,
    target: RewriteTarget<'_>,
) -> Result<StagedEntityRewrite, EntityRewriteError> {
    let (target_bytes, pack_entities, dedicated_entities) = match target {
        RewriteTarget::Single(bytes) => (bytes, false, HashSet::new()),
        RewriteTarget::Sorted {
            target_bytes,
            dedicated_entities,
        } => (target_bytes, true, dedicated_entities),
    };
    let (first, rest) = sources
        .split_first()
        .ok_or_else(|| invalid_input("no rewrite sources"))?;
    let first_source = first.source;
    let mut source_coverage = EntityCoverage::empty();
    let mut rows_read = 0u64;
    for prepared in sources {
        if source_coverage_overlaps(&source_coverage, &prepared.coverage) {
            return Err(invalid_input("overlapping source coverage"));
        }
        source_coverage.union_inplace(&prepared.coverage);
        rows_read = rows_read
            .checked_add(prepared.source.row_count)
            .ok_or_else(|| invalid_input("rows-read counter overflow"))?;
    }

    let (schema, first_batches) =
        visible_rewrite_batches(location, first_source, first.alignment.as_ref()).await?;
    let other_batches = stream::iter(rest)
        .then(|prepared| async move {
            let (_, batches) =
                visible_rewrite_batches(location, prepared.source, prepared.alignment.as_ref())
                    .await?;
            Ok(checked_source_batches(batches, prepared, index))
        })
        .try_flatten();
    let mut input = checked_source_batches(first_batches, first, index)
        .chain(other_batches)
        .boxed();
    let (prefix, fits) = if rows_read > (CACHE_BYTES / CACHE_BYTES_PER_ROW) as u64 {
        (Vec::new(), false)
    } else {
        buffer_rewrite_batches(&mut input, CACHE_BYTES).await?
    };

    let mut output = spill::EntityOutputs {
        location,
        source_path: &first_source.path,
        index,
        schema: &schema,
        attempt_id,
        created_paths,
        identities: source_coverage.identity_count(),
        target_bytes,
        pack_entities,
        dedicated_entities,
        open_pack: None,
    };
    let mut files = if fits {
        drop(input);
        let buffered = BufferedMixedRows::new(
            prefix,
            source_coverage.iter().map(|(key, _)| key),
            &first_source.path,
            index,
        )?;
        let mut files = Vec::with_capacity(source_coverage.identity_count());
        for (ordinal, (identity, _)) in source_coverage.iter().enumerate() {
            output
                .write_buffered(ordinal, identity, &buffered, &mut files)
                .await?;
        }
        output.finish_pack(&mut files).await?;
        files
    } else {
        output
            .stage(prefix, input, &source_coverage, CACHE_BYTES)
            .await?
    };

    files.sort_by_key(|file| file.entities.start);
    let expected: Vec<_> = source_coverage.iter().collect();
    let mut replacements = Vec::with_capacity(files.len());
    let mut rows_written = 0u64;
    let mut current_entity = 0;
    let mut output_intervals = Coverage::empty();
    let mut previous_end = 0;
    let coverage_mismatch =
        || invalid_output("replacement coverage union does not equal committed source coverage");
    for file in files {
        let data_path = file.path;
        rows_written = rows_written
            .checked_add(file.rows)
            .ok_or_else(|| invalid_output("rows-written counter overflow"))?;
        let mut meta = inspect_replacement(
            location,
            Path::new(&data_path),
            table_schema,
            index,
            file.rows,
            Some(first_source),
        )
        .await?;
        let coverage = compute_segment_entity_coverage(location, Path::new(&data_path), index)
            .await
            .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
        let entities = &expected[file.entities.clone()];
        if coverage.identity_count() != entities.len() || entities.is_empty() {
            return Err(invalid_output(format!(
                "replacement {data_path} contains an unexpected entity"
            )));
        }
        for (ordinal, ((identity, _), (actual, intervals))) in file
            .entities
            .clone()
            .zip(entities.iter().zip(coverage.iter()))
        {
            if *identity != actual {
                return Err(invalid_output(format!(
                    "replacement {data_path} contains an unexpected entity"
                )));
            }
            if ordinal != current_entity {
                if ordinal != current_entity + 1 || &output_intervals != expected[current_entity].1
                {
                    return Err(coverage_mismatch());
                }
                current_entity = ordinal;
                output_intervals = Coverage::empty();
            }
            output_intervals.union_inplace(intervals);
        }
        let coverage_attempt = if file.entities.start < previous_end {
            Uuid::new_v4()
        } else {
            attempt_id
        };
        previous_end = file.entities.end;
        let coverage_bytes = entity_coverage_to_bytes(&coverage)
            .map_err(|source| EntityRewriteError::CoverageSerialization { source })?;
        let coverage_id = coverage_file_id_for_attempt(
            &segment_entity_coverage_id_v1(index, &coverage_bytes),
            &coverage_attempt,
        );
        let coverage_path = segment_coverage_key(&coverage_id).map_err(|source| {
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Layout {
                    source,
                    backtrace: Backtrace::capture(),
                },
            }
        })?;
        let mut guard =
            FileCleanupGuard::new_disarmed(location.as_ref(), Path::new(&coverage_path))
                .map_err(|source| EntityRewriteError::Storage { source })?;
        let sidecar_write =
            write_coverage_sidecar_new_bytes(location, Path::new(&coverage_path), &coverage_bytes)
                .await;
        if let Err(source) = sidecar_write {
            if source.storage_cleanup_failed() {
                guard.arm();
                created_paths.push((coverage_path, guard));
            }
            return Err(EntityRewriteError::CoverageSidecar { source });
        }
        guard.arm();
        created_paths.push((coverage_path.clone(), guard));
        let persisted_coverage = read_entity_coverage_sidecar(location, Path::new(&coverage_path))
            .await
            .map_err(|source| EntityRewriteError::CoverageSidecar { source })?;
        if persisted_coverage != coverage {
            return Err(invalid_output(format!(
                "replacement sidecar {coverage_path} does not match derived coverage"
            )));
        }

        let entity_min = entities[0].0.clone();
        meta.entity_layout = if entities.len() == 1 {
            SegmentEntityLayout::Single(entity_min.clone())
        } else {
            SegmentEntityLayout::Sorted {
                entity_min: Box::new(entity_min.clone()),
                entity_max: Box::new(entities[entities.len() - 1].0.clone()),
            }
        };
        meta.coverage_path = Some(coverage_path);
        replacements.push(StagedEntityReplacement {
            #[cfg(test)]
            identity: entity_min,
            meta,
            #[cfg(test)]
            coverage,
        });
    }
    if current_entity + 1 != expected.len() || &output_intervals != expected[current_entity].1 {
        return Err(coverage_mismatch());
    }

    if rows_written != rows_read {
        return Err(invalid_output(format!(
            "wrote {rows_written} rows from {rows_read} source rows"
        )));
    }
    Ok(StagedEntityRewrite {
        #[cfg(test)]
        source_path: first_source.path.clone(),
        replacements,
        #[cfg(test)]
        rows_read,
        #[cfg(test)]
        rows_written,
        materialized_identities: expected
            .into_iter()
            .map(|(identity, _)| identity.clone())
            .collect(),
    })
}

#[cfg(test)]
async fn rewrite_inner<const CACHE_BYTES: usize>(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &SegmentMeta,
    attempt_id: Uuid,
    created_paths: &mut RewriteFileGuards,
    policy: MissingColumnPolicy,
) -> Result<StagedEntityRewrite, EntityRewriteError> {
    if source.entity_layout != SegmentEntityLayout::Mixed {
        return Err(invalid_input("expected a mixed-entity source"));
    }
    let prepared =
        prepare_entity_source(location, table_schema, index, source, policy, false).await?;
    rewrite_sources::<CACHE_BYTES>(
        location,
        table_schema,
        index,
        &[prepared],
        attempt_id,
        created_paths,
        RewriteTarget::Single(ENTITY_REWRITE_TARGET_BYTES),
    )
    .await
}

#[cfg(test)]
async fn rewrite_with_attempt_id(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &SegmentMeta,
    attempt_id: Uuid,
    policy: MissingColumnPolicy,
) -> Result<(StagedEntityRewrite, RewriteFileGuards), EntityRewriteError> {
    let mut created_paths = Vec::new();
    match rewrite_inner::<MIXED_BATCH_CACHE_BYTES>(
        location,
        table_schema,
        index,
        source,
        attempt_id,
        &mut created_paths,
        policy,
    )
    .await
    {
        Ok(rewrite) => Ok((rewrite, created_paths)),
        Err(source) => {
            let cleanup_errors = cleanup_rewrite_files(&mut created_paths);
            if cleanup_errors.is_empty() {
                Err(source)
            } else {
                Err(EntityRewriteError::Cleanup {
                    source: Box::new(source),
                    cleanup_errors,
                })
            }
        }
    }
}

/// Rewrite one committed mixed Parquet segment into verified staged
/// single-entity replacements without changing table state.
///
/// This implementation reuses decoded batches within a memory budget and
/// partitions oversized sources on disk before writing single-entity files.
/// With the reserved nullable-column policy, historical inputs are aligned by
/// name without casts and every replacement has the current canonical schema.
/// The caller must pass its table's policy after protocol compatibility checks.
///
/// # Errors
///
/// Returns [`EntityRewriteError`] when input validation, reading, writing,
/// output verification, sidecar creation, or pre-return cleanup fails.
#[cfg(test)]
pub(crate) async fn rewrite_mixed_parquet_segment(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &SegmentMeta,
    policy: MissingColumnPolicy,
) -> Result<(StagedEntityRewrite, RewriteFileGuards), EntityRewriteError> {
    rewrite_with_attempt_id(
        location,
        table_schema,
        index,
        source,
        Uuid::new_v4(),
        policy,
    )
    .await
}

pub(crate) fn is_sorted_rewrite_output(source: &SegmentMeta) -> bool {
    Path::new(&source.path).starts_with(SORTED_ENTITY_REWRITE_DATA_DIR)
}

/// A mask can leave only one entity, losing the Sorted layout tag. Preserve
/// that history across one-for-one rewrites without suppressing repacking.
pub(crate) fn has_sorted_history(source: &SegmentMeta) -> bool {
    matches!(source.entity_layout, SegmentEntityLayout::Sorted { .. })
        || is_sorted_rewrite_output(source)
        || Path::new(&source.path).starts_with(SORTED_MAINTENANCE_DATA_DIR)
}

/// Write a one-for-one replacement that shares the immutable coverage sidecar.
/// The caller owns any paths added to `created_paths`, including on failure.
pub(crate) async fn rewrite_masked_segment(
    location: &TableLocation,
    table_schema: &LogicalSchema,
    index: &IndexSpec,
    source: &SegmentMeta,
    policy: MissingColumnPolicy,
    created_paths: &mut RewriteFileGuards,
    materialized: &mut HashSet<EntityIdentity>,
) -> Result<SegmentMeta, EntityRewriteError> {
    let (alignment, _) =
        validate_source_file(location, table_schema, index, source, policy, false).await?;
    let directory = if has_sorted_history(source) {
        SORTED_MAINTENANCE_DATA_DIR
    } else {
        ENTITY_REWRITE_DATA_DIR
    };
    let path = format!("{directory}/{}/0000000000.parquet", Uuid::new_v4());
    let (schema, batches) = visible_rewrite_batches(location, source, alignment.as_ref()).await?;
    let mut batches = batches
        .and_then(|batch| {
            futures::future::ready(align_rewrite_batch(batch, alignment.as_ref(), &source.path))
        })
        .boxed();
    let written =
        write_rewrite_batches(location, &path, created_paths, schema, &mut batches, None).await?;
    let output = Path::new(&path);
    if written != source.row_count {
        return Err(invalid_output(format!(
            "replacement {path} wrote {written} rows, expected {}",
            source.row_count
        )));
    }
    let mut meta =
        inspect_replacement(location, output, table_schema, index, written, Some(source)).await?;
    let coverage_path = source
        .coverage_path
        .as_deref()
        .ok_or_else(|| invalid_input("missing source coverage path"))?;
    let coverage_path = Path::new(coverage_path);
    let matches = match &source.entity_layout {
        SegmentEntityLayout::NotApplicable if index.entity_columns.is_empty() => {
            let coverage = compute_segment_coverage(location, output, index)
                .await
                .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
            coverage
                == read_coverage_sidecar(location, coverage_path)
                    .await
                    .map_err(|source| EntityRewriteError::CoverageSidecar { source })?
        }
        SegmentEntityLayout::Single(_) | SegmentEntityLayout::Sorted { .. }
            if !index.entity_columns.is_empty() =>
        {
            let coverage = compute_segment_entity_coverage(location, output, index)
                .await
                .map_err(|source| EntityRewriteError::CoverageInspection { source })?;
            let matches = source.entity_layout.matches_entity_coverage(&coverage)
                && coverage
                    == read_entity_coverage_sidecar(location, coverage_path)
                        .await
                        .map_err(|source| EntityRewriteError::CoverageSidecar { source })?;
            if matches {
                materialized.extend(coverage.iter().map(|(identity, _)| identity.clone()));
            }
            matches
        }
        _ => {
            return Err(invalid_input(
                "unexpected entity layout for a one-for-one rewrite",
            ));
        }
    };
    if !matches {
        return Err(invalid_output(format!(
            "replacement {path} differs from the committed live coverage"
        )));
    }
    meta.coverage_path.clone_from(&source.coverage_path);
    meta.entity_layout.clone_from(&source.entity_layout);
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;
    use std::{
        collections::{BTreeMap, HashSet},
        fs::File,
        sync::Arc,
    };

    use arrow::{
        array::{
            ArrayRef, BooleanBuilder, Float64Array, Int64Array, StringArray, StructArray,
            TimestampMillisecondArray,
        },
        compute::filter_record_batch,
        datatypes::{DataType, Field, Fields, Schema, TimeUnit},
        record_batch::RecordBatch,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use snafu::ErrorCompat;
    use tempfile::TempDir;

    use crate::{
        coverage::{
            EntityValue, io::write_coverage_sidecar_new_bytes, serde::entity_coverage_to_bytes,
        },
        formats::parquet::segment_meta::segment_meta_from_parquet,
        metadata::index::{IndexKind, TimeIndexGranularity},
        storage::normalize_relative_storage_path,
        table::test_util::{make_table_meta_with_unit, write_arrow_parquet_with_unit},
        transaction_log::TableKind,
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn invalid_rewrite_path_preserves_storage_source_and_backtrace() {
        let error = validate_rewrite_path("../outside.parquet", "source segment")
            .expect_err("parent traversal must fail");
        let storage = error
            .source()
            .and_then(|source| source.downcast_ref::<Box<StorageError>>())
            .map(Box::as_ref)
            .expect("storage source");

        assert!(matches!(error, EntityRewriteError::InvalidPath { .. }));
        assert!(std::ptr::eq(
            ErrorCompat::backtrace(&error).expect("rewrite backtrace"),
            ErrorCompat::backtrace(storage).expect("storage backtrace")
        ));
    }

    fn read_rows(path: &Path) -> TestResult<Vec<(i64, String, f64)>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
        let mut rows = Vec::new();
        for batch in reader {
            let batch = batch?;
            let timestamps = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("timestamp column");
            let symbols = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("symbol column");
            let prices = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("price column");
            for row in 0..batch.num_rows() {
                rows.push((
                    timestamps.value(row),
                    symbols.value(row).to_string(),
                    prices.value(row),
                ));
            }
        }
        Ok(rows)
    }

    fn read_batch(path: &Path) -> TestResult<RecordBatch> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        let schema = builder.schema().clone();
        let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
        Ok(arrow_select::concat::concat_batches(&schema, &batches)?)
    }

    struct RewriteFixture {
        temp: TempDir,
        location: TableLocation,
        table_schema: LogicalSchema,
        index: IndexSpec,
        source: SegmentMeta,
        source_coverage: EntityCoverage,
    }

    async fn rewrite_fixture() -> TestResult<RewriteFixture> {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let source_path = "data/failure-source.parquet";
        write_arrow_parquet_with_unit(
            &temp.path().join(source_path),
            TimeUnit::Millisecond,
            &[Some(1_000), Some(2_000), Some(61_000), Some(62_000)],
            &["A", "B", "A", "B"],
            &[10.0, 20.0, 11.0, 21.0],
        )?;
        let table_meta = make_table_meta_with_unit(
            crate::metadata::logical_schema::LogicalTimestampUnit::Millis,
        );
        let TableKind::TimeSeries(index) = table_meta.kind else {
            unreachable!("test metadata is time-series");
        };
        let table_schema = table_meta.logical_schema.expect("test table schema");
        let source_coverage =
            compute_segment_entity_coverage(&location, Path::new(source_path), &index).await?;
        let source_coverage_path = "_coverage/segments/failure-source.roar";
        write_coverage_sidecar_new_bytes(
            &location,
            Path::new(source_coverage_path),
            &entity_coverage_to_bytes(&source_coverage)?,
        )
        .await?;
        let (mut source, _) =
            segment_meta_from_parquet(&location, Path::new(source_path), &index).await?;
        source.entity_layout = SegmentEntityLayout::Mixed;
        source.coverage_path = Some(source_coverage_path.to_string());
        Ok(RewriteFixture {
            temp,
            location,
            table_schema,
            index,
            source,
            source_coverage,
        })
    }

    #[tokio::test]
    async fn buffered_sort_remaps_nonconsecutive_source_batches() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let batch = read_batch(&fixture.temp.path().join(&fixture.source.path))?;
        let buffered = BufferedMixedRows::new(
            vec![batch.slice(2, 1), batch.slice(1, 1), batch.slice(0, 1)],
            fixture.source_coverage.iter().map(|(identity, _)| identity),
            &fixture.source.path,
            &fixture.index,
        )?;
        let a = EntityIdentity::try_new(vec![EntityValue::from("A")])?;
        let sorted =
            buffered.sorted_entity_batch(&a, &fixture.index.column, &fixture.source.path)?;
        let expected = arrow::compute::concat_batches(
            &batch.schema(),
            [&batch.slice(0, 1), &batch.slice(2, 1)],
        )?;
        assert_eq!(sorted, expected);
        Ok(())
    }

    #[test]
    fn overlap_checks_exact_keys_in_sparse_source_ranges() -> TestResult {
        let identity = EntityIdentity::try_new(vec![EntityValue::from("A")])?;
        let with_keys = |keys: &[u64]| {
            let mut coverage = EntityCoverage::empty();
            coverage.union_coverage(identity.clone(), keys.iter().copied().collect());
            coverage
        };
        let far = 1_u64 << 50;
        let accumulated = with_keys(&[0, far + 1, u64::MAX]);
        assert!(!source_coverage_overlaps(&accumulated, &with_keys(&[])));
        assert!(!source_coverage_overlaps(
            &accumulated,
            &with_keys(&[far, far + 2])
        ));
        assert!(source_coverage_overlaps(
            &accumulated,
            &with_keys(&[far, far + 1, u64::MAX])
        ));
        Ok(())
    }

    fn staged_data_path(attempt_id: Uuid, ordinal: usize) -> String {
        format!("{ENTITY_REWRITE_DATA_DIR}/{attempt_id}/{ordinal:010}.parquet")
    }

    fn staged_coverage_path(
        fixture: &RewriteFixture,
        attempt_id: Uuid,
        ordinal: usize,
    ) -> TestResult<String> {
        let (identity, coverage) = fixture
            .source_coverage
            .iter()
            .nth(ordinal)
            .expect("fixture identity");
        let mut output_coverage = EntityCoverage::empty();
        output_coverage.union_coverage(identity.clone(), coverage.clone());
        let bytes = entity_coverage_to_bytes(&output_coverage)?;
        let coverage_id = coverage_file_id_for_attempt(
            &segment_entity_coverage_id_v1(&fixture.index, &bytes),
            &attempt_id,
        );
        Ok(segment_coverage_key(&coverage_id)?)
    }

    fn write_sentinel(root: &Path, path: &str) -> TestResult<Vec<u8>> {
        let bytes = b"preexisting-object".to_vec();
        let absolute = root.join(path);
        std::fs::create_dir_all(absolute.parent().expect("object parent"))?;
        std::fs::write(absolute, &bytes)?;
        Ok(bytes)
    }

    fn assert_nothing_staged(fixture: &RewriteFixture) {
        assert!(!fixture.temp.path().join("data/_staged").exists());
    }

    #[tokio::test]
    async fn evolved_rewrite_materializes_canonical_schema_and_preserves_rows_and_coverage()
    -> TestResult {
        let mut fixture = rewrite_fixture().await?;
        let source_path = fixture.temp.path().join(&fixture.source.path);
        let mut original = read_batch(&source_path)?;
        original
            .schema_metadata_mut()
            .insert("schema_version".into(), "example-v1".into());
        let mut writer =
            ArrowWriter::try_new(File::create(&source_path)?, original.schema(), None)?;
        writer.write(&original)?;
        writer.close()?;
        let original_bytes = std::fs::read(&source_path)?;
        fixture.source.file_size = Some(original_bytes.len() as u64);
        let mut fields = fixture
            .table_schema
            .to_arrow_schema_ref()?
            .fields()
            .to_vec();
        fields.swap(0, 2);
        fields.insert(1, Arc::new(Field::new("score", DataType::Float64, true)));
        fields.push(Arc::new(Field::new(
            "details",
            DataType::Struct(vec![Field::new("label", DataType::Utf8, false)].into()),
            true,
        )));
        let canonical = LogicalSchema::try_from_arrow_schema(&Schema::new(fields))?;

        // The public table gate still rejects this feature. Exercise only the
        // internal staging path against a historical committed source.
        let (rewrite, _guards) = rewrite_mixed_parquet_segment(
            &fixture.location,
            &canonical,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::FillNullableWithNull,
        )
        .await?;
        let mut coverage = EntityCoverage::empty();
        let mut rows = Vec::new();
        for replacement in &rewrite.replacements {
            let batch = read_batch(&fixture.temp.path().join(&replacement.meta.path))?;
            assert_eq!(batch.schema(), canonical.to_arrow_schema_ref()?);
            assert_eq!(
                batch.column_by_name("score").unwrap().null_count(),
                batch.num_rows()
            );
            assert_eq!(
                batch.column_by_name("details").unwrap().null_count(),
                batch.num_rows()
            );
            assert_eq!(
                replacement.meta.entity_layout,
                SegmentEntityLayout::Single(replacement.identity.clone())
            );
            coverage.union_inplace(&replacement.coverage);
            let ts = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let symbol = batch
                .column_by_name("symbol")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let price = batch
                .column_by_name("price")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    ts.value(row),
                    symbol.value(row).to_owned(),
                    price.value(row),
                ));
            }
        }
        rows.sort_by_key(|row| row.0);
        let mut expected = read_rows(&fixture.temp.path().join(&fixture.source.path))?;
        expected.sort_by_key(|row| row.0);
        assert_eq!(rows, expected);
        assert_eq!(coverage, fixture.source_coverage);
        assert_eq!(rewrite.rows_written, original.num_rows() as u64);
        assert_eq!(
            std::fs::read(fixture.temp.path().join(&fixture.source.path))?,
            original_bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn evolved_rewrite_validates_historical_fields_before_staging() -> TestResult {
        for field in [
            Field::new("required", DataType::Boolean, false),
            Field::new("price", DataType::Float32, false),
            Field::new("price", DataType::Float64, true),
        ] {
            let fixture = rewrite_fixture().await?;
            let mut fields = fixture
                .table_schema
                .to_arrow_schema_ref()?
                .fields()
                .to_vec();
            if field.name() == "price" {
                fields.pop();
            }
            fields.push(Arc::new(field));
            let canonical = LogicalSchema::try_from_arrow_schema(&Schema::new(fields))?;
            assert!(matches!(
                rewrite_mixed_parquet_segment(
                    &fixture.location,
                    &canonical,
                    &fixture.index,
                    &fixture.source,
                    MissingColumnPolicy::FillNullableWithNull
                )
                .await,
                Err(EntityRewriteError::SegmentSchemaValidation { .. })
            ));
            assert_nothing_staged(&fixture);
        }
        Ok(())
    }

    #[tokio::test]
    async fn mixed_rewrite_stages_exactly_two_verified_outputs() -> TestResult {
        let fixture = rewrite_fixture().await?;

        let (rewrite, guards) = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await?;

        assert_eq!(rewrite.replacements.len(), 2);
        assert_eq!(rewrite.rows_read, fixture.source.row_count);
        assert_eq!(rewrite.rows_written, fixture.source.row_count);
        assert_eq!(guards.len(), 4);
        let mut output_coverage = EntityCoverage::empty();
        for replacement in &rewrite.replacements {
            assert_eq!(
                replacement.meta.entity_layout,
                SegmentEntityLayout::Single(replacement.identity.clone())
            );
            output_coverage.union_inplace(&replacement.coverage);
        }
        assert_eq!(output_coverage, fixture.source_coverage);
        assert_eq!(
            rewrite.materialized_identities,
            fixture
                .source_coverage
                .iter()
                .map(|(identity, _)| identity.clone())
                .collect::<Vec<_>>()
        );
        Ok(())
    }

    #[tokio::test]
    async fn mixed_rewrite_preserves_visible_rows_when_the_cache_spills() -> TestResult {
        let mut fixture = rewrite_fixture().await?;
        let mask_path = "_coverage/deletions/test.roar";
        let deleted = [1].into_iter().collect();
        let mask = crate::coverage::serde::coverage_to_bytes(&deleted)?;
        crate::storage::write_new(fixture.location.as_ref(), Path::new(mask_path), &mask).await?;
        fixture.source.deletion_vector = Some(crate::metadata::segments::DeletionVector {
            path: mask_path.to_owned(),
            physical_row_count: fixture.source.row_count,
            checksum: blake3::hash(&mask).to_hex().to_string(),
        });
        fixture.source.row_count -= 1;
        let visible = super::super::entity_coverage::compute_selected_entity_coverage(
            &fixture.location,
            Path::new(&fixture.source.path),
            &fixture.index,
            fixture
                .source
                .visible_row_selection(&fixture.location)
                .await?,
        )
        .await?;
        let coverage_path = "_coverage/segments/visible-source.roar";
        write_coverage_sidecar_new_bytes(
            &fixture.location,
            Path::new(coverage_path),
            &entity_coverage_to_bytes(&visible)?,
        )
        .await?;
        fixture.source.coverage_path = Some(coverage_path.to_owned());
        let attempt_id = Uuid::new_v4();
        let mut guards = Vec::new();
        let rewrite = rewrite_inner::<384>(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            &mut guards,
            MissingColumnPolicy::Reject,
        )
        .await?;

        assert_eq!(rewrite.rows_read, fixture.source.row_count);
        assert_eq!(rewrite.rows_written, fixture.source.row_count);
        assert_eq!(guards.len(), 4);
        let attempt_dir = fixture
            .temp
            .path()
            .join(ENTITY_REWRITE_DATA_DIR)
            .join(attempt_id.to_string());
        assert_eq!(
            std::fs::read_dir(attempt_dir)?.count(),
            rewrite.replacements.len()
        );
        let mut actual = Vec::new();
        for replacement in rewrite.replacements {
            actual.extend(read_rows(&fixture.temp.path().join(replacement.meta.path))?);
        }
        actual.sort_by_key(|row| row.0);
        let mut expected = read_rows(&fixture.temp.path().join(&fixture.source.path))?;
        expected.remove(1);
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn failed_spill_finish_cleans_only_attempt_owned_files() -> TestResult {
        let fixture = rewrite_fixture().await?;
        // The second hash bucket and the first sorted run both use the attempt's guards.
        for output in ["0000000001.ipc", "0000000002.ipc"] {
            let attempt_id = Uuid::new_v4();
            let attempt_dir = fixture
                .temp
                .path()
                .join(ENTITY_REWRITE_DATA_DIR)
                .join(attempt_id.to_string());
            crate::storage::inject_output_finish_failure(attempt_dir.join(output));
            let mut guards = Vec::new();
            let error = rewrite_inner::<0>(
                &fixture.location,
                &fixture.table_schema,
                &fixture.index,
                &fixture.source,
                attempt_id,
                &mut guards,
                MissingColumnPolicy::Reject,
            )
            .await
            .expect_err("spill finish must fail");
            assert!(matches!(
                error,
                EntityRewriteError::Storage {
                    source: StorageError::OtherIo { .. }
                }
            ));
            assert!(cleanup_rewrite_files(&mut guards).is_empty());
            assert!(!attempt_dir.exists());
        }
        assert!(fixture.temp.path().join(&fixture.source.path).exists());
        Ok(())
    }

    #[tokio::test]
    async fn a_large_entity_keeps_every_shard_separate_from_its_neighbors() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let path = "data/large-entity.parquet";
        let count = INSPECTION_BATCH_SIZE * 2 + 31;
        let mut times: Vec<_> = (0..count)
            .rev()
            .map(|row| Some(row as i64 * 60_000))
            .collect();
        let mut symbols = vec!["B"; count];
        let mut prices: Vec<_> = (0..count)
            .rev()
            .map(|row| {
                (row as u64)
                    .wrapping_mul(0x9e3779b97f4a7c15)
                    .rotate_left(17) as f64
            })
            .collect();
        for symbol in ["D", "AA", "C", "A"] {
            times.push(Some(0));
            symbols.push(symbol);
            prices.push(1.0);
        }
        write_arrow_parquet_with_unit(
            &fixture.temp.path().join(path),
            TimeUnit::Millisecond,
            &times,
            &symbols,
            &prices,
        )?;
        let coverage =
            compute_segment_entity_coverage(&fixture.location, Path::new(path), &fixture.index)
                .await?;
        let sidecar = "_coverage/segments/large-entity.roar";
        write_coverage_sidecar_new_bytes(
            &fixture.location,
            Path::new(sidecar),
            &entity_coverage_to_bytes(&coverage)?,
        )
        .await?;
        let (mut meta, _) =
            segment_meta_from_parquet(&fixture.location, Path::new(path), &fixture.index).await?;
        meta.entity_layout = SegmentEntityLayout::Mixed;
        meta.coverage_path = Some(sidecar.into());
        let prepared = [prepare_entity_source(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &meta,
            MissingColumnPolicy::Reject,
            true,
        )
        .await?];

        let mut expected = read_rows(&fixture.temp.path().join(path))?;
        expected.sort_by(|a, b| (&a.1, a.0).cmp(&(&b.1, b.0)));
        let large = EntityIdentity::try_new(vec!["B".into()])?;
        for (spill, has_full_history) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut guards = Vec::new();
            let attempt = Uuid::new_v4();
            let target = if has_full_history {
                RewriteTarget::Sorted {
                    target_bytes: ENTITY_REWRITE_TARGET_BYTES,
                    dedicated_entities: HashSet::from([&large]),
                }
            } else {
                RewriteTarget::Sorted {
                    target_bytes: 16 * 1024,
                    dedicated_entities: HashSet::new(),
                }
            };
            let rewrite = if spill {
                rewrite_sources::<{ 32 * 1024 }>(
                    &fixture.location,
                    &fixture.table_schema,
                    &fixture.index,
                    &prepared,
                    attempt,
                    &mut guards,
                    target,
                )
                .await?
            } else {
                rewrite_sources::<MIXED_BATCH_CACHE_BYTES>(
                    &fixture.location,
                    &fixture.table_schema,
                    &fixture.index,
                    &prepared,
                    attempt,
                    &mut guards,
                    target,
                )
                .await?
            };
            let mut actual = Vec::new();
            let mut large_files = 0;
            let mut shared_files = 0;
            for replacement in &rewrite.replacements {
                let rows = read_rows(&fixture.temp.path().join(&replacement.meta.path))?;
                if rows.iter().any(|(_, symbol, _)| symbol == "B") {
                    assert!(rows.iter().all(|(_, symbol, _)| symbol == "B"));
                    assert_eq!(
                        replacement.meta.entity_layout,
                        SegmentEntityLayout::Single(large.clone())
                    );
                    large_files += 1;
                } else {
                    assert!(matches!(
                        replacement.meta.entity_layout,
                        SegmentEntityLayout::Sorted { .. }
                    ));
                    shared_files += 1;
                }
                actual.extend(rows);
            }
            if has_full_history {
                assert_eq!(large_files, 1);
            } else {
                assert!(large_files > 1);
            }
            assert_eq!(shared_files, 2);
            assert_eq!(actual, expected);
            assert_eq!(guards.len(), 2 * rewrite.replacements.len());
        }
        Ok(())
    }

    #[tokio::test]
    async fn oversized_entities_sort_across_interleaved_sources() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let mut sources = Vec::new();
        let mut expected = BTreeMap::new();
        for source in 0..5 {
            let early = source * 60_000 + 1_000;
            let late = early + 300_000;
            let mut times = vec![Some(late), Some(early), Some(early + 1_000)];
            let mut symbols = vec!["A", "A", "B"];
            let mut prices = vec![
                (10 + source) as f64,
                (20 + source) as f64,
                (30 + source) as f64,
            ];
            if source == 2 {
                times.push(None);
                symbols.push("A");
                prices.push(42.0);
            }
            if source == 4 {
                for symbol in ["C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M"] {
                    times.push(Some(early));
                    symbols.push(symbol);
                    prices.push(50.0);
                }
            }
            for ((time, symbol), price) in times.iter().zip(&symbols).zip(&prices) {
                expected
                    .entry((*symbol).to_owned())
                    .or_insert_with(Vec::new)
                    .push((*time, *price));
            }

            let path = format!("data/interleaved-{source}.parquet");
            write_arrow_parquet_with_unit(
                &fixture.temp.path().join(&path),
                TimeUnit::Millisecond,
                &times,
                &symbols,
                &prices,
            )?;
            let coverage = compute_segment_entity_coverage(
                &fixture.location,
                Path::new(&path),
                &fixture.index,
            )
            .await?;
            let sidecar = format!("_coverage/segments/interleaved-{source}.roar");
            write_coverage_sidecar_new_bytes(
                &fixture.location,
                Path::new(&sidecar),
                &entity_coverage_to_bytes(&coverage)?,
            )
            .await?;
            let (mut meta, _) =
                segment_meta_from_parquet(&fixture.location, Path::new(&path), &fixture.index)
                    .await?;
            meta.entity_layout = SegmentEntityLayout::Mixed;
            meta.coverage_path = Some(sidecar);
            sources.push(meta);
        }

        let mut prepared = Vec::new();
        for source in &sources {
            prepared.push(
                prepare_entity_source(
                    &fixture.location,
                    &fixture.table_schema,
                    &fixture.index,
                    source,
                    MissingColumnPolicy::Reject,
                    true,
                )
                .await?,
            );
        }
        for rows in expected.values_mut() {
            rows.sort_by_key(|&(time, _)| time);
        }
        for (target, packed, external_sort) in [
            (ENTITY_REWRITE_TARGET_BYTES, false, true),
            (1, false, true),
            (ENTITY_REWRITE_TARGET_BYTES, true, false),
            (ENTITY_REWRITE_TARGET_BYTES, true, true),
            (1, true, true),
        ] {
            let mut guards = Vec::new();
            let attempt_id = Uuid::new_v4();
            let options = if packed {
                RewriteTarget::Sorted {
                    target_bytes: target,
                    dedicated_entities: HashSet::new(),
                }
            } else {
                RewriteTarget::Single(target)
            };
            let rewrite = if !external_sort {
                // Spill the full input, then pack the small ranges into a shared writer.
                rewrite_sources::<3200>(
                    &fixture.location,
                    &fixture.table_schema,
                    &fixture.index,
                    &prepared,
                    attempt_id,
                    &mut guards,
                    options,
                )
                .await?
            } else {
                // Each source batch becomes its own sorted run with this budget.
                rewrite_sources::<0>(
                    &fixture.location,
                    &fixture.table_schema,
                    &fixture.index,
                    &prepared,
                    attempt_id,
                    &mut guards,
                    options,
                )
                .await?
            };
            let outputs = rewrite.replacements.len();
            assert_eq!((rewrite.rows_read, rewrite.rows_written), (27, 27));
            if packed && target > 1 {
                assert_eq!(outputs, 1);
            } else if target == 1 {
                assert!(outputs > expected.len());
            } else {
                assert_eq!(outputs, expected.len());
            }
            assert_eq!(guards.len(), 2 * outputs);
            let attempt = fixture
                .temp
                .path()
                .join(if packed {
                    crate::storage::layout::SORTED_ENTITY_REWRITE_DATA_DIR
                } else {
                    ENTITY_REWRITE_DATA_DIR
                })
                .join(attempt_id.to_string());
            assert_eq!(std::fs::read_dir(attempt)?.count(), outputs);
            let mut actual = BTreeMap::new();
            let mut previous = None;
            for replacement in rewrite.replacements {
                let batch = read_batch(&fixture.temp.path().join(&replacement.meta.path))?;
                let times = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap();
                let symbols = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let prices = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                if !packed {
                    assert!(symbols.iter().all(|value| value == Some(symbols.value(0))));
                }
                for ((symbol, time), price) in symbols.iter().zip(times.iter()).zip(prices.values())
                {
                    let key = (symbol.unwrap().to_owned(), time);
                    assert!(previous.as_ref().is_none_or(|prev| prev <= &key));
                    actual
                        .entry(key.0.clone())
                        .or_insert_with(Vec::new)
                        .push((time, *price));
                    previous = Some(key);
                }
            }
            assert_eq!(actual, expected);
        }

        let (first, rest) = prepared.split_first_mut().unwrap();
        // The aggregate stays correct when two source sidecars are swapped.
        std::mem::swap(&mut first.coverage, &mut rest[0].coverage);
        let attempt_id = Uuid::new_v4();
        let mut guards = Vec::new();
        let error = rewrite_sources::<0>(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &prepared,
            attempt_id,
            &mut guards,
            RewriteTarget::Single(ENTITY_REWRITE_TARGET_BYTES),
        )
        .await
        .expect_err("incorrect per-source coverage must fail despite matching aggregate coverage");
        assert!(
            matches!(error, EntityRewriteError::InvalidInput { reason, .. }
            if reason.contains("committed source coverage does not match"))
        );
        assert!(!guards.is_empty());
        assert!(cleanup_rewrite_files(&mut guards).is_empty());
        assert!(
            !fixture
                .temp
                .path()
                .join(ENTITY_REWRITE_DATA_DIR)
                .join(attempt_id.to_string())
                .exists()
        );
        Ok(())
    }

    #[tokio::test]
    async fn entity_writer_rolls_to_another_final_file_at_target() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let batch = read_batch(&fixture.temp.path().join(&fixture.source.path))?;
        let batches = stream::iter([Ok(batch.slice(0, 1)), Ok(batch.slice(2, 1))]).boxed();
        let mut guards = Vec::new();
        let files = spill::EntityOutputs {
            location: &fixture.location,
            source_path: &fixture.source.path,
            index: &fixture.index,
            schema: &batch.schema(),
            attempt_id: Uuid::new_v4(),
            created_paths: &mut guards,
            identities: fixture.source_coverage.identity_count(),
            target_bytes: 1,
            pack_entities: false,
            dedicated_entities: HashSet::new(),
            open_pack: None,
        }
        .write_entity(0, batches)
        .await?;
        assert_eq!(files.len(), 2);
        let mut rows = Vec::new();
        for file in files {
            assert_eq!(file.rows, 1);
            rows.extend(read_rows(&fixture.temp.path().join(file.path))?);
        }
        assert_eq!(
            rows,
            [
                (1000, "A".to_string(), 10.0),
                (61000, "A".to_string(), 11.0)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn mixed_rewrite_stages_one_bounded_output_per_identity() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let source_path = "data/mixed.parquet";
        let timestamps = [1_000, 2_000, 61_000, 4_000, 62_000, 64_000];
        let symbols = [
            "tenant-secret-b",
            "tenant-secret-a",
            "tenant-secret-b",
            "tenant-secret-c",
            "tenant-secret-a",
            "tenant-secret-c",
        ];
        let prices = [10.0, 20.0, 11.0, 30.0, 21.0, 31.0];
        write_arrow_parquet_with_unit(
            &temp.path().join(source_path),
            TimeUnit::Millisecond,
            &timestamps.map(Some),
            &symbols,
            &prices,
        )?;

        let table_meta = make_table_meta_with_unit(
            crate::metadata::logical_schema::LogicalTimestampUnit::Millis,
        );
        let TableKind::TimeSeries(index) = &table_meta.kind else {
            unreachable!("test metadata is time-series");
        };
        let table_schema = table_meta
            .logical_schema
            .as_ref()
            .expect("test table schema");
        let source_coverage =
            compute_segment_entity_coverage(&location, Path::new(source_path), index).await?;
        assert!(source_coverage.identity_count() > MAX_OPEN_WRITERS);
        let source_coverage_path = "_coverage/segments/source.roar";
        write_coverage_sidecar_new_bytes(
            &location,
            Path::new(source_coverage_path),
            &entity_coverage_to_bytes(&source_coverage)?,
        )
        .await?;
        let (mut source, _) =
            segment_meta_from_parquet(&location, Path::new(source_path), index).await?;
        source.entity_layout = SegmentEntityLayout::Mixed;
        source.coverage_path = Some(source_coverage_path.to_string());
        let source_bytes = std::fs::read(temp.path().join(source_path))?;
        let source_coverage_bytes = std::fs::read(temp.path().join(source_coverage_path))?;

        let (rewrite, guards) = rewrite_mixed_parquet_segment(
            &location,
            table_schema,
            index,
            &source,
            MissingColumnPolicy::Reject,
        )
        .await?;

        assert_eq!(rewrite.source_path, source_path);
        assert_eq!(rewrite.replacements.len(), 3);
        assert_eq!(rewrite.rows_read, source.row_count);
        assert_eq!(rewrite.rows_written, source.row_count);
        assert_eq!(guards.len(), 6);
        assert_eq!(std::fs::read(temp.path().join(source_path))?, source_bytes);
        assert_eq!(
            std::fs::read(temp.path().join(source_coverage_path))?,
            source_coverage_bytes
        );
        let guarded_paths: HashSet<_> = guards.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(guarded_paths.len(), guards.len());
        for &path in &guarded_paths {
            let (canonical, _) = normalize_relative_storage_path(Path::new(path))?;
            assert_eq!(canonical, path);
            for secret in ["tenant-secret-a", "tenant-secret-b", "tenant-secret-c"] {
                assert!(!path.contains(secret));
            }
        }

        let mut actual = BTreeMap::new();
        for replacement in &rewrite.replacements {
            assert_eq!(
                replacement.meta.entity_layout,
                SegmentEntityLayout::Single(replacement.identity.clone())
            );
            assert_eq!(replacement.coverage.identity_count(), 1);
            let sidecar = replacement
                .meta
                .coverage_path
                .as_deref()
                .expect("replacement coverage path");
            assert!(guarded_paths.contains(sidecar));
            assert!(guarded_paths.contains(replacement.meta.path.as_str()));
            assert_eq!(
                read_entity_coverage_sidecar(&location, Path::new(sidecar)).await?,
                replacement.coverage
            );
            actual.insert(
                replacement.identity.components()[0].clone(),
                read_rows(&temp.path().join(&replacement.meta.path))?,
            );
        }

        assert_eq!(
            actual[&EntityValue::from("tenant-secret-a")],
            vec![
                (2_000, "tenant-secret-a".to_string(), 20.0),
                (62_000, "tenant-secret-a".to_string(), 21.0),
            ]
        );
        assert_eq!(
            actual[&EntityValue::from("tenant-secret-b")],
            vec![
                (1_000, "tenant-secret-b".to_string(), 10.0),
                (61_000, "tenant-secret-b".to_string(), 11.0),
            ]
        );
        assert_eq!(
            actual[&EntityValue::from("tenant-secret-c")],
            vec![
                (4_000, "tenant-secret-c".to_string(), 30.0),
                (64_000, "tenant-secret-c".to_string(), 31.0),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_preserves_composite_rows_across_batches_and_row_groups() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let source_path = "data/composite-mixed.parquet";
        std::fs::create_dir_all(temp.path().join("data"))?;

        let row_count = INSPECTION_BATCH_SIZE + 17;
        let regions = (0..row_count)
            .map(|row| if row % 4 < 2 { "eu" } else { "us" })
            .collect::<Vec<_>>();
        let symbols = (0..row_count)
            .map(|row| if row % 2 == 0 { "A" } else { "B" })
            .collect::<Vec<_>>();
        let readings = (0..row_count)
            .map(|row| (row % 5 != 0).then_some(row as i64))
            .collect::<Vec<_>>();
        let notes = (0..row_count)
            .map(|row| (row % 7 != 0).then(|| format!("note-{row}")))
            .collect::<Vec<_>>();
        let payload_fields = Fields::from(vec![
            Arc::new(Field::new("reading", DataType::Int64, true)),
            Arc::new(Field::new("note", DataType::Utf8, true)),
        ]);
        let payload = StructArray::new(
            payload_fields.clone(),
            vec![
                Arc::new(Int64Array::from(readings)) as ArrayRef,
                Arc::new(StringArray::from(notes)) as ArrayRef,
            ],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("payload", DataType::Struct(payload_fields), false),
            Field::new("sequence", DataType::Int64, false),
        ]));
        let source_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(regions)) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    (0..row_count).map(|row| row as i64 * 60_000),
                )),
                Arc::new(StringArray::from(symbols)),
                Arc::new(payload),
                Arc::new(Int64Array::from_iter_values(
                    (0..row_count).map(|row| row as i64),
                )),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(
            File::create(temp.path().join(source_path))?,
            schema,
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(513))
                    .build(),
            ),
        )?;
        writer.write(&source_batch)?;
        writer.close()?;
        assert!(
            ParquetRecordBatchReaderBuilder::try_new(File::open(temp.path().join(source_path))?)?
                .metadata()
                .num_row_groups()
                > 1
        );

        let index = IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["region".to_string(), "symbol".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        };
        let table_schema = logical_schema_from_parquet(&location, Path::new(source_path)).await?;
        let source_coverage =
            compute_segment_entity_coverage(&location, Path::new(source_path), &index).await?;
        let source_coverage_path = "_coverage/segments/composite-source.roar";
        write_coverage_sidecar_new_bytes(
            &location,
            Path::new(source_coverage_path),
            &entity_coverage_to_bytes(&source_coverage)?,
        )
        .await?;
        let (mut source, _) =
            segment_meta_from_parquet(&location, Path::new(source_path), &index).await?;
        source.entity_layout = SegmentEntityLayout::Mixed;
        source.coverage_path = Some(source_coverage_path.to_string());

        let (in_memory, _guards) = rewrite_mixed_parquet_segment(
            &location,
            &table_schema,
            &index,
            &source,
            MissingColumnPolicy::Reject,
        )
        .await?;
        let mut spill_guards = Vec::new();
        let spilled = rewrite_inner::<512>(
            &location,
            &table_schema,
            &index,
            &source,
            Uuid::new_v4(),
            &mut spill_guards,
            MissingColumnPolicy::Reject,
        )
        .await?;
        let mut buffered_spill_guards = Vec::new();
        let buffered_spill = rewrite_inner::<{ 1280 * 1024 }>(
            &location,
            &table_schema,
            &index,
            &source,
            Uuid::new_v4(),
            &mut buffered_spill_guards,
            MissingColumnPolicy::Reject,
        )
        .await?;

        assert_eq!(spill_guards.len(), 8);
        let source_batch = read_batch(&temp.path().join(source_path))?;
        let source_entities = entity_arrays(&source_batch, source_path, &index.entity_columns)?;
        for rewrite in [in_memory, spilled, buffered_spill] {
            assert_eq!(rewrite.replacements.len(), 4);
            assert_eq!(rewrite.rows_read, source.row_count);
            for replacement in rewrite.replacements {
                let mut mask = BooleanBuilder::with_capacity(source_batch.num_rows());
                for row in 0..source_batch.num_rows() {
                    mask.append_value(
                        entity_identity_at(&source_entities, row, source_path)?
                            == replacement.identity,
                    );
                }
                let expected = filter_record_batch(&source_batch, &mask.finish())?;
                let actual = read_batch(&temp.path().join(&replacement.meta.path))?;
                assert_eq!(actual, expected);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_never_overwrites_a_colliding_data_path() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let attempt_id = Uuid::from_u128(1);
        let collision_path = staged_data_path(attempt_id, 0);
        let sentinel = write_sentinel(fixture.temp.path(), &collision_path)?;

        let error = rewrite_with_attempt_id(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("data collision must fail");

        assert!(matches!(
            error,
            EntityRewriteError::Storage {
                source: StorageError::AlreadyExists { .. }
            }
        ));
        assert_eq!(
            std::fs::read(fixture.temp.path().join(collision_path))?,
            sentinel
        );
        Ok(())
    }

    #[tokio::test]
    async fn sidecar_collision_preserves_existing_object_and_cleans_owned_outputs() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let attempt_id = Uuid::from_u128(2);
        let data_paths = [
            staged_data_path(attempt_id, 0),
            staged_data_path(attempt_id, 1),
        ];
        let first_coverage_path = staged_coverage_path(&fixture, attempt_id, 0)?;
        let collision_path = staged_coverage_path(&fixture, attempt_id, 1)?;
        let sentinel = write_sentinel(fixture.temp.path(), &collision_path)?;

        let error = rewrite_with_attempt_id(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("sidecar collision must fail");

        assert!(matches!(
            error,
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Storage {
                    source: StorageError::AlreadyExists { .. }
                }
            }
        ));
        assert_eq!(
            std::fs::read(fixture.temp.path().join(collision_path))?,
            sentinel
        );
        for path in data_paths.iter().chain([&first_coverage_path]) {
            assert!(!fixture.temp.path().join(path).exists(), "{path} leaked");
        }
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_reports_every_failure_without_hiding_primary_error() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let attempt_id = Uuid::from_u128(3);
        let owned_paths = [
            staged_data_path(attempt_id, 0),
            staged_coverage_path(&fixture, attempt_id, 0)?,
            staged_data_path(attempt_id, 1),
        ];
        let collision_path = staged_coverage_path(&fixture, attempt_id, 1)?;
        let sentinel = write_sentinel(fixture.temp.path(), &collision_path)?;
        for path in &owned_paths {
            crate::storage::inject_cleanup_failure(fixture.temp.path().join(path));
        }

        let error = rewrite_with_attempt_id(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("rewrite and cleanup must fail");

        let EntityRewriteError::Cleanup {
            source,
            cleanup_errors,
        } = error
        else {
            panic!("expected cleanup error");
        };
        assert!(matches!(
            *source,
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Storage {
                    source: StorageError::AlreadyExists { .. }
                }
            }
        ));
        assert_eq!(cleanup_errors.len(), owned_paths.len());
        for path in &owned_paths {
            assert!(
                cleanup_errors
                    .iter()
                    .any(|error| error.to_string().replace('\\', "/").contains(path)),
                "cleanup failure omitted {path}"
            );
            assert!(fixture.temp.path().join(path).exists());
        }
        assert_eq!(
            std::fs::read(fixture.temp.path().join(collision_path))?,
            sentinel
        );
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_cleans_a_sidecar_left_by_failed_write_cleanup() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let attempt_id = Uuid::from_u128(4);
        let data_path = staged_data_path(attempt_id, 0);
        let coverage_path = staged_coverage_path(&fixture, attempt_id, 0)?;
        crate::storage::inject_write_new_failure(fixture.temp.path().join(&coverage_path), true);

        let error = rewrite_with_attempt_id(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("sidecar write and its first cleanup must fail");

        assert!(matches!(
            error,
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Storage {
                    source: StorageError::CleanupFailed { .. }
                }
            }
        ));
        assert!(!fixture.temp.path().join(data_path).exists());
        assert!(!fixture.temp.path().join(coverage_path).exists());
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_cleans_completed_outputs_when_a_later_finish_fails() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let attempt_id = Uuid::from_u128(5);
        let owned_paths = [
            staged_data_path(attempt_id, 0),
            staged_coverage_path(&fixture, attempt_id, 0)?,
            staged_data_path(attempt_id, 1),
        ];
        crate::storage::inject_output_finish_failure(fixture.temp.path().join(&owned_paths[2]));

        let error = rewrite_with_attempt_id(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            attempt_id,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("second output finish must fail");

        assert!(matches!(
            error,
            EntityRewriteError::Storage {
                source: StorageError::OtherIo { .. }
            }
        ));
        for path in &owned_paths {
            assert!(!fixture.temp.path().join(path).exists(), "{path} leaked");
        }
        assert!(fixture.temp.path().join(&fixture.source.path).exists());
        assert!(
            fixture
                .temp
                .path()
                .join(
                    fixture
                        .source
                        .coverage_path
                        .as_deref()
                        .expect("source sidecar")
                )
                .exists()
        );
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_read_failure_never_creates_staged_objects() -> TestResult {
        let fixture = rewrite_fixture().await?;
        std::fs::remove_file(fixture.temp.path().join(&fixture.source.path))?;

        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("missing source must fail");

        assert!(matches!(
            error,
            EntityRewriteError::SegmentInspection { .. }
        ));
        assert_nothing_staged(&fixture);
        assert!(
            fixture
                .temp
                .path()
                .join(
                    fixture
                        .source
                        .coverage_path
                        .as_deref()
                        .expect("source sidecar")
                )
                .exists()
        );
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_rejects_wrong_layout_and_missing_pointer_before_staging() -> TestResult {
        let mut fixture = rewrite_fixture().await?;
        let identity = fixture
            .source_coverage
            .iter()
            .next()
            .expect("fixture identity")
            .0
            .clone();
        fixture.source.entity_layout = SegmentEntityLayout::Single(identity);
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("single-entity source must be rejected");
        assert!(matches!(error, EntityRewriteError::InvalidInput { .. }));

        fixture.source.entity_layout = SegmentEntityLayout::Mixed;
        fixture.source.coverage_path = None;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("missing coverage pointer must be rejected");
        assert!(matches!(error, EntityRewriteError::InvalidInput { .. }));
        assert_nothing_staged(&fixture);
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_rejects_stale_metadata_and_schema_before_staging() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let mut stale_source = fixture.source.clone();
        stale_source.row_count += 1;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &stale_source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("stale row count must be rejected");
        assert!(matches!(error, EntityRewriteError::InvalidInput { .. }));

        let mut columns = fixture.table_schema.columns().to_vec();
        columns[2].nullable = true;
        let wrong_schema = LogicalSchema::new(columns)?;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &wrong_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("schema mismatch must be rejected");
        assert!(matches!(
            error,
            EntityRewriteError::SegmentSchemaValidation { .. }
        ));
        assert_nothing_staged(&fixture);
        Ok(())
    }

    #[tokio::test]
    async fn rewrite_rejects_missing_corrupt_and_stale_coverage_before_staging() -> TestResult {
        let fixture = rewrite_fixture().await?;
        let coverage_path = fixture
            .source
            .coverage_path
            .as_deref()
            .expect("fixture coverage path");
        let absolute_coverage_path = fixture.temp.path().join(coverage_path);
        std::fs::remove_file(&absolute_coverage_path)?;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("missing coverage object must fail");
        assert!(matches!(
            error,
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Storage {
                    source: StorageError::NotFound { .. }
                }
            }
        ));

        std::fs::write(&absolute_coverage_path, b"not entity coverage")?;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("corrupt coverage object must fail");
        assert!(matches!(
            error,
            EntityRewriteError::CoverageSidecar {
                source: CoverageSidecarError::Codec { .. }
            }
        ));

        let mut stale_coverage = EntityCoverage::empty();
        for (ordinal, (identity, coverage)) in fixture.source_coverage.iter().enumerate() {
            let coverage = if ordinal == 0 {
                coverage.union(&std::iter::once(u64::MAX).collect())
            } else {
                coverage.clone()
            };
            stale_coverage.union_coverage(identity.clone(), coverage);
        }
        std::fs::write(
            &absolute_coverage_path,
            entity_coverage_to_bytes(&stale_coverage)?,
        )?;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("stale coverage object must fail");
        assert!(matches!(error, EntityRewriteError::InvalidInput { .. }));

        let mut empty_identity_coverage = EntityCoverage::empty();
        for (ordinal, (identity, coverage)) in fixture.source_coverage.iter().enumerate() {
            empty_identity_coverage.union_coverage(
                identity.clone(),
                if ordinal == 0 {
                    crate::coverage::Coverage::empty()
                } else {
                    coverage.clone()
                },
            );
        }
        std::fs::write(
            &absolute_coverage_path,
            entity_coverage_to_bytes(&empty_identity_coverage)?,
        )?;
        let error = rewrite_mixed_parquet_segment(
            &fixture.location,
            &fixture.table_schema,
            &fixture.index,
            &fixture.source,
            MissingColumnPolicy::Reject,
        )
        .await
        .expect_err("sidecar missing intervals present in the Parquet rows must fail");
        assert!(matches!(error, EntityRewriteError::InvalidInput { .. }));
        assert_nothing_staged(&fixture);
        Ok(())
    }
}
