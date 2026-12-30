use super::{
    AppendCommitReport, AppendError, AppendReport, AppendTelemetry, AppendWriterOptions,
    ArrowInputSnafu, ArrowRecordBatch, BatchSchemaAlignment, DEFAULT_COMMIT_RETRIES,
    ExistingRowPolicy, KeepExistingFilter, PendingAppendSegment, SchemaRef, TableError,
    TimeSeriesTable, checked_next_version,
};
use snafu::ResultExt;
use std::{collections::BTreeMap, sync::Arc};

/// A caller-driven append transaction that can publish multiple segments.
///
/// The writer mutably borrows its table handle. Use a second handle to read
/// while it is open. The writer encodes batches as they arrive, buffering the
/// current Parquet row group. Each commit publishes at most one segment.
///
/// With [`ExistingRowPolicy::KeepExisting`], the writer also holds the snapshot's
/// coverage and tracks new keys across batches in the current commit. This key
/// set can grow even when row groups are small. Each commit starts with a fresh
/// key set and skipped-row count.
///
/// Readers see new rows when the writer publishes `CURRENT`. If the process
/// stops during publication, reopen the table and check history and coverage
/// before replaying any rows.
///
/// On local storage, upgrade all concurrent writers together and keep
/// `_timeseries_log/WRITE_LOCK` in place. Crash recovery relies on every
/// writer taking this lock during publication. S3 uses a conditional update
/// of `CURRENT` instead.
///
/// Dropping the writer closes its output and attempts synchronous cleanup.
/// Files that cannot be removed remain unreferenced and are reported by
/// retention-aware vacuum, including files without a valid Parquet footer.
#[must_use = "write batches and commit them, or abort the writer"]
pub struct AppendWriter<'a> {
    table: &'a mut TimeSeriesTable,
    schema: SchemaRef,
    alignment: BatchSchemaAlignment,
    options: AppendWriterOptions,
    policy: ExistingRowPolicy,
    keep_existing_filter: Option<KeepExistingFilter>,
    rows_skipped: u64,
    pending: Option<PendingAppendSegment>,
    closed: bool,
    needs_schema_alignment: bool,
    pub(super) telemetry: AppendTelemetry,
}

impl<'a> AppendWriter<'a> {
    pub(super) fn new(
        table: &'a mut TimeSeriesTable,
        schema: SchemaRef,
        options: AppendWriterOptions,
        policy: ExistingRowPolicy,
        mut telemetry: AppendTelemetry,
    ) -> Result<Self, AppendError> {
        let preparation = (|| {
            table.check_append_support()?;
            options.validate()?;
            checked_next_version(table.state.version).map_err(AppendError::from)?;
            table.build_append_schema_alignment(Arc::clone(&schema))
        })();
        let alignment = match preparation {
            Ok(alignment) => alignment,
            Err(error) => {
                telemetry.record_failure(&error);
                return Err(error);
            }
        };
        let span = &telemetry.span;
        span.record("compression", options.compression.as_str());
        span.record("max_rows_per_row_group", options.max_rows_per_row_group);
        span.record("max_bytes_per_row_group", options.max_bytes_per_row_group);
        telemetry.complete_phase();
        telemetry.start_phase("source_consumption_and_parquet_write");
        Ok(Self {
            table,
            schema,
            alignment,
            options,
            policy,
            keep_existing_filter: None,
            rows_skipped: 0,
            pending: None,
            closed: false,
            needs_schema_alignment: false,
            telemetry,
        })
    }

    fn ensure_open(&self) -> Result<(), AppendError> {
        if self.closed {
            Err(AppendError::WriterClosed)
        } else {
            Ok(())
        }
    }

    /// Encode one batch into the pending segment without publishing it.
    ///
    /// The batch must match the declared source schema, including for empty
    /// batches. Empty batches create no output. A non-empty batch is encoded
    /// before this method returns, except rows skipped by the keep-existing policy.
    /// Keep-existing checks for duplicate new keys during each write. Reject and
    /// keep-new check the completed segment at commit. Readers see these rows
    /// once the writer publishes the new table version.
    ///
    /// On failure all rows since the last commit are discarded. Supply those
    /// rows again to retry. Cancelling a keep-existing write while it opens the
    /// pending segment closes the writer. Start a new writer to replay the input.
    pub async fn write(&mut self, batch: &ArrowRecordBatch) -> Result<(), TableError> {
        let result = match self.write_inner(batch).await {
            Ok(()) => Ok(()),
            Err(error) => Err(self.discard(error).await),
        };
        self.telemetry.record_result(&result);
        if result.is_err() {
            self.reset_telemetry();
        }
        result.context(crate::table::error::AppendSnafu)
    }

    pub(super) async fn write_reader(
        &mut self,
        reader: impl arrow::array::RecordBatchReader,
        validate: impl Fn(&crate::IndexSpec, &ArrowRecordBatch) -> Result<(), AppendError>,
    ) -> Result<(), AppendError> {
        for batch in reader {
            let batch = batch.context(ArrowInputSnafu)?;
            validate(self.table.index_spec(), &batch)?;
            self.write_inner(&batch).await?;
            drop(batch);
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    pub(super) fn into_pending(mut self) -> Option<(PendingAppendSegment, AppendTelemetry)> {
        self.telemetry.complete_phase();
        self.pending.take().map(|segment| (segment, self.telemetry))
    }

    pub(super) async fn write_inner(
        &mut self,
        batch: &ArrowRecordBatch,
    ) -> Result<(), AppendError> {
        self.ensure_open()?;
        self.telemetry.record_batch(batch);
        if self.needs_schema_alignment {
            self.alignment = self
                .table
                .build_append_schema_alignment(Arc::clone(&self.schema))?;
            self.needs_schema_alignment = false;
        }
        let batch = self.alignment.align_batch(batch).context(ArrowInputSnafu)?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let input_rows = batch.num_rows();
        if self.policy == ExistingRowPolicy::KeepExisting && self.keep_existing_filter.is_none() {
            self.keep_existing_filter = Some(
                self.table
                    .read_append_snapshot(KeepExistingFilter::load(self.table))
                    .await?,
            );
        }
        let batch = match &mut self.keep_existing_filter {
            Some(filter) => filter.retain_uncovered(batch, self.table.index_spec())?,
            None => batch,
        };
        self.rows_skipped += (input_rows - batch.num_rows()) as u64;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.pending.is_none() {
            // Keep-existing has recorded these input keys. A cancelled file open
            // must not leave the writer accepting more rows for this commit.
            self.closed = self.keep_existing_filter.is_some();
            let pending = PendingAppendSegment::new(
                self.table,
                Arc::clone(self.alignment.output_schema()),
                self.options,
                &mut self.telemetry,
            )
            .await;
            self.closed = false;
            self.pending = Some(pending?);
        }
        if let Some(segment) = &mut self.pending {
            segment.write(&batch)?;
        }
        Ok(())
    }

    /// Publish the pending rows as one segment and one new table version.
    ///
    /// Returns `None` when the writer is idle or all input rows were skipped.
    /// [`Self::commit_with_report`] also returns the number skipped by this commit.
    /// When rows are pending, this finalizes and syncs Parquet, validates coverage and duplicates,
    /// writes sidecars, and tries publication against the handle's current version.
    /// A pending segment can retry up to three times across compatible concurrent
    /// appends. On success this handle includes those concurrent appends.
    /// Retry backoff requires the current Tokio runtime's timer to be enabled.
    /// A commit can become visible before this call returns. For example, S3
    /// can publish `CURRENT` even if the client loses the response.
    ///
    /// A definite failure discards the pending rows and leaves the writer idle.
    /// After a terminal conflict, end this writer, refresh the handle, and start
    /// a new one. Call [`Self::commit_with_retry`] with zero to disable retries,
    /// or with another budget to replace the default. Use zero if pending rows
    /// were computed from values read from this snapshot and require strict
    /// version checking. Retrying does not recompute input.
    ///
    /// An ambiguous outcome preserves the finished file and reports its path,
    /// then closes the writer. Reopen the table and check history and coverage
    /// before replaying the input. The commit may already be visible.
    /// Cancelling this method while a segment is pending also closes the writer;
    /// end it and refresh or reopen before writing again.
    pub async fn commit(&mut self) -> Result<Option<AppendReport>, TableError> {
        self.commit_with_retry(DEFAULT_COMMIT_RETRIES).await
    }

    /// Publish pending rows, retrying confirmed conflicts across concurrent appends.
    ///
    /// `max_retries` limits additional publication attempts after the first.
    /// Zero disables retries and preserves strict version checking. Three is
    /// the default used by [`Self::commit`]. Each retry waits between
    /// 10 and 250 milliseconds, with jitter, using the current Tokio runtime's
    /// timer. An idle writer returns `None`. If keep-existing skipped every row,
    /// the writer checks the handle's version once. It returns `None` if the version
    /// is current or a conflict if the table has advanced, regardless of `max_retries`.
    /// If you cancel this version check, the writer retains its skipped-row count.
    /// You can retry the commit on the same writer.
    ///
    /// Retries require a canonical schema in this handle's initial snapshot.
    /// Every intervening commit must only add segments and update coverage.
    /// Changes to table metadata or protocol, rewrites, lock contention, and
    /// uncertain publication stop retrying. The finished Parquet file is reused.
    /// If its keys overlap a concurrent append, keep-new recomputes which stored
    /// rows to replace. The other policies return an overlap error.
    ///
    /// Success updates this handle to include concurrent appends and this
    /// writer's segment. [`AppendReport::starting_version`] is the base of the
    /// successful attempt. Failure leaves the handle's original snapshot intact;
    /// end a stale writer and refresh before starting another. Definite failure
    /// discards pending rows. Uncertain publication preserves files and closes
    /// the writer. If you cancel while a segment is pending, the writer closes and
    /// attempts to remove its unpublished files. It preserves files that may have been committed.
    pub async fn commit_with_retry(
        &mut self,
        max_retries: u32,
    ) -> Result<Option<AppendReport>, TableError> {
        Ok(self
            .commit_with_retry_and_report(max_retries)
            .await?
            .appended_segment)
    }

    /// Commit with the default retry budget and report how many input rows were skipped.
    /// A full replay has no appended segment. An idle commit also has zero skipped rows.
    pub async fn commit_with_report(&mut self) -> Result<AppendCommitReport, TableError> {
        self.commit_with_retry_and_report(DEFAULT_COMMIT_RETRIES)
            .await
    }

    /// Return the same counts as [`Self::commit_with_report`] using the retry budget
    /// described by [`Self::commit_with_retry`].
    pub async fn commit_with_retry_and_report(
        &mut self,
        max_retries: u32,
    ) -> Result<AppendCommitReport, TableError> {
        let result = self.commit_inner(max_retries, BTreeMap::new()).await;
        self.telemetry.record_result(&result);
        self.reset_telemetry();
        result.context(crate::table::error::AppendSnafu)
    }

    pub(super) async fn commit_inner(
        &mut self,
        max_retries: u32,
        commit_metadata: BTreeMap<String, String>,
    ) -> Result<AppendCommitReport, AppendError> {
        self.ensure_open()?;
        // Check the snapshot before reporting a full replay. Cancellation during
        // this read leaves the counts intact so the caller can retry the commit.
        let replay_check = if self.pending.is_none() && self.rows_skipped > 0 {
            self.table
                .log
                .check_current_version(self.table.state.version)
                .await
        } else {
            Ok(())
        };
        self.keep_existing_filter = None;
        let rows_skipped = std::mem::take(&mut self.rows_skipped);
        replay_check.map_err(AppendError::from)?;
        let Some(segment) = self.pending.take() else {
            return Ok(AppendCommitReport {
                appended_segment: None,
                rows_skipped,
            });
        };
        // Stay closed if publication is cancelled before its outcome is known.
        self.closed = true;
        self.telemetry.complete_phase();
        let adopts_schema = self.table.state.table_meta.logical_schema.is_none();
        let result = match checked_next_version(self.table.state.version) {
            Ok(next_version) => {
                segment
                    .commit_with_retry(
                        self.table,
                        next_version,
                        max_retries,
                        commit_metadata,
                        self.policy,
                        &mut self.telemetry,
                    )
                    .await
            }
            Err(error) => Err(segment
                .rollback(self.table, AppendError::from(error), &mut self.telemetry)
                .await),
        };
        match result {
            Ok(report) => {
                self.closed = false;
                self.needs_schema_alignment = adopts_schema;
                Ok(AppendCommitReport {
                    appended_segment: Some(report),
                    rows_skipped,
                })
            }
            Err(error) => {
                self.closed = matches!(error, AppendError::CommitAmbiguous { .. });
                Err(error)
            }
        }
    }

    /// Discard pending output and end the writer.
    ///
    /// Reports every path that could not be removed. An ambiguous commit's
    /// preserved artifacts are kept so that refresh or reopen can resolve it.
    pub async fn abort(self) -> Result<(), TableError> {
        match self.pending {
            Some(segment) => segment.abort(self.table).await,
            None => Ok(()),
        }
        .context(crate::table::error::AppendSnafu)
    }

    /// Return the number of rows staged for the next commit, excluding skipped rows.
    pub fn pending_rows(&self) -> u64 {
        self.pending
            .as_ref()
            .map_or(0, |segment| segment.rows_written)
    }

    pub(super) async fn discard(&mut self, error: AppendError) -> AppendError {
        self.keep_existing_filter = None;
        self.rows_skipped = 0;
        let Some(segment) = self.pending.take() else {
            return error;
        };
        self.closed = true;
        let error = segment
            .rollback(self.table, error, &mut self.telemetry)
            .await;
        self.closed = false;
        error
    }

    fn reset_telemetry(&mut self) {
        self.telemetry = AppendTelemetry::for_current_subscriber();
        self.telemetry
            .start_phase("source_consumption_and_parquet_write");
    }
}
