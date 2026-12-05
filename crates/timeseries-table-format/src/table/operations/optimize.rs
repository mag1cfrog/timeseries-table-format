//! Entity-layout optimization for time-series tables.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use snafu::{Backtrace, ResultExt, Snafu};

use crate::{
    batch_schema::MissingColumnPolicy,
    coverage::{
        EntityCoverage,
        io::{CoverageSidecarError, read_entity_coverage_sidecar},
    },
    formats::parquet::{
        EntityRewriteError, SplitFileGuards, StagedEntityRewrite, cleanup_split_files,
        rewrite_masked_segment, rewrite_mixed_parquet_segment,
    },
    metadata::{
        index::IndexValueError, protocol::TableProtocolError,
        schema_compat::SchemaCompatibilityError, segments::SegmentEntityLayout,
    },
    storage::{StorageError, ensure_canonical_relative_storage_path},
    table::{
        TableError, TimeSeriesTable,
        compaction::{
            CompactError, plan_compaction_with_split_outputs,
            staging::{CompactionFiles, stage_plan_with_split_outputs},
        },
    },
    transaction_log::{CommitError, LogAction, SegmentMeta, TableState},
};

/// Errors owned by an entity-layout optimization operation.
#[derive(Debug, Snafu)]
#[snafu(module, visibility(pub(crate)))]
#[non_exhaustive]
pub enum OptimizeError {
    /// The table protocol does not permit this client to optimize.
    #[snafu(context(false), display("Table protocol error: {source}"))]
    Protocol {
        /// Complete table protocol failure.
        #[snafu(source)]
        source: TableProtocolError,
        /// Backtrace captured at the optimization boundary.
        backtrace: Backtrace,
    },

    /// The table has neither entity columns nor the deletion-vectors feature.
    #[snafu(display(
        "Optimization is not applicable to table {table_root}: no entity columns are configured and deletion vectors are not enabled"
    ))]
    NotApplicable {
        /// User-facing table root.
        table_root: String,
    },

    /// Staging replacements for a mixed segment failed.
    #[snafu(context(false), display("Mixed-segment rewrite failed: {source}"))]
    MixedSegmentRewrite {
        /// Complete mixed-segment rewrite failure.
        #[snafu(source(from(EntityRewriteError, Box::new)), backtrace)]
        source: Box<EntityRewriteError>,
    },

    /// Removing hidden rows from a single segment failed.
    #[snafu(display("Masked-segment rewrite failed: {source}"))]
    MaskedSegmentRewrite {
        /// The failed read, verification or write.
        #[snafu(source(from(EntityRewriteError, Box::new)), backtrace)]
        source: Box<EntityRewriteError>,
    },

    /// Compaction of live or newly split single-entity files failed.
    #[snafu(context(false), display("Optimization compaction failed: {source}"))]
    Compaction {
        /// Complete compaction failure.
        #[snafu(source(from(CompactError, Box::new)), backtrace)]
        source: Box<CompactError>,
    },

    /// Live segment bounds cannot be ordered in one native index domain.
    #[snafu(
        context(false),
        display("Invalid segment ordered-index bounds: {source}")
    )]
    InvalidSegmentBounds {
        /// Complete bounds validation failure.
        #[snafu(source)]
        source: IndexValueError,
        /// Backtrace captured because index value validation does not own one.
        backtrace: Backtrace,
    },

    /// Optimization cannot use the table's canonical schema.
    #[snafu(
        context(false),
        display("Optimization schema validation failed: {source}")
    )]
    SchemaValidation {
        /// Complete schema compatibility failure.
        #[snafu(source(from(SchemaCompatibilityError, Box::new)), backtrace)]
        source: Box<SchemaCompatibilityError>,
    },

    /// A coverage sidecar required to validate a staged plan could not be read.
    #[snafu(
        context(false),
        display("Optimization coverage sidecar error: {source}")
    )]
    CoverageSidecar {
        /// Complete coverage sidecar failure.
        #[snafu(source(from(CoverageSidecarError, Box::new)), backtrace)]
        source: Box<CoverageSidecarError>,
    },

    /// A staged replacement path failed table-relative storage validation.
    #[snafu(display("Invalid {description} path {path:?}: {source}"))]
    InvalidStagedPath {
        /// Role of the rejected path in the staged replacement.
        description: &'static str,
        /// Rejected table-relative path.
        path: String,
        /// Complete storage path validation failure.
        #[snafu(source(from(StorageError, Box::new)), backtrace)]
        source: Box<StorageError>,
    },

    /// A staged optimization plan violated an atomic publication invariant.
    #[snafu(display("Invalid staged entity-layout optimization plan: {reason}"))]
    InvalidStagedPlan {
        /// Failed plan invariant.
        reason: String,
        /// Backtrace captured at the failed internal invariant.
        backtrace: Backtrace,
    },

    /// An optimization count could not be represented without wrapping.
    #[snafu(display("Entity-layout optimization count overflow: {field}"))]
    CountOverflow {
        /// Report or version field that overflowed.
        field: &'static str,
        /// Backtrace captured at the failed internal arithmetic boundary.
        backtrace: Backtrace,
    },

    /// Publishing the optimization transaction failed.
    #[snafu(context(false), display("Optimization commit failed: {source}"))]
    Commit {
        /// Complete transaction-log failure.
        #[snafu(source, backtrace)]
        source: CommitError,
    },

    /// Optimization failed and one or more owned staged objects could not be removed.
    #[snafu(display(
        "{source}; staged-object rollback also failed: [{}]",
        cleanup_errors
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    ))]
    Rollback {
        /// Original optimization failure that triggered rollback.
        #[snafu(source, backtrace)]
        source: Box<OptimizeError>,
        /// Typed cleanup failure for every staged object that could not be removed.
        cleanup_errors: Vec<StorageError>,
    },
}

/// Result of one entity-layout optimization operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptimizeReport {
    /// Table version used to select candidates.
    pub starting_version: u64,
    /// Version containing the atomic replacement commit, or the starting
    /// version for a no-op.
    pub committed_version: u64,
    /// Mixed or deletion-marked live segments selected from the starting snapshot.
    pub candidate_source_segments: u64,
    /// Selected sources removed by the successful commit.
    pub source_segments_replaced: u64,
    /// Verified replacement segments added by the successful commit.
    pub replacement_segments_written: u64,
    /// Unique complete identities represented across all replacements.
    pub distinct_identities_materialized: u64,
    /// Logical rows in the selected source segments.
    pub rows_read: u64,
    /// Logical rows in the committed replacement segments.
    pub rows_written: u64,
    /// Whether neither splitting nor compaction required a replacement.
    pub no_op: bool,
}

impl OptimizeReport {
    fn no_op(version: u64) -> Self {
        Self {
            starting_version: version,
            committed_version: version,
            candidate_source_segments: 0,
            source_segments_replaced: 0,
            replacement_segments_written: 0,
            distinct_identities_materialized: 0,
            rows_read: 0,
            rows_written: 0,
            no_op: true,
        }
    }
}

fn optimization_candidates(state: &TableState) -> Result<Vec<SegmentMeta>, IndexValueError> {
    Ok(state
        .segments_sorted_by_index()?
        .into_iter()
        .filter(|segment| {
            segment.entity_layout == SegmentEntityLayout::Mixed || segment.deletion_vector.is_some()
        })
        .cloned()
        .collect())
}

fn count(field: &'static str, value: usize) -> Result<u64, OptimizeError> {
    value.try_into().map_err(|_| OptimizeError::CountOverflow {
        field,
        backtrace: Backtrace::capture(),
    })
}

fn add(field: &'static str, total: &mut u64, value: u64) -> Result<(), OptimizeError> {
    *total = total
        .checked_add(value)
        .ok_or_else(|| OptimizeError::CountOverflow {
            field,
            backtrace: Backtrace::capture(),
        })?;
    Ok(())
}

fn invalid_plan(reason: impl Into<String>) -> OptimizeError {
    OptimizeError::InvalidStagedPlan {
        reason: reason.into(),
        backtrace: Backtrace::capture(),
    }
}

async fn validate_staged_splits(
    table: &TimeSeriesTable,
    candidates: &[SegmentMeta],
    staged: &[StagedEntityRewrite],
) -> Result<(), OptimizeError> {
    if candidates.len() != staged.len() {
        return Err(invalid_plan(format!(
            "staged {} rewrites for {} candidates",
            staged.len(),
            candidates.len()
        )));
    }

    let mut candidate_paths = HashSet::new();
    let mut object_paths = HashSet::new();
    let mut live_object_paths = HashSet::new();
    for segment in table.state.segments.values() {
        live_object_paths.insert(segment.path.as_str());
        if let Some(vector) = &segment.deletion_vector {
            live_object_paths.insert(vector.path.as_str());
        }
        if let Some(path) = segment.coverage_path.as_deref() {
            live_object_paths.insert(path);
        }
    }
    if let Some(coverage) = &table.state.table_coverage {
        live_object_paths.insert(coverage.coverage_path.as_str());
    }
    let mut source_coverage = EntityCoverage::empty();
    let mut replacement_coverage = EntityCoverage::empty();
    let mut source_rows = 0u64;
    let mut replacement_rows = 0u64;

    for (candidate, rewrite) in candidates.iter().zip(staged) {
        if rewrite.source_path != candidate.path {
            return Err(invalid_plan(format!(
                "candidate {} is not represented exactly once by its staged rewrite",
                candidate.path
            )));
        }
        if !candidate_paths.insert(&candidate.path) {
            return Err(invalid_plan(format!(
                "candidate path {} appears more than once",
                candidate.path
            )));
        }
        if table.state.segments.get(&candidate.path) != Some(candidate) {
            return Err(invalid_plan(format!(
                "candidate {} is not live in the starting snapshot",
                candidate.path
            )));
        }
        add("rows_read", &mut source_rows, candidate.row_count)?;

        let source_coverage_path = candidate.coverage_path.as_deref().ok_or_else(|| {
            invalid_plan(format!(
                "candidate {} has no coverage sidecar",
                candidate.path
            ))
        })?;
        let candidate_coverage =
            read_entity_coverage_sidecar(table.location(), Path::new(source_coverage_path))
                .await
                .map_err(OptimizeError::from)?;
        let mut candidate_replacement_coverage = EntityCoverage::empty();
        let mut candidate_rows = 0u64;

        for replacement in &rewrite.replacements {
            let coverage_path = replacement.meta.coverage_path.as_deref().ok_or_else(|| {
                invalid_plan(format!(
                    "replacement {} has no coverage sidecar",
                    replacement.meta.path
                ))
            })?;
            for (path, description) in [
                (replacement.meta.path.as_str(), "replacement data"),
                (coverage_path, "replacement coverage"),
            ] {
                ensure_canonical_relative_storage_path(path).map_err(|source| {
                    OptimizeError::InvalidStagedPath {
                        description,
                        path: path.to_string(),
                        source: Box::new(source),
                    }
                })?;
                if !object_paths.insert(path) {
                    return Err(invalid_plan(format!(
                        "staged object path {path} appears more than once"
                    )));
                }
                if live_object_paths.contains(path) {
                    return Err(invalid_plan(format!(
                        "staged object path {path} conflicts with a live table object"
                    )));
                }
            }
            if replacement.meta.entity_layout
                != SegmentEntityLayout::Single(replacement.identity.clone())
                || replacement.coverage.identity_count() != 1
                || replacement.coverage.get(&replacement.identity).is_none()
            {
                return Err(invalid_plan(format!(
                    "replacement {} is not truthful Single metadata",
                    replacement.meta.path
                )));
            }
            add(
                "rows_written",
                &mut candidate_rows,
                replacement.meta.row_count,
            )?;
            candidate_replacement_coverage.union_inplace(&replacement.coverage);
        }

        if candidate_rows != candidate.row_count {
            return Err(invalid_plan(format!(
                "replacement rows {candidate_rows} do not equal source rows {} for {}",
                candidate.row_count, candidate.path
            )));
        }
        if candidate_replacement_coverage != candidate_coverage {
            return Err(invalid_plan(format!(
                "replacement coverage does not equal source coverage for {}",
                candidate.path
            )));
        }
        add("rows_written", &mut replacement_rows, candidate_rows)?;
        source_coverage.union_inplace(&candidate_coverage);
        replacement_coverage.union_inplace(&candidate_replacement_coverage);
    }

    if source_rows != replacement_rows {
        return Err(invalid_plan(format!(
            "replacement rows {replacement_rows} do not equal source rows {source_rows}"
        )));
    }
    if source_coverage != replacement_coverage {
        return Err(invalid_plan(
            "replacement coverage does not reconstruct selected source coverage",
        ));
    }

    Ok(())
}

fn rollback_optimization(
    split_files: &mut SplitFileGuards,
    compaction_files: &mut CompactionFiles,
    source: OptimizeError,
) -> OptimizeError {
    let mut cleanup_errors = compaction_files.cleanup();
    cleanup_errors.extend(cleanup_split_files(split_files));
    if cleanup_errors.is_empty() {
        source
    } else {
        OptimizeError::Rollback {
            source: Box::new(source),
            cleanup_errors,
        }
    }
}

impl TimeSeriesTable {
    async fn stage_optimization_compaction(
        &self,
        removed: &mut Vec<SegmentMeta>,
        splits: &[StagedEntityRewrite],
        split_files: &mut SplitFileGuards,
        compaction_files: &mut CompactionFiles,
    ) -> Result<Vec<SegmentMeta>, OptimizeError> {
        let mut split_by_path: HashMap<_, _> = splits
            .iter()
            .flat_map(|split| &split.replacements)
            .map(|r| (r.meta.path.as_str(), &r.meta))
            .collect();
        let plan =
            plan_compaction_with_split_outputs(&self.state, split_by_path.values().copied(), None)?;
        let staged = stage_plan_with_split_outputs(self, &plan, &split_by_path)
            .await
            .map_err(|error| match error {
                CompactError::Commit { source } => OptimizeError::from(source),
                other => OptimizeError::from(other),
            })?;
        *compaction_files = staged.files;
        let mut compacted = Vec::new();
        for group in staged.groups {
            for &input in group.inputs {
                if split_by_path.remove(input.path.as_str()).is_none() {
                    removed.push(input.clone());
                }
            }
            compacted.push(group.output);
        }

        let mut added = Vec::new();
        let mut consumed = HashSet::new();
        for rewrite in splits {
            for replacement in &rewrite.replacements {
                let split = &replacement.meta;
                if split_by_path.contains_key(split.path.as_str()) {
                    added.push(split.clone());
                } else {
                    consumed.insert(split.path.as_str());
                    consumed.extend(split.coverage_path.as_deref());
                }
            }
        }
        for (path, guard) in split_files {
            if consumed.contains(path.as_str()) {
                guard.remove_staged_file().map_err(CompactError::from)?;
            }
        }
        added.extend(compacted);
        Ok(added)
    }

    /// Remove masked rows, split mixed segments by entity, and compact single-entity
    /// files with a 1 GiB target. Publish the replacements in one expected-version commit.
    ///
    /// Optimization preserves logical rows, schema, and per-entity coverage,
    /// but may change physical row order.
    ///
    /// # Errors
    ///
    /// Returns [`TableError`] when optimization is not applicable, staging or
    /// validation fails, the commit cannot be confirmed, or rollback fails.
    #[tracing::instrument(
        name = "table.optimize",
        target = "timeseries_table_format::table::optimize",
        level = "debug",
        skip_all,
        fields(
            starting_version = self.state.version,
            candidate_source_segments = tracing::field::Empty,
            replacement_segments_written = tracing::field::Empty,
            distinct_identities_materialized = tracing::field::Empty,
            rows_read = tracing::field::Empty,
            rows_written = tracing::field::Empty,
            committed_version = tracing::field::Empty,
            no_op = tracing::field::Empty,
            outcome = tracing::field::Empty
        )
    )]
    pub async fn optimize(&mut self) -> Result<OptimizeReport, TableError> {
        let mut split_files = Vec::new();
        let mut compaction_files = CompactionFiles::default();
        let result: Result<OptimizeReport, OptimizeError> = async {
            self.ensure_write_compatible()
                .map_err(OptimizeError::from)?;

            // A global table can still run optimize after its last deletion vector is cleared.
            if self.index.entity_columns.is_empty()
                && !self
                    .state
                    .table_meta
                    .required_reader_features()
                    .contains(crate::metadata::protocol::DELETION_VECTORS_FEATURE)
            {
                let table_root = self.location().as_ref().to_string();
                return Err(OptimizeError::NotApplicable { table_root });
            }

            let starting_version = self.state.version;
            self.log.check_current_version(starting_version).await?;
            let candidates = optimization_candidates(&self.state)?;
            let candidate_count = count("candidate_source_segments", candidates.len())?;
            tracing::Span::current().record("candidate_source_segments", candidate_count);

            let (mut removed, mut masked): (Vec<_>, Vec<_>) = candidates
                .into_iter()
                .partition(|source| source.entity_layout == SegmentEntityLayout::Mixed);
            let mut splits = Vec::with_capacity(removed.len());
            if candidate_count != 0 {
                starting_version
                    .checked_add(1)
                    .ok_or_else(|| OptimizeError::CountOverflow {
                        field: "committed_version",
                        backtrace: Backtrace::capture(),
                    })?;
                let schema =
                    crate::metadata::schema_compat::require_table_schema(&self.state.table_meta)?;
                for source in &removed {
                    let (rewrite, files) = rewrite_mixed_parquet_segment(
                        self.location(),
                        schema,
                        &self.index,
                        source,
                        crate::batch_schema::MissingColumnPolicy::from_table_requirements(
                            &self.state.table_meta,
                        ),
                    )
                    .await?;
                    split_files.extend(files);
                    splits.push(rewrite);
                }
                validate_staged_splits(self, &removed, &splits).await?;
            }

            let mut added = if self.index.entity_columns.is_empty() {
                Vec::new()
            } else {
                self.stage_optimization_compaction(
                    &mut removed,
                    &splits,
                    &mut split_files,
                    &mut compaction_files,
                )
                .await?
            };
            // Compaction already materialized any masked inputs it consumed.
            let compacted_paths: HashSet<_> = removed.iter().map(|s| s.path.as_str()).collect();
            masked.retain(|source| !compacted_paths.contains(source.path.as_str()));
            for source in masked {
                let schema =
                    crate::metadata::schema_compat::require_table_schema(&self.state.table_meta)?;
                let mut files = Vec::new();
                let replacement = rewrite_masked_segment(
                    self.location(),
                    schema,
                    &self.index,
                    &source,
                    MissingColumnPolicy::from_table_requirements(&self.state.table_meta),
                    &mut files,
                )
                .await;
                split_files.extend(files);
                added.push(
                    replacement.map_err(|source| OptimizeError::MaskedSegmentRewrite {
                        source: Box::new(source),
                    })?,
                );
                removed.push(source);
            }
            let mut report = OptimizeReport::no_op(starting_version);
            report.no_op = removed.is_empty();
            report.candidate_source_segments = candidate_count;
            report.source_segments_replaced = count("source_segments_replaced", removed.len())?;
            report.replacement_segments_written =
                count("replacement_segments_written", added.len())?;
            let mut identities = HashSet::new();
            let mut actions = Vec::with_capacity(removed.len() + added.len());
            for source in &removed {
                add("rows_read", &mut report.rows_read, source.row_count)?;
                actions.push(LogAction::RemoveSegment {
                    path: source.path.clone(),
                });
            }
            for replacement in &added {
                add(
                    "rows_written",
                    &mut report.rows_written,
                    replacement.row_count,
                )?;
                if let SegmentEntityLayout::Single(identity) = &replacement.entity_layout {
                    identities.insert(identity);
                }
                actions.push(LogAction::AddSegment(replacement.clone()));
            }
            report.distinct_identities_materialized =
                count("distinct_identities_materialized", identities.len())?;
            let span = tracing::Span::current();
            span.record(
                "replacement_segments_written",
                report.replacement_segments_written,
            );
            span.record(
                "distinct_identities_materialized",
                report.distinct_identities_materialized,
            );
            span.record("rows_read", report.rows_read);
            span.record("rows_written", report.rows_written);
            if report.no_op {
                self.log.check_current_version(starting_version).await?;
                return Ok(report);
            }
            report.committed_version = self
                .log
                .publish_commit(
                    starting_version,
                    "optimize",
                    actions,
                    Default::default(),
                    || {
                        for (_, guard) in &mut split_files {
                            guard.disarm();
                        }
                        compaction_files.preserve();
                    },
                )
                .await?;

            for source in removed {
                self.state.segments.remove(&source.path);
            }
            for replacement in added {
                self.state
                    .segments
                    .insert(replacement.path.clone(), replacement);
            }
            self.state.version = report.committed_version;
            Ok(report)
        }
        .await;
        let result = match result {
            Err(OptimizeError::Commit { source }) if source.may_have_committed() => {
                Err(OptimizeError::Commit { source })
            }
            Err(error) => {
                let conflict = match &error {
                    OptimizeError::MixedSegmentRewrite { source }
                    | OptimizeError::MaskedSegmentRewrite { source }
                        if !matches!(source.as_ref(), EntityRewriteError::Cleanup { .. }) =>
                    {
                        self.expired_rewrite_conflict(source.as_ref()).await
                    }
                    OptimizeError::CoverageSidecar { source } => {
                        self.expired_rewrite_conflict(source.as_ref()).await
                    }
                    _ => None,
                };
                Err(rollback_optimization(
                    &mut split_files,
                    &mut compaction_files,
                    conflict.map(OptimizeError::from).unwrap_or(error),
                ))
            }
            ok => ok,
        };

        let span = tracing::Span::current();
        match &result {
            Ok(report) => {
                span.record("committed_version", report.committed_version);
                span.record("no_op", report.no_op);
                if report.no_op {
                    span.record("outcome", "no_op");
                } else {
                    span.record("outcome", "succeeded");
                    tracing::info!(
                        name: "table.optimize",
                        target: "timeseries_table_format::table::optimize",
                        starting_version = report.starting_version,
                        committed_version = report.committed_version,
                        candidate_source_segments = report.candidate_source_segments,
                        replacement_segments_written = report.replacement_segments_written,
                        distinct_identities_materialized = report.distinct_identities_materialized,
                        rows_read = report.rows_read,
                        rows_written = report.rows_written,
                        outcome = "succeeded",
                        "Optimized time-series table"
                    );
                }
            }
            Err(OptimizeError::Commit { source }) if source.may_have_committed() => {
                span.record("outcome", "ambiguous");
            }
            Err(OptimizeError::Rollback { .. }) => {
                span.record("outcome", "cleanup_failed");
            }
            Err(_) => {
                span.record("outcome", "failed");
            }
        }
        result.context(crate::table::error::OptimizeSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;
    use crate::table::AppendError;
    use std::{
        collections::{BTreeSet, HashMap},
        path::{Path, PathBuf},
    };

    use arrow::datatypes::TimeUnit;
    use futures::StreamExt;
    use snafu::ErrorCompat;
    use tempfile::TempDir;

    use crate::{
        coverage::{
            EntityIdentity, EntityValue,
            io::CoverageSidecarError,
            layout::{SEGMENT_COVERAGE_DIR, TABLE_SNAPSHOT_DIR},
        },
        formats::parquet::EntityRewriteError,
        metadata::{
            index::IndexValue,
            logical_schema::LogicalTimestampUnit,
            protocol::TableProtocolError,
            segments::{FileFormat, SegmentEntityLayout},
        },
        storage::{StorageError, TableLocation, layout},
        table::test_util::{
            CapturedSpan, TestResult, TraceCapture, append_parquet_fixture,
            make_int32_entity_table_meta, make_table_meta_with_unit, set_commit_timestamp,
            utc_datetime, write_arrow_parquet_with_unit, write_int32_entity_parquet,
        },
        transaction_log::TableKind,
    };

    fn segment(path: &str, layout: SegmentEntityLayout, minute: u32) -> SegmentMeta {
        SegmentMeta {
            deletion_vector: None,
            path: path.to_string(),
            format: FileFormat::Parquet,
            entity_layout: layout,
            index_min: IndexValue::Timestamp(utc_datetime(2025, 1, 1, 0, minute, 0)),
            index_max: IndexValue::Timestamp(utc_datetime(2025, 1, 1, 0, minute + 1, 0)),
            row_count: 1,
            file_size: Some(1),
            coverage_path: Some(format!("_coverage/segments/{minute}.roar")),
        }
    }

    fn state(segments: impl IntoIterator<Item = SegmentMeta>) -> TableState {
        TableState {
            version: 7,
            table_meta: make_table_meta_with_unit(LogicalTimestampUnit::Millis),
            segments: segments
                .into_iter()
                .map(|segment| (segment.path.clone(), segment))
                .collect::<HashMap<_, _>>(),
            table_coverage: None,
        }
    }

    fn single_identity() -> SegmentEntityLayout {
        SegmentEntityLayout::Single(
            EntityIdentity::try_new(vec!["A".into()]).expect("valid identity"),
        )
    }

    fn files_below(root: &Path) -> std::io::Result<BTreeSet<PathBuf>> {
        if !root.exists() {
            return Ok(BTreeSet::new());
        }
        let mut files = BTreeSet::new();
        let mut directories = vec![root.to_owned()];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    directories.push(entry.path());
                } else {
                    files.insert(entry.path());
                }
            }
        }
        Ok(files)
    }

    fn optimization_objects(root: &Path) -> std::io::Result<BTreeSet<PathBuf>> {
        let mut files = BTreeSet::new();
        for relative in ["data/_staged", SEGMENT_COVERAGE_DIR] {
            files.extend(files_below(&root.join(relative))?);
        }
        Ok(files)
    }

    fn captured_optimize_span(capture: &TraceCapture) -> CapturedSpan {
        let mut spans: Vec<_> = capture
            .spans()
            .into_iter()
            .filter(|span| span.name == "table.optimize")
            .collect();
        assert_eq!(spans.len(), 1, "expected one table.optimize span");
        spans.pop().expect("captured optimize span")
    }

    fn assert_no_optimize_event(capture: &TraceCapture) {
        assert!(
            !capture
                .events()
                .iter()
                .any(|event| event.name == "table.optimize")
        );
    }

    async fn append_mixed_source(
        table: &mut TimeSeriesTable,
        root: &Path,
        path: &str,
        start_millis: i64,
    ) -> Result<String, TableError> {
        write_arrow_parquet_with_unit(
            &root.join(path),
            TimeUnit::Millisecond,
            &[
                Some(start_millis + 1_000),
                Some(start_millis + 2_000),
                Some(start_millis + 61_000),
                Some(start_millis + 62_000),
            ],
            &["A", "B", "A", "B"],
            &[10.0, 20.0, 11.0, 21.0],
        )
        .expect("write mixed source");
        let existing_paths = table
            .state()
            .segments
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        append_parquet_fixture(table, path).await?;
        let committed_path = table
            .state()
            .segments
            .keys()
            .find(|path| !existing_paths.contains(*path))
            .expect("append added a segment")
            .clone();
        assert_eq!(
            table.state().segments[&committed_path].entity_layout,
            SegmentEntityLayout::Mixed
        );
        Ok(committed_path)
    }

    #[test]
    fn discovery_selects_only_mixed_segments_when_no_rows_are_masked() {
        let state = state([
            segment("data/mixed-late.parquet", SegmentEntityLayout::Mixed, 2),
            segment("data/single.parquet", single_identity(), 0),
            segment(
                "data/not-applicable.parquet",
                SegmentEntityLayout::NotApplicable,
                0,
            ),
            segment("data/mixed.parquet", SegmentEntityLayout::Mixed, 1),
        ]);

        let paths = optimization_candidates(&state)
            .expect("valid segment bounds")
            .into_iter()
            .map(|segment| segment.path)
            .collect::<Vec<_>>();

        assert_eq!(paths, ["data/mixed.parquet", "data/mixed-late.parquet"]);
    }

    #[test]
    fn discovery_order_is_independent_of_hash_map_insertion_order() {
        let segments = [
            segment("data/b.parquet", SegmentEntityLayout::Mixed, 1),
            segment("data/a.parquet", SegmentEntityLayout::Mixed, 1),
            segment("data/later.parquet", SegmentEntityLayout::Mixed, 2),
        ];
        let forward = state(segments.clone());
        let reverse = state(segments.into_iter().rev());

        let paths = |state: &TableState| {
            optimization_candidates(state)
                .expect("valid segment bounds")
                .into_iter()
                .map(|segment| segment.path)
                .collect::<Vec<_>>()
        };

        assert_eq!(paths(&forward), paths(&reverse));
        assert_eq!(
            paths(&forward),
            ["data/a.parquet", "data/b.parquet", "data/later.parquet"]
        );
    }

    #[test]
    fn invalid_staged_path_preserves_storage_source_and_backtrace() {
        let path = "../outside.parquet";
        let source =
            ensure_canonical_relative_storage_path(path).expect_err("parent traversal must fail");
        let error = OptimizeError::InvalidStagedPath {
            description: "replacement data",
            path: path.to_string(),
            source: Box::new(source),
        };
        let storage = error
            .source()
            .and_then(|source| source.downcast_ref::<Box<StorageError>>())
            .map(Box::as_ref)
            .expect("storage source");

        assert!(matches!(error, OptimizeError::InvalidStagedPath { .. }));
        assert!(std::ptr::eq(
            ErrorCompat::backtrace(&error).expect("optimization backtrace"),
            ErrorCompat::backtrace(storage).expect("storage backtrace")
        ));
    }

    #[tokio::test]
    async fn optimize_empty_table_is_a_zero_write_no_op() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let starting_version = table.state().version;

        let capture = TraceCapture::default();
        let report = capture.run(table.optimize()).await?;

        assert_eq!(report, OptimizeReport::no_op(starting_version));
        let span = captured_optimize_span(&capture);
        assert_eq!(span.level, tracing::Level::DEBUG);
        for (field, expected) in [
            ("starting_version", starting_version.to_string()),
            ("candidate_source_segments", "0".to_string()),
            ("replacement_segments_written", "0".to_string()),
            ("distinct_identities_materialized", "0".to_string()),
            ("rows_read", "0".to_string()),
            ("rows_written", "0".to_string()),
            ("committed_version", starting_version.to_string()),
            ("no_op", "true".to_string()),
            ("outcome", "no_op".to_string()),
        ] {
            assert_eq!(span.fields.get(field), Some(&expected));
        }
        assert_no_optimize_event(&capture);
        assert!(!temp.path().join("data/_staged").exists());
        let reopened = TimeSeriesTable::open(TableLocation::local(temp.path())).await?;
        assert_eq!(reopened.state().version, starting_version);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_rejects_unsupported_writer_features_before_staging() -> Result<(), TableError>
    {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        table
            .state
            .table_meta
            .required_writer_features
            .insert("future_writer".to_string());
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");

        let error = table
            .optimize()
            .await
            .expect_err("unsupported writer feature must reject optimize");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::Protocol {
                    source: TableProtocolError::UnsupportedWriterFeatures { features },
                    ..
                }
            } if features == ["future_writer"]
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(table.current_version().await?, 1);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        assert!(!temp.path().join(layout::commit_rel_path(2)).exists());
        Ok(())
    }

    #[tokio::test]
    async fn optimize_rejects_a_table_without_entity_columns() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table_meta = make_table_meta_with_unit(LogicalTimestampUnit::Millis);
        let TableKind::TimeSeries(index) = &mut table_meta.kind else {
            unreachable!("test table is time-series");
        };
        index.entity_columns.clear();
        let mut table =
            TimeSeriesTable::create(TableLocation::local(temp.path()), table_meta).await?;

        let capture = TraceCapture::default();
        let error = capture
            .run(table.optimize())
            .await
            .expect_err("entity-free table must be rejected");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::NotApplicable { table_root }
            }
                if table_root == temp.path().display().to_string()
        ));
        let span = captured_optimize_span(&capture);
        assert_eq!(
            span.fields.get("outcome").map(String::as_str),
            Some("failed")
        );
        assert!(
            span.fields
                .values()
                .all(|value| !value.contains(&temp.path().display().to_string()))
        );
        assert_no_optimize_event(&capture);
        assert!(!temp.path().join("data/_staged").exists());
        Ok(())
    }

    #[tokio::test]
    async fn optimize_rejects_missing_canonical_schema_before_staging() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/mixed.parquet", 0).await?;
        table.state.table_meta.logical_schema = None;
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");

        let error = table
            .optimize()
            .await
            .expect_err("missing canonical schema must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::SchemaValidation { source, .. }
            } if matches!(*source, SchemaCompatibilityError::MissingTableSchema)
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn optimize_rejects_invalid_segment_bounds_before_staging() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let source_path =
            append_mixed_source(&mut table, temp.path(), "data/mixed.parquet", 0).await?;
        table
            .state
            .segments
            .get_mut(&source_path)
            .expect("mixed source")
            .index_max = IndexValue::Int64(1);
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");

        let error = table
            .optimize()
            .await
            .expect_err("mixed ordered-index domains must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::InvalidSegmentBounds {
                    source: IndexValueError::DomainMismatch { .. },
                    ..
                }
            }
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn optimize_preserves_a_missing_source_coverage_error() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let source_path =
            append_mixed_source(&mut table, temp.path(), "data/mixed.parquet", 0).await?;
        let coverage_path = table.state().segments[&source_path]
            .coverage_path
            .as_deref()
            .expect("source coverage")
            .to_string();
        std::fs::remove_file(temp.path().join(&coverage_path)).expect("remove source coverage");
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");

        let error = table
            .optimize()
            .await
            .expect_err("missing source coverage must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::MixedSegmentRewrite { source }
            } if matches!(
                *source,
                EntityRewriteError::CoverageSidecar {
                    source: CoverageSidecarError::Storage {
                        source: StorageError::NotFound { .. }
                    }
                }
            )
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn optimize_atomically_replaces_one_mixed_source() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let fixture_path = "data/mixed.parquet";
        write_arrow_parquet_with_unit(
            &temp.path().join(fixture_path),
            TimeUnit::Millisecond,
            &[Some(1_000), Some(2_000), Some(61_000), Some(62_000)],
            &["A", "B", "A", "B"],
            &[10.0, 20.0, 11.0, 21.0],
        )
        .expect("write mixed source");
        append_parquet_fixture(&mut table, fixture_path).await?;
        let source_path = table
            .state()
            .segments
            .keys()
            .next()
            .expect("committed source")
            .clone();
        let source = table
            .state()
            .segments
            .get(&source_path)
            .expect("committed source")
            .clone();
        assert_eq!(source.entity_layout, SegmentEntityLayout::Mixed);
        let source_bytes = std::fs::read(temp.path().join(&source_path)).expect("source bytes");
        let source_coverage_path = source.coverage_path.as_deref().expect("source coverage");
        let source_coverage_bytes =
            std::fs::read(temp.path().join(source_coverage_path)).expect("source coverage bytes");
        let table_coverage = table.state().table_coverage.clone();
        let starting_version = table.state().version;

        let capture = TraceCapture::default();
        let report = capture.run(table.optimize()).await?;

        assert_eq!(report.starting_version, starting_version);
        assert_eq!(report.committed_version, starting_version + 1);
        assert_eq!(report.candidate_source_segments, 1);
        assert_eq!(report.source_segments_replaced, 1);
        assert_eq!(report.replacement_segments_written, 2);
        assert_eq!(report.distinct_identities_materialized, 2);
        assert_eq!(report.rows_read, 4);
        assert_eq!(report.rows_written, 4);
        assert!(!report.no_op);
        let span = captured_optimize_span(&capture);
        assert_eq!(span.target, "timeseries_table_format::table::optimize");
        assert_eq!(span.level, tracing::Level::DEBUG);
        for (field, expected) in [
            ("starting_version", report.starting_version.to_string()),
            (
                "candidate_source_segments",
                report.candidate_source_segments.to_string(),
            ),
            (
                "replacement_segments_written",
                report.replacement_segments_written.to_string(),
            ),
            (
                "distinct_identities_materialized",
                report.distinct_identities_materialized.to_string(),
            ),
            ("rows_read", report.rows_read.to_string()),
            ("rows_written", report.rows_written.to_string()),
            ("committed_version", report.committed_version.to_string()),
            ("no_op", "false".to_string()),
            ("outcome", "succeeded".to_string()),
        ] {
            assert_eq!(span.fields.get(field), Some(&expected));
        }
        let events: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.name == "table.optimize")
            .collect();
        assert_eq!(events.len(), 1, "expected one table.optimize event");
        assert_eq!(events[0].target, "timeseries_table_format::table::optimize");
        assert_eq!(events[0].level, tracing::Level::INFO);
        for (field, expected) in [
            ("starting_version", report.starting_version.to_string()),
            ("committed_version", report.committed_version.to_string()),
            (
                "candidate_source_segments",
                report.candidate_source_segments.to_string(),
            ),
            (
                "replacement_segments_written",
                report.replacement_segments_written.to_string(),
            ),
            (
                "distinct_identities_materialized",
                report.distinct_identities_materialized.to_string(),
            ),
            ("rows_read", report.rows_read.to_string()),
            ("rows_written", report.rows_written.to_string()),
            ("outcome", "succeeded".to_string()),
        ] {
            assert_eq!(events[0].fields.get(field), Some(&expected));
        }
        assert!(
            events[0]
                .fields
                .get("message")
                .is_some_and(|message| message.contains("Optimized time-series table"))
        );
        for value in span.fields.into_values().chain(
            events
                .into_iter()
                .flat_map(|event| event.fields.into_values()),
        ) {
            assert!(!value.contains(&temp.path().display().to_string()));
            assert!(!value.contains("EntityIdentity"));
            assert!(!value.contains("LogicalSchema"));
            assert_ne!(value, "A");
            assert_ne!(value, "B");
        }
        assert!(!table.state().segments.contains_key(&source_path));
        assert_eq!(table.state().segments.len(), 2);
        assert!(
            table
                .state()
                .segments
                .values()
                .all(|segment| matches!(segment.entity_layout, SegmentEntityLayout::Single(_)))
        );
        assert_eq!(table.state().table_coverage, table_coverage);
        assert_eq!(
            std::fs::read(temp.path().join(&source_path)).expect("source remains"),
            source_bytes
        );
        assert_eq!(
            std::fs::read(temp.path().join(source_coverage_path)).expect("source coverage remains"),
            source_coverage_bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn optimize_rewrites_numeric_entities_with_typed_single_layouts() -> Result<(), TableError>
    {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table =
            TimeSeriesTable::create(location.clone(), make_int32_entity_table_meta()).await?;
        let fixture_path = "data/numeric-mixed.parquet";
        write_int32_entity_parquet(
            &temp.path().join(fixture_path),
            &[1_000, 2_000, 61_000, 62_000],
            &[-1, i32::MAX, -1, i32::MAX],
            &[10.0, 20.0, 11.0, 21.0],
        )
        .expect("write numeric mixed source");
        append_parquet_fixture(&mut table, fixture_path).await?;
        let source_path = table
            .state()
            .segments
            .keys()
            .next()
            .expect("committed source");
        assert_eq!(
            table.state().segments[source_path].entity_layout,
            SegmentEntityLayout::Mixed
        );
        let table_meta = table.state().table_meta.clone();

        let report = table.optimize().await?;

        assert_eq!(report.replacement_segments_written, 2);
        assert_eq!(report.rows_written, 4);
        assert_eq!(table.state().table_meta, table_meta);
        let identities = table
            .state()
            .segments
            .values()
            .map(|segment| match &segment.entity_layout {
                SegmentEntityLayout::Single(identity) => identity.clone(),
                layout => panic!("expected typed single-entity layout, found {layout:?}"),
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            identities,
            BTreeSet::from([
                EntityIdentity::try_new(vec![EntityValue::Int32(-1)]).expect("negative identity"),
                EntityIdentity::try_new(vec![EntityValue::Int32(i32::MAX)])
                    .expect("maximum identity"),
            ])
        );

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        Ok(())
    }

    #[tokio::test]
    async fn later_staging_failure_cleans_every_earlier_rewrite() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/first.parquet", 0).await?;
        let broken_path =
            append_mixed_source(&mut table, temp.path(), "data/broken.parquet", 120_000).await?;
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");
        std::fs::remove_file(temp.path().join(broken_path)).expect("remove later source");

        let error = table.optimize().await.expect_err("later staging must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::MixedSegmentRewrite { .. }
            }
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn vacuum_during_mixed_split_reports_the_winning_version() -> TestResult {
        let temp = TempDir::new()?;
        let root = temp.path();
        let mut stale = TimeSeriesTable::create(
            TableLocation::local(root),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut stale, root, "data/first.parquet", 0).await?;
        let second = append_mixed_source(&mut stale, root, "data/second.parquet", 120_000).await?;
        let second = root.join(second);
        std::fs::File::options()
            .write(true)
            .open(&second)?
            .set_modified(std::time::SystemTime::UNIX_EPOCH)?;

        let base = stale.state().version;
        let mut winner = stale.clone();
        let mut expected_files = optimization_objects(root)?;
        let mut pause =
            crate::storage::pause_write_new_after_create(root.join(SEGMENT_COVERAGE_DIR));
        let mut split = Box::pin(stale.optimize());
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut split => panic!("finished before staging the first split: {result:?}"),
        }
        let report = winner.optimize().await?;
        assert_eq!(report.candidate_source_segments, 2);
        assert_eq!(report.committed_version, base + 1);
        for version in 1..=report.committed_version {
            set_commit_timestamp(root, version, chrono::DateTime::UNIX_EPOCH)?;
        }
        let vacuum = winner
            .vacuum(utc_datetime(2001, 1, 1, 0, 0, 0), crate::VacuumMode::Apply)
            .await?;
        assert_eq!(
            vacuum.oldest_retained_version_after,
            report.committed_version
        );
        assert!(!second.try_exists()?);

        pause.release();
        let error = split
            .await
            .expect_err("the second mixed source has expired");
        match error {
            TableError::Optimize {
                source:
                    OptimizeError::Commit {
                        source:
                            CommitError::Conflict {
                                expected, found, ..
                            },
                    },
            } => assert_eq!((expected, found), (base, report.committed_version)),
            other => panic!("expected version conflict: {other}"),
        }
        assert_eq!(stale.state().version, base);
        for segment in winner.state().segments.values() {
            expected_files.insert(root.join(&segment.path));
            expected_files.insert(root.join(segment.coverage_path.as_ref().unwrap()));
        }
        assert_eq!(optimization_objects(root)?, expected_files);
        Ok(())
    }

    #[tokio::test]
    async fn occ_conflict_cleans_staged_objects_and_preserves_state() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/candidate.parquet", 0).await?;
        append_mixed_source(&mut table, temp.path(), "data/other.parquet", 240_000).await?;
        let state_before = table.state().clone();
        let concurrent = TimeSeriesTable::open(location).await?;
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");
        let mut pause =
            crate::storage::pause_write_new_after_create(temp.path().join(SEGMENT_COVERAGE_DIR));
        let mut optimization = Box::pin(table.optimize());
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut optimization => panic!("finished before staging pause: {result:?}"),
        }
        concurrent
            .log
            .commit_with_expected_version(
                state_before.version,
                vec![LogAction::UpdateTableMeta(state_before.table_meta.clone())],
            )
            .await
            .expect("concurrent commit");
        pause.release();
        let error = optimization.await.expect_err("stale commit must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::Commit {
                    source: CommitError::Conflict { .. }
                }
            }
        ));
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            table
                .log
                .load_current_version()
                .await
                .expect("current version"),
            state_before.version + 1
        );
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    async fn append_single_a(table: &mut TimeSeriesTable, root: &Path) -> Result<(), TableError> {
        let source = "data/single.parquet";
        write_arrow_parquet_with_unit(
            &root.join(source),
            TimeUnit::Millisecond,
            &[Some(240_000)],
            &["A"],
            &[12.0],
        )
        .expect("write single source");
        append_parquet_fixture(table, source).await?;
        Ok(())
    }

    #[tokio::test]
    async fn ambiguous_commit_retains_staged_objects_and_preserves_state() -> Result<(), TableError>
    {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/candidate.parquet", 0).await?;
        append_single_a(&mut table, temp.path()).await?;
        let state_before = table.state().clone();
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");
        let commit_path = temp
            .path()
            .join(layout::commit_rel_path(state_before.version + 1));
        crate::storage::inject_write_new_failure(commit_path.clone(), true);

        let capture = TraceCapture::default();
        let error = capture
            .run(table.optimize())
            .await
            .expect_err("commit outcome must be ambiguous");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::Commit {
                    source: CommitError::AmbiguousOutcome { .. }
                }
            }
        ));
        let span = captured_optimize_span(&capture);
        assert_eq!(
            span.fields.get("outcome").map(String::as_str),
            Some("ambiguous")
        );
        assert_no_optimize_event(&capture);
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            table
                .log
                .load_current_version()
                .await
                .expect("current version"),
            state_before.version
        );
        assert!(commit_path.exists());
        let objects_after = optimization_objects(temp.path()).expect("optimization objects");
        assert_eq!(objects_after.difference(&objects_before).count(), 4);
        assert_eq!(
            files_below(&temp.path().join("data/_staged"))
                .expect("staged data")
                .len(),
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_optimize_removes_unpublished_split_files() -> Result<(), TableError> {
        for during_split in [true, false] {
            let temp = TempDir::new().expect("temp directory");
            let root = temp.path();
            let location = TableLocation::local(root);
            let mut table = TimeSeriesTable::create(
                location.clone(),
                make_table_meta_with_unit(LogicalTimestampUnit::Millis),
            )
            .await?;
            append_mixed_source(&mut table, root, "data/mixed.parquet", 0).await?;
            append_single_a(&mut table, root).await?;
            let before = table.state().clone();
            let files = optimization_objects(root).unwrap();
            let mut pause = if during_split {
                crate::storage::pause_write_new_after_create(root.join(SEGMENT_COVERAGE_DIR))
            } else {
                crate::storage::pause_atomic_write_before_rename(
                    root.join(layout::current_rel_path()),
                )
            };
            let mut future = Box::pin(table.optimize());
            tokio::select! {
                () = pause.wait_until_paused() => {},
                result = &mut future => panic!("finished before pause: {result:?}"),
            }
            drop(future);
            pause.release();
            assert_eq!(
                optimization_objects(root).unwrap(),
                files,
                "during_split={during_split}"
            );
            assert!(
                !root
                    .join(layout::commit_rel_path(before.version + 1))
                    .exists()
            );
            let mut reopened = TimeSeriesTable::open(location).await?;
            assert_eq!(reopened.state(), &before);
            assert_eq!(table.state(), &before);
            let retry = reopened.optimize().await?;
            assert_eq!(retry.rows_read, 5);
            assert_eq!(retry.committed_version, before.version + 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn published_directory_sync_failure_keeps_optimization_outputs() -> Result<(), TableError>
    {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/candidate.parquet", 0).await?;
        append_single_a(&mut table, temp.path()).await?;
        let before = table.state().clone();
        crate::storage::inject_parent_sync_failure(temp.path().join(layout::current_rel_path()));
        assert!(matches!(
            table.optimize().await,
            Err(TableError::Optimize {
                source: OptimizeError::Commit {
                    source: CommitError::PublicationUncertain { .. }
                }
            })
        ));
        assert_eq!(table.state(), &before);
        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state().version, before.version + 1);
        assert_eq!(
            reopened
                .state()
                .segments
                .values()
                .map(|segment| segment.row_count)
                .sum::<u64>(),
            before
                .segments
                .values()
                .map(|segment| segment.row_count)
                .sum::<u64>()
        );
        for segment in reopened.state().segments.values() {
            assert!(temp.path().join(&segment.path).is_file());
            assert!(
                temp.path()
                    .join(segment.coverage_path.as_ref().expect("coverage sidecar"))
                    .is_file()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn rollback_reports_every_cleanup_failure_in_reverse_order() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let paths = [
            "data/_staged/entity-rewrite/first.parquet".to_string(),
            format!("{SEGMENT_COVERAGE_DIR}/second.roar"),
        ];
        let mut split_files = Vec::new();
        for path in &paths {
            let absolute = temp.path().join(path);
            std::fs::create_dir_all(absolute.parent().expect("object parent"))
                .expect("create object parent");
            std::fs::write(&absolute, b"staged").expect("write staged object");
            let mut guard = crate::storage::FileCleanupGuard::new_disarmed(
                table.location().as_ref(),
                Path::new(path),
            )
            .unwrap();
            guard.arm();
            split_files.push((path.clone(), guard));
            crate::storage::inject_cleanup_failure(absolute);
        }

        let error = rollback_optimization(
            &mut split_files,
            &mut CompactionFiles::default(),
            invalid_plan("primary failure"),
        );
        let message = error.to_string();

        assert!(matches!(
            error,
            OptimizeError::Rollback {
                source,
                cleanup_errors,
            } if matches!(*source, OptimizeError::InvalidStagedPlan { .. })
                && cleanup_errors.len() == 2
                && cleanup_errors[0].to_string().contains("second.roar")
                && cleanup_errors[1].to_string().contains("first.parquet")
        ));
        assert!(message.contains("primary failure"));
        assert!(paths.iter().all(|path| temp.path().join(path).exists()));
        Ok(())
    }

    #[tokio::test]
    async fn multiple_sources_reopen_recover_and_repeat_as_a_no_op() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let source_paths = [
            append_mixed_source(&mut table, temp.path(), "data/first.parquet", 0).await?,
            append_mixed_source(&mut table, temp.path(), "data/second.parquet", 120_000).await?,
        ];
        let sources = source_paths
            .iter()
            .map(|path| table.state().segments[path].clone())
            .collect::<Vec<_>>();
        let expected_coverage = table
            .load_entity_coverage_with_recovery::<AppendError>()
            .await
            .context(crate::table::error::AppendSnafu)?;
        let coverage_pointer = table
            .state()
            .table_coverage
            .clone()
            .expect("table coverage pointer");
        let coverage_bytes = std::fs::read(temp.path().join(&coverage_pointer.coverage_path))
            .expect("table coverage bytes");
        let snapshot_files =
            files_below(&temp.path().join(TABLE_SNAPSHOT_DIR)).expect("snapshot files");
        let table_meta = table.state().table_meta.clone();
        let starting_version = table.state().version;

        let before = optimization_objects(temp.path()).expect("optimization objects");
        let report = table.optimize().await?;

        assert_eq!(
            report,
            OptimizeReport {
                starting_version,
                committed_version: starting_version + 1,
                candidate_source_segments: 2,
                source_segments_replaced: 2,
                replacement_segments_written: 2,
                distinct_identities_materialized: 2,
                rows_read: 8,
                rows_written: 8,
                no_op: false,
            }
        );
        let attempt_dirs = std::fs::read_dir(temp.path().join(layout::ENTITY_REWRITE_DATA_DIR))
            .expect("rewrite attempts");
        for entry in attempt_dirs {
            assert!(
                entry
                    .expect("attempt")
                    .path()
                    .read_dir()
                    .expect("outputs")
                    .next()
                    .is_some(),
                "fully consumed split directories must be removed"
            );
        }
        let after = optimization_objects(temp.path()).expect("optimization objects");
        assert_eq!(
            after.difference(&before).count(),
            4,
            "only final data and sidecars remain"
        );
        assert_eq!(table.state().segments.len(), 2);
        assert_eq!(table.state().table_meta, table_meta);
        assert!(
            table
                .state()
                .segments
                .values()
                .all(|segment| matches!(segment.entity_layout, SegmentEntityLayout::Single(_)))
        );
        assert_eq!(table.state().table_coverage, Some(coverage_pointer.clone()));
        assert_eq!(
            std::fs::read(temp.path().join(&coverage_pointer.coverage_path))
                .expect("table coverage bytes"),
            coverage_bytes
        );
        assert_eq!(
            files_below(&temp.path().join(TABLE_SNAPSHOT_DIR)).expect("snapshot files"),
            snapshot_files
        );
        for source in &sources {
            assert!(temp.path().join(&source.path).exists());
            assert!(
                temp.path()
                    .join(source.coverage_path.as_deref().expect("source coverage"))
                    .exists()
            );
        }

        let commit = table
            .log
            .load_commit(report.committed_version)
            .await
            .expect("optimization commit");
        assert_eq!(commit.base_version, starting_version);
        assert_eq!(commit.actions.len(), 4);
        assert!(
            commit.actions[..2]
                .iter()
                .zip(&source_paths)
                .all(|(action, expected)| matches!(
                    action,
                    LogAction::RemoveSegment { path } if path == expected
                ))
        );
        assert!(
            commit.actions[2..]
                .iter()
                .all(|action| matches!(action, LogAction::AddSegment(_)))
        );

        let state_after_first = table.state().clone();
        let objects_after_first = optimization_objects(temp.path()).expect("optimization objects");
        let second_report = table.optimize().await?;
        assert_eq!(
            second_report,
            OptimizeReport::no_op(report.committed_version)
        );
        assert_eq!(table.state(), &state_after_first);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_after_first
        );
        assert_eq!(
            table
                .log
                .load_current_version()
                .await
                .expect("current version"),
            report.committed_version
        );

        let reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        assert_eq!(
            reopened
                .recover_entity_coverage_from_segments::<AppendError>()
                .await
                .context(crate::table::error::AppendSnafu)?,
            expected_coverage
        );
        let mut scan = reopened
            .scan_range(
                chrono::DateTime::from_timestamp_millis(0).expect("range start"),
                chrono::DateTime::from_timestamp_millis(240_000).expect("range end"),
            )
            .await?;
        let mut rows = 0;
        while let Some(batch) = scan.next().await {
            rows += batch?.num_rows();
        }
        assert_eq!(rows, 8);
        Ok(())
    }

    #[tokio::test]
    async fn compaction_failure_after_split_rolls_back_the_whole_optimization()
    -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/mixed.parquet", 0).await?;
        append_single_a(&mut table, temp.path()).await?;
        let single = table
            .state()
            .segments
            .values()
            .find(|s| s.entity_layout == single_identity())
            .unwrap();
        crate::storage::inject_parquet_read_failure(temp.path().join(&single.path));
        let before = table.state().clone();
        let files = optimization_objects(temp.path()).unwrap();

        assert!(matches!(
            table.optimize().await,
            Err(TableError::Optimize {
                source: OptimizeError::Compaction { .. }
            })
        ));
        assert_eq!(table.state(), &before);
        assert_eq!(TimeSeriesTable::open(location).await?.state(), &before);
        assert_eq!(optimization_objects(temp.path()).unwrap(), files);
        let retry = table.optimize().await?;
        assert_eq!(
            (
                retry.candidate_source_segments,
                retry.source_segments_replaced,
                retry.replacement_segments_written
            ),
            (1, 2, 2)
        );
        Ok(())
    }

    #[test]
    fn accumulated_report_counts_do_not_wrap() {
        let mut total = u64::MAX;

        let error = add("rows_written", &mut total, 1).expect_err("count overflow must fail");

        assert!(matches!(
            error,
            OptimizeError::CountOverflow {
                field: "rows_written",
                ..
            }
        ));
        assert_eq!(total, u64::MAX);
    }

    #[tokio::test]
    async fn version_overflow_fails_before_staging() -> Result<(), TableError> {
        let temp = TempDir::new().expect("temp directory");
        let mut table = TimeSeriesTable::create(
            TableLocation::local(temp.path()),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/candidate.parquet", 0).await?;
        table.state.version = u64::MAX;
        std::fs::write(
            temp.path().join(layout::current_rel_path()),
            u64::MAX.to_string(),
        )
        .expect("set CURRENT to the last representable version");
        let objects_before = optimization_objects(temp.path()).expect("optimization objects");

        let error = table
            .optimize()
            .await
            .expect_err("version overflow must fail");

        assert!(matches!(
            error,
            TableError::Optimize {
                source: OptimizeError::CountOverflow {
                    field: "committed_version",
                    ..
                }
            }
        ));
        assert_eq!(table.state().version, u64::MAX);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }
}
