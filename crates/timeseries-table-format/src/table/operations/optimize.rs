//! Entity-layout optimization for time-series tables.

mod budget;
pub use budget::{OptimizeBudget, OptimizeOutcome, OptimizePlan};

use std::collections::{BTreeSet, HashMap, HashSet};

use snafu::{Backtrace, ResultExt, Snafu};

use crate::{
    batch_schema::MissingColumnPolicy,
    coverage::{EntityCoverage, EntityIdentity, io::CoverageSidecarError},
    formats::parquet::{
        ENTITY_REWRITE_TARGET_BYTES, EntityRewriteError, PreparedEntitySource, RewriteFileGuards,
        RewriteTarget, cleanup_rewrite_files, is_sorted_rewrite_output, prepare_entity_source,
        rewrite_masked_segment, stage_entity_rewrite,
    },
    metadata::{
        index::IndexValueError, protocol::TableProtocolError,
        schema_compat::SchemaCompatibilityError, segments::SegmentEntityLayout,
    },
    storage::StorageError,
    table::{
        TableError, TimeSeriesTable,
        compaction::{
            CompactError, CompactionPlan, plan_compaction_for_segments,
            staging::{CompactionFiles, stage_plan},
        },
    },
    transaction_log::{CommitError, LogAction, SegmentMeta, TableState, log_store::CommitFiles},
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

    /// Reading source file sizes or Parquet metadata for a cost estimate failed.
    #[snafu(display("Failed to estimate sorted rewrite cost: {source}"))]
    Estimate {
        /// Source inspection error with the original storage or Parquet failure.
        #[snafu(source(from(EntityRewriteError, Box::new)), backtrace)]
        source: Box<EntityRewriteError>,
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

    /// Compaction of live single-entity files failed.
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
    /// Whether optimization required no replacements.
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

fn optimization_candidates(state: &TableState) -> Result<Vec<&SegmentMeta>, IndexValueError> {
    Ok(state
        .segments_sorted_by_index()?
        .into_iter()
        .filter(|segment| {
            segment.entity_layout == SegmentEntityLayout::Mixed || segment.deletion_vector.is_some()
        })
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

fn select_single_companions<'a, 'b>(
    segments: impl IntoIterator<Item = &'a SegmentMeta>,
    mixed_sources: impl IntoIterator<Item = (u64, u64, &'b EntityCoverage)>,
    target_bytes: u64,
) -> Vec<&'a SegmentMeta> {
    let mut remaining = HashMap::new();
    for (rows, bytes, coverage) in mixed_sources {
        let rows = u128::from(rows);
        // The coverage counts indexed rows. Any unindexed rows may belong to this identity.
        let null_rows = rows.saturating_sub(coverage.cardinality());
        for (identity, intervals) in coverage.iter() {
            let entity_rows = (u128::from(intervals.cardinality()) + null_rows).min(rows);
            let bytes = (u128::from(bytes) * entity_rows).div_ceil(rows.max(1)) as u64;
            let budget = remaining.entry(identity).or_insert(target_bytes);
            *budget = budget.saturating_sub(bytes);
        }
    }
    segments
        .into_iter()
        .filter(|source| {
            let (SegmentEntityLayout::Single(key), Some(bytes)) =
                (&source.entity_layout, source.file_size)
            else {
                return false;
            };
            if bytes >= target_bytes {
                return false;
            }
            let Some(budget) = remaining.get_mut(key) else {
                return false;
            };
            let Some(after) = budget.checked_sub(bytes) else {
                return false;
            };
            *budget = after;
            true
        })
        .collect()
}

fn entities_with_full_single_files<'a>(
    segments: &[&'a SegmentMeta],
    target_bytes: u64,
) -> HashSet<&'a EntityIdentity> {
    segments
        .iter()
        .filter_map(|source| {
            let (SegmentEntityLayout::Single(identity), Some(size)) =
                (&source.entity_layout, source.file_size)
            else {
                return None;
            };
            (size >= target_bytes).then_some(identity)
        })
        .collect()
}

fn select_packable_singles<'a>(
    segments: &[&'a SegmentMeta],
    target_bytes: u64,
    dedicated_entities: &HashSet<&EntityIdentity>,
) -> Vec<&'a SegmentMeta> {
    segments
        .iter()
        .copied()
        .filter(|source| {
            let (SegmentEntityLayout::Single(identity), Some(size)) =
                (&source.entity_layout, source.file_size)
            else {
                return false;
            };
            // Keep the undersized tail of an oversized entity with its own layout.
            size < target_bytes && !dedicated_entities.contains(identity)
        })
        .collect()
}

fn invalid_plan(reason: impl Into<String>) -> OptimizeError {
    OptimizeError::InvalidStagedPlan {
        reason: reason.into(),
        backtrace: Backtrace::capture(),
    }
}

fn rollback_optimization(
    rewrite_files: &mut RewriteFileGuards,
    compaction_files: &mut CompactionFiles,
    source: OptimizeError,
) -> OptimizeError {
    let mut cleanup_errors = compaction_files.cleanup();
    cleanup_errors.extend(cleanup_rewrite_files(rewrite_files));
    if cleanup_errors.is_empty() {
        source
    } else {
        OptimizeError::Rollback {
            source: Box::new(source),
            cleanup_errors,
        }
    }
}

struct EntityPlan<'a> {
    mixed: Vec<PreparedEntitySource<'a>>,
    overlapping_sorted: Vec<&'a SegmentMeta>,
    singles: Vec<&'a SegmentMeta>,
    target: RewriteTarget<'a>,
}

impl<'a> EntityPlan<'a> {
    fn sources(&self) -> impl Iterator<Item = &'a SegmentMeta> + '_ {
        self.mixed
            .iter()
            .map(|item| item.source)
            .chain(self.overlapping_sorted.iter().copied())
            .chain(self.singles.iter().copied())
    }
}

/// Disjoint source groups in staging order. A mask on a source already selected
/// for packing or compaction is applied by that rewrite.
struct RewritePlan<'a> {
    candidate_count: u64,
    entities: Option<EntityPlan<'a>>,
    compaction: CompactionPlan<'a>,
    masked: Vec<&'a SegmentMeta>,
}

impl<'a> RewritePlan<'a> {
    fn sources(&self) -> impl Iterator<Item = &'a SegmentMeta> + '_ {
        self.entities
            .iter()
            .flat_map(EntityPlan::sources)
            .chain(
                self.compaction
                    .iter()
                    .flat_map(|group| group.inputs.iter().copied()),
            )
            .chain(self.masked.iter().copied())
    }
}

impl TimeSeriesTable {
    async fn plan_rewrites(
        &self,
        pack_entities: bool,
        target_bytes: usize,
    ) -> Result<RewritePlan<'_>, OptimizeError> {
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

        let (mixed, mut masked): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .partition(|source| source.entity_layout == SegmentEntityLayout::Mixed);
        if candidate_count != 0 {
            starting_version
                .checked_add(1)
                .ok_or_else(|| OptimizeError::CountOverflow {
                    field: "committed_version",
                    backtrace: Backtrace::capture(),
                })?;
        }

        let entities = self
            .plan_entities(&mixed, pack_entities, target_bytes)
            .await?;
        let mut selected: HashSet<_> = entities
            .iter()
            .flat_map(EntityPlan::sources)
            .map(|s| s.path.as_str())
            .collect();
        let compaction = if self.index.entity_columns.is_empty() {
            Vec::new()
        } else {
            plan_compaction_for_segments(
                self.state
                    .segments
                    .values()
                    .filter(|s| !selected.contains(s.path.as_str())),
                None,
            )?
        };
        selected.extend(
            compaction
                .iter()
                .flat_map(|group| group.inputs.iter().map(|s| s.path.as_str())),
        );
        masked.retain(|s| !selected.contains(s.path.as_str()));
        Ok(RewritePlan {
            candidate_count,
            entities,
            compaction,
            masked,
        })
    }

    async fn plan_entities<'a>(
        &'a self,
        mixed: &[&'a SegmentMeta],
        pack_entities: bool,
        target_bytes: usize,
    ) -> Result<Option<EntityPlan<'a>>, OptimizeError> {
        if !pack_entities && mixed.is_empty() {
            return Ok(None);
        }
        let segments = self.state.segments_sorted_by_index()?;
        let mut dedicated_entities = HashSet::new();
        let (mut new_singles, sorted_singles): (Vec<_>, Vec<_>) = if pack_entities {
            dedicated_entities = entities_with_full_single_files(&segments, target_bytes as u64);
            select_packable_singles(&segments, target_bytes as u64, &dedicated_entities)
                .into_iter()
                .partition(|source| {
                    // A mask can change which entities remain in a previously sorted file.
                    source.deletion_vector.is_some() || !is_sorted_rewrite_output(source)
                })
        } else {
            (Vec::new(), Vec::new())
        };
        if mixed.is_empty() && new_singles.is_empty() {
            return Ok(None);
        }
        let schema = crate::metadata::schema_compat::require_table_schema(&self.state.table_meta)?;
        let policy = MissingColumnPolicy::from_table_requirements(&self.state.table_meta);
        let mut prepared = Vec::new();
        for source in mixed {
            prepared.push(
                prepare_entity_source(self.location(), schema, &self.index, source, policy, true)
                    .await?,
            );
        }

        let overlapping_sorted = if pack_entities {
            let incoming: BTreeSet<_> = prepared
                .iter()
                .flat_map(|source| source.coverage.iter().map(|(identity, _)| identity))
                .chain(new_singles.iter().copied().filter_map(
                    |source| match &source.entity_layout {
                        SegmentEntityLayout::Single(identity) => Some(identity),
                        _ => None,
                    },
                ))
                .collect();
            let overlapping: Vec<_> = segments
                .iter()
                .copied()
                .filter(|source| {
                    let SegmentEntityLayout::Sorted {
                        entity_min,
                        entity_max,
                    } = &source.entity_layout
                    else {
                        return false;
                    };
                    incoming
                        .range::<EntityIdentity, _>(entity_min.as_ref()..=entity_max.as_ref())
                        .next()
                        .is_some()
                })
                .collect();
            if mixed.is_empty() && overlapping.is_empty() && incoming.len() < 2 {
                return Ok(None);
            }
            // A Single left by a prior sorted rewrite can share again when its entity has new rows.
            let singles_with_new_rows = sorted_singles.into_iter().filter(|source| {
                matches!(&source.entity_layout, SegmentEntityLayout::Single(identity) if incoming.contains(identity))
            });
            new_singles.extend(singles_with_new_rows);
            overlapping
        } else {
            Vec::new()
        };
        let singles = if pack_entities {
            new_singles
        } else {
            select_single_companions(
                segments,
                prepared
                    .iter()
                    .map(|source| (source.source.row_count, source.file_size, &source.coverage)),
                target_bytes as u64,
            )
        };
        let target = if pack_entities {
            RewriteTarget::Sorted {
                target_bytes,
                dedicated_entities,
            }
        } else {
            RewriteTarget::Single(target_bytes)
        };
        Ok(Some(EntityPlan {
            mixed: prepared,
            overlapping_sorted,
            singles,
            target,
        }))
    }

    async fn stage_optimized_entities(
        &self,
        plan: EntityPlan<'_>,
        rewrite_files: &mut RewriteFileGuards,
        materialized: &mut HashSet<EntityIdentity>,
    ) -> Result<Vec<SegmentMeta>, OptimizeError> {
        let schema = crate::metadata::schema_compat::require_table_schema(&self.state.table_meta)?;
        let policy = MissingColumnPolicy::from_table_requirements(&self.state.table_meta);
        let mut prepared = plan.mixed;
        for source in plan.overlapping_sorted {
            prepared.push(
                prepare_entity_source(self.location(), schema, &self.index, source, policy, true)
                    .await?,
            );
        }
        for source in plan.singles {
            prepared.push(
                prepare_entity_source(self.location(), schema, &self.index, source, policy, true)
                    .await
                    .map_err(CompactError::from)?,
            );
        }

        let staged = stage_entity_rewrite(
            self.location(),
            schema,
            &self.index,
            &prepared,
            rewrite_files,
            plan.target,
        )
        .await?;
        materialized.extend(staged.materialized_identities);
        Ok(staged
            .replacements
            .into_iter()
            .map(|replacement| replacement.meta)
            .collect())
    }

    /// Remove masked rows and optimize entity layout with a 1 GiB file target.
    /// Tables that use sorted multi-entity segments continue using that layout.
    ///
    /// Optimization preserves logical rows, schema, and per-entity coverage,
    /// but may change physical row order.
    ///
    /// # Errors
    ///
    /// Returns [`TableError`] when optimization is not applicable, staging or
    /// validation fails, the commit cannot be confirmed, or rollback fails.
    pub async fn optimize(&mut self) -> Result<OptimizeReport, TableError> {
        self.optimize_with_layout(
            self.state.table_meta.declares_sorted_entity_segments(),
            ENTITY_REWRITE_TARGET_BYTES,
        )
        .await
    }

    /// Optimize and allow small entities to share an index-sorted Parquet file.
    ///
    /// Rows are ordered by complete entity key, then by index. The first
    /// multi-entity replacement enables the sorted-segment table protocol feature.
    ///
    /// # Errors
    ///
    /// Returns [`TableError`] when staging, validation, publication, or cleanup fails.
    pub async fn optimize_sorted(&mut self) -> Result<OptimizeReport, TableError> {
        self.optimize_with_layout(true, ENTITY_REWRITE_TARGET_BYTES)
            .await
    }

    /// Preview the next sorted optimization without creating files or committing.
    ///
    /// Planning reads mixed source metadata and coverage, and the Parquet footers
    /// of inputs being packed. Index inspection can scan mixed files without
    /// usable statistics. Execution replans against the handle's current snapshot.
    ///
    /// # Errors
    ///
    /// Returns a table error for stale handles, incompatible tables, invalid
    /// inputs, or unreadable metadata needed for the estimate.
    pub async fn plan_optimize_sorted(&self) -> Result<OptimizePlan, TableError> {
        let result: Result<_, OptimizeError> = async {
            self.plan_rewrites(true, ENTITY_REWRITE_TARGET_BYTES)
                .await?
                .estimate(self)
                .await
        }
        .await;
        match result {
            Ok(plan) => Ok(plan),
            Err(error) => Err(self.classify_optimize_error(error).await)
                .context(crate::table::error::OptimizeSnafu),
        }
    }

    /// Run [sorted optimization](Self::optimize_sorted) only if all limits fit.
    ///
    /// Returns [OptimizeOutcome::Deferred] with the current estimate when a
    /// limit is exceeded, leaving the table and its files unchanged. An empty
    /// plan completes as a no-op even when all limits are zero.
    ///
    /// # Examples
    ///
    /// Let small appends accumulate until a rewrite fits a 10x row budget.
    ///
    /// ```no_run
    /// use timeseries_table_format::prelude::*;
    ///
    /// # async fn maintain(table: &mut TimeSeriesTable) -> Result<(), TableError> {
    /// let budget = OptimizeBudget {
    ///     max_rewrite_amplification: Some(10),
    ///     ..Default::default()
    /// };
    /// match table.optimize_sorted_with_budget(budget).await? {
    ///     OptimizeOutcome::Deferred(OptimizePlan { rows_to_rewrite, .. }) => {
    ///         println!("Deferred a rewrite of {rows_to_rewrite} rows");
    ///     }
    ///     OptimizeOutcome::Completed(report) => println!("Wrote {} rows", report.rows_written),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same errors as [Self::plan_optimize_sorted] and [Self::optimize_sorted].
    pub async fn optimize_sorted_with_budget(
        &mut self,
        budget: OptimizeBudget,
    ) -> Result<OptimizeOutcome, TableError> {
        self.run_optimization(true, ENTITY_REWRITE_TARGET_BYTES, budget)
            .await
    }

    async fn optimize_with_layout(
        &mut self,
        pack_entities: bool,
        target_bytes: usize,
    ) -> Result<OptimizeReport, TableError> {
        match self
            .run_optimization(pack_entities, target_bytes, OptimizeBudget::default())
            .await?
        {
            OptimizeOutcome::Completed(report) => Ok(report),
            OptimizeOutcome::Deferred(_) => {
                Err(invalid_plan("unrestricted optimization was deferred"))
                    .context(crate::table::error::OptimizeSnafu)
            }
        }
    }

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
    async fn run_optimization(
        &mut self,
        pack_entities: bool,
        target_bytes: usize,
        budget: OptimizeBudget,
    ) -> Result<OptimizeOutcome, TableError> {
        let mut rewrite_files = Vec::new();
        let mut compaction_files = CompactionFiles::default();
        let result: Result<OptimizeOutcome, OptimizeError> = async {
            let starting_version = self.state.version;
            self.log.ensure_writable()?;
            let plan = self.plan_rewrites(pack_entities, target_bytes).await?;
            if budget != OptimizeBudget::default() {
                let estimate = plan.estimate(self).await?;
                if budget.exceeded_by(&estimate) {
                    return Ok(OptimizeOutcome::Deferred(estimate));
                }
            }
            let candidate_count = plan.candidate_count;
            let removed: Vec<_> = plan.sources().cloned().collect();
            let mut identities = HashSet::new();
            let mut added = match plan.entities {
                Some(entities) => {
                    self.stage_optimized_entities(entities, &mut rewrite_files, &mut identities)
                        .await?
                }
                None => Vec::new(),
            };
            if !plan.compaction.is_empty() {
                let staged =
                    stage_plan(self, &plan.compaction)
                        .await
                        .map_err(|error| match error {
                            CompactError::Commit { source } => OptimizeError::from(source),
                            other => OptimizeError::from(other),
                        })?;
                compaction_files = staged.files;
                added.extend(staged.groups.into_iter().map(|group| group.output));
            }
            for &source in &plan.masked {
                let schema =
                    crate::metadata::schema_compat::require_table_schema(&self.state.table_meta)?;
                let mut files = Vec::new();
                let replacement = rewrite_masked_segment(
                    self.location(),
                    schema,
                    &self.index,
                    source,
                    MissingColumnPolicy::from_table_requirements(&self.state.table_meta),
                    &mut files,
                    &mut identities,
                )
                .await;
                rewrite_files.extend(files);
                added.push(
                    replacement.map_err(|source| OptimizeError::MaskedSegmentRewrite {
                        source: Box::new(source),
                    })?,
                );
            }
            let mut report = OptimizeReport::no_op(starting_version);
            report.no_op = removed.is_empty();
            report.candidate_source_segments = candidate_count;
            report.source_segments_replaced = count("source_segments_replaced", removed.len())?;
            report.replacement_segments_written =
                count("replacement_segments_written", added.len())?;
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
                    identities.insert(identity.clone());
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
                return Ok(OptimizeOutcome::Completed(report));
            }
            let mut updated_meta = None;
            if !self.state.table_meta.declares_sorted_entity_segments()
                && added.iter().any(|segment| {
                    matches!(segment.entity_layout, SegmentEntityLayout::Sorted { .. })
                })
            {
                let mut meta = self.state.table_meta.clone();
                meta.enable_sorted_entity_segments();
                actions.push(LogAction::UpdateTableMeta(meta.clone()));
                updated_meta = Some(meta);
            }
            report.committed_version = self
                .log
                .publish_commit_with_files(
                    starting_version,
                    "optimize",
                    actions,
                    Default::default(),
                    CommitFiles::SharedCoverage(&plan.masked),
                    || {
                        for (_, guard) in &mut rewrite_files {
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
            if let Some(meta) = updated_meta {
                self.state.table_meta = meta;
            }
            Ok(OptimizeOutcome::Completed(report))
        }
        .await;
        let result = match result {
            Err(OptimizeError::Commit { source }) if source.may_have_committed() => {
                Err(OptimizeError::Commit { source })
            }
            Err(error) => Err(rollback_optimization(
                &mut rewrite_files,
                &mut compaction_files,
                self.classify_optimize_error(error).await,
            )),
            ok => ok,
        };

        let span = tracing::Span::current();
        match &result {
            Ok(OptimizeOutcome::Deferred(_)) => {
                span.record("outcome", "deferred");
            }
            Ok(OptimizeOutcome::Completed(report)) => {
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

    async fn classify_optimize_error(&self, error: OptimizeError) -> OptimizeError {
        let conflict = match &error {
            OptimizeError::Estimate { source }
            | OptimizeError::MixedSegmentRewrite { source }
            | OptimizeError::MaskedSegmentRewrite { source }
                if !matches!(source.as_ref(), EntityRewriteError::Cleanup { .. }) =>
            {
                self.expired_rewrite_conflict(source.as_ref()).await
            }
            OptimizeError::Compaction { source }
                if matches!(source.as_ref(), CompactError::EntitySource { .. }) =>
            {
                self.expired_rewrite_conflict(source.as_ref()).await
            }
            OptimizeError::CoverageSidecar { source } => {
                self.expired_rewrite_conflict(source.as_ref()).await
            }
            _ => None,
        };
        conflict.map(OptimizeError::from).unwrap_or(error)
    }
}

#[cfg(test)]
mod tests {
    mod budget_tests;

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

    #[test]
    fn sorting_does_not_repack_the_small_tail_of_a_large_entity() {
        let mut full = segment("data/full.parquet", single_identity(), 1);
        full.file_size = Some(100);
        let tail = segment("data/tail.parquet", single_identity(), 2);
        let small = segment(
            "data/small.parquet",
            SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["B".into()]).unwrap()),
            3,
        );
        let segments = [&full, &tail, &small];
        let dedicated_entities = entities_with_full_single_files(&segments, 100);
        assert_eq!(
            select_packable_singles(&segments, 100, &dedicated_entities),
            [&small]
        );
    }

    #[test]
    fn mixed_rewrite_does_not_pull_unbounded_single_history_into_one_job() {
        let SegmentEntityLayout::Single(identity) = single_identity() else {
            unreachable!();
        };
        let mut coverage = EntityCoverage::empty();
        coverage.union_coverage(identity, crate::coverage::Coverage::empty());
        let singles: Vec<_> = (1..=10)
            .map(|minute| {
                let mut source = segment(&format!("history-{minute}"), single_identity(), minute);
                source.file_size = Some(80);
                source
            })
            .collect();

        assert_eq!(
            select_single_companions(&singles, [(1, 10, &coverage)], 100),
            [&singles[0]]
        );
    }

    #[test]
    fn a_small_entity_can_merge_with_history_from_a_large_mixed_source() {
        let SegmentEntityLayout::Single(a) = single_identity() else {
            unreachable!();
        };
        let b = EntityIdentity::try_new(vec!["B".into()]).unwrap();
        let mut coverage = EntityCoverage::empty();
        coverage.union_coverage(a, [0].into_iter().collect());
        coverage.union_coverage(b.clone(), (0..3_999).collect());
        let mut a_history = segment("a-history", single_identity(), 1);
        a_history.file_size = Some(1_079);
        let mut b_history = segment("b-history", SegmentEntityLayout::Single(b), 2);
        b_history.file_size = Some(1_079);
        let singles = [a_history, b_history];

        assert_eq!(
            select_single_companions(&singles, [(4_000, 43_077, &coverage)], 4_000),
            [&singles[0]]
        );
        assert!(select_single_companions(&singles, [(5_000, 43_077, &coverage)], 4_000).is_empty());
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
            .map(|segment| segment.path.clone())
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
                .map(|segment| segment.path.clone())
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
        let source = crate::storage::ensure_canonical_relative_storage_path(path)
            .expect_err("parent traversal must fail");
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

        assert!(match error {
            TableError::Optimize {
                source: boxed_source,
            } => matches!(*boxed_source, OptimizeError::Protocol {
                    source: TableProtocolError::UnsupportedWriterFeatures { features },
                    ..
                } if features == ["future_writer"]),
            _ => false,
        });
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

        assert!(match error {
            TableError::Optimize {
                source: boxed_source,
            } =>
                matches!(*boxed_source, OptimizeError::NotApplicable { table_root } if table_root == temp.path().display().to_string()),
            _ => false,
        });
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

        assert!(match error {
            TableError::Optimize {
                source: boxed_source,
            } =>
                matches!(*boxed_source, OptimizeError::SchemaValidation { source, .. } if matches!(*source, SchemaCompatibilityError::MissingTableSchema)),
            _ => false,
        });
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

        assert!(
            matches!(error, TableError::Optimize { source } if matches!(source.as_ref(), OptimizeError::InvalidSegmentBounds {
                source: IndexValueError::DomainMismatch { .. },
                ..
            }))
        );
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

        assert!(match error {
            TableError::Optimize {
                source: boxed_source,
            } => matches!(*boxed_source, OptimizeError::MixedSegmentRewrite { source } if matches!(
                *source,
                EntityRewriteError::CoverageSidecar {
                    source: CoverageSidecarError::Storage {
                        source: StorageError::NotFound { .. }
                    }
                }
            )),
            _ => false,
        });
        assert_eq!(table.state(), &state_before);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }

    #[tokio::test]
    async fn optimize_atomically_replaces_one_mixed_source() -> Result<(), TableError> {
        use arrow::array::TimestampMillisecondArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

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
            &[Some(61_000), Some(62_000), Some(1_000), Some(2_000)],
            &["A", "B", "A", "B"],
            &[11.0, 21.0, 10.0, 20.0],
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
        for segment in table.state().segments.values() {
            let file = std::fs::File::open(temp.path().join(&segment.path)).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap();
            let timestamps: Vec<_> = reader
                .flat_map(|batch| {
                    batch
                        .unwrap()
                        .column(0)
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(timestamps.len(), 2);
            assert!(timestamps.is_sorted());
        }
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
    async fn missing_mixed_source_leaves_the_snapshot_and_objects_unchanged()
    -> Result<(), TableError> {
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

        assert!(
            matches!(error, TableError::Optimize { source } if matches!(source.as_ref(), OptimizeError::MixedSegmentRewrite { .. }))
        );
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
        let TableError::Optimize { source } = error else {
            panic!("expected optimization error: {error}");
        };
        let OptimizeError::Commit {
            source: CommitError::Conflict {
                expected, found, ..
            },
        } = *source
        else {
            panic!("expected version conflict: {source}");
        };
        assert_eq!((expected, found), (base, report.committed_version));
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

        assert!(
            matches!(error, TableError::Optimize { source } if matches!(source.as_ref(), OptimizeError::Commit {
                source: CommitError::Conflict { .. }
            }))
        );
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
    async fn optimize_merges_a_live_single_segment_with_only_null_indexes() -> TestResult {
        use arrow::array::TimestampMillisecondArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let temp = TempDir::new()?;
        let root = temp.path();
        let mut table = TimeSeriesTable::create(
            TableLocation::local(root),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let mixed_path =
            append_mixed_source(&mut table, root, "data/next.parquet", 120_000).await?;
        let null_path = "data/null-index.parquet";
        write_arrow_parquet_with_unit(
            &root.join(null_path),
            TimeUnit::Millisecond,
            &[None],
            &["A"],
            &[1.0],
        )?;
        // A rotated rewrite shard can contain null indexes only, with inherited bounds.
        let (mut null_segment, _) = crate::formats::parquet::segment_meta::inspect_segment(
            table.location(),
            Path::new(null_path),
            table.index_spec(),
            Some(&table.state().segments[&mixed_path]),
        )
        .await?;
        let coverage = crate::formats::parquet::compute_segment_entity_coverage(
            table.location(),
            Path::new(null_path),
            table.index_spec(),
        )
        .await?;
        let sidecar = "_coverage/segments/null-index.roar";
        crate::coverage::io::write_coverage_sidecar_new_bytes(
            table.location(),
            Path::new(sidecar),
            &crate::coverage::serde::entity_coverage_to_bytes(&coverage)?,
        )
        .await?;
        null_segment.coverage_path = Some(sidecar.to_owned());
        null_segment.entity_layout = single_identity();
        table
            .log
            .commit_with_expected_version(
                table.state().version,
                vec![LogAction::AddSegment(null_segment)],
            )
            .await?;
        table.refresh().await?;

        let report = table.optimize().await?;
        assert_eq!((report.rows_read, report.rows_written), (5, 5));
        assert_eq!(report.replacement_segments_written, 2);

        let source = table
            .state()
            .segments
            .values()
            .find(|segment| segment.entity_layout == single_identity())
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
            root.join(&source.path),
        )?)?
        .build()?;
        let mut timestamps = Vec::new();
        for batch in reader {
            let batch = batch?;
            let time = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            timestamps.extend(time.iter());
        }
        assert_eq!(timestamps, [None, Some(121_000), Some(181_000)]);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_sorted_rewrites_only_the_range_overlapping_new_entities() -> TestResult {
        use arrow::array::{StringArray, TimestampMillisecondArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let temp = TempDir::new()?;
        let root = temp.path();
        let location = TableLocation::local(root);
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let early = "data/early.parquet";
        write_arrow_parquet_with_unit(
            &root.join(early),
            TimeUnit::Millisecond,
            &[Some(60_000), Some(0)],
            &["C", "A"],
            &[3.0, 1.0],
        )?;
        append_parquet_fixture(&mut table, early).await?;
        table.optimize_sorted().await?;
        let early = table.state.segments.values().next().unwrap().clone();

        let distant = "data/distant.parquet";
        write_arrow_parquet_with_unit(
            &root.join(distant),
            TimeUnit::Millisecond,
            &[Some(60_000), Some(0)],
            &["Z", "X"],
            &[6.0, 4.0],
        )?;
        append_parquet_fixture(&mut table, distant).await?;
        assert_eq!(table.optimize().await?.source_segments_replaced, 1);
        assert_eq!(table.state.segments.get(&early.path), Some(&early));
        let distant = table
            .state
            .segments
            .values()
            .find(|segment| segment.path != early.path)
            .unwrap()
            .clone();

        // This append is outside the old file's time bounds and shares one entity.
        append_single_a(&mut table, root).await?;
        let sidecar = root.join(distant.coverage_path.as_deref().unwrap());
        let parked = sidecar.with_extension("parked");
        std::fs::rename(&sidecar, &parked)?;
        let report = table.optimize().await;
        std::fs::rename(&parked, &sidecar)?;
        let report = report?;
        assert_eq!(
            (
                report.source_segments_replaced,
                report.replacement_segments_written
            ),
            (2, 1)
        );
        assert_eq!((report.rows_read, report.rows_written), (3, 3));
        assert_eq!(table.state.segments.get(&distant.path), Some(&distant));
        assert!(!table.state.segments.contains_key(&early.path));

        let segment = table
            .state
            .segments
            .values()
            .find(|segment| segment.path != distant.path)
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
            root.join(&segment.path),
        )?)?;
        let schema = reader.schema().clone();
        let batch = arrow::compute::concat_batches(
            &schema,
            &reader.build()?.collect::<Result<Vec<_>, _>>()?,
        )?;
        let entities = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let times = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        assert_eq!(
            entities.iter().zip(times.iter()).collect::<Vec<_>>(),
            [
                (Some("A"), Some(0)),
                (Some("A"), Some(240_000)),
                (Some("C"), Some(60_000))
            ]
        );

        let mut reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        assert!(reopened.optimize().await?.no_op);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_sorted_can_pack_existing_single_files() -> TestResult {
        let temp = TempDir::new()?;
        let root = temp.path();
        let mut table = TimeSeriesTable::create(
            TableLocation::local(root),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_single_a(&mut table, root).await?;
        let other = "data/other.parquet";
        write_arrow_parquet_with_unit(
            &root.join(other),
            TimeUnit::Millisecond,
            &[Some(2_000)],
            &["B"],
            &[3.0],
        )?;
        append_parquet_fixture(&mut table, other).await?;
        assert!(table.optimize().await?.no_op);
        let report = table.optimize_sorted().await?;
        assert_eq!(
            (
                report.source_segments_replaced,
                report.replacement_segments_written
            ),
            (2, 1)
        );
        assert_eq!(report.distinct_identities_materialized, 2);
        assert!(table.optimize().await?.no_op);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_sorted_revisits_standalone_outputs_only_when_their_entity_has_new_rows()
    -> TestResult {
        let temp = TempDir::new()?;
        let root = temp.path();
        let mut table = TimeSeriesTable::create(
            TableLocation::local(root),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        let times: Vec<_> = (0..2_048).map(|row| Some(row * 60_000)).collect();
        let prices: Vec<_> = (0..times.len())
            .map(|row| {
                let mantissa = (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 12;
                f64::from_bits(1.0f64.to_bits() | mantissa)
            })
            .collect();
        for (entity, path) in [("A", "data/a.parquet"), ("C", "data/c.parquet")] {
            write_arrow_parquet_with_unit(
                &root.join(path),
                TimeUnit::Millisecond,
                &times,
                &vec![entity; times.len()],
                &prices,
            )?;
            append_parquet_fixture(&mut table, path).await?;
        }
        let target = table
            .state
            .segments
            .values()
            .map(|segment| segment.file_size.unwrap() as usize)
            .max()
            .unwrap()
            + 4 * 1024;
        let first = table.optimize_with_layout(true, target).await?;
        assert_eq!(first.source_segments_replaced, 2);
        assert_eq!(first.replacement_segments_written, 2);
        assert!(!table.state.table_meta.declares_sorted_entity_segments());
        assert!(table.optimize_with_layout(true, target).await?.no_op);
        let unrelated = table
            .state
            .segments
            .values()
            .find(|segment| segment.entity_layout == single_identity())
            .unwrap()
            .clone();

        let path = "data/new.parquet";
        write_arrow_parquet_with_unit(
            &root.join(path),
            TimeUnit::Millisecond,
            &[Some(2_048 * 60_000); 2],
            &["C", "D"],
            &[12.0, 13.0],
        )?;
        append_parquet_fixture(&mut table, path).await?;
        let plan = table.plan_optimize_sorted().await?;
        assert_eq!((plan.pending_rows, plan.rows_to_rewrite), (2, 2_050));
        let next = table.optimize_with_layout(true, target).await?;
        assert_eq!(next.source_segments_replaced, 2);
        assert_eq!(next.replacement_segments_written, 1);
        assert_eq!(next.rows_written, 2_050);
        assert_eq!(table.state.segments.get(&unrelated.path), Some(&unrelated));
        assert!(table.state.table_meta.declares_sorted_entity_segments());
        assert!(table.optimize_with_layout(true, target).await?.no_op);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_sorted_packs_entities_and_publishes_the_protocol_with_the_file() -> TestResult
    {
        use arrow::array::{Float64Array, StringArray, TimestampMillisecondArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let temp = TempDir::new()?;
        let root = temp.path();
        let location = TableLocation::local(root);
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        for (name, start) in [("data/early.parquet", 0), ("data/later.parquet", 60_000)] {
            write_arrow_parquet_with_unit(
                &root.join(name),
                TimeUnit::Millisecond,
                &[
                    Some(start + 120_000),
                    Some(start),
                    Some(start + 121_000),
                    Some(start + 1_000),
                ],
                &["A", "A", "B", "B"],
                &[1.0, 2.0, 3.0, 4.0],
            )?;
            append_parquet_fixture(&mut table, name).await?;
        }
        append_single_a(&mut table, root).await?;

        let report = table.optimize_sorted().await?;
        assert_eq!(report.committed_version, report.starting_version + 1);
        assert_eq!((report.rows_read, report.rows_written), (9, 9));
        assert_eq!(report.source_segments_replaced, 3);
        assert_eq!(report.replacement_segments_written, 1);
        assert_eq!(report.distinct_identities_materialized, 2);
        assert_eq!(
            files_below(&root.join(layout::SORTED_ENTITY_REWRITE_DATA_DIR))?.len(),
            1
        );
        assert!(table.state.table_meta.declares_sorted_entity_segments());
        let segment = table.state.segments.values().next().unwrap();
        assert_eq!(
            segment.entity_layout,
            SegmentEntityLayout::Sorted {
                entity_min: Box::new(EntityIdentity::try_new(vec!["A".into()])?),
                entity_max: Box::new(EntityIdentity::try_new(vec!["B".into()])?),
            }
        );
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
            root.join(&segment.path),
        )?)?
        .build()?;
        let mut actual = Vec::new();
        for batch in reader {
            let batch = batch?;
            let times = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let entities = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let prices = batch
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            actual.extend((0..batch.num_rows()).map(|row| {
                (
                    entities.value(row).to_owned(),
                    times.value(row),
                    prices.value(row),
                )
            }));
        }
        let expected = [
            ("A", 0, 2.0),
            ("A", 60_000, 2.0),
            ("A", 120_000, 1.0),
            ("A", 180_000, 1.0),
            ("A", 240_000, 12.0),
            ("B", 1_000, 4.0),
            ("B", 61_000, 4.0),
            ("B", 121_000, 3.0),
            ("B", 181_000, 3.0),
        ];
        assert_eq!(
            actual
                .iter()
                .map(|(entity, time, price)| (entity.as_str(), *time, *price))
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            TimeSeriesTable::open(location.clone()).await?.state(),
            table.state()
        );
        table.write_checkpoint().await?;
        let mut reopened = TimeSeriesTable::open(location).await?;
        assert_eq!(reopened.state(), table.state());
        assert!(reopened.optimize().await?.no_op);

        let replacement = "data/replace.parquet";
        write_arrow_parquet_with_unit(
            &root.join(replacement),
            TimeUnit::Millisecond,
            &[Some(0)],
            &["A"],
            &[99.0],
        )?;
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(root.join(replacement))?)?
                .build()?;
        reopened.append_keep_new(reader).await?;
        assert!(
            reopened
                .state
                .segments
                .values()
                .any(|source| source.deletion_vector.is_some())
        );
        let masked = reopened.optimize().await?;
        assert_eq!(
            (masked.rows_written, masked.distinct_identities_materialized),
            (9, 2)
        );
        assert!(
            reopened
                .state
                .segments
                .values()
                .all(|source| source.deletion_vector.is_none())
        );
        assert!(reopened.optimize().await?.no_op);
        Ok(())
    }

    #[tokio::test]
    async fn optimize_writes_only_final_files_for_interleaved_sources() -> TestResult {
        use arrow::array::TimestampMillisecondArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let temp = TempDir::new()?;
        let root = temp.path();
        let mut table = TimeSeriesTable::create(
            TableLocation::local(root),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        for (name, start) in [
            ("data/early.parquet", 0),
            ("data/overlapping.parquet", 60_000),
        ] {
            write_arrow_parquet_with_unit(
                &root.join(name),
                TimeUnit::Millisecond,
                &[
                    Some(start),
                    Some(start + 1_000),
                    Some(start + 120_000),
                    Some(start + 121_000),
                ],
                &["A", "B", "A", "B"],
                &[1.0, 2.0, 3.0, 4.0],
            )?;
            append_parquet_fixture(&mut table, name).await?;
        }
        append_single_a(&mut table, root).await?;
        for source in table.state.segments.values_mut() {
            if source.entity_layout == SegmentEntityLayout::Mixed {
                source.file_size = None;
            }
        }

        let mut pause =
            crate::storage::pause_write_new_after_create(root.join(SEGMENT_COVERAGE_DIR));
        let mut optimization = Box::pin(table.optimize());
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut optimization => panic!("finished before staging pause: {result:?}"),
        }
        assert_eq!(
            files_below(&root.join(layout::ENTITY_REWRITE_DATA_DIR))?.len(),
            2
        );
        pause.release();
        let report = optimization.await?;
        assert_eq!(
            (
                report.source_segments_replaced,
                report.replacement_segments_written
            ),
            (3, 2)
        );

        let source = table
            .state()
            .segments
            .values()
            .find(|s| s.entity_layout == single_identity())
            .unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
            root.join(&source.path),
        )?)?;
        assert!(builder.metadata().row_groups().iter().all(|group| {
            group
                .columns()
                .iter()
                .all(|column| matches!(column.compression(), parquet::basic::Compression::ZSTD(_)))
        }));
        let reader = builder.build()?;
        let timestamps = reader
            .map(|batch| {
                let batch = batch?;
                Ok(batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .values()
                    .to_vec())
            })
            .collect::<Result<Vec<_>, parquet::errors::ParquetError>>()?;
        assert_eq!(timestamps.concat(), [0, 60_000, 120_000, 180_000, 240_000]);
        assert!(table.optimize().await?.no_op);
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

        assert!(
            matches!(error, TableError::Optimize { source } if matches!(source.as_ref(), OptimizeError::Commit {
                source: CommitError::AmbiguousOutcome { .. }
            }))
        );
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
    async fn cancelling_optimize_removes_unpublished_rewrite_files() -> Result<(), TableError> {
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
        assert!(
            matches!(table.optimize().await, Err(TableError::Optimize { source }) if matches!(source.as_ref(), OptimizeError::Commit {
                source: CommitError::PublicationUncertain { .. }
            }))
        );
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
        let mut rewrite_files = Vec::new();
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
            rewrite_files.push((path.clone(), guard));
            crate::storage::inject_cleanup_failure(absolute);
        }

        let error = rollback_optimization(
            &mut rewrite_files,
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
    async fn compaction_failure_after_entity_rewrite_rolls_back_staged_outputs() -> TestResult {
        let temp = TempDir::new()?;
        let location = TableLocation::local(temp.path());
        let mut table = TimeSeriesTable::create(
            location.clone(),
            make_table_meta_with_unit(LogicalTimestampUnit::Millis),
        )
        .await?;
        append_mixed_source(&mut table, temp.path(), "data/mixed.parquet", 0).await?;
        for (path, time) in [
            ("data/c-first.parquet", 0),
            ("data/c-second.parquet", 60_000),
        ] {
            write_arrow_parquet_with_unit(
                &temp.path().join(path),
                TimeUnit::Millisecond,
                &[Some(time)],
                &["C"],
                &[1.0],
            )?;
            append_parquet_fixture(&mut table, path).await?;
        }
        let entity_c = SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["C".into()])?);
        let single = table
            .state()
            .segments
            .values()
            .find(|s| s.entity_layout == entity_c)
            .unwrap();
        let failing_path = temp.path().join(&single.path);
        let before = table.state().clone();
        let files = optimization_objects(temp.path())?;

        let mut pause =
            crate::storage::pause_write_new_after_create(temp.path().join(SEGMENT_COVERAGE_DIR));
        let mut optimization = Box::pin(table.optimize());
        tokio::select! {
            () = pause.wait_until_paused() => {},
            result = &mut optimization => panic!("finished before staging outputs: {result:?}"),
        }
        assert_eq!(
            files_below(&temp.path().join(layout::ENTITY_REWRITE_DATA_DIR))?.len(),
            2
        );
        crate::storage::inject_parquet_read_failure(failing_path);
        pause.release();

        assert!(
            matches!(optimization.await, Err(TableError::Optimize { source }) if matches!(source.as_ref(), OptimizeError::Compaction { .. }))
        );
        assert_eq!(table.state(), &before);
        assert_eq!(TimeSeriesTable::open(location).await?.state(), &before);
        assert_eq!(optimization_objects(temp.path())?, files);
        let retry = table.optimize().await?;
        assert_eq!(
            (
                retry.candidate_source_segments,
                retry.source_segments_replaced,
                retry.replacement_segments_written
            ),
            (1, 3, 3)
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

        assert!(
            matches!(error, TableError::Optimize { source } if matches!(source.as_ref(), OptimizeError::CountOverflow {
                field: "committed_version",
                ..
            }))
        );
        assert_eq!(table.state().version, u64::MAX);
        assert_eq!(
            optimization_objects(temp.path()).expect("optimization objects"),
            objects_before
        );
        Ok(())
    }
}
