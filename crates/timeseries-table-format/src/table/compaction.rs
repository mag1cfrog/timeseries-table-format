//! Plan and stage compaction for live single-entity Parquet segments.

mod error;
pub use error::CompactError;
pub(crate) mod staging;

use std::{collections::BTreeMap, num::NonZeroU64};

use crate::{
    metadata::{
        index::IndexValueError,
        segments::{SegmentEntityLayout, sort_segment_meta_by_index},
    },
    transaction_log::{SegmentMeta, TableState},
};

/// All groups selected for compaction in one table snapshot.
pub type CompactionPlan<'a> = Vec<CompactionGroup<'a>>;

/// Consecutive inputs for one entity and the number of output files the planner expects.
#[derive(Debug, PartialEq, Eq)]
pub struct CompactionGroup<'a> {
    /// Source segments in ordered-index order, with path as the final tie-breaker.
    pub inputs: Vec<&'a SegmentMeta>,
    /// Estimated number of evenly sized outputs, based on compressed input bytes.
    pub planned_output_count: u64,
}

/// Plan rewrites against one snapshot. The default output target is 1 GiB.
///
/// Within each entity, adjacent files below 75% of target can merge. A file
/// above 180% can split if it contains at least two rows. Other files, including
/// those with unknown size, break up runs of small files. Mixed-entity segments
/// and tables without entity columns have no compaction candidates.
///
/// An empty plan means no eligible rewrites. Planning performs no storage I/O.
///
/// # Errors
/// Returns an error if the snapshot's ordered-index bounds cannot be sorted.
pub fn plan_compaction(
    state: &TableState,
    target_file_size_bytes: Option<NonZeroU64>,
) -> Result<CompactionPlan<'_>, IndexValueError> {
    plan_compaction_with_split_outputs(state, [], target_file_size_bytes)
}

/// Plan over the snapshot plus staged single-entity outputs. The mixed source
/// files can stay in the snapshot because they never qualify for compaction.
pub(crate) fn plan_compaction_with_split_outputs<'a>(
    state: &'a TableState,
    split_outputs: impl IntoIterator<Item = &'a SegmentMeta>,
    target_file_size_bytes: Option<NonZeroU64>,
) -> Result<CompactionPlan<'a>, IndexValueError> {
    let target = target_bytes(target_file_size_bytes);
    // Use Apache Iceberg's 75% and 180% file rewrite thresholds. Splitting a file
    // just over 180% in half gives two files near 90% of target, both above the
    // 75% merge threshold, so the next pass leaves them alone.
    // https://iceberg.apache.org/docs/1.11.0/flink-maintenance/#rewritedatafiles-configuration
    let small_below = (target * 3).div_ceil(4);
    let large_above = split_threshold_bytes(target_file_size_bytes);
    let mut by_entity = BTreeMap::new();
    let mut segments: Vec<_> = state.segments.values().chain(split_outputs).collect();
    sort_segment_meta_by_index(&mut segments)?;
    for segment in segments {
        if let SegmentEntityLayout::Single(identity) = &segment.entity_layout {
            by_entity
                .entry(identity)
                .or_insert_with(Vec::new)
                .push(segment);
        }
    }

    let is_small = |segment: &SegmentMeta| {
        segment
            .file_size
            .is_some_and(|size| u128::from(size) < small_below)
    };
    let mut plan = Vec::new();
    for segments in by_entity.into_values() {
        for run in segments.chunk_by(|a, b| is_small(a) && is_small(b)) {
            let planned_output_count = if let [segment] = run {
                let Some(size) = segment.file_size else {
                    continue;
                };
                if u128::from(size) <= large_above || segment.row_count < 2 {
                    continue;
                }
                balanced_file_count(u128::from(size), target, small_below)
                    .min(u128::from(segment.row_count))
            } else {
                // Only adjacent inputs with known, small sizes form a multi-file run.
                let bytes = run.iter().filter_map(|s| s.file_size).map(u128::from).sum();
                balanced_file_count(bytes, target, small_below)
            };
            plan.push(CompactionGroup {
                inputs: run.to_vec(),
                planned_output_count: planned_output_count as u64,
            });
        }
    }
    Ok(plan)
}

fn target_bytes(target: Option<NonZeroU64>) -> u128 {
    u128::from(target.map_or(1 << 30, NonZeroU64::get))
}

fn split_threshold_bytes(target: Option<NonZeroU64>) -> u128 {
    target_bytes(target) * 9 / 5
}

fn balanced_file_count(bytes: u128, target: u128, small_below: u128) -> u128 {
    let count = bytes.div_ceil(target).max(1);
    // Spread a short tail over the other outputs if it would make all outputs small.
    if count > 1 && bytes / count < small_below {
        count - 1
    } else {
        count
    }
}

#[cfg(test)]
mod tests;
