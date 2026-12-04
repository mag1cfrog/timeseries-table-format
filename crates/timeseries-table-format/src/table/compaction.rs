//! Plan and stage compaction for small Parquet segments.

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

/// Inputs to merge into one output file.
#[derive(Debug, PartialEq, Eq)]
pub struct CompactionGroup<'a> {
    /// Source segments in ordered-index order, with path as the final tie-breaker.
    pub inputs: Vec<&'a SegmentMeta>,
}

/// Plan rewrites against one snapshot. The default output target is 1 GiB.
///
/// Within each entity, pack files in index order using their compressed input sizes.
/// Skip files of unknown size, files at or above target, and groups of one.
/// Each group produces one file. Re-encoding can change its size.
/// Skip mixed segments. For tables without entity columns, pack files across the whole table.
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
    let target = target_file_size_bytes.map_or(1 << 30, NonZeroU64::get);
    let mut by_entity = BTreeMap::new();
    let mut segments: Vec<_> = state.segments.values().chain(split_outputs).collect();
    sort_segment_meta_by_index(&mut segments)?;
    for segment in segments {
        let identity = match &segment.entity_layout {
            SegmentEntityLayout::Single(identity) => Some(identity),
            SegmentEntityLayout::NotApplicable => None,
            SegmentEntityLayout::Mixed => continue,
        };
        if let Some(size) = segment.file_size
            && size < target
        {
            by_entity
                .entry(identity)
                .or_insert_with(Vec::new)
                .push((segment, size));
        }
    }

    let mut plan = Vec::new();
    for segments in by_entity.into_values() {
        let mut files = segments.into_iter().peekable();
        while let Some((first, mut bytes)) = files.next() {
            let mut inputs = vec![first];
            while let Some((next, size)) = files.next_if(|(_, size)| *size <= target - bytes) {
                inputs.push(next);
                bytes += size;
            }
            if inputs.len() > 1 {
                plan.push(CompactionGroup { inputs });
            }
        }
    }
    Ok(plan)
}

#[cfg(test)]
mod tests;
