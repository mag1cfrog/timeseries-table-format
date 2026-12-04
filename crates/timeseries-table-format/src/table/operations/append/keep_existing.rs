use std::collections::BTreeMap;

use arrow::{array::BooleanBuilder, compute::filter_record_batch, record_batch::RecordBatch};
use roaring::RoaringTreemap;
use snafu::ResultExt;

use super::{AppendError, AppendReport, ArrowInputSnafu, TimeSeriesTable};
use crate::{
    coverage::{Coverage, EntityCoverage, EntityIdentity},
    formats::parquet::{
        coverage::{duplicate_index_interval_error, map_and_insert_index_interval_id},
        entity_coverage::{entity_arrays, entity_identity_at, ordered_index_array},
    },
    metadata::index::IndexSpec,
};

/// Outcome of an append that keeps already stored rows.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeepExistingAppendReport {
    /// Published segment and appended row count, or `None` for a full replay.
    pub appended_segment: Option<AppendReport>,
    /// Number of input rows whose keys were already present.
    pub rows_skipped: u64,
}

pub(super) enum KeepExistingFilter {
    Global {
        stored: Coverage,
        seen: RoaringTreemap,
    },
    ByEntity {
        stored: EntityCoverage,
        seen: BTreeMap<EntityIdentity, RoaringTreemap>,
    },
}

impl KeepExistingFilter {
    pub(super) async fn load(table: &TimeSeriesTable) -> Result<Self, AppendError> {
        if table.index_spec().entity_columns.is_empty() {
            Ok(Self::Global {
                stored: table
                    .load_global_coverage_with_recovery::<AppendError>()
                    .await?,
                seen: RoaringTreemap::new(),
            })
        } else {
            Ok(Self::ByEntity {
                stored: table
                    .load_entity_coverage_with_recovery::<AppendError>()
                    .await?,
                seen: BTreeMap::new(),
            })
        }
    }

    pub(super) fn retain_uncovered(
        &mut self,
        batch: RecordBatch,
        index: &IndexSpec,
    ) -> Result<RecordBatch, AppendError> {
        let source = "append input";
        let ordered_index = ordered_index_array(&batch, source, index)?;
        let entities = entity_arrays(&batch, source, &index.entity_columns)?;
        let mut keep = BooleanBuilder::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let value = ordered_index.value(row, source, index)?.ok_or_else(|| {
                AppendError::NullKeepExistingIndex {
                    column: index.column.clone(),
                }
            })?;
            let (stored, seen) = match self {
                Self::Global { stored, seen } => (Some(&*stored), seen),
                Self::ByEntity { stored, seen } => {
                    let identity = entity_identity_at(&entities, row, source)?;
                    let stored_entry = stored.get(&identity);
                    (stored_entry, seen.entry(identity).or_default())
                }
            };
            let (interval, inserted) =
                map_and_insert_index_interval_id(seen, source, index, value)?;
            if !inserted {
                let identity = (!entities.is_empty())
                    .then(|| entity_identity_at(&entities, row, source))
                    .transpose()?;
                return Err(duplicate_index_interval_error(
                    source,
                    index,
                    identity.as_ref(),
                    interval,
                )
                .into());
            }
            keep.append_value(
                !stored.is_some_and(|coverage| coverage.present().contains(interval)),
            );
        }
        let keep = keep.finish();
        let mut kept_ranges = keep.values().set_slices();
        let Some((start, end)) = kept_ranges.next() else {
            return Ok(batch.slice(0, 0));
        };
        if end - start == batch.num_rows() {
            return Ok(batch);
        }
        if kept_ranges.next().is_none() {
            return Ok(batch.slice(start, end - start));
        }
        filter_record_batch(&batch, &keep).context(ArrowInputSnafu)
    }
}
