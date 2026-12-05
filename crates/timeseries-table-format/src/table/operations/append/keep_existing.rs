use std::collections::BTreeMap;

use arrow::{array::BooleanBuilder, compute::filter_record_batch, record_batch::RecordBatch};
use roaring::RoaringTreemap;
use snafu::ResultExt;

use super::{AppendError, ArrowInputSnafu, TimeSeriesTable};
use crate::{
    coverage::{Coverage, EntityCoverage, EntityIdentity},
    formats::parquet::{
        coverage::{duplicate_index_interval_error, map_index_interval_id},
        entity_coverage::{entity_arrays, entity_identity_at, ordered_index_array},
    },
    metadata::index::IndexSpec,
};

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
    async fn check_snapshot_retained(table: &TimeSeriesTable) -> Result<(), AppendError> {
        if table.state.version < table.log.load_oldest_retained_version().await? {
            table.log.check_current_version(table.state.version).await?;
        }
        Ok(())
    }

    pub(super) async fn load(table: &TimeSeriesTable) -> Result<Self, AppendError> {
        Self::check_snapshot_retained(table).await?;
        let filter = if table.index_spec().entity_columns.is_empty() {
            table
                .load_global_coverage_with_recovery::<AppendError>()
                .await
                .map(|stored| Self::Global {
                    stored,
                    seen: RoaringTreemap::new(),
                })
        } else {
            table
                .load_entity_coverage_with_recovery::<AppendError>()
                .await
                .map(|stored| Self::ByEntity {
                    stored,
                    seen: BTreeMap::new(),
                })
        };
        if filter.is_err() {
            // Vacuum can expire the snapshot and unlink its coverage during the read.
            Self::check_snapshot_retained(table).await?;
        }
        filter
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
            let interval = map_index_interval_id(source, index, value)?;
            let seen = match self {
                Self::Global { stored, seen } => {
                    if stored.present().contains(interval) {
                        keep.append_value(false);
                        continue;
                    }
                    seen
                }
                Self::ByEntity { stored, seen } => {
                    let identity = entity_identity_at(&entities, row, source)?;
                    if stored
                        .get(&identity)
                        .is_some_and(|cov| cov.present().contains(interval))
                    {
                        keep.append_value(false);
                        continue;
                    }
                    seen.entry(identity).or_default()
                }
            };
            if !seen.insert(interval) {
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
            keep.append_value(true);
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
