//! Snapshot-bound physical row selections shared by Parquet readers.

use crate::{
    coverage::{Coverage, io::CoverageSidecarError, serde::coverage_from_bytes},
    metadata::segments::{DeletionVector, SegmentMeta},
    storage::{TableLocation, read_all_bytes},
};
use parquet::arrow::arrow_reader::RowSelection;
use std::path::Path;

pub(crate) const DIRECTORY: &str = "_coverage/deletions";

impl DeletionVector {
    pub(crate) async fn read(
        &self,
        location: &TableLocation,
        live_rows: u64,
    ) -> Result<Coverage, CoverageSidecarError> {
        let bytes = read_all_bytes(location.as_ref(), Path::new(&self.path)).await?;
        let invalid = |reason| CoverageSidecarError::InvalidDeletionVector {
            path: self.path.clone(),
            reason,
        };
        if blake3::hash(&bytes).to_hex().as_str() != self.checksum {
            return Err(invalid("checksum mismatch"));
        }
        let rows = coverage_from_bytes(&bytes)?;
        if rows.is_empty()
            || rows
                .present()
                .max()
                .is_some_and(|max| max >= self.physical_row_count)
            || self.physical_row_count.checked_sub(rows.cardinality()) != Some(live_rows)
        {
            return Err(invalid("row positions disagree with segment row counts"));
        }
        Ok(rows)
    }
}

impl SegmentMeta {
    pub(crate) async fn visible_row_selection(
        &self,
        location: &TableLocation,
    ) -> Result<Option<RowSelection>, CoverageSidecarError> {
        let Some(vector) = &self.deletion_vector else {
            return Ok(None);
        };
        let deleted = vector.read(location, self.row_count).await?;
        let total = usize::try_from(vector.physical_row_count).map_err(|_| {
            CoverageSidecarError::InvalidDeletionVector {
                path: vector.path.clone(),
                reason: "physical row count exceeds platform capacity",
            }
        })?;
        let visible = deleted.missing_runs(&(0..=vector.physical_row_count - 1), None);
        Ok(Some(RowSelection::from_consecutive_ranges(
            visible
                .into_iter()
                .map(|r| *r.start() as usize..*r.end() as usize + 1),
            total,
        )))
    }
}
