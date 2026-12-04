//! Verify the bitmap used for overlap decisions against the transaction log's content ID.

use std::path::Path;

use super::ensure_entity_coverage_identity_schema;
use crate::{
    coverage::{
        Coverage, EntityCoverage,
        io::CoverageSidecarError,
        layout::{
            segment_coverage_id_v2, segment_entity_coverage_id_v1, table_coverage_id_v2,
            table_entity_coverage_id_v1,
        },
        serde::{coverage_from_bytes, entity_coverage_from_bytes},
    },
    formats::parquet::{compute_selected_entity_coverage, compute_selected_global_coverage},
    metadata::{index::IndexSpec, segments::SegmentMeta},
    storage::read_all_bytes,
    table::TimeSeriesTable,
};

#[derive(Clone, Copy)]
pub(in crate::table::operations) enum CoverageSource<'a> {
    Segment(&'a SegmentMeta),
    Snapshot,
}

impl<'a> CoverageSource<'a> {
    // Current paths contain a content ID and may end in a per-attempt UUID.
    // Older paths without an ID need independent coverage from the data files.
    fn segment_to_rescan(
        self,
        path: &Path,
        index: &IndexSpec,
        bytes: &[u8],
    ) -> Result<Option<&'a SegmentMeta>, CoverageSidecarError> {
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let id = match self {
            Self::Segment(_) => stem.strip_prefix("segcov-"),
            Self::Snapshot => stem
                .split_once('-')
                .and_then(|(_, name)| name.strip_prefix("tblcov-")),
        };
        let Some(digest) = id
            .and_then(|id| id.split('-').next())
            .filter(|digest| digest.len() == 32 && digest.bytes().all(|c| c.is_ascii_hexdigit()))
        else {
            return match self {
                Self::Segment(segment) => Ok(Some(segment)),
                Self::Snapshot => Err(CoverageSidecarError::UnverifiedSnapshot {
                    path: path.display().to_string(),
                }),
            };
        };
        let computed_id = match (self, index.entity_columns.is_empty()) {
            (Self::Segment(_), true) => segment_coverage_id_v2(index, bytes),
            (Self::Segment(_), false) => segment_entity_coverage_id_v1(index, bytes),
            (Self::Snapshot, true) => table_coverage_id_v2(index, bytes),
            (Self::Snapshot, false) => table_entity_coverage_id_v1(index, bytes),
        };
        if computed_id.split_once('-').map(|(_, hash)| hash) != Some(digest) {
            return Err(CoverageSidecarError::ContentIdMismatch {
                path: path.display().to_string(),
            });
        }
        Ok(None)
    }
}

impl TimeSeriesTable {
    pub(in crate::table::operations) async fn read_global_coverage(
        &self,
        path: &Path,
        source: CoverageSource<'_>,
    ) -> Result<Coverage, CoverageSidecarError> {
        let bytes = read_all_bytes(self.location().as_ref(), path).await?;
        let coverage = coverage_from_bytes(&bytes)?;
        if let Some(segment) = source.segment_to_rescan(path, self.index_spec(), &bytes)? {
            let selection = segment.visible_row_selection(self.location()).await?;
            return Ok(compute_selected_global_coverage(
                self.location(),
                Path::new(&segment.path),
                self.index_spec(),
                selection,
            )
            .await?);
        }
        Ok(coverage)
    }

    pub(in crate::table::operations) async fn read_entity_coverage(
        &self,
        path: &Path,
        source: CoverageSource<'_>,
    ) -> Result<EntityCoverage, CoverageSidecarError> {
        let bytes = read_all_bytes(self.location().as_ref(), path).await?;
        let coverage = entity_coverage_from_bytes(&bytes)?;
        ensure_entity_coverage_identity_schema(&coverage, self)?;
        if let Some(segment) = source.segment_to_rescan(path, self.index_spec(), &bytes)? {
            let selection = segment.visible_row_selection(self.location()).await?;
            let actual = compute_selected_entity_coverage(
                self.location(),
                Path::new(&segment.path),
                self.index_spec(),
                selection,
            )
            .await?;
            ensure_entity_coverage_identity_schema(&actual, self)?;
            return Ok(actual);
        }
        Ok(coverage)
    }
}
