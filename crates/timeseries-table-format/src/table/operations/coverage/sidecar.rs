//! Verify the bitmap used for overlap decisions against the transaction log's content ID.

use std::path::Path;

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
    metadata::{
        index::IndexSpec,
        logical_schema::LogicalSchema,
        schema_compat::{SchemaCompatibilityError, ensure_entity_identity_matches_schema},
        segments::SegmentMeta,
    },
    storage::{TableLocation, read_all_bytes},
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
    fn content_digest(self, path: &Path) -> Option<&str> {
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
        id.and_then(|id| id.split('-').next())
            .filter(|digest| digest.len() == 32 && digest.bytes().all(|c| c.is_ascii_hexdigit()))
    }

    fn segment_for_legacy_recovery(
        self,
        path: &Path,
    ) -> Result<&'a SegmentMeta, CoverageSidecarError> {
        match self {
            Self::Segment(segment) => Ok(segment),
            Self::Snapshot => Err(CoverageSidecarError::UnverifiedSnapshot {
                path: path.display().to_string(),
            }),
        }
    }

    fn verify_digest(
        self,
        path: &Path,
        digest: &str,
        index: &IndexSpec,
        bytes: &[u8],
    ) -> Result<(), CoverageSidecarError> {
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
        Ok(())
    }

    // Legacy pointers have no content ID. Leave recovery up to the caller so a scan can
    // fall back to filtering its normal batch stream instead of reading the Parquet file twice.
    pub(in crate::table::operations) async fn read_verified_entity_coverage(
        self,
        location: &TableLocation,
        path: &Path,
        index: &IndexSpec,
        schema: Option<&LogicalSchema>,
    ) -> Result<Option<EntityCoverage>, CoverageSidecarError> {
        let Some(digest) = self.content_digest(path) else {
            return Ok(None);
        };
        let bytes = read_all_bytes(location.as_ref(), path).await?;
        let coverage = entity_coverage_from_bytes(&bytes)?;
        ensure_entity_coverage_identity_schema(&coverage, index, schema)?;
        self.verify_digest(path, digest, index, &bytes)?;
        Ok(Some(coverage))
    }
}

fn ensure_entity_coverage_identity_schema(
    coverage: &EntityCoverage,
    index: &IndexSpec,
    schema: Option<&LogicalSchema>,
) -> Result<(), CoverageSidecarError> {
    let schema = schema.ok_or(SchemaCompatibilityError::MissingTableSchema)?;
    for (identity, _) in coverage.iter() {
        ensure_entity_identity_matches_schema(schema, index, identity)?;
    }
    Ok(())
}

impl TimeSeriesTable {
    pub(in crate::table::operations) async fn read_global_coverage(
        &self,
        path: &Path,
        source: CoverageSource<'_>,
    ) -> Result<Coverage, CoverageSidecarError> {
        let Some(digest) = source.content_digest(path) else {
            let segment = source.segment_for_legacy_recovery(path)?;
            let selection = segment.visible_row_selection(self.location()).await?;
            return Ok(compute_selected_global_coverage(
                self.location(),
                Path::new(&segment.path),
                self.index_spec(),
                selection,
            )
            .await?);
        };
        let bytes = read_all_bytes(self.location().as_ref(), path).await?;
        let coverage = coverage_from_bytes(&bytes)?;
        source.verify_digest(path, digest, self.index_spec(), &bytes)?;
        Ok(coverage)
    }

    pub(in crate::table::operations) async fn read_entity_coverage(
        &self,
        path: &Path,
        source: CoverageSource<'_>,
    ) -> Result<EntityCoverage, CoverageSidecarError> {
        let schema = self.state().table_meta.logical_schema();
        if let Some(coverage) = source
            .read_verified_entity_coverage(self.location(), path, self.index_spec(), schema)
            .await?
        {
            return Ok(coverage);
        }
        let segment = source.segment_for_legacy_recovery(path)?;
        let selection = segment.visible_row_selection(self.location()).await?;
        let coverage = compute_selected_entity_coverage(
            self.location(),
            Path::new(&segment.path),
            self.index_spec(),
            selection,
        )
        .await?;
        ensure_entity_coverage_identity_schema(&coverage, self.index_spec(), schema)?;
        Ok(coverage)
    }
}
