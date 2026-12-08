//! Snapshot-bound physical row selections shared by Parquet readers.

use crate::{
    coverage::{Coverage, io::CoverageSidecarError, serde::coverage_from_bytes},
    metadata::segments::{DeletionVector, SegmentMeta},
    storage::{TableLocation, read_all_bytes},
};
use arrow::array::BooleanBufferBuilder;
use parquet::arrow::arrow_reader::{ArrowReaderBuilder, RowSelection, RowSelector};
use parquet::errors::{ParquetError, Result as ParquetResult};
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
        Ok(Some(select_visible_rows(&deleted, total)))
    }
}

pub(crate) fn validate_physical_row_count(expected: usize, file_rows: i64) -> ParquetResult<()> {
    if usize::try_from(file_rows).ok() != Some(expected) {
        return Err(ParquetError::General(format!(
            "deletion vector specifies {expected} rows, Parquet file has {file_rows}"
        )));
    }
    Ok(())
}

pub(crate) fn with_visible_rows<T>(
    builder: ArrowReaderBuilder<T>,
    selection: Option<RowSelection>,
) -> ParquetResult<ArrowReaderBuilder<T>> {
    let Some(selection) = selection else {
        return Ok(builder);
    };
    validate_visible_row_selection(&selection, builder.metadata().file_metadata().num_rows())?;
    Ok(builder.with_row_selection(selection))
}

pub(crate) fn validate_visible_row_selection(
    selection: &RowSelection,
    file_rows: i64,
) -> ParquetResult<()> {
    // Iterating a packed selection would materialize all of its runs.
    let expected = match selection.as_mask() {
        Some(mask) => mask.len(),
        None => selection.iter().map(|run| run.row_count).sum(),
    };
    validate_physical_row_count(expected, file_rows)
}

fn select_visible_rows(deleted: &Coverage, physical_rows: usize) -> RowSelection {
    let bitmap_bytes = physical_rows.div_ceil(8);
    let max_selectors = bitmap_bytes / size_of::<RowSelector>();
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut deleted_rows = deleted.present().iter().map(|row| row as usize).peekable();
    let mut row = 0;
    while row < physical_rows {
        // One more run would cost more than a bit per physical row.
        if selectors.len() == max_selectors {
            let mut visible = BooleanBufferBuilder::new(physical_rows);
            for selector in selectors {
                visible.append_n(selector.row_count, !selector.skip);
            }
            visible.append_n(physical_rows - row, true);
            for deleted_row in deleted_rows {
                visible.set_bit(deleted_row, false);
            }
            return RowSelection::from_boolean_buffer(visible.finish());
        }

        let next_deleted = deleted_rows.peek().copied().unwrap_or(physical_rows);
        if row < next_deleted {
            selectors.push(RowSelector::select(next_deleted - row));
            row = next_deleted;
        } else {
            let start = row;
            while deleted_rows.next_if_eq(&row).is_some() {
                row += 1;
            }
            selectors.push(RowSelector::skip(row - start));
        }
    }
    selectors.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visible_rows_switch_to_a_bitmap_when_runs_cost_more() {
        // Three selectors fit exactly in the rounded-up bitmap size.
        let physical_rows = 3 * size_of::<RowSelector>() * 8 - 1;
        let deleted = (5..20).collect();
        let selection = select_visible_rows(&deleted, physical_rows);
        assert!(selection.as_mask().is_none());
        assert_eq!(
            selection.iter().copied().collect::<Vec<_>>(),
            [
                RowSelector::select(5),
                RowSelector::skip(15),
                RowSelector::select(physical_rows - 20)
            ]
        );

        // A deleted final row adds a fourth run.
        let deleted = (5..20).chain([physical_rows as u64 - 1]).collect();
        assert!(
            select_visible_rows(&deleted, physical_rows)
                .as_mask()
                .is_some()
        );

        let deleted = (5..20)
            .chain((25..physical_rows as u64).step_by(2))
            .collect();
        let selection = select_visible_rows(&deleted, physical_rows);
        let mask = selection.as_mask().expect("fragmented rows use a bitmap");
        let expected =
            (0..physical_rows).map(|row| !(5..20).contains(&row) && (row < 25 || row % 2 == 0));
        assert!(mask.iter().eq(expected));
    }
}
