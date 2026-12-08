//! Conservative row group pruning for native entity scans.

use std::ops::Range;

use arrow::{
    array::BooleanBufferBuilder,
    datatypes::{DataType, Schema},
};
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderBuilder, RowSelection},
        parquet_column,
    },
    basic::{ColumnOrder, SortOrder},
    errors::Result as ParquetResult,
    file::{metadata::ParquetMetaData, statistics::Statistics},
};

use crate::{
    coverage::{EntityIdentity, EntityValue},
    formats::parquet::deletion_vector::{validate_visible_row_selection, with_visible_rows},
};

pub(super) fn with_entity_row_group_pruning<T>(
    builder: ArrowReaderBuilder<T>,
    visible: Option<RowSelection>,
    entity_columns: &[String],
    entities: Option<&[EntityIdentity]>,
) -> ParquetResult<ArrowReaderBuilder<T>> {
    let Some(groups) = entities.and_then(|entities| {
        entity_row_groups(
            builder.metadata(),
            builder.schema(),
            entity_columns,
            entities,
        )
    }) else {
        return with_visible_rows(builder, visible);
    };
    let selection = if let Some(visible) = &visible {
        validate_visible_row_selection(visible, builder.metadata().file_metadata().num_rows())?;
        Some(visibility_for_groups(visible, &groups))
    } else {
        None
    };
    let builder = builder.with_row_groups(groups.into_iter().map(|(index, _)| index).collect());
    Ok(if let Some(selection) = selection {
        builder.with_row_selection(selection)
    } else {
        builder
    })
}

// Parquet applies a row selection after restricting row groups. Remove skipped groups'
// physical ranges from the deletion vector before handing it to the reader.
fn visibility_for_groups(visible: &RowSelection, groups: &[(usize, Range<usize>)]) -> RowSelection {
    if let Some(mask) = visible.as_mask() {
        let rows = groups.iter().map(|(_, range)| range.len()).sum();
        let mut selected = BooleanBufferBuilder::new(rows);
        for (_, range) in groups {
            selected.append_buffer(&mask.slice(range.start, range.len()));
        }
        return RowSelection::from_boolean_buffer(selected.finish());
    }

    let mut row = 0;
    let mut visible_ranges = visible
        .iter()
        .filter_map(|run| {
            let start = row;
            row += run.row_count;
            (!run.skip).then_some(start..row)
        })
        .peekable();
    let mut selected = Vec::new();
    let mut offset = 0;
    for (_, group) in groups {
        while let Some(run) = visible_ranges.peek() {
            if run.start >= group.end {
                break;
            }
            let start = run.start.max(group.start);
            let end = run.end.min(group.end);
            if start < end {
                selected.push(offset + (start - group.start)..offset + (end - group.start));
            }
            if run.end > group.end {
                break;
            }
            visible_ranges.next();
        }
        offset += group.len();
    }
    RowSelection::from_consecutive_ranges(selected.into_iter(), offset)
}

fn entity_row_groups(
    metadata: &ParquetMetaData,
    schema: &Schema,
    entity_columns: &[String],
    entities: &[EntityIdentity],
) -> Option<Vec<(usize, Range<usize>)>> {
    let file = metadata.file_metadata();
    let column_orders = file.column_orders()?;
    let columns: Vec<_> = entity_columns
        .iter()
        .map(|name| {
            let (leaf, field) = parquet_column(file.schema_descr(), schema, name)?;
            let data_type = field.data_type();
            let expected_order = match data_type {
                DataType::Int32 | DataType::Int64 => SortOrder::SIGNED,
                DataType::UInt64 | DataType::Utf8 | DataType::LargeUtf8 => SortOrder::UNSIGNED,
                _ => return None,
            };
            (column_orders.get(leaf) == Some(&ColumnOrder::TYPE_DEFINED_ORDER(expected_order)))
                .then_some((leaf, data_type))
        })
        .collect();
    if columns.iter().all(Option::is_none) {
        return None;
    }

    let mut row = 0usize;
    let mut kept = Vec::new();
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let end = row.checked_add(usize::try_from(group.num_rows()).ok()?)?;
        let may_match = entities.iter().any(|identity| {
            identity
                .components()
                .iter()
                .zip(&columns)
                .all(|(value, column)| {
                    column.is_none_or(|(leaf, data_type)| {
                        group
                            .columns()
                            .get(leaf)
                            .and_then(|col| col.statistics())
                            .is_none_or(|stats| !stats_exclude_value(stats, data_type, value))
                    })
                })
        });
        if may_match {
            kept.push((index, row..end));
        }
        row = end;
    }
    (kept.len() < metadata.num_row_groups() && usize::try_from(file.num_rows()).ok() == Some(row))
        .then_some(kept)
}

fn stats_exclude_value(stats: &Statistics, data_type: &DataType, value: &EntityValue) -> bool {
    if !stats.min_is_exact() || !stats.max_is_exact() || stats.is_min_max_deprecated() {
        return false;
    }
    match (stats, data_type, value) {
        (
            Statistics::ByteArray(stats),
            DataType::Utf8 | DataType::LargeUtf8,
            EntityValue::Utf8(value),
        ) => outside(
            value.as_str(),
            stats
                .min_opt()
                .and_then(|min| std::str::from_utf8(min.data()).ok()),
            stats
                .max_opt()
                .and_then(|max| std::str::from_utf8(max.data()).ok()),
        ),
        (Statistics::Int32(stats), DataType::Int32, EntityValue::Int32(value)) => {
            outside(value, stats.min_opt(), stats.max_opt())
        }
        (Statistics::Int64(stats), DataType::Int64, EntityValue::Int64(value)) => {
            outside(value, stats.min_opt(), stats.max_opt())
        }
        (Statistics::Int64(stats), DataType::UInt64, EntityValue::UInt64(value)) => outside(
            *value,
            stats.min_opt().map(|&min| min as u64),
            stats.max_opt().map(|&max| max as u64),
        ),
        _ => false,
    }
}

fn outside<T: Ord>(value: T, min: Option<T>, max: Option<T>) -> bool {
    min.zip(max)
        .is_some_and(|(min, max)| min <= max && (value < min || value > max))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::buffer::BooleanBuffer;
    use parquet::file::statistics::ValueStatistics;

    #[test]
    fn visibility_retains_only_physical_ranges_of_kept_groups() {
        let kept = [(1, 2..5), (3, 8..12)];
        let visible = RowSelection::from_consecutive_ranges([1..4, 5..9, 10..13].into_iter(), 14);
        let packed = RowSelection::from_boolean_buffer(BooleanBuffer::collect_bool(14, |row| {
            (1..4).contains(&row) || (5..9).contains(&row) || (10..13).contains(&row)
        }));
        let expected = RowSelection::from_consecutive_ranges([0..2, 3..4, 5..7].into_iter(), 7);
        assert_eq!(visibility_for_groups(&visible, &kept), expected);
        let selected = visibility_for_groups(&packed, &kept);
        assert!(selected.as_mask().is_some());
        assert_eq!(selected, expected);
    }

    #[test]
    fn unsigned_bounds_use_unsigned_order_and_require_exact_statistics() {
        let first = i64::MAX as u64;
        let last = first + 2;
        let stats = ValueStatistics::new(Some(first as i64), Some(last as i64), None, None, false);
        let bounds = Statistics::Int64(stats.clone());
        assert!(!stats_exclude_value(
            &bounds,
            &DataType::UInt64,
            &EntityValue::UInt64(first + 1)
        ));
        assert!(stats_exclude_value(
            &bounds,
            &DataType::UInt64,
            &EntityValue::UInt64(last + 1)
        ));
        let inexact = Statistics::Int64(stats.with_max_is_exact(false));
        assert!(!stats_exclude_value(
            &inexact,
            &DataType::UInt64,
            &EntityValue::UInt64(last + 1)
        ));
    }
}
