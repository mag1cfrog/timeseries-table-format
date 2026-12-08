//! Conservative row group pruning for native entity scans.

use std::collections::BTreeSet;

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
    entities: Option<&BTreeSet<EntityIdentity>>,
) -> ParquetResult<ArrowReaderBuilder<T>> {
    let Some(groups) = entities.and_then(|entities| {
        entity_row_selection(
            builder.metadata(),
            builder.schema(),
            entity_columns,
            entities,
        )
    }) else {
        return with_visible_rows(builder, visible);
    };
    // Both selections use physical file offsets. The reader skips row groups with no
    // selected rows, so deleting a group never shifts the deletion vector's offsets.
    let selection = if let Some(visible) = visible {
        validate_visible_row_selection(&visible, builder.metadata().file_metadata().num_rows())?;
        if !groups.selects_any() {
            groups
        } else if let Some(mask) = visible.as_mask() {
            // Keep dense deletion vectors packed. A mask/selector intersection would expand them.
            let mut combined = BooleanBufferBuilder::new(mask.len());
            let mut row = 0;
            for run in groups.iter() {
                if run.skip {
                    combined.append_n(run.row_count, false);
                } else {
                    combined.append_buffer(&mask.slice(row, run.row_count));
                }
                row += run.row_count;
            }
            RowSelection::from_boolean_buffer(combined.finish())
        } else {
            visible.intersection(&groups)
        }
    } else {
        groups
    };
    Ok(builder.with_row_selection(selection))
}

fn entity_row_selection(
    metadata: &ParquetMetaData,
    schema: &Schema,
    entity_columns: &[String],
    entities: &BTreeSet<EntityIdentity>,
) -> Option<RowSelection> {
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
    let mut pruned = false;
    for group in metadata.row_groups() {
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
            kept.push(row..end);
        } else {
            pruned = true;
        }
        row = end;
    }
    (pruned && usize::try_from(file.num_rows()).ok() == Some(row))
        .then(|| RowSelection::from_consecutive_ranges(kept.into_iter(), row))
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
    use parquet::file::statistics::ValueStatistics;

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
