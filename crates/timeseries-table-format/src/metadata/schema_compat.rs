//! Schema compatibility checks for table columns, keys, and metadata.

use std::collections::HashMap;

use arrow::datatypes::{DataType, Field, Schema};
use snafu::prelude::*;

use crate::{
    coverage::{EntityIdentity, EntityValue},
    metadata::{
        index::{IndexKind, IndexSpec, TimeIndexGranularity},
        logical_schema::{
            LogicalDataType, LogicalField, LogicalSchema, LogicalTimestampUnit,
            LogicalToArrowSchemaError,
        },
        table::TableMeta,
    },
};

/// Errors raised when a segment's schema is not compatible with the table.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum SchemaCompatibilityError {
    /// A segment's logical schema cannot be converted for annotation validation.
    #[snafu(display("Cannot validate segment schema annotations: {source}"))]
    SegmentSchemaConversion {
        /// Original logical-to-Arrow conversion failure.
        source: Box<LogicalToArrowSchemaError>,
    },
    /// A committed file disagrees with the table's persisted schema annotations.
    #[snafu(display("Parquet schema metadata does not match the table schema"))]
    FileSchemaMetadataMismatch,
    /// An explicit incoming annotation disagrees with the table's schema metadata.
    #[snafu(display("Incoming schema metadata conflicts with the table for key {key:?}"))]
    IncomingSchemaMetadataMismatch {
        /// Conflicting or unregistered annotation key.
        key: String,
    },
    /// A field annotation conflicts with its persisted definition.
    #[snafu(display("Incoming field metadata conflicts with the table at {column:?}"))]
    IncomingFieldMetadataMismatch {
        /// Field path containing conflicting or unregistered annotations.
        column: String,
    },
    /// A committed field lost or changed its persisted annotations.
    #[snafu(display("Parquet field metadata does not match the table at {column:?}"))]
    FileFieldMetadataMismatch {
        /// Field path containing missing, extra, or conflicting annotations.
        column: String,
    },
    /// The table does not yet have a canonical logical schema.
    ///
    /// Many call sites (like append) may choose to *not* use this and
    /// instead adopt the first segment's schema, but we keep the error
    /// available for operations that require a fixed schema.
    #[snafu(display("Table has no logical_schema; v0.1 cannot append without a canonical schema"))]
    MissingTableSchema,

    /// The segment is missing a column that exists in the table schema.
    #[snafu(display("Segment schema is missing required column {column}"))]
    MissingColumn {
        /// The name of the missing column.
        column: String,
    },

    /// The logical schema does not contain the registered index column.
    #[snafu(display("Schema is missing registered index column {column}"))]
    MissingIndexColumn {
        /// Registered index column name.
        column: String,
    },

    /// The configured bucket is narrower than one tick of the timestamp column.
    #[snafu(display(
        "Index granularity {granularity} is finer than timestamp[{unit}] column {column}"
    ))]
    IndexGranularityTooFine {
        /// Registered index column name.
        column: String,
        /// Configured bucket width.
        granularity: TimeIndexGranularity,
        /// Precision of the registered timestamp column.
        unit: LogicalTimestampUnit,
    },

    /// The logical schema does not contain a configured entity column.
    #[snafu(display("Schema is missing configured entity column {column}"))]
    MissingEntityColumn {
        /// Configured entity column name.
        column: String,
    },

    /// A configured entity column has an unsupported logical type.
    #[snafu(display(
        "Entity column {column} has unsupported logical type {actual}; expected utf8, large_utf8, int32, int64, or uint64"
    ))]
    UnsupportedEntityColumnType {
        /// Configured entity column name.
        column: String,
        /// Unsupported logical type.
        actual: LogicalDataType,
    },

    /// A persisted single-entity identity has the wrong component count.
    #[snafu(display(
        "Entity identity has {actual} components, but the table configures {expected} entity columns"
    ))]
    EntityIdentityArityMismatch {
        /// Configured entity column count.
        expected: usize,
        /// Persisted identity component count.
        actual: usize,
    },

    /// A persisted entity component has the wrong scalar type.
    #[snafu(display(
        "Entity identity component for column {column} has type {actual}; expected {expected}"
    ))]
    EntityIdentityTypeMismatch {
        /// Configured entity column name.
        column: String,
        /// Logical type required by the table schema.
        expected: LogicalDataType,
        /// Persisted scalar type.
        actual: &'static str,
    },

    /// The segment has an extra column that does not exist in the table schema.
    #[snafu(display("Segment schema has extra column {column} not present in table schema"))]
    ExtraColumn {
        /// The name of the extra column.
        column: String,
    },

    /// An incoming Arrow schema is missing a registered table column.
    #[snafu(display("Incoming Arrow schema is missing registered column {column}"))]
    MissingIncomingColumn {
        /// The missing registered column name.
        column: String,
    },

    /// An incoming Arrow schema contains an unregistered column.
    #[snafu(display("Incoming Arrow schema has unregistered column {column}"))]
    ExtraIncomingColumn {
        /// The extra incoming column name.
        column: String,
    },

    /// An incoming Arrow schema repeats one column name.
    #[snafu(display("Incoming Arrow schema has duplicate column {column}"))]
    DuplicateIncomingColumn {
        /// The duplicated incoming column name.
        column: String,
    },

    /// An incoming Arrow field changes the registered nullability.
    #[snafu(display(
        "Nullability mismatch for incoming column {column}: table has nullable={table_nullable}, incoming schema has nullable={incoming_nullable}"
    ))]
    IncomingNullabilityMismatch {
        /// The column with mismatched nullability.
        column: String,
        /// Registered table nullability.
        table_nullable: bool,
        /// Incoming Arrow nullability.
        incoming_nullable: bool,
    },

    /// An incoming Arrow type is incompatible with the target for this operation.
    /// Appends may allow scalar widening; historical segment reads require exact types.
    #[snafu(display(
        "Incompatible Arrow type for incoming column {column}: table has {table_type:?}, incoming schema has {incoming_type:?}"
    ))]
    IncomingTypeMismatch {
        /// The column with the incompatible Arrow type.
        column: String,
        /// Arrow type required by the registered table schema.
        table_type: DataType,
        /// Arrow type declared by the incoming source.
        incoming_type: DataType,
    },

    /// The registered logical schema cannot be represented as Arrow.
    #[snafu(display("Registered table schema cannot be converted to Arrow: {source}"))]
    RegisteredSchemaConversion {
        /// The logical-to-Arrow conversion failure.
        #[snafu(source(from(LogicalToArrowSchemaError, Box::new)), backtrace)]
        source: Box<LogicalToArrowSchemaError>,
    },

    /// Column exists in both schemas, but the logical type / nullability differ.
    #[snafu(display(
        "Type mismatch for column {column}: table has {table_type}, segment has {segment_type}"
    ))]
    TypeMismatch {
        /// The name of the column with mismatched type.
        column: String,
        /// The type in the table schema.
        table_type: Box<LogicalDataType>,
        /// The type in the segment schema.
        segment_type: Box<LogicalDataType>,
    },

    /// Specialized version of TypeMismatch for the ordered index column.
    #[snafu(display(
        "Index column {column} has incompatible type: table has {table_type}, \
         segment has {segment_type}"
    ))]
    IndexColumnTypeMismatch {
        /// The name of the ordered index column.
        column: String,
        /// The type in the table schema.
        table_type: Box<LogicalDataType>,
        /// The type in the segment schema.
        segment_type: Box<LogicalDataType>,
    },

    /// The registered index kind disagrees with the logical schema.
    #[snafu(display(
        "Index column {column} has incompatible logical type: expected {expected}, found {actual}"
    ))]
    IndexKindMismatch {
        /// Registered index column name.
        column: String,
        /// Expected ordered domain.
        expected: &'static str,
        /// Logical type found in the schema.
        actual: LogicalDataType,
    },
}

/// Check stored schema and field metadata before decoding can discard it.
/// Empty table metadata maps retain legacy behavior. Column presence and physical
/// types are checked separately by schema alignment.
pub(crate) fn validate_file_metadata(
    table_schema: &Schema,
    file_schema: &Schema,
) -> SchemaResult<()> {
    if !table_schema.metadata().is_empty() && table_schema.metadata() != file_schema.metadata() {
        return Err(SchemaCompatibilityError::FileSchemaMetadataMismatch);
    }
    let fields: HashMap<_, _> = table_schema
        .fields()
        .iter()
        .map(|field| (field.name(), field))
        .collect();
    for source in file_schema.fields() {
        if let Some(table) = fields.get(source.name())
            && let Some(column) = field_metadata_mismatch(table, source, false)
        {
            return Err(SchemaCompatibilityError::FileFieldMetadataMismatch { column });
        }
    }
    Ok(())
}

/// Return the first field path with incompatible metadata. Input batches may
/// omit keys to inherit; stored files must match exactly. Empty table metadata
/// maps retain legacy behavior.
pub(crate) fn field_metadata_mismatch(
    table: &Field,
    source: &Field,
    allow_missing_keys: bool,
) -> Option<String> {
    let expected = table.metadata();
    let actual = source.metadata();
    if !expected.is_empty()
        && ((!allow_missing_keys && expected.len() != actual.len())
            || actual
                .iter()
                .any(|(key, value)| expected.get(key) != Some(value)))
    {
        return Some(table.name().clone());
    }
    let child = match (table.data_type(), source.data_type()) {
        (DataType::Struct(expected), DataType::Struct(actual)) => expected
            .iter()
            .zip(actual)
            .find_map(|(table, source)| field_metadata_mismatch(table, source, allow_missing_keys)),
        (DataType::List(table), DataType::List(source))
        | (DataType::Map(table, _), DataType::Map(source, _)) => {
            field_metadata_mismatch(table, source, allow_missing_keys)
        }
        _ => None,
    };
    child.map(|child| format!("{}.{child}", table.name()))
}

/// Arrow's equals_datatype also ignores nested names. Alignment only permits
/// annotations to differ; names, order, nullability, and physical types stay exact.
pub(crate) fn same_type_ignoring_metadata(table: &DataType, source: &DataType) -> bool {
    let field_matches = |table: &Field, source: &Field| {
        table.name() == source.name()
            && table.is_nullable() == source.is_nullable()
            && same_type_ignoring_metadata(table.data_type(), source.data_type())
    };
    match (table, source) {
        (DataType::Struct(table), DataType::Struct(source)) => {
            table.len() == source.len()
                && table
                    .iter()
                    .zip(source)
                    .all(|(table, source)| field_matches(table, source))
        }
        (DataType::List(table), DataType::List(source)) => field_matches(table, source),
        (DataType::Map(table, table_sorted), DataType::Map(source, source_sorted)) => {
            table_sorted == source_sorted && field_matches(table, source)
        }
        _ => table == source,
    }
}

/// A convenience type alias for results of schema compatibility operations.
pub type SchemaResult<T> = Result<T, SchemaCompatibilityError>;

/// Convenience helper if you want to require a schema to be present.
pub fn require_table_schema(meta: &TableMeta) -> SchemaResult<&LogicalSchema> {
    match &meta.logical_schema {
        Some(schema) => Ok(schema),
        None => MissingTableSchemaSnafu.fail(),
    }
}

fn columns_by_name(schema: &LogicalSchema) -> HashMap<&str, &LogicalField> {
    schema
        .columns()
        .iter()
        .map(|col| (col.name.as_str(), col))
        .collect()
}

/// Validate the registered ordered index and entity columns against a logical schema.
///
/// # Errors
/// Returns [`SchemaCompatibilityError::MissingIndexColumn`] when the column is
/// absent and [`SchemaCompatibilityError::IndexKindMismatch`] when its logical
/// type does not match the registered domain. A bucket narrower than the timestamp
/// column precision returns [`SchemaCompatibilityError::IndexGranularityTooFine`]. Missing or unsupported entity
/// columns return their corresponding typed errors.
pub fn ensure_index_spec_matches_schema(
    schema: &LogicalSchema,
    index: &IndexSpec,
) -> SchemaResult<()> {
    let field = schema
        .columns()
        .iter()
        .find(|field| field.name == index.column)
        .ok_or_else(|| SchemaCompatibilityError::MissingIndexColumn {
            column: index.column.clone(),
        })?;

    match (&index.kind, &field.data_type) {
        (
            IndexKind::Timestamp {
                index_granularity, ..
            },
            LogicalDataType::Timestamp { unit, .. },
        ) => {
            let tick_nanos = match unit {
                LogicalTimestampUnit::Millis => 1_000_000,
                LogicalTimestampUnit::Micros => 1_000,
                LogicalTimestampUnit::Nanos => 1,
            };
            if index_granularity.width_nanos() < tick_nanos {
                return Err(SchemaCompatibilityError::IndexGranularityTooFine {
                    column: index.column.clone(),
                    granularity: index_granularity.clone(),
                    unit: *unit,
                });
            }
        }
        (IndexKind::Int64 { .. }, LogicalDataType::Int64)
        | (IndexKind::UInt64 { .. }, LogicalDataType::UInt64) => {}
        _ => {
            return Err(SchemaCompatibilityError::IndexKindMismatch {
                column: index.column.clone(),
                expected: index.kind.name(),
                actual: field.data_type.clone(),
            });
        }
    }

    for column in &index.entity_columns {
        let field = schema
            .columns()
            .iter()
            .find(|field| field.name == *column)
            .ok_or_else(|| SchemaCompatibilityError::MissingEntityColumn {
                column: column.clone(),
            })?;
        if !matches!(
            field.data_type,
            LogicalDataType::Utf8
                | LogicalDataType::LargeUtf8
                | LogicalDataType::Int32
                | LogicalDataType::Int64
                | LogicalDataType::UInt64
        ) {
            return Err(SchemaCompatibilityError::UnsupportedEntityColumnType {
                column: column.clone(),
                actual: field.data_type.clone(),
            });
        }
    }

    Ok(())
}

/// Validate a persisted identity against configured entity-column types.
///
/// # Errors
/// Returns an arity or component-type mismatch when the identity cannot belong
/// to the supplied table schema and index specification.
pub fn ensure_entity_identity_matches_schema(
    schema: &LogicalSchema,
    index: &IndexSpec,
    identity: &EntityIdentity,
) -> SchemaResult<()> {
    if identity.components().len() != index.entity_columns.len() {
        return Err(SchemaCompatibilityError::EntityIdentityArityMismatch {
            expected: index.entity_columns.len(),
            actual: identity.components().len(),
        });
    }

    for (column, value) in index.entity_columns.iter().zip(identity.components()) {
        let field = schema
            .columns()
            .iter()
            .find(|field| field.name == *column)
            .ok_or_else(|| SchemaCompatibilityError::MissingEntityColumn {
                column: column.clone(),
            })?;
        let matches = matches!(
            (&field.data_type, value),
            (
                LogicalDataType::Utf8 | LogicalDataType::LargeUtf8,
                EntityValue::Utf8(_)
            ) | (LogicalDataType::Int32, EntityValue::Int32(_))
                | (LogicalDataType::Int64, EntityValue::Int64(_))
                | (LogicalDataType::UInt64, EntityValue::UInt64(_))
        );
        if !matches {
            let actual = match value {
                EntityValue::Utf8(_) => "utf8",
                EntityValue::Int32(_) => "int32",
                EntityValue::Int64(_) => "int64",
                EntityValue::UInt64(_) => "uint64",
            };
            return Err(SchemaCompatibilityError::EntityIdentityTypeMismatch {
                column: column.clone(),
                expected: field.data_type.clone(),
                actual,
            });
        }
    }

    Ok(())
}

/// Enforce the v0.1 "no schema evolution" rule by field name.
///
/// - Every table column must appear in the segment schema.
/// - No extra columns may appear in the segment schema.
/// - For every column, logical type and nullability must match exactly.
/// - Top-level column order may differ.
/// - If the mismatch is on the ordered index column, use a specific error.
pub fn ensure_schema_fields_match_by_name(
    table_schema: &LogicalSchema,
    segment_schema: &LogicalSchema,
    index: &IndexSpec,
) -> SchemaResult<()> {
    let index_col_name = index.column.as_str();

    let table_cols = columns_by_name(table_schema);
    let seg_cols = columns_by_name(segment_schema);

    for (name, table_field) in &table_cols {
        let seg_field =
            seg_cols
                .get(name)
                .ok_or_else(|| SchemaCompatibilityError::MissingColumn {
                    column: (*name).to_string(),
                })?;

        let same_type = table_field
            .data_type
            .eq_ignoring_metadata(&seg_field.data_type);
        if !same_type || table_field.nullable != seg_field.nullable {
            let err = if *name == index_col_name {
                SchemaCompatibilityError::IndexColumnTypeMismatch {
                    column: (*name).to_string(),
                    table_type: Box::new(table_field.data_type.clone()),
                    segment_type: Box::new(seg_field.data_type.clone()),
                }
            } else {
                SchemaCompatibilityError::TypeMismatch {
                    column: (*name).to_string(),
                    table_type: Box::new(table_field.data_type.clone()),
                    segment_type: Box::new(seg_field.data_type.clone()),
                }
            };
            return Err(err);
        }
    }

    for name in seg_cols.keys() {
        if !table_cols.contains_key(name) {
            return Err(SchemaCompatibilityError::ExtraColumn {
                column: (*name).to_string(),
            });
        }
    }

    if table_schema.has_metadata() {
        let table = table_schema.to_arrow_schema().map_err(|source| {
            SchemaCompatibilityError::RegisteredSchemaConversion {
                source: Box::new(source),
            }
        })?;
        let segment = segment_schema.to_arrow_schema().map_err(|source| {
            SchemaCompatibilityError::SegmentSchemaConversion {
                source: Box::new(source),
            }
        })?;
        validate_file_metadata(&table, &segment)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;

    #[test]
    fn file_metadata_must_match_registered_keys_and_values() {
        let registered =
            Schema::empty().with_metadata(HashMap::from([("unit".into(), "ms".into())]));
        assert!(validate_file_metadata(&registered, &registered).is_ok());
        assert!(validate_file_metadata(&Schema::empty(), &registered).is_ok());
        for invalid in [
            HashMap::new(),
            HashMap::from([("unit".into(), "us".into())]),
            HashMap::from([
                ("unit".into(), "ms".into()),
                ("extra".into(), "value".into()),
            ]),
        ] {
            assert!(matches!(
                validate_file_metadata(&registered, &Schema::empty().with_metadata(invalid)),
                Err(SchemaCompatibilityError::FileSchemaMetadataMismatch)
            ));
        }
    }

    fn schema(data_type: LogicalDataType) -> LogicalSchema {
        LogicalSchema::new(vec![LogicalField {
            metadata: Default::default(),
            name: "idx".to_string(),
            data_type,
            nullable: false,
        }])
        .unwrap()
    }

    fn index(kind: IndexKind) -> IndexSpec {
        IndexSpec {
            column: "idx".to_string(),
            entity_columns: Vec::new(),
            kind,
        }
    }

    fn schema_with_entities(entity_types: Vec<LogicalDataType>) -> LogicalSchema {
        let mut fields = vec![LogicalField {
            metadata: Default::default(),
            name: "idx".to_string(),
            data_type: LogicalDataType::Int64,
            nullable: false,
        }];
        fields.extend(
            entity_types
                .into_iter()
                .enumerate()
                .map(|(position, data_type)| LogicalField {
                    metadata: Default::default(),
                    name: format!("entity_{position}"),
                    data_type,
                    nullable: false,
                }),
        );
        LogicalSchema::new(fields).unwrap()
    }

    fn entity_index(count: usize) -> IndexSpec {
        IndexSpec {
            column: "idx".to_string(),
            entity_columns: (0..count)
                .map(|position| format!("entity_{position}"))
                .collect(),
            kind: IndexKind::Int64 {
                index_granularity: NonZeroU64::new(1).unwrap(),
            },
        }
    }

    #[test]
    fn ordered_index_schema_validation_accepts_each_exact_domain() {
        let cases = [
            (
                index(IndexKind::Timestamp {
                    index_granularity: TimeIndexGranularity::Seconds(1),
                    timezone: None,
                }),
                schema(LogicalDataType::Timestamp {
                    unit: LogicalTimestampUnit::Nanos,
                    timezone: Some("UTC".to_string()),
                }),
            ),
            (
                index(IndexKind::Int64 {
                    index_granularity: NonZeroU64::new(1).unwrap(),
                }),
                schema(LogicalDataType::Int64),
            ),
            (
                index(IndexKind::UInt64 {
                    index_granularity: NonZeroU64::new(1).unwrap(),
                }),
                schema(LogicalDataType::UInt64),
            ),
        ];

        for (index, schema) in cases {
            ensure_index_spec_matches_schema(&schema, &index).unwrap();
        }
    }

    #[test]
    fn ordered_index_schema_validation_rejects_missing_and_wrong_domains() {
        let unsigned = index(IndexKind::UInt64 {
            index_granularity: NonZeroU64::new(1).unwrap(),
        });
        let missing = LogicalSchema::new(vec![LogicalField {
            metadata: Default::default(),
            name: "other".to_string(),
            data_type: LogicalDataType::UInt64,
            nullable: false,
        }])
        .unwrap();

        assert!(matches!(
            ensure_index_spec_matches_schema(&missing, &unsigned),
            Err(SchemaCompatibilityError::MissingIndexColumn { .. })
        ));
        assert!(matches!(
            ensure_index_spec_matches_schema(&schema(LogicalDataType::Int64), &unsigned),
            Err(SchemaCompatibilityError::IndexKindMismatch {
                expected: "uint64",
                actual: LogicalDataType::Int64,
                ..
            })
        ));
    }

    #[test]
    fn entity_schema_validation_accepts_only_supported_types() {
        let supported = vec![
            LogicalDataType::Utf8,
            LogicalDataType::Int32,
            LogicalDataType::Int64,
            LogicalDataType::UInt64,
        ];
        ensure_index_spec_matches_schema(&schema_with_entities(supported), &entity_index(4))
            .unwrap();

        let missing = ensure_index_spec_matches_schema(
            &schema_with_entities(vec![LogicalDataType::Utf8]),
            &entity_index(2),
        )
        .unwrap_err();
        assert!(matches!(
            missing,
            SchemaCompatibilityError::MissingEntityColumn { column }
                if column == "entity_1"
        ));

        let unsupported = ensure_index_spec_matches_schema(
            &schema_with_entities(vec![LogicalDataType::Bool]),
            &entity_index(1),
        )
        .unwrap_err();
        assert!(matches!(
            unsupported,
            SchemaCompatibilityError::UnsupportedEntityColumnType {
                column,
                actual: LogicalDataType::Bool,
            } if column == "entity_0"
        ));
    }

    #[test]
    fn persisted_entity_identity_must_match_schema_types_and_arity() {
        let schema = schema_with_entities(vec![
            LogicalDataType::Utf8,
            LogicalDataType::Int32,
            LogicalDataType::Int64,
            LogicalDataType::UInt64,
        ]);
        let index = entity_index(4);
        let identity = EntityIdentity::try_new(vec![
            EntityValue::from("device"),
            EntityValue::Int32(-1),
            EntityValue::Int64(i64::MIN),
            EntityValue::UInt64(u64::MAX),
        ])
        .unwrap();
        ensure_entity_identity_matches_schema(&schema, &index, &identity).unwrap();

        let wrong_type = EntityIdentity::try_new(vec![
            EntityValue::from("device"),
            EntityValue::UInt64(1),
            EntityValue::Int64(2),
            EntityValue::UInt64(3),
        ])
        .unwrap();
        assert!(matches!(
            ensure_entity_identity_matches_schema(&schema, &index, &wrong_type),
            Err(SchemaCompatibilityError::EntityIdentityTypeMismatch {
                column,
                expected: LogicalDataType::Int32,
                actual: "uint64",
            }) if column == "entity_1"
        ));

        let too_short = EntityIdentity::try_new(vec![EntityValue::from("device")]).unwrap();
        assert!(matches!(
            ensure_entity_identity_matches_schema(&schema, &index, &too_short),
            Err(SchemaCompatibilityError::EntityIdentityArityMismatch {
                expected: 4,
                actual: 1,
            })
        ));
    }
}
