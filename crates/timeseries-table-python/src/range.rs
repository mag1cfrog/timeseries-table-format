//! Conversions for destructive, strictly scoped index operations.
use arrow_array::RecordBatchReader;
use chrono::DateTime;
use datafusion::arrow::datatypes::DataType;
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyDateTime, PyDict, PyInt, PyString},
};
use timeseries_table_format::{IndexKind, IndexValue, TimeSeriesTable, coverage::EntityValue};

#[pyclass(frozen, get_all)]
pub(crate) struct RangeChangeReport {
    starting_version: u64,
    committed_version: u64,
    rows_removed: u64,
    rows_written: u64,
    no_op: bool,
}

#[pymethods]
impl RangeChangeReport {
    fn __repr__(&self) -> String {
        format!(
            "RangeChangeReport(starting_version={}, committed_version={}, rows_removed={}, rows_written={}, no_op={})",
            self.starting_version,
            self.committed_version,
            self.rows_removed,
            self.rows_written,
            if self.no_op { "True" } else { "False" }
        )
    }
}

impl From<timeseries_table_format::RangeChangeReport> for RangeChangeReport {
    fn from(report: timeseries_table_format::RangeChangeReport) -> Self {
        Self {
            starting_version: report.starting_version,
            committed_version: report.committed_version,
            rows_removed: report.rows_removed,
            rows_written: report.rows_written,
            no_op: report.no_op,
        }
    }
}

fn require_integer(value: &Bound<'_, PyAny>, name: &str) -> PyResult<()> {
    if value.is_instance_of::<PyBool>() || !value.is_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err(format!(
            "{name} must be an integer, excluding bool"
        )));
    }
    Ok(())
}

pub(crate) fn bound(
    kind: &IndexKind,
    value: &Bound<'_, PyAny>,
    name: &str,
) -> PyResult<IndexValue> {
    match kind {
        IndexKind::Int64 { .. } => {
            require_integer(value, name)?;
            Ok(IndexValue::Int64(value.extract()?))
        }
        IndexKind::UInt64 { .. } => {
            require_integer(value, name)?;
            Ok(IndexValue::UInt64(value.extract()?))
        }
        IndexKind::Timestamp { .. } => {
            if value.is_instance_of::<PyDateTime>() {
                // A datetime subclass such as pandas.Timestamp may have more
                // precision than Python's microsecond datetime representation.
                if value.hasattr("nanosecond")?
                    && value.getattr("nanosecond")?.extract::<u32>()? != 0
                {
                    return Err(PyValueError::new_err(format!(
                        "pass {name} as a pyarrow.TimestampScalar to preserve nanoseconds"
                    )));
                }
                return super::_native::datetime_to_utc(value, name).map(IndexValue::Timestamp);
            }
            let scalar = value.py().import("pyarrow")?.getattr("TimestampScalar")?;
            if !value.is_instance(&scalar)? {
                return Err(PyTypeError::new_err(format!(
                    "{name} must be a timezone-aware datetime or pyarrow.TimestampScalar"
                )));
            }
            let raw = value.getattr("value")?.extract::<i64>()?;
            let ts = match value
                .getattr("type")?
                .getattr("unit")?
                .extract::<String>()?
                .as_str()
            {
                "s" => DateTime::from_timestamp(raw, 0),
                "ms" => DateTime::from_timestamp_millis(raw),
                "us" => DateTime::from_timestamp_micros(raw),
                "ns" => Some(DateTime::from_timestamp_nanos(raw)),
                _ => None,
            };
            ts.map(IndexValue::Timestamp).ok_or_else(|| {
                PyValueError::new_err(format!("{name} is outside the supported timestamp range"))
            })
        }
    }
}

// Use the input schema only for first writes, before schema adoption.
pub(crate) fn entity<'a>(
    table: &TimeSeriesTable,
    columns: &'a [String],
    entity: Option<&Bound<'_, PyAny>>,
    source: Option<&impl RecordBatchReader>,
) -> PyResult<Vec<(&'a str, EntityValue)>> {
    let Some(entity) = entity else {
        if columns.is_empty() {
            return Ok(vec![]);
        }
        return Err(PyValueError::new_err(format!(
            "entity must specify all columns {columns:?}"
        )));
    };
    let entity = entity.cast::<PyDict>()?;
    if columns.is_empty() || entity.len() != columns.len() {
        return Err(PyValueError::new_err(format!(
            "entity must specify exactly {columns:?}, or be omitted on a table without entity columns"
        )));
    }
    let meta = &table.state().table_meta;
    let schema = if meta.logical_schema().is_some() {
        Some(
            meta.arrow_schema_ref()
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
        )
    } else {
        source.map(RecordBatchReader::schema)
    };
    columns
        .iter()
        .map(|name| {
            let value = entity
                .get_item(name)?
                .ok_or_else(|| PyValueError::new_err(format!("entity is missing {name:?}")))?;
            let data_type = schema
                .as_ref()
                .and_then(|s| s.field_with_name(name).ok())
                .map(|f| f.data_type());
            let component = if value.is_instance_of::<PyString>() {
                EntityValue::Utf8(value.extract()?)
            } else {
                require_integer(&value, name)?;
                match data_type {
                    Some(DataType::Int32) => EntityValue::Int32(value.extract()?),
                    Some(DataType::UInt64) => EntityValue::UInt64(value.extract()?),
                    None if value.extract::<i64>().is_err() => {
                        EntityValue::UInt64(value.extract()?)
                    }
                    _ => EntityValue::Int64(value.extract()?),
                }
            };
            Ok((name.as_str(), component))
        })
        .collect()
}
