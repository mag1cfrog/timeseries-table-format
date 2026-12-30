//! Conversions for destructive, strictly scoped index operations.
use chrono::DateTime;
use datafusion::arrow::datatypes::{DataType, Schema};
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyDateTime, PyDict, PyInt, PyString},
};
use timeseries_table_format::{IndexKind, IndexValue, coverage::EntityValue};

#[pyclass(frozen, get_all, module = "_native")]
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

// Freeze the selection before calling user datetime methods or Arrow
// exporters. Both can run Python code that mutates the caller's dict.
pub(crate) fn capture_entity<'a, 'py>(
    columns: &'a [String],
    entity: Option<&Bound<'py, PyAny>>,
) -> PyResult<Vec<(&'a str, Bound<'py, PyAny>)>> {
    let Some(entity) = entity else {
        if columns.is_empty() {
            return Ok(vec![]);
        }
        return Err(PyValueError::new_err(format!(
            "entity must specify all columns {columns:?}"
        )));
    };
    let entity = entity.cast::<PyDict>()?.copy()?;
    if columns.is_empty() || entity.len() != columns.len() {
        return Err(PyValueError::new_err(format!(
            "entity must specify exactly {columns:?}, or be omitted on a table without entity columns"
        )));
    }
    columns
        .iter()
        .map(|name| {
            let value = entity
                .get_item(name)?
                .ok_or_else(|| PyValueError::new_err(format!("entity is missing {name:?}")))?;
            if !value.is_instance_of::<PyString>() {
                require_integer(&value, name)?;
            }
            Ok((name.as_str(), value))
        })
        .collect()
}

// The first write gets its integer widths from the incoming Arrow schema.
pub(crate) fn typed_entity<'a>(
    components: Vec<(&'a str, Bound<'_, PyAny>)>,
    schema: Option<&Schema>,
) -> PyResult<Vec<(&'a str, EntityValue)>> {
    components
        .into_iter()
        .map(|(name, value)| {
            let data_type = schema
                .and_then(|s| s.field_with_name(name).ok())
                .map(|f| f.data_type());
            let component = match (data_type, value.is_instance_of::<PyString>()) {
                (Some(DataType::Utf8 | DataType::LargeUtf8) | None, true) => {
                    EntityValue::Utf8(value.extract()?)
                }
                (Some(DataType::Int32), false) => EntityValue::Int32(value.extract()?),
                (Some(DataType::UInt64), false) => EntityValue::UInt64(value.extract()?),
                (None, false) if value.extract::<i64>().is_err() => {
                    EntityValue::UInt64(value.extract()?)
                }
                (Some(DataType::Int64) | None, false) => EntityValue::Int64(value.extract()?),
                (Some(expected), _) => {
                    return Err(PyValueError::new_err(format!(
                        "entity column {name:?} requires a value of type {expected}"
                    )));
                }
            };
            Ok((name, component))
        })
        .collect()
}
