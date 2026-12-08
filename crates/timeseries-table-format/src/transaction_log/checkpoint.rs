//! Parquet representation of a committed table state. One row represents one live
//! Parquet segment. The versioned footer entry holds table metadata even for a
//! table with zero rows. Publication and checkpoint discovery belong to the store.

use std::{collections::HashMap, io::Write, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, GenericBinaryArray, GenericStringArray, Int64Array,
        LargeBinaryArray, LargeBinaryBuilder, LargeStringArray, OffsetSizeTrait, StructArray,
        UInt32Array, UInt64Array,
    },
    datatypes::{DataType, Field, Fields, Int64Type, Schema, UInt32Type, UInt64Type},
    record_batch::RecordBatch,
};
use chrono::DateTime;
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
        arrow_writer::ArrowWriterOptions,
        parquet_to_arrow_schema,
    },
    basic::Compression,
    errors::{ParquetError, Result},
    file::{
        metadata::{KeyValue, ParquetMetaDataReader},
        properties::{DEFAULT_PAGE_SIZE, WriterProperties},
        reader::ChunkReader,
    },
};
use serde::{Deserialize, Serialize};

use super::{
    FileFormat, IndexValue, SegmentEntityLayout, SegmentMeta, TableMeta, TableState,
    table_state::{TableCoveragePointer, validate_persisted_storage_path},
};
use crate::{
    coverage::serde::{read_entity_identity, write_entity_identity},
    metadata::protocol::{
        DELETION_VECTORS_FEATURE, RawTableProtocolRequirements, SUBSECOND_TIME_GRANULARITY_FEATURE,
    },
};

// Limit Parquet buffering across Arrow batches, as in the update rewrite writer.
const CHECKPOINT_ROW_GROUP_BYTES: usize = 8 * 1024 * 1024;
const HEADER_KEY: &str = "tsf.checkpoint.v1";
const SORTED_LAYOUT_PREFIX: [u8; 4] = 0u32.to_be_bytes();

#[derive(Serialize, Deserialize)]
struct Header {
    version: u64,
    table_meta: TableMeta,
    table_coverage: Option<TableCoveragePointer>,
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> ParquetError {
    ParquetError::External(Box::new(error))
}

fn bound_fields() -> Fields {
    // Chrono supports both leap seconds and dates outside the i64 nanosecond range.
    vec![
        Field::new("int64", DataType::Int64, true),
        Field::new("uint64", DataType::UInt64, true),
        Field::new("utc_seconds", DataType::Int64, true),
        Field::new("subsec_nanos", DataType::UInt32, true),
    ]
    .into()
}

fn schema<O: OffsetSizeTrait>(with_deletion_vectors: bool) -> Schema {
    let bound = DataType::Struct(bound_fields());
    let mut fields = vec![
        Field::new("path", GenericStringArray::<O>::DATA_TYPE, false),
        Field::new("entity_layout", GenericBinaryArray::<O>::DATA_TYPE, true),
        Field::new("index_min", bound.clone(), false),
        Field::new("index_max", bound, false),
        Field::new("row_count", DataType::UInt64, false),
        Field::new("file_size", DataType::UInt64, true),
        Field::new("coverage_path", GenericStringArray::<O>::DATA_TYPE, true),
    ];
    if with_deletion_vectors {
        fields.push(Field::new(
            "deletion_vector",
            GenericStringArray::<O>::DATA_TYPE,
            true,
        ));
    }
    Schema::new(fields)
}

fn encode_bounds<'a>(values: impl Iterator<Item = &'a IndexValue>) -> ArrayRef {
    let mut signed = Int64Array::builder(values.size_hint().0);
    let mut unsigned = UInt64Array::builder(values.size_hint().0);
    let mut seconds = Int64Array::builder(values.size_hint().0);
    let mut nanos = UInt32Array::builder(values.size_hint().0);
    for value in values {
        let (i, u, s, n) = match value {
            IndexValue::Int64(v) => (Some(*v), None, None, None),
            IndexValue::UInt64(v) => (None, Some(*v), None, None),
            IndexValue::Timestamp(v) => (
                None,
                None,
                Some(v.timestamp()),
                Some(v.timestamp_subsec_nanos()),
            ),
        };
        signed.append_option(i);
        unsigned.append_option(u);
        seconds.append_option(s);
        nanos.append_option(n);
    }
    Arc::new(StructArray::new(
        bound_fields(),
        vec![
            Arc::new(signed.finish()),
            Arc::new(unsigned.finish()),
            Arc::new(seconds.finish()),
            Arc::new(nanos.finish()),
        ],
        None,
    ))
}

fn decode_bound(array: &StructArray, row: usize) -> Result<IndexValue> {
    let signed = array.column(0).as_primitive::<Int64Type>();
    let unsigned = array.column(1).as_primitive::<UInt64Type>();
    let seconds = array.column(2).as_primitive::<Int64Type>();
    let nanos = array.column(3).as_primitive::<UInt32Type>();
    match (
        signed.is_valid(row),
        unsigned.is_valid(row),
        seconds.is_valid(row),
        nanos.is_valid(row),
    ) {
        (true, false, false, false) => Ok(IndexValue::Int64(signed.value(row))),
        (false, true, false, false) => Ok(IndexValue::UInt64(unsigned.value(row))),
        (false, false, true, true) => {
            DateTime::from_timestamp(seconds.value(row), nanos.value(row))
                .map(IndexValue::Timestamp)
                .ok_or_else(|| ParquetError::General("invalid checkpoint timestamp".into()))
        }
        _ => Err(ParquetError::General(
            "invalid checkpoint index bound".into(),
        )),
    }
}

// A zero component count distinguishes Sorted from the encoding of a Single identity.
fn decode_layout(layouts: &LargeBinaryArray, row: usize) -> Result<SegmentEntityLayout> {
    if layouts.is_null(row) {
        return Ok(SegmentEntityLayout::NotApplicable);
    }
    let mut bytes = layouts.value(row);
    if bytes.is_empty() {
        return Ok(SegmentEntityLayout::Mixed);
    }
    let layout = if let Some(bounds) = bytes.strip_prefix(&SORTED_LAYOUT_PREFIX) {
        bytes = bounds;
        SegmentEntityLayout::Sorted {
            entity_min: Box::new(read_entity_identity(&mut bytes).map_err(external)?),
            entity_max: Box::new(read_entity_identity(&mut bytes).map_err(external)?),
        }
    } else {
        SegmentEntityLayout::Single(read_entity_identity(&mut bytes).map_err(external)?)
    };
    if !bytes.is_empty() {
        return Err(ParquetError::General(
            "trailing bytes in checkpoint entity layout".into(),
        ));
    }
    Ok(layout)
}

// A Parquet BYTE_ARRAY has a signed 32-bit length, even with wide Arrow offsets.
fn check_parquet_value_size(bytes: usize) -> Result<()> {
    i32::try_from(bytes).map_err(|_| {
        ParquetError::General(format!(
            "checkpoint value of {bytes} bytes exceeds the Parquet BYTE_ARRAY length limit"
        ))
    })?;
    Ok(())
}

fn encode_segment_batch(schema: Arc<Schema>, segments: &[&SegmentMeta]) -> Result<RecordBatch> {
    let mut layouts = LargeBinaryBuilder::new();
    let with_vectors = schema.column_with_name("deletion_vector").is_some();
    let mut vectors = arrow::array::LargeStringBuilder::new();
    let mut layout_bytes = Vec::new();
    let mut variable_bytes = 0u64;
    for segment in segments.iter().take(4096) {
        // Checkpoint v1 only represents Parquet segments.
        let FileFormat::Parquet = segment.format;
        layout_bytes.clear();
        match &segment.entity_layout {
            SegmentEntityLayout::NotApplicable | SegmentEntityLayout::Mixed => {}
            SegmentEntityLayout::Single(value) => {
                write_entity_identity(&mut layout_bytes, value).map_err(external)?;
            }
            SegmentEntityLayout::Sorted {
                entity_min,
                entity_max,
            } => {
                layout_bytes.extend_from_slice(&SORTED_LAYOUT_PREFIX);
                write_entity_identity(&mut layout_bytes, entity_min).map_err(external)?;
                write_entity_identity(&mut layout_bytes, entity_max).map_err(external)?;
            }
        }
        if with_vectors {
            let vector = segment
                .deletion_vector
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(external)?;
            if let Some(value) = &vector {
                check_parquet_value_size(value.len())?;
                variable_bytes += value.len() as u64;
            }
            vectors.append_option(vector);
        }
        let lengths = [
            segment.path.len(),
            layout_bytes.len(),
            segment.coverage_path.as_ref().map_or(0, String::len),
        ];
        for bytes in lengths {
            check_parquet_value_size(bytes)?;
            variable_bytes += bytes as u64;
        }
        match &segment.entity_layout {
            SegmentEntityLayout::NotApplicable => layouts.append_null(),
            SegmentEntityLayout::Mixed
            | SegmentEntityLayout::Single(_)
            | SegmentEntityLayout::Sorted { .. } => layouts.append_value(&layout_bytes),
        }
        // Finish the current row, then hand the batch to Parquet at about one page of payload.
        if variable_bytes >= DEFAULT_PAGE_SIZE as u64 {
            break;
        }
    }
    let layouts = layouts.finish();
    let segments = &segments[..layouts.len()];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(LargeStringArray::from_iter_values(
            segments.iter().map(|s| s.path.as_str()),
        )),
        Arc::new(layouts),
        encode_bounds(segments.iter().map(|s| &s.index_min)),
        encode_bounds(segments.iter().map(|s| &s.index_max)),
        Arc::new(UInt64Array::from_iter_values(
            segments.iter().map(|s| s.row_count),
        )),
        Arc::new(
            segments
                .iter()
                .map(|s| s.file_size)
                .collect::<UInt64Array>(),
        ),
        Arc::new(
            segments
                .iter()
                .map(|s| s.coverage_path.as_deref())
                .collect::<LargeStringArray>(),
        ),
    ];
    if with_vectors {
        columns.push(Arc::new(vectors.finish()));
    }
    Ok(RecordBatch::try_new(schema, columns)?)
}

pub(super) fn validate_checkpoint_state(state: &TableState) -> Result<()> {
    if state.version == 0 {
        return Err(ParquetError::General(
            "checkpoint requires a committed table version".into(),
        ));
    }
    state
        .table_meta
        .ensure_read_compatible()
        .map_err(external)?;
    if let Some(pointer) = &state.table_coverage {
        validate_persisted_storage_path(&pointer.coverage_path, "table coverage path")
            .map_err(external)?;
        if !(1..=state.version).contains(&pointer.version) {
            return Err(ParquetError::General(
                "invalid checkpoint coverage version".into(),
            ));
        }
        if pointer.index_kind.uses_subsecond_unit()
            && !state
                .table_meta
                .required_reader_features()
                .contains(SUBSECOND_TIME_GRANULARITY_FEATURE)
        {
            return Err(external(
                super::TableProtocolError::MissingSubsecondTimeGranularityFeature,
            ));
        }
    }
    for (path, segment) in &state.segments {
        if *path != segment.path {
            return Err(ParquetError::General(format!(
                "checkpoint segment key differs from path: {path}"
            )));
        }
        validate_persisted_storage_path(path, "segment path").map_err(external)?;
        if matches!(segment.entity_layout, SegmentEntityLayout::Sorted { .. })
            && !state.table_meta.declares_sorted_entity_segments()
        {
            return Err(external(
                super::TableProtocolError::MissingSortedEntitySegmentFeatures,
            ));
        }
        if let Some(vector) = &segment.deletion_vector {
            if !state
                .table_meta
                .required_reader_features()
                .contains(DELETION_VECTORS_FEATURE)
                || !state
                    .table_meta
                    .required_writer_features()
                    .contains(DELETION_VECTORS_FEATURE)
            {
                return Err(external(
                    super::TableProtocolError::MissingDeletionVectorFeatures,
                ));
            }
            validate_persisted_storage_path(&vector.path, "deletion vector path")
                .map_err(external)?;
        }
        if let Some(path) = &segment.coverage_path {
            validate_persisted_storage_path(path, "segment coverage path").map_err(external)?;
        }
    }
    state
        .validate_time_series_metadata(
            state
                .segments
                .values()
                .map(|s| (s.path.as_str(), &s.entity_layout)),
        )
        .map_err(external)?;
    Ok(())
}

/// Encode a materialized committed state to one Parquet file.
pub(super) fn encode_checkpoint(state: &TableState, output: impl Write + Send) -> Result<()> {
    validate_checkpoint_state(state)?;
    let header = Header {
        version: state.version,
        table_meta: state.table_meta.clone(),
        table_coverage: state.table_coverage.clone(),
    };
    let metadata = serde_json::to_string(&header).map_err(external)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_bytes(Some(CHECKPOINT_ROW_GROUP_BYTES))
        .set_key_value_metadata(Some(vec![KeyValue::new(HEADER_KEY.to_owned(), metadata)]))
        .build();
    let schema = Arc::new(schema::<i64>(
        state
            .table_meta
            .required_reader_features()
            .contains(DELETION_VECTORS_FEATURE),
    ));
    let options = ArrowWriterOptions::new()
        .with_properties(properties)
        .with_skip_arrow_metadata(true);
    let mut writer = ArrowWriter::try_new_with_options(output, schema.clone(), options)?;
    let mut segments: Vec<_> = state.segments.values().collect();
    segments.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let mut remaining = segments.as_slice();
    while !remaining.is_empty() {
        let batch = encode_segment_batch(schema.clone(), remaining)?;
        writer.write(&batch)?;
        remaining = &remaining[batch.num_rows()..];
    }
    writer.close()?;
    Ok(())
}

/// Decode the checkpoint for the requested committed version.
pub fn decode_checkpoint(
    input: impl ChunkReader + 'static,
    expected_version: u64,
) -> Result<TableState> {
    let footer = ParquetMetaDataReader::new().parse_and_finish(&input)?;
    let mut headers = footer
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .filter(|kv| kv.key == HEADER_KEY);
    let Some(metadata) = headers.next().and_then(|kv| kv.value.as_deref()) else {
        return Err(ParquetError::General("missing v1 checkpoint header".into()));
    };
    if headers.next().is_some() {
        return Err(ParquetError::General("duplicate checkpoint header".into()));
    }
    // A future reader feature can introduce types inside TableMeta or segment rows.
    #[derive(Deserialize)]
    struct ProtocolHeader {
        table_meta: RawTableProtocolRequirements,
    }
    let protocol: ProtocolHeader = serde_json::from_str(metadata).map_err(external)?;
    protocol
        .table_meta
        .ensure_read_compatible()
        .map_err(external)?;
    let header: Header = serde_json::from_str(metadata).map_err(external)?;
    if header.version != expected_version {
        return Err(ParquetError::General(format!(
            "unexpected checkpoint version {} (expected {expected_version})",
            header.version
        )));
    }
    // Validate the v1 physical layout before asking Arrow for wider in-memory offsets.
    let on_disk = parquet_to_arrow_schema(footer.file_metadata().schema_descr(), None)?;
    let with_vectors = header
        .table_meta
        .required_reader_features()
        .contains(DELETION_VECTORS_FEATURE);
    if on_disk.fields() != schema::<i32>(with_vectors).fields() {
        return Err(ParquetError::General(
            "invalid checkpoint segment schema".into(),
        ));
    }
    let options = ArrowReaderOptions::new().with_schema(Arc::new(schema::<i64>(with_vectors)));
    let metadata = ArrowReaderMetadata::try_new(Arc::new(footer), options)?;
    let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(input, metadata);
    let mut segments = HashMap::new();
    for batch in reader.build()? {
        let batch = batch?;
        for row in 0..batch.num_rows() {
            let path = batch.column(0).as_string::<i64>().value(row);
            let sizes = batch.column(5).as_primitive::<UInt64Type>();
            let paths = batch.column(6).as_string::<i64>();
            let coverage_path = paths.is_valid(row).then(|| paths.value(row));
            let deletion_vector = if with_vectors {
                let vectors = batch.column(7).as_string::<i64>();
                vectors
                    .is_valid(row)
                    .then(|| serde_json::from_str(vectors.value(row)))
                    .transpose()
                    .map_err(external)?
            } else {
                None
            };
            let segment = SegmentMeta {
                deletion_vector,
                path: path.to_owned(),
                format: FileFormat::Parquet,
                entity_layout: decode_layout(batch.column(1).as_binary::<i64>(), row)?,
                index_min: decode_bound(batch.column(2).as_struct(), row)?,
                index_max: decode_bound(batch.column(3).as_struct(), row)?,
                row_count: batch.column(4).as_primitive::<UInt64Type>().value(row),
                file_size: sizes.is_valid(row).then(|| sizes.value(row)),
                coverage_path: coverage_path.map(str::to_owned),
            };
            if segments.insert(path.to_owned(), segment).is_some() {
                return Err(ParquetError::General(format!(
                    "duplicate checkpoint segment: {path}"
                )));
            }
        }
    }
    let state = TableState {
        version: header.version,
        table_meta: header.table_meta,
        table_coverage: header.table_coverage,
        segments,
    };
    validate_checkpoint_state(&state)?;
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coverage::EntityIdentity;

    #[test]
    fn large_entity_keys_split_batches_and_round_trip() -> Result<()> {
        let file = bytes::Bytes::from_static(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/checkpoint_v1/0000000003.checkpoint.parquet"
        )));
        let mut state = decode_checkpoint(file, 3)?;
        let mut segment = state.segments["data/a.parquet"].clone();
        segment.entity_layout = SegmentEntityLayout::Single(
            EntityIdentity::try_new(vec!["s".repeat(512 * 1024).into()]).map_err(external)?,
        );
        let rows = [&segment; 3];
        let batch = encode_segment_batch(Arc::new(schema::<i64>(false)), &rows)?;
        assert_eq!(batch.num_rows(), 2);
        state.segments.clear();
        for i in 0..3 {
            segment.path = format!("data/{i}.parquet");
            state.segments.insert(segment.path.clone(), segment.clone());
        }
        let mut bytes = Vec::new();
        encode_checkpoint(&state, &mut bytes)?;
        assert_eq!(decode_checkpoint(bytes::Bytes::from(bytes), 3)?, state);
        Ok(())
    }

    #[test]
    fn wide_distinct_entities_flush_checkpoint_row_groups() -> Result<()> {
        let fixture = bytes::Bytes::from_static(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/checkpoint_v1/0000000003.checkpoint.parquet"
        )));
        let mut state = decode_checkpoint(fixture, 3)?;
        let template = state.segments["data/a.parquet"].clone();
        state.segments.clear();
        for i in 0u32..64 {
            let mut key = vec![0; 256 * 1024];
            blake3::Hasher::new()
                .update(&i.to_le_bytes())
                .finalize_xof()
                .fill(&mut key);
            for byte in &mut key {
                *byte = b'A' + (*byte % 26);
            }
            let mut segment = template.clone();
            segment.path = format!("data/{i}.parquet");
            segment.entity_layout = SegmentEntityLayout::Single(
                EntityIdentity::try_new(vec![String::from_utf8(key).map_err(external)?.into()])
                    .map_err(external)?,
            );
            state.segments.insert(segment.path.clone(), segment);
        }
        let mut bytes = Vec::new();
        encode_checkpoint(&state, &mut bytes)?;
        let file = bytes::Bytes::from(bytes);
        let footer = ParquetMetaDataReader::new().parse_and_finish(&file)?;
        assert!(
            footer.num_row_groups() > 1,
            "wide keys accumulated in a single row group"
        );
        assert_eq!(decode_checkpoint(file, 3)?, state);
        Ok(())
    }

    #[test]
    fn parquet_value_length_checks_the_boundary_without_allocating() {
        assert!(check_parquet_value_size(i32::MAX as usize).is_ok());
        assert!(check_parquet_value_size(i32::MAX as usize + 1).is_err());
    }
}
