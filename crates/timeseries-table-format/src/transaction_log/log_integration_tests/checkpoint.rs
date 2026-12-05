use super::*;
use crate::coverage::EntityValue;
use crate::transaction_log::{
    TableState,
    checkpoint::{decode_checkpoint, encode_checkpoint, validate_checkpoint_state},
    table_state::TableCoveragePointer,
};
use std::{collections::HashMap, fs, num::NonZeroU64, time::Instant};

fn checkpoint_bytes(state: &TableState) -> bytes::Bytes {
    let mut bytes = Vec::new();
    encode_checkpoint(state, &mut bytes).unwrap();
    bytes.into()
}

#[tokio::test]
async fn empty_checkpoint_preserves_metadata_and_rejects_wrong_version_or_truncation() -> TestResult
{
    let (_tmp, store) = create_test_log_store();
    store
        .commit_with_expected_version(
            0,
            vec![
                LogAction::UpdateTableMeta(sample_table_meta()),
                LogAction::UpdateTableCoverage {
                    index_kind: sample_time_index_spec().kind,
                    coverage_path: "_coverage/table.roar".into(),
                },
            ],
        )
        .await?;
    let state = store.rebuild_table_state().await?;
    let bytes = checkpoint_bytes(&state);
    assert_eq!(decode_checkpoint(bytes.clone(), 1)?, state);
    assert!(
        decode_checkpoint(bytes.clone(), 2)
            .unwrap_err()
            .to_string()
            .contains("unexpected checkpoint version")
    );
    assert!(decode_checkpoint(bytes.slice(..bytes.len() - 4), 1).is_err());
    Ok(())
}

#[tokio::test]
async fn checkpoint_matches_replay_after_removal_and_keeps_timestamp_precision() -> TestResult {
    let (_tmp, store) = create_test_log_store();
    let mut single = sample_segment("single", 1);
    single.index_min = "1600-12-31T23:59:59.987654321Z"
        .parse::<DateTime<Utc>>()?
        .into();
    single.index_max = "2500-01-02T01:02:03.000000001Z"
        .parse::<DateTime<Utc>>()?
        .into();
    single.file_size = Some(u64::MAX);
    single.coverage_path = Some("_coverage/one.roar".into());
    let mut mixed = sample_segment("mixed", 2);
    mixed.entity_layout = SegmentEntityLayout::Mixed;
    let removed = sample_segment("old", 3);
    store
        .commit_with_expected_version(
            0,
            vec![
                LogAction::UpdateTableMeta(sample_table_meta()),
                LogAction::AddSegment(removed.clone()),
                LogAction::AddSegment(single),
                LogAction::UpdateTableCoverage {
                    index_kind: sample_time_index_spec().kind,
                    coverage_path: "_coverage/current.roar".into(),
                },
            ],
        )
        .await?;
    store
        .commit_with_expected_version(
            1,
            vec![
                LogAction::RemoveSegment { path: removed.path },
                LogAction::AddSegment(mixed),
            ],
        )
        .await?;
    let state = store.rebuild_table_state().await?;
    assert_eq!(decode_checkpoint(checkpoint_bytes(&state), 2)?, state);
    Ok(())
}

#[tokio::test]
async fn checkpoint_rejects_missing_header_and_repeated_live_segment() -> TestResult {
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
    use parquet::file::properties::WriterProperties;

    let (_tmp, store) = create_test_log_store();
    store
        .commit_with_expected_version(
            0,
            vec![
                LogAction::UpdateTableMeta(sample_table_meta()),
                LogAction::AddSegment(sample_segment("one", 1)),
            ],
        )
        .await?;
    let state = store.rebuild_table_state().await?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(checkpoint_bytes(&state))?;
    let metadata = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .cloned();
    let batch = reader.build()?.next().unwrap()?;
    for (metadata, expected_error) in [
        (None, "missing v1 checkpoint header"),
        (metadata, "duplicate checkpoint segment"),
    ] {
        let properties = WriterProperties::builder()
            .set_key_value_metadata(metadata)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        writer.write(&batch)?;
        writer.close()?;
        assert!(
            decode_checkpoint(bytes::Bytes::from(bytes), 1)
                .unwrap_err()
                .to_string()
                .contains(expected_error)
        );
    }
    Ok(())
}

#[tokio::test]
async fn integer_bounds_and_typed_entity_components_match_replay() -> TestResult {
    use crate::transaction_log::IndexValue;
    for (kind, ty, min, max, with_entity) in [
        (
            IndexKind::Int64 {
                index_granularity: NonZeroU64::MIN,
            },
            LogicalDataType::Int64,
            IndexValue::from(i64::MIN),
            IndexValue::from(i64::MAX),
            false,
        ),
        (
            IndexKind::UInt64 {
                index_granularity: NonZeroU64::MIN,
            },
            LogicalDataType::UInt64,
            0u64.into(),
            u64::MAX.into(),
            true,
        ),
    ] {
        let (_tmp, store) = create_test_log_store();
        let field = |name: &str, data_type| LogicalField {
            name: name.to_owned(),
            data_type,
            nullable: false,
            metadata: Default::default(),
        };
        let mut fields = vec![field("idx", ty)];
        let mut entity_columns = Vec::new();
        let layout = if with_entity {
            for (name, ty) in [
                ("venue", LogicalDataType::Utf8),
                ("a", LogicalDataType::Int32),
                ("b", LogicalDataType::Int64),
                ("c", LogicalDataType::UInt64),
            ] {
                fields.push(field(name, ty));
                entity_columns.push(name.to_owned());
            }
            SegmentEntityLayout::Single(EntityIdentity::try_new(vec![
                EntityValue::from("a:b"),
                i32::MIN.into(),
                i64::MIN.into(),
                u64::MAX.into(),
            ])?)
        } else {
            SegmentEntityLayout::NotApplicable
        };
        let meta = TableMeta::new_time_series_with_schema(
            IndexSpec {
                column: "idx".into(),
                kind,
                entity_columns,
            },
            LogicalSchema::new(fields)?,
        );
        let segment = SegmentMeta {
            index_min: min,
            index_max: max,
            entity_layout: layout,
            row_count: u64::MAX,
            ..sample_segment("ints", 1)
        };
        store
            .commit_with_expected_version(
                0,
                vec![
                    LogAction::UpdateTableMeta(meta),
                    LogAction::AddSegment(segment),
                ],
            )
            .await?;
        let state = store.rebuild_table_state().await?;
        assert_eq!(decode_checkpoint(checkpoint_bytes(&state), 1)?, state);
    }
    Ok(())
}

// Compact JSON baseline stores each path once, with the same validation as Parquet.
#[derive(serde::Deserialize, serde::Serialize)]
struct JsonCheckpoint {
    version: u64,
    table_meta: TableMeta,
    table_coverage: Option<TableCoveragePointer>,
    segments: Vec<SegmentMeta>,
}

impl JsonCheckpoint {
    fn into_state(self) -> Result<TableState, Box<dyn std::error::Error>> {
        let mut segments = HashMap::with_capacity(self.segments.len());
        for segment in self.segments {
            if segments.insert(segment.path.clone(), segment).is_some() {
                return Err("duplicate JSON checkpoint segment".into());
            }
        }
        let state = TableState {
            version: self.version,
            table_meta: self.table_meta,
            table_coverage: self.table_coverage,
            segments,
        };
        validate_checkpoint_state(&state)?;
        Ok(state)
    }
}

#[tokio::test]
#[ignore = "local filesystem checkpoint read benchmark"]
async fn compare_checkpoint_reads() -> TestResult {
    let (tmp, store) = create_test_log_store();
    let mut actions = vec![LogAction::UpdateTableMeta(sample_table_meta())];
    const VERSIONS: u64 = 256;
    for version in 1..=VERSIONS {
        for index in 0..32 {
            let mut segment =
                sample_segment(&format!("{version:08}-{index:04}"), (index % 20) as u32);
            let symbol = format!("E{:04}", (version * 32 + index) % 1000);
            segment.entity_layout =
                SegmentEntityLayout::Single(EntityIdentity::try_new(vec![symbol.into()])?);
            segment.file_size = Some(65536 + version);
            segment.coverage_path = Some(format!("_coverage/{version}-{index}.roar"));
            actions.push(LogAction::AddSegment(segment));
            if version > 1 && index % 2 == 0 {
                actions.push(LogAction::RemoveSegment {
                    path: format!("data/{:08}-{index:04}.parquet", version - 1),
                });
            }
        }
        store
            .commit_with_expected_version(version - 1, std::mem::take(&mut actions))
            .await?;
    }
    let state = store.rebuild_table_state().await?;
    let json_path = tmp.path().join("state.json");
    let parquet_path = tmp.path().join(layout::checkpoint_rel_path(VERSIONS));
    let mut segments: Vec<_> = state.segments.values().cloned().collect();
    segments.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    fs::write(
        &json_path,
        serde_json::to_vec(&JsonCheckpoint {
            version: state.version,
            table_meta: state.table_meta.clone(),
            table_coverage: state.table_coverage.clone(),
            segments,
        })?,
    )?;
    store.write_checkpoint().await?;
    let current_bytes = fs::metadata(tmp.path().join(layout::current_rel_path()))?.len();
    let mut log_bytes = current_bytes;
    for version in 1..=VERSIONS {
        log_bytes += fs::metadata(tmp.path().join(layout::commit_rel_path(version)))?.len();
    }
    let sizes = [
        log_bytes,
        fs::metadata(&json_path)?.len(),
        fs::metadata(&parquet_path)?.len()
            + current_bytes
            + fs::metadata(tmp.path().join(layout::latest_checkpoint_rel_path()))?.len(),
    ];
    let mut timings = [Vec::new(), Vec::new(), Vec::new()];
    for round in 0..10 {
        for offset in 0..3 {
            let method = (round + offset) % 3;
            let start = Instant::now();
            let loaded = match method {
                0 => store.replay_full_history(|_, _| {}).await?.0,
                1 => serde_json::from_slice::<JsonCheckpoint>(&fs::read(&json_path)?)?
                    .into_state()?,
                _ => store.rebuild_table_state().await?,
            };
            let elapsed = start.elapsed();
            assert_eq!(loaded, state);
            if round > 0 {
                timings[method].push(elapsed);
            }
        }
    }
    println!("{VERSIONS} commits, {} live segments", state.segments.len());
    for ((name, size), mut times) in ["full log", "JSON", "Parquet"]
        .into_iter()
        .zip(sizes)
        .zip(timings)
    {
        times.sort_unstable();
        println!("{name}: {size} bytes, median {:?}", times[times.len() / 2]);
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_and_log_check_reader_features_before_decoding_the_schema() -> TestResult {
    use crate::{OpenTableError, TableError, TimeSeriesTable};
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
    use parquet::file::properties::WriterProperties;

    let (tmp, store) = create_test_log_store();
    let table = TimeSeriesTable::create(store.location().clone(), sample_table_meta()).await?;
    table.write_checkpoint().await?;
    let commit_path = tmp.path().join(layout::commit_rel_path(1));
    let mut commit: serde_json::Value = serde_json::from_slice(&fs::read(&commit_path)?)?;
    let meta = &mut commit["actions"][0]["UpdateTableMeta"];
    meta["required_reader_features"] = serde_json::json!(["future_type"]);
    meta["logical_schema"]["columns"][0]["data_type"] = serde_json::json!("FutureType");

    let path = tmp.path().join(layout::checkpoint_rel_path(1));
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(fs::read(&path)?))?;
    let mut metadata = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .clone();
    let entry = metadata
        .iter_mut()
        .find(|kv| kv.key == "tsf.checkpoint.v1")
        .unwrap();
    let mut header: serde_json::Value = serde_json::from_str(entry.value.as_ref().unwrap())?;
    header["table_meta"] = meta.clone();
    entry.value = Some(serde_json::to_string(&header)?);
    let properties = WriterProperties::builder()
        .set_key_value_metadata(Some(metadata))
        .build();
    ArrowWriter::try_new(
        fs::File::create(path)?,
        reader.schema().clone(),
        Some(properties),
    )?
    .close()?;
    fs::write(commit_path, serde_json::to_vec(&commit)?)?;

    for from_checkpoint in [true, false] {
        if !from_checkpoint {
            fs::remove_file(tmp.path().join(layout::latest_checkpoint_rel_path()))?;
        }
        let error = TimeSeriesTable::open(store.location().clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, TableError::Open { source: OpenTableError::Commit {
            source: CommitError::Protocol { source: TableProtocolError::UnsupportedReaderFeatures { ref features }, .. }
        }} if features == &["future_type"]),
            "{error}"
        );
    }
    Ok(())
}

#[test]
fn reads_fixed_parquet_v1_checkpoint() -> TestResult {
    // Written with PyArrow 23 using the v1 wire layout, independently of encode_checkpoint.
    let file = fs::File::open(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/checkpoint_v1/0000000003.checkpoint.parquet"
    ))?;
    let index_kind = IndexKind::UInt64 {
        index_granularity: NonZeroU64::MIN,
    };
    let columns = [
        ("seq", LogicalDataType::UInt64),
        ("symbol", LogicalDataType::Utf8),
    ];
    let mut table_meta = TableMeta::new_time_series_with_schema(
        IndexSpec {
            column: "seq".into(),
            entity_columns: vec!["symbol".into()],
            kind: index_kind.clone(),
        },
        LogicalSchema::new(
            columns
                .into_iter()
                .map(|(name, data_type)| LogicalField {
                    name: name.into(),
                    data_type,
                    nullable: false,
                    metadata: Default::default(),
                })
                .collect(),
        )?,
    );
    table_meta.created_at = "2025-02-03T04:05:06Z".parse()?;
    table_meta.protocol_version = 7;

    let a = SegmentMeta {
        deletion_vector: None,
        path: "data/a.parquet".into(),
        format: FileFormat::Parquet,
        entity_layout: SegmentEntityLayout::Single(EntityIdentity::try_new(vec!["XYZ".into()])?),
        index_min: 10_u64.into(),
        index_max: 11_u64.into(),
        row_count: 2,
        file_size: Some(4096),
        coverage_path: Some("_coverage/segments/a.roar".into()),
    };
    let b = SegmentMeta {
        deletion_vector: None,
        path: "data/b.parquet".into(),
        format: FileFormat::Parquet,
        entity_layout: SegmentEntityLayout::Mixed,
        index_min: u64::MAX.into(),
        index_max: u64::MAX.into(),
        row_count: 1,
        file_size: None,
        coverage_path: None,
    };
    let expected = TableState {
        version: 3,
        table_meta,
        segments: HashMap::from([(a.path.clone(), a), (b.path.clone(), b)]),
        table_coverage: Some(TableCoveragePointer {
            index_kind,
            coverage_path: "_coverage/table/v2.roar".into(),
            version: 2,
        }),
    };
    assert_eq!(decode_checkpoint(file, 3)?, expected);
    Ok(())
}
