#![allow(missing_docs)]

use std::num::NonZeroU64;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::{
    fs::FileTimes,
    io::{self, Seek, SeekFrom, Write},
    result::Result as StdResult,
    time::SystemTime,
};

use arrow::array::{
    ArrayRef, Float64Array, Float64Builder, Int64Array, StringArray, StringBuilder,
    TimestampMillisecondArray, TimestampMillisecondBuilder, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use tempfile::TempDir;
use timeseries_table_format::{
    metadata::{
        index::{IndexKind, TimeIndexGranularity},
        segments::SegmentEntityLayout,
    },
    storage::TableLocation,
    table::TimeSeriesTable,
};

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_tstable")
}

fn run_cli(args: &[&str]) -> io::Result<Output> {
    Command::new(cli_bin())
        .env_remove("RUST_LOG")
        .args(args)
        .output()
}

fn run_cli_strings(args: &[String]) -> io::Result<Output> {
    Command::new(cli_bin())
        .env_remove("RUST_LOG")
        .args(args)
        .output()
}

fn create_command(table_root: &Path) -> Command {
    let mut command = Command::new(cli_bin());
    command.args([
        "create",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--index-column",
        "ts",
        "--index-type",
        "timestamp",
        "--index-granularity",
        "1h",
    ]);
    command
}

fn assert_cli_success(output: &Output) {
    assert!(
        output.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn cli_append_preserves_file_metadata_and_rejects_conflicts()
-> StdResult<(), Box<dyn std::error::Error>> {
    use std::collections::HashMap;
    let tmp = TempDir::new()?;
    let root = tmp.path().join("table");
    let index = timeseries_table_format::IndexSpec {
        column: "idx".into(),
        entity_columns: vec![],
        kind: IndexKind::Int64 {
            index_granularity: NonZeroU64::MIN,
        },
    };
    let table = TimeSeriesTable::create(
        TableLocation::local(&root),
        timeseries_table_format::TableMeta::new_time_series(index),
    )
    .await?;
    let path = tmp.path().join("source.parquet");
    let write_source = |idx, metadata| -> StdResult<(), Box<dyn std::error::Error>> {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("idx", DataType::Int64, false)],
            metadata,
        ));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![idx]))])?;
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(())
    };
    let metadata = HashMap::from([("unit".to_string(), "ms".to_string())]);
    write_source(0, metadata.clone())?;
    let args = [
        "append",
        "--table",
        root.to_str().unwrap(),
        "--parquet",
        path.to_str().unwrap(),
    ];
    assert_cli_success(&run_cli(&args)?);
    let state = table.load_latest_state().await?;
    assert_eq!(state.version, 2);
    assert_eq!(state.table_meta.arrow_schema_ref()?.metadata(), &metadata);
    assert!(
        state
            .table_meta
            .required_reader_features()
            .contains("schema_metadata")
    );
    let segment = state.segments.values().next().unwrap();
    let stored =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(root.join(&segment.path))?)?;
    assert_eq!(stored.schema().metadata(), &metadata);

    write_source(1, HashMap::from([("unit".into(), "us".into())]))?;
    let output = run_cli(&args)?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("schema metadata conflicts"));
    assert_eq!(table.load_latest_state().await?, state);
    write_source(1, HashMap::new())?;
    assert_cli_success(&run_cli(&args)?);
    assert_eq!(table.load_latest_state().await?.version, 3);
    Ok(())
}

#[test]
fn cli_diagnostics_default_to_warn_without_changing_stdout()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    let output = create_command(&table_root)
        .env_remove("RUST_LOG")
        .output()?;

    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("Created table at {}\n", table_root.display())
    );
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn cli_debug_diagnostics_are_structured_stderr_only() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    let output = create_command(&table_root)
        .env("RUST_LOG", "timeseries_table_format=debug")
        .output()?;

    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("Created table at {}\n", table_root.display())
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("table.create"), "stderr:\n{stderr}");
    assert!(stderr.contains("committed_version=1"), "stderr:\n{stderr}");
    assert!(stderr.contains(" INFO "), "stderr:\n{stderr}");
    assert_eq!(stderr.matches("Created time-series table").count(), 1);
    assert!(!output.stderr.windows(2).any(|bytes| bytes == b"\x1b["));
    Ok(())
}

#[test]
fn cli_invalid_rust_log_warns_once_and_uses_default() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    let invalid_filter = "timeseries_table_format=verbose";
    let output = create_command(&table_root)
        .env("RUST_LOG", invalid_filter)
        .output()?;

    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("Created table at {}\n", table_root.display())
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(stderr.matches("invalid RUST_LOG filter").count(), 1);
    assert!(stderr.contains(invalid_filter), "stderr:\n{stderr}");
    assert!(
        stderr.contains("using warning-level default"),
        "stderr:\n{stderr}"
    );
    assert!(!stderr.contains("table.create"), "stderr:\n{stderr}");
    Ok(())
}

fn open_table_blocking(
    table_root: &Path,
) -> StdResult<TimeSeriesTable, Box<dyn std::error::Error>> {
    let rt = tokio::runtime::Runtime::new()?;
    let location = TableLocation::local(table_root);
    let table = rt.block_on(TimeSeriesTable::open(location))?;
    Ok(table)
}

fn set_latest_writer_feature(
    table_root: &Path,
    feature: &str,
) -> StdResult<(), Box<dyn std::error::Error>> {
    let log_dir = table_root.join("_timeseries_log");
    let version: u64 = std::fs::read_to_string(log_dir.join("CURRENT"))?
        .trim()
        .parse()?;
    let commit_path = log_dir.join(format!("{version:010}.json"));
    let mut commit: serde_json::Value = serde_json::from_slice(&std::fs::read(&commit_path)?)?;
    let metadata = commit["actions"]
        .as_array_mut()
        .and_then(|actions| {
            actions
                .iter_mut()
                .find_map(|action| action.get_mut("UpdateTableMeta"))
        })
        .ok_or_else(|| io::Error::other("latest test commit must update table metadata"))?;
    metadata["required_writer_features"] = serde_json::json!([feature]);
    std::fs::write(commit_path, serde_json::to_vec(&commit)?)?;
    Ok(())
}

fn create_table_with_segment(
    tmp: &TempDir,
    table_name: &str,
) -> StdResult<PathBuf, Box<dyn std::error::Error>> {
    let table_root = tmp.path().join(table_name);
    create_table_via_cli(&table_root, "1m", &["symbol"])?;

    let source = tmp.path().join(format!("{table_name}.parquet"));
    write_parquet_rows(&source, &[(0, "A", 1.0), (60_000, "A", 2.0)])?;
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);
    Ok(table_root)
}

#[test]
fn cli_protocol_allows_query_and_rejects_append_before_source_read()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = create_table_with_segment(&tmp, "protocol_table")?;
    set_latest_writer_feature(&table_root, "future_writer")?;

    let query = run_cli(&[
        "query",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--sql",
        "SELECT COUNT(*) FROM protocol_table",
    ])?;
    assert_cli_success(&query);

    let version_before = open_table_blocking(&table_root)?.state().version;
    let missing_source = tmp.path().join("missing.parquet");
    let append = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        missing_source.to_string_lossy().as_ref(),
    ])?;

    assert!(!append.status.success());
    assert!(append.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&append.stderr);
    assert!(
        stderr.contains("unsupported table writer features") && stderr.contains("future_writer"),
        "stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("Failed to read Parquet source"),
        "stderr:\n{stderr}"
    );
    assert_eq!(
        open_table_blocking(&table_root)?.state().version,
        version_before
    );
    Ok(())
}

#[test]
fn cli_diagnostics_stay_out_of_query_data_and_dependency_logs_are_not_duplicated()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = create_table_with_segment(&tmp, "diagnostic_table")?;
    let query_output = tmp.path().join("result.csv");

    let output = Command::new(cli_bin())
        .env(
            "RUST_LOG",
            "timeseries_table_format=debug,datafusion_optimizer=debug",
        )
        .args([
            "query",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--sql",
            "SELECT ts, symbol, price FROM diagnostic_table ORDER BY ts",
            "--output",
            query_output.to_string_lossy().as_ref(),
            "--format",
            "csv",
        ])
        .output()?;

    assert_cli_success(&output);
    let data = std::fs::read_to_string(query_output)?;
    assert!(data.starts_with("ts,symbol,price\n"), "data:\n{data}");
    for diagnostic in [
        "table.scan.plan",
        "timeseries_table_format",
        "datafusion_optimizer",
        "Analyzer took",
    ] {
        assert!(
            !data.contains(diagnostic),
            "data contains {diagnostic}:\n{data}"
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("table.scan.plan"), "stdout:\n{stdout}");
    assert!(!stdout.contains("Analyzer took"), "stdout:\n{stdout}");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr.matches("Analyzer took").count(),
        1,
        "stderr:\n{stderr}"
    );
    Ok(())
}

#[test]
fn cli_returned_error_is_printed_once_with_debug_enabled()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let missing_table = tmp.path().join("missing");
    let missing_parquet = tmp.path().join("missing.parquet");
    let output = Command::new(cli_bin())
        .env("RUST_LOG", "timeseries_table_format=debug")
        .args([
            "append",
            "--table",
            missing_table.to_string_lossy().as_ref(),
            "--parquet",
            missing_parquet.to_string_lossy().as_ref(),
        ])
        .output()?;

    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        stderr.matches("Failed to open time-series table").count(),
        1,
        "stderr:\n{stderr}"
    );
    assert!(!stderr.contains(" ERROR "), "stderr:\n{stderr}");
    Ok(())
}

fn write_parquet_rows(
    path: &Path,
    rows: &[(i64, &str, f64)],
) -> Result<(), Box<dyn std::error::Error>> {
    write_parquet_rows_with_properties(path, rows, None)
}

fn write_parquet_rows_with_properties(
    path: &Path,
    rows: &[(i64, &str, f64)],
    properties: Option<WriterProperties>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut ts_builder = TimestampMillisecondBuilder::with_capacity(rows.len());
    let mut sym_builder =
        StringBuilder::with_capacity(rows.len(), rows.iter().map(|(_, s, _)| s.len()).sum());
    let mut price_builder = Float64Builder::with_capacity(rows.len());

    for (ts, sym, price) in rows {
        ts_builder.append_value(*ts);
        sym_builder.append_value(sym);
        price_builder.append_value(*price);
    }

    let schema = Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
    ]);

    let batch = RecordBatch::try_new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(ts_builder.finish()) as _,
            Arc::new(sym_builder.finish()),
            Arc::new(price_builder.finish()),
        ],
    )?;

    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema), properties)?;
    writer.write(&batch)?;
    writer.close()?;

    Ok(())
}

fn write_indexed_parquet(
    path: &Path,
    index_type: DataType,
    index_values: ArrayRef,
    tags: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("idx", index_type, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![index_values, Arc::new(StringArray::from(tags.to_vec()))],
    )?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(path)?, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn create_table_via_cli(
    table_root: &Path,
    index_granularity: &str,
    entity_columns: &[&str],
) -> StdResult<(), Box<dyn std::error::Error>> {
    let table_root_str = table_root.to_string_lossy().to_string();
    let mut args: Vec<String> = vec![
        "create".to_string(),
        "--table".to_string(),
        table_root_str,
        "--index-column".to_string(),
        "ts".to_string(),
        "--index-type".to_string(),
        "timestamp".to_string(),
        "--index-granularity".to_string(),
        index_granularity.to_string(),
        "--timezone".to_string(),
        "America/New_York".to_string(),
    ];
    for col in entity_columns {
        args.push("--entity".to_string());
        args.push((*col).to_string());
    }

    let output = run_cli_strings(&args)?;
    assert_cli_success(&output);
    Ok(())
}

#[test]
fn cli_create_creates_table() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "15m", &["symbol", "venue"])?;

    let table = open_table_blocking(&table_root)?;
    let index = table.index_spec();
    assert_eq!(index.column, "ts");
    assert_eq!(
        index.kind,
        IndexKind::Timestamp {
            index_granularity: TimeIndexGranularity::Minutes(15),
            timezone: Some("America/New_York".to_string())
        }
    );
    assert_eq!(
        index.entity_columns,
        vec!["symbol".to_string(), "venue".to_string()]
    );
    Ok(())
}

#[test]
fn cli_create_supports_integer_index_domains() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let cases = [
        (
            "int64",
            "4",
            IndexKind::Int64 {
                index_granularity: NonZeroU64::new(4).unwrap(),
            },
        ),
        (
            "uint64",
            "18446744073709551615",
            IndexKind::UInt64 {
                index_granularity: NonZeroU64::new(u64::MAX).unwrap(),
            },
        ),
    ];

    for (index_type, index_granularity, expected_kind) in cases {
        let table_root = tmp.path().join(index_type);
        let output = run_cli(&[
            "create",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--index-column",
            "idx",
            "--index-type",
            index_type,
            "--index-granularity",
            index_granularity,
        ])?;
        assert_cli_success(&output);

        let table = open_table_blocking(&table_root)?;
        assert_eq!(table.index_spec().column, "idx");
        assert_eq!(table.index_spec().kind, expected_kind);
    }

    Ok(())
}

#[test]
fn cli_int64_create_append_query_and_wrong_domain_rollback()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("ordered_ints");
    let output = run_cli(&[
        "create",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--index-column",
        "idx",
        "--index-type",
        "int64",
        "--index-granularity",
        "10",
    ])?;
    assert_cli_success(&output);

    let state_before = open_table_blocking(&table_root)?.state().clone();
    let wrong_domains: Vec<(&str, DataType, ArrayRef)> = vec![
        (
            "timestamp.parquet",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            Arc::new(TimestampMillisecondArray::from(vec![0, 1])),
        ),
        (
            "uint64.parquet",
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![0, 1])),
        ),
    ];
    for (filename, data_type, values) in wrong_domains {
        let source = tmp.path().join(filename);
        write_indexed_parquet(&source, data_type, values, &["wrong", "wrong"])?;
        let source_before = std::fs::read(&source)?;

        let output = run_cli(&[
            "append",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--parquet",
            source.to_string_lossy().as_ref(),
        ])?;

        assert!(!output.status.success(), "wrong index domain should fail");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected int64"),
            "unexpected stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(std::fs::read(&source)?, source_before);
        assert!(!table_root.join("data").join(filename).exists());
        assert!(!table_root.join("_coverage").exists());
        assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    }

    let negative = tmp.path().join("negative.parquet");
    write_indexed_parquet(
        &negative,
        DataType::Int64,
        Arc::new(Int64Array::from(vec![-21, -11])),
        &["negative", "negative"],
    )?;
    let nonnegative = tmp.path().join("nonnegative.parquet");
    write_indexed_parquet(
        &nonnegative,
        DataType::Int64,
        Arc::new(Int64Array::from(vec![0, 10, 20])),
        &["nonnegative", "nonnegative", "nonnegative"],
    )?;
    for source in [&negative, &nonnegative] {
        let output = run_cli(&[
            "append",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--parquet",
            source.to_string_lossy().as_ref(),
        ])?;
        assert_cli_success(&output);
    }

    let query_output = tmp.path().join("result.csv");
    let output = run_cli(&[
        "query",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--sql",
        "SELECT idx, tag FROM ordered_ints WHERE idx >= -12 AND idx < 10 ORDER BY idx",
        "--output",
        query_output.to_string_lossy().as_ref(),
        "--format",
        "csv",
    ])?;
    assert_cli_success(&output);
    assert_eq!(
        std::fs::read_to_string(query_output)?,
        "idx,tag\n-11,negative\n0,nonnegative\n"
    );

    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().segments.len(), 2);
    Ok(())
}

#[test]
fn cli_create_rejects_invalid_index_option_combinations_before_io()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let cases: &[(&str, &[&str], &str)] = &[
        ("timestamp", &[], "--index-granularity <INDEX_GRANULARITY>"),
        (
            "timestamp",
            &["--index-granularity", "1"],
            "Invalid --index-granularity '1' for --index-type timestamp",
        ),
        ("int64", &[], "--index-granularity <INDEX_GRANULARITY>"),
        (
            "int64",
            &["--index-granularity", "1m"],
            "Invalid --index-granularity for --index-type int64",
        ),
        (
            "int64",
            &["--index-granularity", "1", "--timezone", "UTC"],
            "Invalid --timezone for --index-type int64",
        ),
        (
            "uint64",
            &["--index-granularity", "1m"],
            "Invalid --index-granularity for --index-type uint64",
        ),
        (
            "uint64",
            &["--index-granularity", "1", "--timezone", "UTC"],
            "Invalid --timezone for --index-type uint64",
        ),
    ];

    for (position, (index_type, options, expected_error)) in cases.iter().enumerate() {
        let table_root = tmp.path().join(format!("invalid-{position}"));
        let table_arg = table_root.to_string_lossy().into_owned();
        let mut args = vec![
            "create",
            "--table",
            table_arg.as_str(),
            "--index-column",
            "idx",
            "--index-type",
            index_type,
        ];
        args.extend_from_slice(options);

        let output = run_cli(&args)?;
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected_error),
            "unexpected stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!table_root.exists(), "invalid create performed storage I/O");
    }

    Ok(())
}

#[test]
fn cli_create_validates_integer_index_granularity_before_io()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    for (position, value) in ["0", "-1", "18446744073709551616", "1.5", "1e3", ""]
        .into_iter()
        .enumerate()
    {
        let table_root = tmp.path().join(format!("invalid-granularity-{position}"));
        let output = run_cli(&[
            "create",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--index-column",
            "idx",
            "--index-type",
            "int64",
            "--index-granularity",
            value,
        ])?;

        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("Invalid --index-granularity for --index-type int64"),
            "unexpected stderr: {stderr}"
        );
        assert!(!table_root.exists(), "invalid create performed storage I/O");
    }

    Ok(())
}

#[test]
fn cli_create_help_uses_only_ordered_index_names() -> StdResult<(), Box<dyn std::error::Error>> {
    let output = run_cli(&["create", "--help"])?;
    assert_cli_success(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("--index-column"));
    assert!(stdout.contains("--index-type <INDEX_TYPE>"));
    assert!(stdout.contains("timestamp, int64, uint64"));
    assert!(stdout.contains("--index-granularity <INDEX_GRANULARITY>"));
    assert!(stdout.contains("Time interval for timestamp"));
    assert!(stdout.contains("positive integer for int64 and uint64"));
    assert!(!stdout.contains("--bucket"));
    assert!(!stdout.contains("--bucket-width"));
    assert!(!stdout.contains("--time-column"));

    let tmp = TempDir::new()?;
    let output = run_cli(&[
        "create",
        "--table",
        tmp.path().join("table").to_string_lossy().as_ref(),
        "--time-column",
        "ts",
        "--index-type",
        "timestamp",
        "--index-granularity",
        "1m",
    ])?;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--time-column"));

    for removed_flag in ["--bucket", "--bucket-width"] {
        let table_root = tmp.path().join(removed_flag.trim_start_matches('-'));
        let output = run_cli(&[
            "create",
            "--table",
            table_root.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            removed_flag,
            "1m",
        ])?;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(removed_flag));
        assert!(!table_root.exists());
    }

    Ok(())
}

#[test]
fn cli_compact_merges_files_and_skips_files_over_target()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let root = tmp.path().join("table");
    let table = root.to_string_lossy();
    create_table_via_cli(&root, "1m", &["symbol"])?;
    let source = tmp.path().join("source.parquet");
    for start in [0, 120_000] {
        write_parquet_rows(&source, &[(start, "A", 1.0), (start + 60_000, "A", 2.0)])?;
        assert_cli_success(&run_cli(&[
            "append",
            "--table",
            &table,
            "--parquet",
            &source.to_string_lossy(),
        ])?);
    }
    let small_target = run_cli(&[
        "compact",
        "--table",
        &table,
        "--target-file-size-bytes",
        "1",
    ])?;
    assert_cli_success(&small_target);
    assert_eq!(
        String::from_utf8(small_target.stdout)?,
        "starting_version: 3\ncommitted_version: 3\nsource_segments_replaced: 0\nreplacement_segments_written: 0\nno_op: true\n"
    );
    assert_eq!(open_table_blocking(&root)?.state().segments.len(), 2);

    let merged = run_cli(&["compact", "--table", &table])?;
    assert_cli_success(&merged);
    assert_eq!(
        String::from_utf8(merged.stdout)?,
        "starting_version: 3\ncommitted_version: 4\nsource_segments_replaced: 2\nreplacement_segments_written: 1\nno_op: false\n"
    );
    let noop = run_cli(&["compact", "--table", &table])?;
    assert_cli_success(&noop);
    assert!(String::from_utf8(noop.stdout)?.contains("no_op: true"));
    let invalid = run_cli(&[
        "compact",
        "--table",
        &table,
        "--target-file-size-bytes",
        "0",
    ])?;
    assert!(!invalid.status.success());
    assert!(String::from_utf8(invalid.stderr)?.contains("--target-file-size-bytes"));
    let reopened = open_table_blocking(&root)?;
    assert_eq!(reopened.state().version, 4);
    assert_eq!(reopened.state().segments.len(), 1);
    Ok(())
}

#[test]
fn cli_query_accepts_parent_relative_table_paths() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    create_table_with_segment(&tmp, "prices")?;
    let work = tmp.path().join("work");
    std::fs::create_dir(&work)?;
    for (sql, expected) in [
        ("SELECT symbol FROM prices WHERE price = 1", "symbol\nA\n"),
        (
            "SELECT COUNT(*) AS n FROM prices WHERE symbol = 'B'",
            "n\n0\n",
        ),
    ] {
        let csv = work.join("result.csv");
        assert_cli_success(
            &Command::new(cli_bin())
                .current_dir(&work)
                .args([
                    "query",
                    "--table",
                    "../prices",
                    "--sql",
                    sql,
                    "--format",
                    "csv",
                    "--output",
                ])
                .arg(&csv)
                .output()?,
        );
        assert_eq!(std::fs::read_to_string(csv)?, expected);
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn cli_compact_history_and_query_use_the_exact_table_path()
-> StdResult<(), Box<dyn std::error::Error>> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    for (requested, alias, neighbor) in [
        (OsStr::new("prices "), "prices_", "prices"),
        (
            OsStr::from_bytes(b"prices-\xff"),
            "prices__",
            "prices-\u{fffd}",
        ),
    ] {
        let tmp = TempDir::new()?;
        let requested = tmp.path().join(requested);
        let neighbor = tmp.path().join(neighbor);
        let setup = tmp.path().join("setup");
        let source = tmp.path().join("source.parquet");
        for (root, symbol) in [(&requested, "A"), (&neighbor, "B")] {
            create_table_via_cli(&setup, "1m", &["symbol"])?;
            for tick in [0, 60_000] {
                write_parquet_rows(&source, &[(tick, symbol, 1.0)])?;
                assert_cli_success(
                    &Command::new(cli_bin())
                        .args(["append", "--table"])
                        .arg(&setup)
                        .arg("--parquet")
                        .arg(&source)
                        .output()?,
                );
            }
            std::fs::rename(&setup, root)?;
        }
        assert_cli_success(
            &Command::new(cli_bin())
                .args(["compact", "--table"])
                .arg(&requested)
                .output()?,
        );
        assert_eq!(open_table_blocking(&requested)?.state().version, 4);
        assert_eq!(open_table_blocking(&neighbor)?.state().version, 3);
        let history = Command::new(cli_bin())
            .args(["history", "--limit", "1", "--table"])
            .arg(&requested)
            .output()?;
        assert_cli_success(&history);
        let commit: serde_json::Value = serde_json::from_slice(&history.stdout)?;
        assert_eq!(commit["operation"], "compact");
        assert_eq!(commit["version"], 4);
        let csv = tmp.path().join("result.csv");
        assert_cli_success(
            &Command::new(cli_bin())
                .args(["query", "--table"])
                .arg(&requested)
                .arg("--sql")
                .arg(format!("SELECT symbol FROM {alias} ORDER BY ts"))
                .args(["--format", "csv", "--output"])
                .arg(&csv)
                .output()?,
        );
        assert_eq!(std::fs::read_to_string(csv)?, "symbol\nA\nA\n");
    }
    Ok(())
}

#[test]
fn cli_optimize_help_documents_sorted_entities() -> StdResult<(), Box<dyn std::error::Error>> {
    let output = run_cli(&["optimize", "--help"])?;
    assert_cli_success(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("--table <TABLE>"));
    assert!(stdout.contains("--sorted-entities"));
    assert!(
        stdout
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .contains("enables the sorted segment protocol")
    );
    assert!(!stdout.contains("--timing"));
    assert!(!stdout.contains("--output"));
    assert!(!stdout.contains("--strategy"));
    Ok(())
}

#[test]
fn cli_append_help_describes_streaming_parquet_import() -> StdResult<(), Box<dyn std::error::Error>>
{
    let output = run_cli(&["append", "--help"])?;
    assert_cli_success(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Stream a local Parquet file into a new table-managed segment"));
    assert!(stdout.contains("--table <TABLE>"));
    assert!(stdout.contains("--parquet <PARQUET>"));
    assert!(stdout.contains("--on-existing"));
    assert!(stdout.contains("keep_existing"));
    assert!(stdout.contains("keep_new"));
    assert!(stdout.contains("--timing"));
    Ok(())
}

#[test]
fn cli_optimize_rewrites_mixed_segments_and_reports_repeated_no_op()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &["symbol"])?;

    let source = tmp.path().join("mixed.parquet");
    write_parquet_rows(&source, &[(0, "A", 1.0), (60_000, "B", 2.0)])?;
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);

    let output = run_cli(&["optimize", "--table", table_root.to_string_lossy().as_ref()])?;
    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "starting_version: 2\n\
         committed_version: 3\n\
         candidate_source_segments: 1\n\
         source_segments_replaced: 1\n\
         replacement_segments_written: 2\n\
         distinct_identities_materialized: 2\n\
         rows_read: 2\n\
         rows_written: 2\n\
         no_op: false\n"
    );

    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().version, 3);
    assert_eq!(table.state().segments.len(), 2);
    assert!(
        table
            .state()
            .segments
            .values()
            .all(|segment| matches!(segment.entity_layout, SegmentEntityLayout::Single(_)))
    );

    let output = run_cli(&["optimize", "--table", table_root.to_string_lossy().as_ref()])?;
    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "starting_version: 3\n\
         committed_version: 3\n\
         candidate_source_segments: 0\n\
         source_segments_replaced: 0\n\
         replacement_segments_written: 0\n\
         distinct_identities_materialized: 0\n\
         rows_read: 0\n\
         rows_written: 0\n\
         no_op: true\n"
    );
    assert_eq!(open_table_blocking(&table_root)?.state().version, 3);
    Ok(())
}

#[test]
fn cli_optimize_sorted_entities_packs_and_reopens() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &["symbol"])?;
    let root = table_root.to_string_lossy();
    let source = tmp.path().join("mixed.parquet");
    write_parquet_rows(
        &source,
        &[
            (60_000, "B", 4.0),
            (60_000, "A", 2.0),
            (0, "B", 3.0),
            (0, "A", 1.0),
        ],
    )?;
    assert_cli_success(&run_cli(&[
        "append",
        "--table",
        &root,
        "--parquet",
        &source.to_string_lossy(),
    ])?);

    let output = run_cli(&["optimize", "--table", &root, "--sorted-entities"])?;
    assert_cli_success(&output);
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("replacement_segments_written: 1\n"));
    assert!(stdout.contains("distinct_identities_materialized: 2\n"));
    assert!(stdout.contains("rows_written: 4\n"));

    let table = open_table_blocking(&table_root)?;
    let state = table.state();
    assert_eq!(state.version, 3);
    assert_eq!(state.segments.len(), 1);
    assert!(
        state
            .table_meta
            .required_reader_features()
            .contains("sorted_entity_segments")
    );
    let segment = state.segments.values().next().unwrap();
    assert!(matches!(
        segment.entity_layout,
        SegmentEntityLayout::Sorted { .. }
    ));
    let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
        table_root.join(&segment.path),
    )?)?;
    let schema = reader.schema().clone();
    let batch =
        arrow::compute::concat_batches(&schema, &reader.build()?.collect::<Result<Vec<_>, _>>()?)?;
    let times = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    let entities = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let prices = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(times.values().as_ref(), &[0, 60_000, 0, 60_000]);
    assert_eq!(
        entities.iter().collect::<Vec<_>>(),
        [Some("A"), Some("A"), Some("B"), Some("B")]
    );
    assert_eq!(prices.values().as_ref(), &[1.0, 2.0, 3.0, 4.0]);

    let retry = run_cli(&["optimize", "--table", &root])?;
    assert_cli_success(&retry);
    assert!(String::from_utf8(retry.stdout)?.contains("no_op: true\n"));
    assert_eq!(open_table_blocking(&table_root)?.state().version, 3);
    Ok(())
}

#[test]
fn cli_vacuum_defaults_to_dry_run_and_requires_apply_to_delete()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let orphan =
        table_root.join("data/_managed/append/00000000-0000-0000-0000-000000000001.parquet");
    std::fs::create_dir_all(
        orphan
            .parent()
            .ok_or_else(|| io::Error::other("missing parent"))?,
    )?;
    std::fs::write(&orphan, b"incomplete")?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&orphan)?
        .set_times(FileTimes::new().set_modified(SystemTime::UNIX_EPOCH))?;
    let table_root_arg = table_root.to_string_lossy();
    let args = [
        "vacuum",
        "--table",
        table_root_arg.as_ref(),
        "--older-than",
        "1970-01-01T00:00:01Z",
    ];

    let dry_run = run_cli(&args)?;

    assert_cli_success(&dry_run);
    let stdout = String::from_utf8(dry_run.stdout)?;
    assert!(stdout.contains("mode: dry_run\n"));
    assert!(stdout.contains("considered_files: 1\n"));
    assert!(stdout.contains("retained_files: 0\n"));
    assert!(stdout.contains("removable_files: 1\n"));
    assert!(stdout.contains("deleted_files: 0\n"));
    assert!(stdout.contains("already_absent_files: 0\n"));
    assert!(stdout.contains("removable_bytes: 10\n"));
    assert!(stdout.contains("deleted_bytes: 0\n"));
    assert!(stdout.contains("already_absent_bytes: 0\n"));
    assert!(
        stdout.contains("artifact: disposition=removable reason=invalid_or_unreadable_parquet")
    );
    assert!(
        stdout.contains(
            "path=\"data/_managed/append/00000000-0000-0000-0000-000000000001.parquet\"\n"
        )
    );
    assert!(orphan.exists());

    let mut apply_args = args.to_vec();
    apply_args.push("--apply");
    let applied = run_cli(&apply_args)?;

    assert_cli_success(&applied);
    let stdout = String::from_utf8(applied.stdout)?;
    assert!(stdout.contains("mode: apply\n"));
    assert!(stdout.contains("removable_files: 0\n"));
    assert!(stdout.contains("deleted_files: 1\n"));
    assert!(stdout.contains("already_absent_files: 0\n"));
    assert!(stdout.contains("removable_bytes: 0\n"));
    assert!(stdout.contains("deleted_bytes: 10\n"));
    assert!(stdout.contains("already_absent_bytes: 0\n"));
    assert!(stdout.contains("artifact: disposition=deleted reason=invalid_or_unreadable_parquet"));
    assert!(!orphan.exists());
    assert_eq!(open_table_blocking(&table_root)?.state().version, 1);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn cli_vacuum_preserves_live_coverage_across_a_bind_mount()
-> StdResult<(), Box<dyn std::error::Error>> {
    let namespace = ["--user", "--map-root-user", "--mount"];
    if !Command::new("unshare")
        .args(namespace)
        .arg("true")
        .output()
        .is_ok_and(|probe| probe.status.success())
    {
        eprintln!("skipping bind mount test: private mount namespace unavailable");
        return Ok(());
    }
    let tmp = TempDir::new()?;
    let root = create_table_with_segment(&tmp, "table")?;
    let segments = root.join("_coverage/segments");
    let snapshots = root.join("_coverage/table");
    for entry in std::fs::read_dir(&snapshots)? {
        let entry = entry?;
        std::fs::rename(entry.path(), segments.join(entry.file_name()))?;
    }
    let live: Vec<_> = std::fs::read_dir(&segments)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<_>>()?;
    assert_eq!(live.len(), 2);
    let output = Command::new("unshare")
        .args(namespace)
        .args([
            "sh",
            "-ec",
            r#"mount --bind _coverage/segments _coverage/table
exec "$1" vacuum --table . --retention-days 0 --apply"#,
            "sh",
            cli_bin(),
        ])
        .current_dir(&root)
        .output()?;
    assert_cli_success(&output);
    assert!(String::from_utf8(output.stdout)?.contains("deleted_files: 0\n"));
    assert!(live.iter().all(|file| file.is_file()));
    Ok(())
}

#[test]
fn cli_vacuum_reports_snapshot_expiration_without_deleting_files()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let root = tmp.path().join("table");
    assert_cli_success(&create_command(&root).output()?);
    let source = tmp.path().join("source.parquet");
    write_parquet_rows(&source, &[(0, "A", 1.0)])?;
    let table = root.to_str().unwrap();
    assert_cli_success(&run_cli(&[
        "append",
        "--table",
        table,
        "--parquet",
        source.to_str().unwrap(),
    ])?);
    let log = root.join("_timeseries_log");
    let old = "2000-01-01T00:00:00Z";
    for version in 1..=2 {
        let path = log.join(format!("{version:010}.json"));
        let mut commit: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        commit["timestamp"] = old.into();
        std::fs::write(path, serde_json::to_vec(&commit)?)?;
    }
    std::fs::write(log.join("0000000002.published"), old)?;
    for mode in ["dry_run", "apply"] {
        let mut args = vec!["vacuum", "--table", table, "--retention-days", "0"];
        if mode == "apply" {
            args.push("--apply");
        }
        let result = run_cli(&args)?;
        assert_cli_success(&result);
        let output = std::str::from_utf8(&result.stdout)?;
        assert!(output.contains(&format!("mode: {mode}\n")));
        assert!(output.contains("oldest_retained_version_before: 1\n"));
        assert!(output.contains("oldest_retained_version_after: 2\n"));
        assert!(output.contains("deleted_files: 0\n"));
    }
    Ok(())
}

#[test]
fn cli_vacuum_accepts_rolling_retention_days() -> StdResult<(), Box<dyn std::error::Error>> {
    use chrono::{DateTime, TimeDelta, Utc};

    let tmp = TempDir::new()?;
    let root = tmp.path().join("table");
    create_table_via_cli(&root, "1m", &[])?;
    let coverage = root.join("_coverage/segments");
    std::fs::create_dir_all(&coverage)?;
    let now = Utc::now();
    for (name, age) in [("old.roar", 8), ("recent.roar", 6)] {
        let file = std::fs::File::create(coverage.join(name))?;
        file.set_modified((now - TimeDelta::days(age)).into())?;
    }
    let table = root.to_str().unwrap();
    let preview = run_cli(&["vacuum", "--table", table])?;
    assert_cli_success(&preview);
    let stdout = String::from_utf8(preview.stdout)?;
    let cutoff = stdout
        .lines()
        .find_map(|line| line.strip_prefix("older_than: "))
        .unwrap();
    let cutoff_time = DateTime::parse_from_rfc3339(cutoff)?.with_timezone(&Utc);
    let week = TimeDelta::days(7);
    assert!((now - week..=Utc::now() - week).contains(&cutoff_time));
    assert!(stdout.contains("removable_files: 1\n"));
    assert!(coverage.join("old.roar").is_file());

    let fixed = run_cli(&["vacuum", "--table", table, "--older-than", cutoff])?;
    assert_cli_success(&fixed);
    assert_eq!(fixed.stdout, stdout.as_bytes());

    let longer_window = run_cli(&["vacuum", "--table", table, "--retention-days", "1000000"])?;
    assert_cli_success(&longer_window);
    let longer_preview = String::from_utf8(longer_window.stdout)?;
    assert!(longer_preview.contains("removable_files: 0\n"));
    let signed_cutoff = longer_preview
        .lines()
        .find_map(|line| line.strip_prefix("older_than: "))
        .unwrap();
    assert!(signed_cutoff.starts_with('-'));
    let replay = run_cli(&["vacuum", "--table", table, "--older-than", signed_cutoff])?;
    assert_cli_success(&replay);
    assert_eq!(replay.stdout, longer_preview.as_bytes());

    let applied = run_cli(&["vacuum", "--table", table, "--apply"])?;
    assert_cli_success(&applied);
    assert!(!coverage.join("old.roar").exists());
    assert!(coverage.join("recent.roar").is_file());
    Ok(())
}

#[test]
fn cli_vacuum_rejects_conflicting_or_invalid_cutoffs() -> StdResult<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let root = tmp.path().join("table");
    create_table_via_cli(&root, "1m", &[])?;
    for flags in [
        vec![
            "--older-than",
            "2000-01-01T00:00:00Z",
            "--retention-days",
            "7",
        ],
        vec!["--retention-days=-1"],
        vec!["--retention-days", "1.5"],
        vec!["--retention-days", "4294967295"],
    ] {
        let mut args = vec!["vacuum", "--table", root.to_str().unwrap(), "--apply"];
        args.extend(flags);
        let output = run_cli(&args)?;
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("--retention-days"));
    }
    let zero = run_cli(&[
        "vacuum",
        "--table",
        root.to_str().unwrap(),
        "--retention-days",
        "0",
    ])?;
    assert_cli_success(&zero);
    Ok(())
}

#[test]
fn cli_optimize_rejects_tables_without_entities_with_context()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;

    let output = run_cli(&["optimize", "--table", table_root.to_string_lossy().as_ref()])?;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(&table_root.display().to_string()));
    assert!(stderr.contains("no entity columns are configured"));
    Ok(())
}

#[test]
fn cli_optimize_preserves_failed_source_path_context() -> StdResult<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &["symbol"])?;

    let source = tmp.path().join("missing-source.parquet");
    write_parquet_rows(&source, &[(0, "A", 1.0), (60_000, "B", 2.0)])?;
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);

    let table = open_table_blocking(&table_root)?;
    let segment_path = table
        .state()
        .segments
        .values()
        .next()
        .ok_or_else(|| io::Error::other("segment missing"))?
        .path
        .clone();
    std::fs::remove_file(table_root.join(&segment_path))?;

    let output = run_cli(&["optimize", "--table", table_root.to_string_lossy().as_ref()])?;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(&table_root.display().to_string()));
    assert!(stderr.contains(&segment_path));
    Ok(())
}

#[test]
fn cli_history_reports_append_metadata_as_json_lines() -> StdResult<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let table = tmp.path().join("table");
    assert_cli_success(&create_command(&table).output()?);
    let parquet = tmp.path().join("source.parquet");
    write_parquet_rows(&parquet, &[(0, "A", 1.0)])?;
    let metadata = serde_json::json!({"source": "feed A", "window": "first\nsecond"});
    assert_cli_success(&run_cli(&[
        "append",
        "--table",
        table.to_str().unwrap(),
        "--parquet",
        parquet.to_str().unwrap(),
        "--commit-metadata",
        &metadata.to_string(),
    ])?);

    let output = run_cli(&["history", "--table", table.to_str().unwrap()])?;
    assert_cli_success(&output);
    let entries = std::str::from_utf8(&output.stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<serde_json::Value>, _>>()?;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["version"], 2);
    assert_eq!(entries[0]["operation"], "append");
    assert_eq!(entries[0]["commit_metadata"], metadata);
    chrono::DateTime::parse_from_rfc3339(entries[0]["timestamp"].as_str().unwrap())?;
    assert_eq!(entries[1]["version"], 1);
    assert_eq!(entries[1]["operation"], "create");
    assert_eq!(entries[1]["commit_metadata"], serde_json::json!({}));

    let limited = run_cli(&[
        "history",
        "--table",
        table.to_str().unwrap(),
        "--limit",
        "1",
    ])?;
    assert_cli_success(&limited);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&limited.stdout)?,
        entries[0]
    );
    Ok(())
}

#[test]
fn cli_append_rejects_invalid_metadata_before_opening_source()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    assert_cli_success(&create_command(tmp.path()).output()?);
    for invalid in [r#"{"batch":2}"#, "[]", "{} trailing"] {
        let output = run_cli(&[
            "append",
            "--table",
            tmp.path().to_str().unwrap(),
            "--parquet",
            "missing.parquet",
            "--commit-metadata",
            invalid,
        ])?;
        assert!(!output.status.success());
        assert!(std::str::from_utf8(&output.stderr)?.contains("--commit-metadata"));
    }
    assert_eq!(open_table_blocking(tmp.path())?.state().version, 1);
    Ok(())
}

#[test]
fn cli_append_under_root_succeeds() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;

    let rel_path = PathBuf::from("data/seg-under-root.parquet");
    let parquet_path = table_root.join(&rel_path);
    write_parquet_rows(&parquet_path, &[(0, "A", 1.0)])?;
    let source_before = std::fs::read(&parquet_path)?;

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        parquet_path.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "Appended table version: 2\n"
    );
    assert_eq!(std::fs::read(&parquet_path)?, source_before);

    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().segments.len(), 1);
    let segment = table
        .state()
        .segments
        .values()
        .next()
        .ok_or_else(|| io::Error::other("segment missing"))?;
    assert_ne!(segment.path, rel_path.to_string_lossy());
    assert!(segment.path.starts_with("data/_managed/append/"));
    assert!(table_root.join(&segment.path).exists());

    std::fs::OpenOptions::new()
        .write(true)
        .open(&parquet_path)?
        .set_times(FileTimes::new().set_modified(SystemTime::UNIX_EPOCH))?;
    let vacuum = run_cli(&[
        "vacuum",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--older-than",
        "1970-01-01T00:00:01Z",
        "--apply",
    ])?;
    assert_cli_success(&vacuum);
    let stdout = String::from_utf8(vacuum.stdout)?;
    assert!(stdout.contains("disposition=retained reason=unrecognized_artifact"));
    assert!(stdout.contains("path=\"data/seg-under-root.parquet\"\n"));
    assert_eq!(std::fs::read(&parquet_path)?, source_before);
    Ok(())
}

#[test]
fn cli_append_outside_root_streams_without_copying() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;

    let source_path = tmp.path().join("outside.parquet");
    write_parquet_rows(&source_path, &[(0, "A", 1.0)])?;
    let source_before = std::fs::read(&source_path)?;

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source_path.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "Appended table version: 2\n"
    );
    assert_eq!(std::fs::read(&source_path)?, source_before);

    let expected_rel = PathBuf::from("data/outside.parquet");
    let expected_dst = table_root.join(&expected_rel);
    assert!(!expected_dst.exists(), "source filename must not be copied");

    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().segments.len(), 1);
    let segment = table
        .state()
        .segments
        .values()
        .next()
        .ok_or_else(|| io::Error::other("segment missing"))?;
    assert_ne!(segment.path, expected_rel.to_string_lossy());
    assert!(table_root.join(&segment.path).exists());
    Ok(())
}

#[test]
fn cli_append_timing_reports_version_and_elapsed() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let source = tmp.path().join("timed.parquet");
    write_parquet_rows(&source, &[(0, "A", 1.0)])?;

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
        "--timing",
    ])?;
    assert_cli_success(&output);
    let stdout = String::from_utf8(output.stdout)?;
    let elapsed = stdout
        .strip_prefix("Appended table version: 2 (elapsed_ms: ")
        .and_then(|value| value.strip_suffix(")\n"))
        .ok_or_else(|| io::Error::other(format!("unexpected stdout: {stdout}")))?;
    elapsed.parse::<u128>()?;
    Ok(())
}

#[test]
fn cli_append_consumes_multiple_source_row_groups() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let source = tmp.path().join("row-groups.parquet");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    write_parquet_rows_with_properties(
        &source,
        &[(0, "A", 1.0), (60_000, "B", 2.0), (120_000, "C", 3.0)],
        Some(properties),
    )?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&source)?)?;
    assert_eq!(builder.metadata().num_row_groups(), 3);

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);
    let table = open_table_blocking(&table_root)?;
    let segment = table
        .state()
        .segments
        .values()
        .next()
        .ok_or_else(|| io::Error::other("segment missing"))?;
    assert_eq!(segment.row_count, 3);
    Ok(())
}

#[test]
fn cli_append_missing_source_reports_path_without_mutation()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let source = tmp.path().join("missing.parquet");
    let state_before = open_table_blocking(&table_root)?.state().clone();

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Failed to read Parquet source"));
    assert!(stderr.contains(&source.display().to_string()));
    assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    assert!(!table_root.join("data").exists());
    Ok(())
}

#[test]
fn cli_append_corrupt_source_fails_before_transaction() -> StdResult<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let source = tmp.path().join("corrupt.parquet");
    std::fs::write(&source, b"not parquet")?;
    let source_before = std::fs::read(&source)?;
    let state_before = open_table_blocking(&table_root)?.state().clone();

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Failed to read Parquet source"));
    assert!(stderr.contains(&source.display().to_string()));
    assert_eq!(std::fs::read(&source)?, source_before);
    assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    assert!(!table_root.join("data").exists());
    Ok(())
}

#[test]
fn cli_append_late_decode_failure_leaves_no_partial_append()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let source = tmp.path().join("late-corruption.parquet");
    let properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(2_048))
        .build();
    let rows = (0..=2_048)
        .map(|value| (i64::from(value) * 60_000, "A", f64::from(value)))
        .collect::<Vec<_>>();
    write_parquet_rows_with_properties(&source, &rows, Some(properties))?;

    let reader = SerializedFileReader::new(std::fs::File::open(&source)?)?;
    let second_page = reader.metadata().row_group(1).column(0).data_page_offset() as u64;
    drop(reader);
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&source)?;
    file.seek(SeekFrom::Start(second_page))?;
    file.write_all(&[0xFF; 16])?;
    file.flush()?;
    drop(file);

    let source_before = std::fs::read(&source)?;
    let state_before = open_table_blocking(&table_root)?.state().clone();
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source.to_string_lossy().as_ref(),
    ])?;

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Arrow input error"));
    assert!(stderr.contains(&source.display().to_string()));
    assert!(stderr.contains(&table_root.display().to_string()));
    assert_eq!(std::fs::read(&source)?, source_before);
    assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    let append_dir = table_root.join("data/_managed/append");
    assert!(!append_dir.exists() || std::fs::read_dir(append_dir)?.next().is_none());
    Ok(())
}

#[test]
fn cli_failed_external_append_preserves_its_source() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    let output = run_cli(&[
        "create",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--index-column",
        "event_time",
        "--index-type",
        "timestamp",
        "--index-granularity",
        "1m",
    ])?;
    assert_cli_success(&output);

    let source_path = tmp.path().join("invalid-external.parquet");
    write_parquet_rows(&source_path, &[(0, "A", 1.0)])?;
    let source_before = std::fs::read(&source_path)?;
    let state_before = open_table_blocking(&table_root)?.state().clone();

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source_path.to_string_lossy().as_ref(),
    ])?;

    assert!(!output.status.success(), "append should fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(&source_path.display().to_string()));
    assert!(stderr.contains(&table_root.display().to_string()));
    assert_eq!(std::fs::read(&source_path)?, source_before);
    assert!(!table_root.join("data/invalid-external.parquet").exists());
    assert!(!table_root.join("_coverage").exists());
    assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    Ok(())
}

#[test]
fn cli_append_keep_existing_reports_partial_overlap_and_full_replay()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = tmp.path().join("series");
    create_table_via_cli(&table, "1m", &["symbol"])?;
    let source = tmp.path().join("download.parquet");
    let append = |mode: &str, metadata: &str| {
        run_cli(&[
            "append",
            "--table",
            table.to_str().unwrap(),
            "--parquet",
            source.to_str().unwrap(),
            "--on-existing",
            mode,
            "--commit-metadata",
            metadata,
        ])
    };
    write_parquet_rows(&source, &[(0, "A", 10.0)])?;
    assert_cli_success(&append("reject", "{}")?);

    write_parquet_rows(&source, &[(500, "A", 99.0), (500, "B", 20.0)])?;
    let mixed = append("keep_existing", r#"{"job":"backfill"}"#)?;
    assert_cli_success(&mixed);
    assert_eq!(
        std::str::from_utf8(&mixed.stdout)?,
        "Table version: 3 (rows_appended: 1, rows_skipped: 1)\n"
    );

    let replay = append("keep_existing", r#"{"job":"retry"}"#)?;
    assert_cli_success(&replay);
    assert_eq!(
        std::str::from_utf8(&replay.stdout)?,
        "Table version: 3 (rows_appended: 0, rows_skipped: 2)\n"
    );

    let history = run_cli(&[
        "history",
        "--table",
        table.to_str().unwrap(),
        "--limit",
        "1",
    ])?;
    assert_cli_success(&history);
    let latest: serde_json::Value = serde_json::from_slice(&history.stdout)?;
    assert_eq!(latest["version"], 3);
    assert_eq!(latest["commit_metadata"]["job"], "backfill");

    let output_path = tmp.path().join("rows.jsonl");
    let query = run_cli(&[
        "query",
        "--table",
        table.to_str().unwrap(),
        "--sql",
        "SELECT symbol, price FROM series ORDER BY symbol",
        "--format",
        "jsonl",
        "--output",
        output_path.to_str().unwrap(),
    ])?;
    assert_cli_success(&query);
    let rows = std::fs::read_to_string(output_path)?
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<Vec<serde_json::Value>>>()?;
    assert_eq!(
        rows,
        vec![
            serde_json::json!({"symbol": "A", "price": 10.0}),
            serde_json::json!({"symbol": "B", "price": 20.0})
        ]
    );
    Ok(())
}

#[test]
fn cli_append_keep_new_replaces_only_matching_entity_intervals()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = create_table_with_segment(&tmp, "series")?;
    let incoming = tmp.path().join("retry.parquet");
    write_parquet_rows(&incoming, &[(500, "A", 99.0), (500, "B", 20.0)])?;
    let output = run_cli(&[
        "append",
        "--table",
        table.to_str().unwrap(),
        "--parquet",
        incoming.to_str().unwrap(),
        "--on-existing",
        "keep_new",
    ])?;
    assert_cli_success(&output);
    assert_eq!(
        std::str::from_utf8(&output.stdout)?,
        "Appended table version: 3\n"
    );

    let result = tmp.path().join("rows.csv");
    let query = run_cli(&[
        "query",
        "--table",
        table.to_str().unwrap(),
        "--sql",
        "SELECT symbol, CAST(price AS BIGINT) AS price FROM series ORDER BY ts, symbol",
        "--format",
        "csv",
        "--output",
        result.to_str().unwrap(),
    ])?;
    assert_cli_success(&query);
    assert_eq!(
        std::fs::read_to_string(result)?,
        "symbol,price\nA,99\nB,20\nA,2\n"
    );
    Ok(())
}

#[test]
fn cli_append_overlap_reports_source_and_preserves_state()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;
    let first = tmp.path().join("first.parquet");
    write_parquet_rows(&first, &[(0, "A", 1.0)])?;
    assert_cli_success(&run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        first.to_string_lossy().as_ref(),
    ])?);

    let overlap = tmp.path().join("overlap.parquet");
    write_parquet_rows(&overlap, &[(30_000, "B", 2.0)])?;
    let source_before = std::fs::read(&overlap)?;
    let state_before = open_table_blocking(&table_root)?.state().clone();
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        overlap.to_string_lossy().as_ref(),
    ])?;

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("overlap"));
    assert!(stderr.contains(&overlap.display().to_string()));
    assert!(stderr.contains(&table_root.display().to_string()));
    assert_eq!(std::fs::read(&overlap)?, source_before);
    assert_eq!(open_table_blocking(&table_root)?.state(), &state_before);
    Ok(())
}

#[test]
fn cli_append_generates_path_without_overwriting_existing_data_file()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;

    let existing_rel = PathBuf::from("data/seg.parquet");
    let existing_path = table_root.join(&existing_rel);
    write_parquet_rows(&existing_path, &[(0, "A", 1.0)])?;

    let source_path = tmp.path().join("seg.parquet");
    write_parquet_rows(&source_path, &[(1, "B", 2.0)])?;

    let existing_before = std::fs::read(&existing_path)?;
    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        source_path.to_string_lossy().as_ref(),
    ])?;

    assert_cli_success(&output);
    assert_eq!(std::fs::read(&existing_path)?, existing_before);
    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().segments.len(), 1);
    let segment = table
        .state()
        .segments
        .values()
        .next()
        .ok_or_else(|| io::Error::other("segment missing"))?;
    assert_ne!(segment.path, existing_rel.to_string_lossy());
    Ok(())
}

#[test]
fn cli_append_uses_registered_time_column() -> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");
    create_table_via_cli(&table_root, "1m", &[])?;

    let rel_path = PathBuf::from("data/seg-default-ts.parquet");
    let parquet_path = table_root.join(&rel_path);
    write_parquet_rows(&parquet_path, &[(0, "A", 1.0)])?;

    let output = run_cli(&[
        "append",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--parquet",
        parquet_path.to_string_lossy().as_ref(),
    ])?;
    assert_cli_success(&output);

    let table = open_table_blocking(&table_root)?;
    assert_eq!(table.state().segments.len(), 1);
    Ok(())
}

#[test]
fn cli_invalid_timestamp_granularity_reports_user_friendly_error()
-> StdResult<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_root = tmp.path().join("table");

    let output = run_cli(&[
        "create",
        "--table",
        table_root.to_string_lossy().as_ref(),
        "--index-column",
        "ts",
        "--index-type",
        "timestamp",
        "--index-granularity",
        "1x",
    ])?;

    assert!(!output.status.success(), "create should fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Invalid --index-granularity"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        stderr.contains("expected ns|us|ms|s|m|h|d"),
        "unexpected stderr: {stderr}"
    );
    assert!(!table_root.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn retry_cleans_up_interrupted_csv_export() -> StdResult<(), Box<dyn std::error::Error>> {
    check_interrupted_export("csv", libc::SIGINT, "0200")
}

#[cfg(unix)]
#[test]
fn retry_cleans_up_write_only_killed_jsonl_export() -> StdResult<(), Box<dyn std::error::Error>> {
    check_interrupted_export("jsonl", libc::SIGKILL, "0400")
}

#[cfg(unix)]
#[test]
fn retry_skips_inaccessible_staging_after_killed_export()
-> StdResult<(), Box<dyn std::error::Error>> {
    check_interrupted_export("csv", libc::SIGKILL, "0600")
}

#[cfg(unix)]
fn check_interrupted_export(
    format: &str,
    signal: i32,
    umask: &str,
) -> StdResult<(), Box<dyn std::error::Error>> {
    use std::{
        fs,
        process::Stdio,
        thread,
        time::{Duration, Instant},
    };

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let dir = temp.path().join(format);
    fs::create_dir(&dir)?;
    let output = dir.join(format!("report.{format}"));
    let unrelated = dir.join("unrelated.tmp");
    fs::write(&output, b"previous export")?;
    fs::write(&unrelated, b"keep")?;
    let mut query = Command::new(cli_bin());
    query
        .arg("query")
        .arg("--table")
        .arg(&table)
        .args([
            "--sql",
            "SELECT value FROM range(1, 1000001) AS t(value)",
            "--max-rows",
            "0",
            "--format",
            format,
            "--output",
        ])
        .arg(&output);
    // Change the umask only for the interrupted writer. The retry inherits the test environment.
    let mut writer = Command::new("sh")
        .args(["-c", "umask \"$1\"; shift; exec \"$@\"", "sh", umask])
        .arg(query.get_program())
        .args(query.get_args())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    let staging = loop {
        let mut staged = None;
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                for file in fs::read_dir(path)? {
                    let path = file?.path();
                    if fs::metadata(&path).is_ok_and(|m| m.len() > 0) {
                        staged = Some(path);
                        break;
                    }
                }
            } else if path != output
                && path != unrelated
                && fs::metadata(&path).is_ok_and(|m| m.len() > 0)
            {
                staged = Some(path);
            }
        }
        if let Some(path) = staged {
            break path;
        }
        if writer.try_wait()?.is_some() || Instant::now() >= deadline {
            let _ = writer.kill();
            return Err(
                format!("export never staged rows: {:?}", writer.wait_with_output()?).into(),
            );
        }
        thread::sleep(Duration::from_millis(2));
    };
    // The child is still ours and has written part of the export.
    assert_eq!(unsafe { libc::kill(writer.id() as libc::pid_t, signal) }, 0);
    let status = writer.wait()?;
    assert_eq!(fs::read(&output)?, b"previous export");
    assert_eq!(status.signal(), Some(signal));
    if signal == libc::SIGKILL {
        assert!(
            staging.is_file(),
            "expected a partial export for retry to reclaim"
        );
    }
    let inaccessible = umask == "0600"
        && fs::File::open(&staging).is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied);
    let retry = assert_cmd::Command::from_std(query)
        .timeout(Duration::from_secs(30))
        .output()?;
    assert_cli_success(&retry);
    assert_eq!(staging.exists(), inaccessible);
    assert_eq!(fs::read_dir(&dir)?.count(), 2 + usize::from(inaccessible));
    assert_eq!(fs::read(&unrelated)?, b"keep");
    let contents = fs::read_to_string(output)?;
    assert_eq!(
        contents.lines().count(),
        1_000_000 + usize::from(format == "csv")
    );
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn shell_honors_sigint_at_the_second_piped_prompt()
-> StdResult<(), Box<dyn std::error::Error>> {
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let mut shell = tokio::process::Command::new(cli_bin())
        .arg("shell")
        .arg("--table")
        .arg(table)
        .env("TERM", "dumb")
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = shell.stdin.take().ok_or("missing shell stdin")?;
    let mut stdout = BufReader::new(shell.stdout.take().ok_or("missing shell stdout")?);
    stdin.write_all(b"help\n").await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..2 {
            let mut text = Vec::new();
            while !text.ends_with(b">> ") {
                text.push(stdout.read_u8().await?);
            }
        }
        Ok::<_, io::Error>(())
    })
    .await??;
    let pid = shell.id().ok_or("shell exited before SIGINT")?;
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
    // Keep stdin open: EOF would mask an ignored interrupt.
    let status = tokio::time::timeout(Duration::from_secs(3), shell.wait()).await??;
    assert_eq!(status.signal(), Some(libc::SIGINT));
    drop(stdin);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sigint_stops_a_blocked_preview_after_export() -> StdResult<(), Box<dyn std::error::Error>>
{
    use std::{process::Stdio, time::Duration};
    use tokio::io::AsyncReadExt;

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let output = temp.path().join("report.csv");
    let mut query = tokio::process::Command::new(cli_bin())
        .arg("query")
        .arg("--table")
        .arg(table)
        .args([
            "--sql",
            "SELECT repeat('x', 256) AS value FROM range(4096)",
            "--max-rows",
            "4096",
            "--output",
        ])
        .arg(&output)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdout = query.stdout.take().ok_or("missing query stdout")?;
    // The first preview byte is emitted only after publication. Keep the pipe open and undrained.
    tokio::time::timeout(Duration::from_secs(30), stdout.read_u8()).await??;
    assert_eq!(std::fs::read_to_string(output)?.lines().count(), 4097);
    let pid = query.id().ok_or("query exited before preview")?;
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
    let status = tokio::time::timeout(Duration::from_secs(3), query.wait()).await??;
    assert_eq!(status.signal(), Some(libc::SIGINT));
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn interrupt_preserves_terminal_settings_with_redirected_stdout()
-> StdResult<(), Box<dyn std::error::Error>> {
    use nix::{
        pty::openpty,
        sys::termios::{LocalFlags, tcgetattr},
    };
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncReadExt, BufReader};

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let pty = openpty(None, None)?;
    let original = tcgetattr(&pty.slave)?;
    assert!(
        original
            .local_flags
            .contains(LocalFlags::ECHO | LocalFlags::ICANON)
    );
    let mut shell = tokio::process::Command::new(cli_bin())
        .arg("shell")
        .arg("--table")
        .arg(table)
        .env("TERM", "xterm")
        .env("NO_COLOR", "1")
        .stdin(Stdio::from(pty.slave.try_clone()?))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdout = BufReader::new(shell.stdout.take().ok_or("missing shell stdout")?);
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut text = Vec::new();
        while !text.ends_with(b">> ") {
            text.push(stdout.read_u8().await?);
        }
        Ok::<_, io::Error>(())
    })
    .await??;
    let pid = shell.id().ok_or("shell exited before interrupt")?;
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
    let status = tokio::time::timeout(Duration::from_secs(3), shell.wait()).await??;
    assert_eq!(status.signal(), Some(libc::SIGINT));
    assert_eq!(tcgetattr(&pty.slave)?, original);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sigint_stops_shell_builtin_with_blocked_output()
-> StdResult<(), Box<dyn std::error::Error>> {
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let mut shell = tokio::process::Command::new(cli_bin())
        .arg("shell")
        .arg("--table")
        .arg(table)
        .env("TERM", "dumb")
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = shell.stdin.take().ok_or("missing shell stdin")?;
    let mut stdout = BufReader::new(shell.stdout.take().ok_or("missing shell stdout")?);
    // A single builtin response exceeds the pipe capacity. Its prefix proves
    // the shell is already writing, independent of how quickly it reads stdin.
    let command = format!("alias {}\n", "a".repeat(4 * 1024 * 1024));
    tokio::time::timeout(Duration::from_secs(10), async {
        stdin.write_all(command.as_bytes()).await?;
        let mut banner = Vec::new();
        while !banner.ends_with(b"alias: ") {
            banner.push(stdout.read_u8().await?);
        }
        Ok::<_, io::Error>(())
    })
    .await??;
    let pid = shell.id().ok_or("shell exited during builtin output")?;
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
    // Leave stdout undrained and stdin open until the child exits.
    let status = tokio::time::timeout(Duration::from_secs(3), shell.wait()).await??;
    assert_eq!(status.signal(), Some(libc::SIGINT));
    Ok(())
}

#[cfg(unix)]
#[test]
fn shell_saves_new_history_under_restrictive_umasks() -> StdResult<(), Box<dyn std::error::Error>> {
    use std::{fs, os::unix::fs::PermissionsExt};

    let tmp = TempDir::new()?;
    let table = create_table_with_segment(&tmp, "trades")?;
    for mask in ["0277", "0477"] {
        let history = tmp.path().join(format!("history-{mask}"));
        let run = |input: &str| {
            assert_cmd::Command::new("sh")
                .args([
                    "-c",
                    "umask \"$1\"; shift; exec \"$@\"",
                    "sh",
                    mask,
                    cli_bin(),
                    "shell",
                    "--table",
                ])
                .arg(&table)
                .arg("--history")
                .arg(&history)
                .env("TERM", "dumb")
                .write_stdin(input)
                .timeout(std::time::Duration::from_secs(10))
                .output()
        };
        let first = run("help\nexit\n")?;
        assert_cli_success(&first);
        let stderr = String::from_utf8_lossy(&first.stderr);
        assert!(!stderr.contains("failed to save history"), "{stderr}");
        assert_eq!(fs::metadata(&history)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(fs::read_to_string(&history)?, "#V2\nhelp\nexit\n");

        assert_cli_success(&run("alias next\nexit\n")?);
        assert_eq!(
            fs::read_to_string(&history)?,
            "#V2\nhelp\nexit\nalias next\nexit\n"
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn sigint_stops_shell_while_the_history_file_is_locked()
-> StdResult<(), Box<dyn std::error::Error>> {
    use std::{fs, process::Stdio, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};

    let temp = TempDir::new()?;
    let table = create_table_with_segment(&temp, "trades")?;
    let path = temp.path().join("history");
    let original = b"#V2\nhelp\n";
    fs::write(&path, original)?;
    for loading in [true, false] {
        let lock = fs::File::options().read(true).write(true).open(&path)?;
        if loading {
            lock.lock()?;
        } else {
            // Shared access allows startup to complete, then blocks the writer.
            lock.lock_shared()?;
        }
        let mut shell = tokio::process::Command::new(cli_bin())
            .arg("shell")
            .arg("--table")
            .arg(&table)
            .arg("--history")
            .arg(&path)
            .env("TERM", "dumb")
            .env("NO_COLOR", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        if !loading {
            let mut stdout = BufReader::new(shell.stdout.take().ok_or("missing shell stdout")?);
            tokio::time::timeout(Duration::from_secs(10), async {
                let mut banner = Vec::new();
                while !banner.ends_with(b">> ") {
                    banner.push(stdout.read_u8().await?);
                }
                Ok::<_, io::Error>(())
            })
            .await??;
            // Fill the editor history as well as exercising the normal exit command.
            let mut commands = String::new();
            for i in 0..rustyline::Config::default().max_history_size() {
                commands.push_str(&format!("alias a{i}\n"));
            }
            commands.push_str("exit\n");
            tokio::spawn(async move { tokio::io::copy(&mut stdout, &mut tokio::io::sink()).await });
            shell
                .stdin
                .as_mut()
                .ok_or("missing shell stdin")?
                .write_all(commands.as_bytes())
                .await?;
        }
        let pid = shell
            .id()
            .ok_or("shell exited before the history operation")?;
        let fds = format!("/proc/{pid}/fd");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if fs::read_dir(&fds)?
                    .flatten()
                    .any(|fd| fs::read_link(fd.path()).is_ok_and(|p| p == path))
                {
                    return Ok::<_, io::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) }, 0);
        let status = tokio::time::timeout(Duration::from_secs(3), shell.wait()).await??;
        assert_eq!(status.signal(), Some(libc::SIGINT));
        assert_eq!(fs::read(&path)?, original);
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn shell_reports_export_after_pager_quits_early() -> StdResult<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new()?;
    let table = create_table_with_segment(&tmp, "trades")?;
    let pager = tmp.path().join("less");
    for code in [0, 1] {
        std::fs::write(&pager, format!("#!/bin/sh\nexit {code}\n"))?;
        std::fs::set_permissions(&pager, std::fs::Permissions::from_mode(0o700))?;
        let export = tmp.path().join(format!("export-{code}.csv"));
        let input = format!(
            "\\pager\nquery --max-rows 4096 --output {} -- SELECT repeat('x', 256) AS value FROM range(4096)\nexit\n",
            export.display()
        );
        let output = assert_cmd::Command::new(cli_bin())
            .args(["shell", "--table"])
            .arg(&table)
            .env("TERM", "dumb")
            .env("PATH", tmp.path())
            .write_stdin(input)
            .timeout(std::time::Duration::from_secs(30))
            .output()?;
        assert_cli_success(&output);
        assert_eq!(std::fs::read_to_string(&export)?.lines().count(), 4097);
        let stdout = String::from_utf8(output.stdout)?;
        assert!(stdout.contains("total_rows: 4096"), "{stdout}");
        assert!(
            stdout.contains(&format!("wrote: {} (Csv)", export.display())),
            "{stdout}"
        );
        let stderr = String::from_utf8(output.stderr)?;
        assert_eq!(
            stderr.contains("warning: pager exited"),
            code != 0,
            "{stderr}"
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn export_obeys_directory_access_and_umask() -> StdResult<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new()?;
    let table = create_table_with_segment(&tmp, "trades")?;
    let dir = tmp.path().join("exports");
    let dest = dir.join("report.csv");
    let export = || {
        Command::new("sh")
            .args([
                "-c",
                "umask 002; exec \"$@\"",
                "sh",
                cli_bin(),
                "query",
                "--table",
            ])
            .arg(&table)
            .args(["--sql", "SELECT 1 AS x", "--output"])
            .arg(&dest)
            .output()
    };
    assert_cli_success(&export()?);
    assert_eq!(std::fs::read_to_string(&dest)?, "x\n1\n");
    assert_eq!(dir.metadata()?.permissions().mode() & 0o777, 0o775);

    // Write and search permission suffice even when old attempts cannot be listed.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300))?;
    let result = export();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    assert_cli_success(&result?);
    if unsafe { libc::geteuid() } != 0 {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500))?;
        let result = export();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        assert!(!result?.status.success());
        assert_eq!(std::fs::read_to_string(dest)?, "x\n1\n");
    }
    Ok(())
}
