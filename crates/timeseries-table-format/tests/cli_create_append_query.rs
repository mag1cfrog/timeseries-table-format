//! Integration tests for the CLI binary.

use assert_cmd::Command;
use predicates::str::contains;
use tempfile::TempDir;

#[path = "support/common.rs"]
mod common;

use common::{table_root, write_parquet_rows};

fn cli() -> Command {
    let mut command = Command::new(assert_cmd::cargo::cargo_bin!("tstable"));
    command.env_remove("RUST_LOG");
    command
}

#[test]
fn cli_append_uses_registered_time_column() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = table_root(&tmp, "t");
    let parquet = tmp.path().join("data.parquet");
    write_parquet_rows(&parquet, 2)?;

    cli()
        .args([
            "create",
            "--table",
            table.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success();

    cli()
        .env("RUST_LOG", "timeseries_table_format=info")
        .args([
            "append",
            "--table",
            table.to_string_lossy().as_ref(),
            "--parquet",
            parquet.to_string_lossy().as_ref(),
        ])
        .assert()
        .success()
        .stdout("Appended table version: 2\n")
        .stderr(contains("Appended Parquet segment"))
        .stderr(contains("row_group_rows_min=2"))
        .stderr(contains("row_group_rows_median=2"))
        .stderr(contains("row_group_rows_max=2"))
        .stderr(contains("row_group_compressed_bytes_min="))
        .stderr(contains("row_group_compressed_bytes_median="))
        .stderr(contains("row_group_compressed_bytes_max="))
        .stderr(contains("row_group_uncompressed_bytes_min="))
        .stderr(contains("row_group_uncompressed_bytes_median="))
        .stderr(contains("row_group_uncompressed_bytes_max="));

    Ok(())
}

#[test]
fn cli_create_append_query_with_max_rows_zero() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = table_root(&tmp, "t");
    let parquet = tmp.path().join("data.parquet");
    write_parquet_rows(&parquet, 7)?;

    cli()
        .args([
            "create",
            "--table",
            table.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success()
        .stdout(contains("Created table at"));

    cli()
        .args([
            "append",
            "--table",
            table.to_string_lossy().as_ref(),
            "--parquet",
            parquet.to_string_lossy().as_ref(),
        ])
        .assert()
        .success()
        .stdout(contains("Appended table version: 2"));

    cli()
        .args([
            "query",
            "--table",
            table.to_string_lossy().as_ref(),
            "--sql",
            "SELECT * FROM t ORDER BY ts",
            "--max-rows",
            "0",
        ])
        .assert()
        .success()
        .stdout(contains("preview suppressed"))
        .stdout(contains("total_rows: 7"));

    Ok(())
}

#[test]
fn cli_query_zero_rows_prints_no_rows() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = table_root(&tmp, "t");
    let parquet = tmp.path().join("data.parquet");
    write_parquet_rows(&parquet, 5)?;

    cli()
        .args([
            "create",
            "--table",
            table.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success();

    cli()
        .args([
            "append",
            "--table",
            table.to_string_lossy().as_ref(),
            "--parquet",
            parquet.to_string_lossy().as_ref(),
        ])
        .assert()
        .success();

    cli()
        .args([
            "query",
            "--table",
            table.to_string_lossy().as_ref(),
            "--sql",
            "SELECT * FROM t WHERE 1 = 0",
        ])
        .assert()
        .success()
        .stdout(contains("(no rows)"))
        .stdout(contains("total_rows: 0"));

    Ok(())
}

#[test]
fn cli_query_rejects_empty_output_path() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table = table_root(&tmp, "t");
    let parquet = tmp.path().join("data.parquet");
    write_parquet_rows(&parquet, 3)?;

    cli()
        .args([
            "create",
            "--table",
            table.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success();

    cli()
        .args([
            "append",
            "--table",
            table.to_string_lossy().as_ref(),
            "--parquet",
            parquet.to_string_lossy().as_ref(),
        ])
        .assert()
        .success();

    cli()
        .args([
            "query",
            "--table",
            table.to_string_lossy().as_ref(),
            "--sql",
            "SELECT * FROM t",
            "--output",
            " ",
        ])
        .assert()
        .failure()
        .stderr(contains("output location is empty"));

    Ok(())
}

#[test]
fn cli_query_with_sanitized_table_name() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let table_name = "My Table-1";
    let table = table_root(&tmp, table_name);
    let parquet = tmp.path().join("data.parquet");
    write_parquet_rows(&parquet, 4)?;

    cli()
        .args([
            "create",
            "--table",
            table.to_string_lossy().as_ref(),
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success();

    cli()
        .args([
            "append",
            "--table",
            table.to_string_lossy().as_ref(),
            "--parquet",
            parquet.to_string_lossy().as_ref(),
        ])
        .assert()
        .success();

    let expected = "my_table_1";
    let sql = format!("SELECT * FROM {} ORDER BY ts", expected);

    cli()
        .args([
            "query",
            "--table",
            table.to_string_lossy().as_ref(),
            "--sql",
            sql.as_str(),
        ])
        .assert()
        .success()
        .stderr(contains(format!("Registered table as '{}'", expected)))
        .stderr(contains(format!("quoted: \"{}\"", expected)))
        .stdout(contains("total_rows: 4"));

    Ok(())
}

#[test]
fn cli_query_selects_a_retained_version() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let root = table_root(&tmp, "prices");
    let table = root.to_string_lossy();
    let input = tmp.path().join("data.parquet");
    cli()
        .args([
            "create",
            "--table",
            &table,
            "--index-column",
            "ts",
            "--index-type",
            "timestamp",
            "--index-granularity",
            "1m",
            "--entity",
            "symbol",
        ])
        .assert()
        .success();
    for rows in [2, 5] {
        write_parquet_rows(&input, rows)?;
        cli()
            .args([
                "append",
                "--table",
                &table,
                "--parquet",
                &input.to_string_lossy(),
                "--on-existing",
                "keep_existing",
            ])
            .assert()
            .success();
    }
    let query = [
        "query",
        "--table",
        &table,
        "--sql",
        "SELECT * FROM prices",
        "--max-rows",
        "0",
    ];
    cli()
        .args(query)
        .args(["--version", "1"])
        .assert()
        .failure()
        .stderr(contains("no canonical logical schema"));
    cli()
        .args(query)
        .args(["--version", "2"])
        .assert()
        .success()
        .stdout(contains("total_rows: 2"));
    cli()
        .args(query)
        .assert()
        .success()
        .stdout(contains("total_rows: 5"));
    cli()
        .args(query)
        .args(["--version", "4"])
        .assert()
        .failure()
        .stderr(contains("does not exist"));
    cli()
        .args(query)
        .args(["--version", "0"])
        .assert()
        .failure();
    Ok(())
}
