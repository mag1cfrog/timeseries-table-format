//! CLI tool for managing time-series tables.

mod engine;
mod error;
mod observability;
mod query;
mod shell;

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::{
    error::ArrowError,
    record_batch::{RecordBatch, RecordBatchIterator, RecordBatchReader},
};
use chrono::{DateTime, TimeDelta, Utc};
use clap::{Parser, Subcommand, ValueEnum};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, errors::ParquetError};
use snafu::ResultExt;
use timeseries_table_format::{
    AppendReport, AppendRequest,
    metadata::{
        index::{IndexKind, IndexSpec, TimeIndexGranularity},
        table::TableMeta,
    },
    storage::{StorageLocation, TableLocation},
    table::{
        OptimizeReport, TimeSeriesTable, VacuumArtifactReason, VacuumError, VacuumMode,
        VacuumReport,
    },
    transaction_log::log_store::validate_commit_metadata_size,
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::{
    error::{
        AppendSegmentSnafu, CliError, CliResult, CompactTableSnafu, CreateTableSnafu,
        InvalidTimeIndexGranularitySnafu, OpenTableSnafu, OptimizeTableSnafu, ReadHistorySnafu,
        ReadParquetSourceSnafu, StorageSnafu, VacuumTableSnafu, WriteHistorySnafu,
    },
    query::{QueryOpts, print_query_result},
    shell::cmd_shell,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum OutputFormatArg {
    Csv,
    Jsonl,
}

impl From<OutputFormatArg> for crate::query::OutputFormat {
    fn from(v: OutputFormatArg) -> Self {
        match v {
            OutputFormatArg::Csv => crate::query::OutputFormat::Csv,
            OutputFormatArg::Jsonl => crate::query::OutputFormat::Jsonl,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum BackendKind {
    DataFusion,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum BackendArg {
    DataFusion,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum IndexTypeArg {
    Timestamp,
    Int64,
    #[value(name = "uint64")]
    UInt64,
}

impl IndexTypeArg {
    fn name(self) -> &'static str {
        match self {
            Self::Timestamp => "timestamp",
            Self::Int64 => "int64",
            Self::UInt64 => "uint64",
        }
    }
}

impl From<BackendArg> for BackendKind {
    fn from(value: BackendArg) -> Self {
        match value {
            BackendArg::DataFusion => BackendKind::DataFusion,
        }
    }
}

fn make_engine(
    backend: BackendKind,
    table: &Path,
) -> Box<dyn engine::Engine<Error = error::CliError>> {
    match backend {
        BackendKind::DataFusion => Box::new(engine::DataFusionEngine::new(table)),
    }
}

#[derive(Debug, Parser)]
struct HistoryOptions {
    /// Maximum number of recent commits to return (default: all)
    #[arg(long, value_name = "N")]
    limit: Option<usize>,
}

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
#[value(rename_all = "snake_case")]
enum OnExisting {
    /// Fail the append if any input key already exists.
    #[default]
    Reject,
    /// Keep stored rows even if values differ. A full replay creates no version.
    KeepExisting,
    /// Replace stored rows in matching entity/index intervals with incoming rows.
    KeepNew,
}

#[derive(Debug, Default, clap::Args)]
struct AppendOptions {
    /// How to handle an entity/index interval already in the table
    #[arg(long, value_enum, default_value_t = OnExisting::Reject)]
    on_existing: OnExisting,

    /// Provenance for this commit, as a JSON object with string values
    #[arg(long, value_name = "JSON", value_parser = parse_commit_metadata)]
    commit_metadata: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Create an empty time-series table (schema adopted from first append)
    Create {
        #[arg(long)]
        table: PathBuf,

        /// Ascending ordered-index column
        #[arg(long = "index-column")]
        index_column: String,

        /// Ordered-index value domain
        #[arg(long = "index-type", value_enum)]
        index_type: IndexTypeArg,

        /// Time interval for timestamp (ns, us, ms, s, m, h, d), or positive integer for int64 and uint64
        #[arg(long = "index-granularity", allow_hyphen_values = true)]
        index_granularity: String,

        /// Optional timestamp IANA timezone
        #[arg(long)]
        timezone: Option<String>,

        /// Repeatable entity column names
        #[arg(long = "entity")]
        entity: Vec<String>,
    },

    /// Stream a local Parquet file into a new table-managed segment
    Append {
        #[arg(long)]
        table: PathBuf,

        #[arg(long)]
        parquet: PathBuf,

        #[command(flatten)]
        options: AppendOptions,

        /// Print elapsed time for the append
        #[arg(long, default_value_t = false)]
        timing: bool,
    },

    /// Print one JSON object per committed table version, newest first
    History {
        #[arg(long)]
        table: PathBuf,

        #[command(flatten)]
        options: HistoryOptions,
    },

    /// Merge small files per entity, or table-wide when there are no entity columns
    Compact {
        #[arg(long)]
        table: PathBuf,

        /// Target combined input size in bytes (default 1 GiB)
        #[arg(long)]
        target_file_size_bytes: Option<NonZeroU64>,
    },

    /// Remove masked rows and optimize the entity layout
    Optimize {
        #[arg(long)]
        table: PathBuf,

        /// Let small entities share files. Writing a shared file enables the sorted segment protocol.
        #[arg(long)]
        sorted_entities: bool,
    },

    /// Preview or apply snapshot expiration and file cleanup
    Vacuum {
        #[arg(long)]
        table: PathBuf,

        /// Exclusive retention cutoff at or before now. Use RFC3339 or the older_than value from a preview.
        #[arg(
            long,
            value_name = "TIMESTAMP",
            allow_hyphen_values = true,
            conflicts_with = "rolling_cutoff"
        )]
        older_than: Option<DateTime<Utc>>,

        /// Keep the last N whole 24-hour periods, measured from invocation time
        #[arg(
            long = "retention-days",
            value_name = "DAYS",
            default_value = TimeSeriesTable::DEFAULT_VACUUM_RETENTION_DAYS.to_string(),
            value_parser = parse_retention_days
        )]
        rolling_cutoff: DateTime<Utc>,

        /// Permanently expire old snapshots and delete eligible files. Snapshots can expire even when zero files are deleted. Omit for a dry-run.
        #[arg(long, default_value_t = false)]
        apply: bool,
    },

    /// Execute a SQL query via DataFusion against the table
    Query {
        #[arg(long)]
        table: PathBuf,

        /// Read a retained version with a schema. Defaults to the latest version.
        /// Tables created by the CLI get their schema on the first append.
        #[arg(long, value_name = "N")]
        version: Option<NonZeroU64>,

        #[arg(long)]
        sql: String,

        #[arg(long, default_value_t = false)]
        explain: bool,

        #[arg(long, default_value_t = false)]
        timing: bool,

        /// Page output through `less -S` (no truncation; horizontal scroll)
        #[arg(long, default_value_t = false)]
        pager: bool,

        #[arg(long, default_value_t = 10)]
        max_rows: usize,

        /// Replace this file once the export completes. Retrying the same path
        /// cleans up interrupted exports that can be listed, locked, and removed.
        /// On Unix the exported file is owner-only.
        #[arg(long)]
        output: Option<PathBuf>,

        #[arg(long, value_enum, default_value_t = OutputFormatArg::Csv)]
        format: OutputFormatArg,

        /// Query backend (default: datafusion)
        #[arg(long, value_enum, default_value_t = BackendArg::DataFusion)]
        backend: BackendArg,
    },

    /// Interactive shell (keeps a live table handle; supports refresh/append/query)
    Shell {
        #[arg(long)]
        table: Option<PathBuf>,

        /// Local history file path. S3 tables have no history file by default.
        #[arg(long)]
        history: Option<PathBuf>,

        /// Backend (default: datafusion)
        #[arg(long, value_enum, default_value_t = BackendArg::DataFusion)]
        backend: BackendArg,
    },
}

#[derive(Debug, Parser)]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

struct QueryArgs {
    table: PathBuf,
    version: Option<NonZeroU64>,
    sql: String,
    explain: bool,
    timing: bool,
    pager: bool,
    max_rows: usize,
    output: Option<PathBuf>,
    format: OutputFormatArg,
    backend: BackendArg,
}

fn parse_time_index_granularity(spec: &str) -> CliResult<TimeIndexGranularity> {
    spec.parse::<TimeIndexGranularity>()
        .context(InvalidTimeIndexGranularitySnafu {
            spec: spec.to_string(),
        })
}

fn parse_integer_index_granularity(spec: &str, index_type: IndexTypeArg) -> CliResult<NonZeroU64> {
    spec.parse::<NonZeroU64>()
        .map_err(|_| CliError::InvalidIndexOption {
            option: "--index-granularity",
            index_type: index_type.name(),
            reason: format!("'{spec}' is not an integer in 1..={}", u64::MAX),
        })
}

fn parse_table_root(path: &Path) -> CliResult<TableLocation> {
    match path.to_string_lossy() {
        std::borrow::Cow::Borrowed(text) => TableLocation::parse(text).context(StorageSnafu),
        std::borrow::Cow::Owned(text) => {
            // Only a local path can preserve the original non-UTF-8 bytes.
            let location = TableLocation::parse(&text).context(StorageSnafu)?;
            if !matches!(location.storage(), StorageLocation::Local(_)) {
                return Err(CliError::NonUtf8TableUri);
            }
            Ok(TableLocation::local(path))
        }
    }
}

async fn create_table(table_root: &Path, meta: TableMeta) -> CliResult<()> {
    let location = parse_table_root(table_root)?;

    TimeSeriesTable::create(location, meta)
        .await
        .context(CreateTableSnafu {
            table: table_root.display().to_string(),
        })?;

    Ok(())
}

async fn cmd_create(
    table: &Path,
    index_column: String,
    index_type: IndexTypeArg,
    index_granularity: String,
    timezone: Option<String>,
    entity_columns: Vec<String>,
) -> CliResult<()> {
    let kind = match index_type {
        IndexTypeArg::Timestamp => IndexKind::Timestamp {
            index_granularity: parse_time_index_granularity(&index_granularity)?,
            timezone,
        },
        IndexTypeArg::Int64 | IndexTypeArg::UInt64 => {
            if timezone.is_some() {
                return Err(CliError::InvalidIndexOption {
                    option: "--timezone",
                    index_type: index_type.name(),
                    reason: "is only valid for timestamp indexes".to_string(),
                });
            }
            let index_granularity =
                parse_integer_index_granularity(&index_granularity, index_type)?;

            match index_type {
                IndexTypeArg::Int64 => IndexKind::Int64 { index_granularity },
                IndexTypeArg::UInt64 => IndexKind::UInt64 { index_granularity },
                IndexTypeArg::Timestamp => unreachable!(),
            }
        }
    };

    let index = IndexSpec {
        column: index_column,
        entity_columns,
        kind,
    };

    let meta = TableMeta::new_time_series(index);
    create_table(table, meta).await?;

    println!("Created table at {}", table.display());
    Ok(())
}

async fn open_table(location: TableLocation, table_root: &Path) -> CliResult<TimeSeriesTable> {
    TimeSeriesTable::open(location)
        .await
        .context(OpenTableSnafu {
            table: table_root.display().to_string(),
        })
}

fn open_parquet_reader(parquet: &Path) -> CliResult<impl RecordBatchReader> {
    let path = parquet.display().to_string();
    let file = File::open(parquet)
        .map_err(ParquetError::from)
        .context(ReadParquetSourceSnafu { path: path.clone() })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .context(ReadParquetSourceSnafu { path: path.clone() })?;
    let file_schema = builder.schema().clone();
    let reader = builder.build().context(ReadParquetSourceSnafu { path })?;
    let decoded_schema = reader.schema();
    let output_schema = Arc::clone(&file_schema);
    // Preserve file annotations at the ingestion boundary, after validating the
    // decoder's batch contract. Append then adopts or checks these annotations.
    Ok(RecordBatchIterator::new(
        reader.map(move |batch| {
            let batch = batch?;
            if batch.schema() != decoded_schema {
                return Err(ArrowError::SchemaError(
                    "Parquet batch schema differs from its reader schema".into(),
                ));
            }
            RecordBatch::try_new(Arc::clone(&output_schema), batch.columns().to_vec())
        }),
        file_schema,
    ))
}

fn parse_commit_metadata(input: &str) -> Result<BTreeMap<String, String>, String> {
    let (metadata, rest) = parse_commit_metadata_prefix(input)?;
    if !rest.trim().is_empty() {
        return Err("unexpected text after the commit metadata JSON object".into());
    }
    Ok(metadata)
}

fn parse_commit_metadata_prefix(input: &str) -> Result<(BTreeMap<String, String>, &str), String> {
    let mut values = serde_json::Deserializer::from_str(input).into_iter();
    let metadata = values
        .next()
        .ok_or("expected a commit metadata JSON object")?
        .map_err(|e| format!("expected a JSON object with string values: {e}"))?;
    validate_commit_metadata_size(&metadata).map_err(|e| e.to_string())?;
    Ok((metadata, &input[values.byte_offset()..]))
}

enum AppendStatus {
    Appended {
        version: u64,
    },
    KeepExisting {
        version: u64,
        rows_appended: u64,
        rows_skipped: u64,
    },
}

impl AppendStatus {
    async fn print(&self, appended_label: &str, elapsed: Option<Duration>) -> CliResult<()> {
        let message = match self {
            Self::Appended { version } => format!("{appended_label} table version: {version}"),
            Self::KeepExisting {
                version,
                rows_appended,
                rows_skipped,
            } => format!(
                "Table version: {version} (rows_appended: {rows_appended}, rows_skipped: {rows_skipped})"
            ),
        };
        let line = match elapsed {
            Some(elapsed) => format!("{message} (elapsed_ms: {})\n", elapsed.as_millis()),
            None => format!("{message}\n"),
        };
        write_output(tokio::io::stdout(), &line).await
    }
}

async fn append_parquet_file(
    table: &mut TimeSeriesTable,
    table_root: &Path,
    parquet: &Path,
    options: AppendOptions,
) -> CliResult<AppendStatus> {
    table
        .ensure_append_supported()
        .context(AppendSegmentSnafu {
            table: table_root.display().to_string(),
            parquet: parquet.display().to_string(),
        })?;
    let reader = open_parquet_reader(parquet)?;
    let request =
        AppendRequest::new(reader).commit_metadata(options.commit_metadata.unwrap_or_default());
    let appended = |report: AppendReport| AppendStatus::Appended {
        version: report.committed_version,
    };
    match options.on_existing {
        OnExisting::Reject => table.append(request).await.map(appended),
        OnExisting::KeepNew => table.append_keep_new(request).await.map(appended),
        OnExisting::KeepExisting => {
            table
                .append_keep_existing(request)
                .await
                .map(|report| AppendStatus::KeepExisting {
                    version: table.state().version,
                    rows_appended: report
                        .appended_segment
                        .map_or(0, |segment| segment.row_count),
                    rows_skipped: report.rows_skipped,
                })
        }
    }
    .context(AppendSegmentSnafu {
        table: table_root.display().to_string(),
        parquet: parquet.display().to_string(),
    })
}

async fn cmd_append(
    table: &Path,
    parquet: &Path,
    options: AppendOptions,
    timing: bool,
) -> CliResult<()> {
    let start = Instant::now();
    let location = parse_table_root(table)?;
    let mut t = open_table(location, table).await?;
    let status = append_parquet_file(&mut t, table, parquet, options).await?;
    status
        .print("Appended", timing.then(|| start.elapsed()))
        .await?;
    Ok(())
}

async fn cmd_history(table: &Path, limit: Option<usize>) -> CliResult<()> {
    let location = parse_table_root(table)?;
    let handle = open_table(location, table).await?;
    print_commit_history(&handle, table, limit).await
}

async fn write_output(mut stream: impl AsyncWrite + Unpin, text: &str) -> CliResult<()> {
    stream
        .write_all(text.as_bytes())
        .await
        .context(error::WriteOutputSnafu)?;
    stream.flush().await.context(error::WriteOutputSnafu)
}

async fn print_commit_history(
    table: &TimeSeriesTable,
    table_root: &Path,
    limit: Option<usize>,
) -> CliResult<()> {
    let entries = table.history(limit).await.context(ReadHistorySnafu {
        table: table_root.display().to_string(),
    })?;
    let mut output = tokio::io::BufWriter::new(tokio::io::stdout());
    let mut row = Vec::new();
    for entry in entries {
        row.clear();
        serde_json::to_writer(&mut row, &entry)
            .map_err(io::Error::from)
            .context(WriteHistorySnafu)?;
        row.push(b'\n');
        output.write_all(&row).await.context(WriteHistorySnafu)?;
    }
    output.flush().await.context(WriteHistorySnafu)
}

fn print_optimize_report(report: &OptimizeReport) {
    println!("starting_version: {}", report.starting_version);
    println!("committed_version: {}", report.committed_version);
    println!(
        "candidate_source_segments: {}",
        report.candidate_source_segments
    );
    println!(
        "source_segments_replaced: {}",
        report.source_segments_replaced
    );
    println!(
        "replacement_segments_written: {}",
        report.replacement_segments_written
    );
    println!(
        "distinct_identities_materialized: {}",
        report.distinct_identities_materialized
    );
    println!("rows_read: {}", report.rows_read);
    println!("rows_written: {}", report.rows_written);
    println!("no_op: {}", report.no_op);
}

async fn cmd_compact(table: &Path, target_file_size_bytes: Option<NonZeroU64>) -> CliResult<()> {
    let location = parse_table_root(table)?;
    let mut handle = open_table(location, table).await?;
    let report = match target_file_size_bytes {
        Some(bytes) => handle.compact_with_target_size(bytes).await,
        None => handle.compact().await,
    }
    .context(CompactTableSnafu {
        table: table.display().to_string(),
    })?;
    println!("starting_version: {}", report.starting_version);
    println!("committed_version: {}", report.committed_version);
    println!(
        "source_segments_replaced: {}",
        report.source_segments_replaced
    );
    println!(
        "replacement_segments_written: {}",
        report.replacement_segments_written
    );
    println!("no_op: {}", report.no_op);
    Ok(())
}

async fn cmd_optimize(table: &Path, sorted_entities: bool) -> CliResult<()> {
    let location = parse_table_root(table)?;
    let mut table_handle = open_table(location, table).await?;
    let report = if sorted_entities {
        table_handle.optimize_sorted().await
    } else {
        table_handle.optimize().await
    }
    .context(OptimizeTableSnafu {
        table: table.display().to_string(),
    })?;
    print_optimize_report(&report);
    Ok(())
}

fn print_vacuum_report(report: &VacuumReport) {
    println!("table_version: {}", report.table_version);
    println!("older_than: {}", report.older_than.to_rfc3339());
    println!("mode: {}", report.mode.as_str());
    println!(
        "oldest_retained_version_before: {}",
        report.oldest_retained_version_before
    );
    println!(
        "oldest_retained_version_after: {}",
        report.oldest_retained_version_after
    );
    println!("considered_files: {}", report.considered_files);
    println!("retained_files: {}", report.retained_files);
    println!("removable_files: {}", report.removable_files);
    println!("deleted_files: {}", report.deleted_files);
    println!("already_absent_files: {}", report.already_absent_files);
    println!("considered_bytes: {}", report.considered_bytes);
    println!("retained_bytes: {}", report.retained_bytes);
    println!("removable_bytes: {}", report.removable_bytes);
    println!("deleted_bytes: {}", report.deleted_bytes);
    println!("already_absent_bytes: {}", report.already_absent_bytes);
    for artifact in &report.artifacts {
        let referenced_by_commit_version = match artifact.reason {
            VacuumArtifactReason::ReferencedByCommit { version } => version.to_string(),
            _ => "-".to_string(),
        };
        println!(
            "artifact: disposition={} reason={} referenced_by_commit_version={} size_bytes={} modified_at={} path={:?}",
            artifact.disposition.as_str(),
            artifact.reason.as_str(),
            referenced_by_commit_version,
            artifact.size_bytes,
            artifact.modified_at.to_rfc3339(),
            artifact.path
        );
    }
}

fn parse_retention_days(input: &str) -> Result<DateTime<Utc>, String> {
    let days = input
        .parse::<u32>()
        .map_err(|_| "expected a nonnegative whole number of days")?;
    Utc::now()
        .checked_sub_signed(TimeDelta::days(i64::from(days)))
        .ok_or_else(|| "retention window exceeds the supported date range".into())
}

async fn cmd_vacuum(table: &Path, older_than: DateTime<Utc>, apply: bool) -> CliResult<()> {
    let location = parse_table_root(table)?;
    let table_handle = open_table(location, table).await?;
    let mode = if apply {
        VacuumMode::Apply
    } else {
        VacuumMode::DryRun
    };
    let report = match table_handle.vacuum(older_than, mode).await {
        Ok(report) => report,
        Err(source) => {
            if let timeseries_table_format::table::TableError::Vacuum { source } = &source
                && let VacuumError::Delete { partial_report, .. } = source.as_ref()
            {
                print_vacuum_report(partial_report);
            }
            return Err(source).context(VacuumTableSnafu {
                table: table.display().to_string(),
            });
        }
    };
    print_vacuum_report(&report);
    Ok(())
}

async fn cmd_query_with_engine(
    engine: &dyn engine::Engine<Error = CliError>,
    version: Option<NonZeroU64>,
    sql: String,
    opts: QueryOpts,
    pager: bool,
) -> CliResult<()> {
    let session = engine.prepare_session(version).await?;
    if let Some(name) = session.table_name() {
        let quoted = query::quote_identifier(name);
        eprintln!("Registered table as '{}' (quoted: {quoted})", name);
    }

    let result = session.run_query(&sql, &opts).await?;
    print_query_result(&result, &opts, pager).await
}

async fn cmd_query(args: QueryArgs) -> CliResult<()> {
    let opts = query::QueryOpts {
        explain: args.explain,
        timing: args.timing,
        max_rows: args.max_rows,
        output: args.output,
        format: args.format.into(),
    };

    let engine = make_engine(args.backend.into(), &args.table);
    cmd_query_with_engine(engine.as_ref(), args.version, args.sql, opts, args.pager).await
}

async fn run() -> CliResult<()> {
    let cli = Cli::parse();
    observability::init().map_err(|reason| CliError::DiagnosticsInitialization { reason })?;

    match cli.cmd {
        Command::Create {
            table,
            index_column,
            index_type,
            index_granularity,
            timezone,
            entity,
        } => {
            cmd_create(
                &table,
                index_column,
                index_type,
                index_granularity,
                timezone,
                entity,
            )
            .await
        }

        Command::Append {
            table,
            parquet,
            options,
            timing,
        } => cmd_append(&table, &parquet, options, timing).await,

        Command::History { table, options } => cmd_history(&table, options.limit).await,

        Command::Compact {
            table,
            target_file_size_bytes,
        } => cmd_compact(&table, target_file_size_bytes).await,

        Command::Optimize {
            table,
            sorted_entities,
        } => cmd_optimize(&table, sorted_entities).await,

        Command::Vacuum {
            table,
            older_than,
            rolling_cutoff,
            apply,
        } => cmd_vacuum(&table, older_than.unwrap_or(rolling_cutoff), apply).await,

        Command::Query {
            table,
            version,
            sql,
            explain,
            timing,
            pager,
            max_rows,
            output,
            format,
            backend,
        } => {
            cmd_query(QueryArgs {
                table,
                version,
                sql,
                explain,
                timing,
                pager,
                max_rows,
                output,
                format,
                backend,
            })
            .await
        }

        Command::Shell {
            table,
            history,
            backend,
        } => cmd_shell(table, history, backend).await,
    }
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(unix, feature = "s3"))]
    #[test]
    fn invalid_utf8_in_an_s3_uri_never_falls_back_to_a_local_path() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let uri = Path::new(OsStr::from_bytes(b"s3://bucket/key\xff"));
        assert!(matches!(
            parse_table_root(uri),
            Err(CliError::NonUtf8TableUri)
        ));
        let local = Path::new(OsStr::from_bytes(b"./key\xff"));
        let parsed = parse_table_root(local).expect("valid local path");
        assert!(matches!(parsed.storage(), StorageLocation::Local(path) if path == local));
    }

    #[test]
    fn vacuum_resolves_both_seven_day_cutoffs_before_opening_the_table() {
        let week = TimeDelta::days(7);
        for flags in [&[][..], &["--retention-days", "7"][..]] {
            let before = Utc::now() - week;
            let args = ["tstable", "vacuum", "--table", "unused"]
                .into_iter()
                .chain(flags.iter().copied());
            let Command::Vacuum { rolling_cutoff, .. } = Cli::parse_from(args).cmd else {
                panic!("expected vacuum");
            };
            assert!((before..=Utc::now() - week).contains(&rolling_cutoff));
        }
    }
}
