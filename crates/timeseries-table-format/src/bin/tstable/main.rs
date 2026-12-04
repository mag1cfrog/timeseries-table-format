//! CLI tool for managing time-series tables.

mod engine;
mod error;
mod observability;
mod query;
mod shell;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::{
    error::ArrowError,
    record_batch::{RecordBatch, RecordBatchIterator, RecordBatchReader},
};
use chrono::{DateTime, FixedOffset, Utc};
use clap::{Parser, Subcommand, ValueEnum};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, errors::ParquetError};
use snafu::ResultExt;
use timeseries_table_format::{
    AppendReport, AppendRequest,
    metadata::{
        index::{IndexKind, IndexSpec, TimeIndexGranularity},
        table::TableMeta,
    },
    storage::TableLocation,
    table::{
        OptimizeReport, TimeSeriesTable, VacuumArtifactReason, VacuumError, VacuumMode,
        VacuumReport,
    },
    transaction_log::log_store::validate_commit_metadata_size,
};

use crate::{
    error::{
        AppendSegmentSnafu, CliError, CliResult, CreateTableSnafu,
        InvalidTimeIndexGranularitySnafu, OpenTableSnafu, OptimizeTableSnafu, ReadHistorySnafu,
        ReadParquetSourceSnafu, StorageSnafu, VacuumTableSnafu, WriteHistorySnafu,
    },
    query::{
        QueryOpts, page_output, preview_message, print_query_result, render_preview,
        write_query_summary,
    },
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

    /// Rewrite segments with hidden rows and split mixed-entity segments
    Optimize {
        #[arg(long)]
        table: PathBuf,
    },

    /// Inspect or remove expired unreferenced table-managed files
    Vacuum {
        #[arg(long)]
        table: PathBuf,

        /// Exclusive retention cutoff in RFC3339 format; must not be in the future
        #[arg(long, value_name = "RFC3339")]
        older_than: DateTime<FixedOffset>,

        /// Delete candidates; omit for a dry-run
        #[arg(long, default_value_t = false)]
        apply: bool,
    },

    /// Execute a SQL query via DataFusion against the table
    Query {
        #[arg(long)]
        table: PathBuf,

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

        /// Optional history file path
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

async fn create_table(table_root: &Path, meta: TableMeta) -> CliResult<()> {
    let location =
        TableLocation::parse(table_root.to_string_lossy().as_ref()).context(StorageSnafu)?;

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
    fn print(&self, appended_label: &str, elapsed: Option<Duration>) {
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
        if let Some(elapsed) = elapsed {
            println!("{message} (elapsed_ms: {})", elapsed.as_millis());
        } else {
            println!("{message}");
        }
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
    let location = TableLocation::parse(table.to_string_lossy().as_ref()).context(StorageSnafu)?;
    let mut t = open_table(location, table).await?;
    let status = append_parquet_file(&mut t, table, parquet, options).await?;
    status.print("Appended", timing.then(|| start.elapsed()));
    Ok(())
}

async fn cmd_history(table: &Path, limit: Option<usize>) -> CliResult<()> {
    let location = TableLocation::parse(table.to_string_lossy().as_ref()).context(StorageSnafu)?;
    let handle = open_table(location, table).await?;
    print_commit_history(&handle, table, limit).await
}

async fn print_commit_history(
    table: &TimeSeriesTable,
    table_root: &Path,
    limit: Option<usize>,
) -> CliResult<()> {
    let entries = table.history(limit).await.context(ReadHistorySnafu {
        table: table_root.display().to_string(),
    })?;
    let mut output = io::stdout().lock();
    for entry in entries {
        serde_json::to_writer(&mut output, &entry)
            .map_err(io::Error::from)
            .context(WriteHistorySnafu)?;
        output.write_all(b"\n").context(WriteHistorySnafu)?;
    }
    output.flush().context(WriteHistorySnafu)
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

async fn cmd_optimize(table: &Path) -> CliResult<()> {
    let location = TableLocation::parse(table.to_string_lossy().as_ref()).context(StorageSnafu)?;
    let mut table_handle = open_table(location, table).await?;
    let report = table_handle.optimize().await.context(OptimizeTableSnafu {
        table: table.display().to_string(),
    })?;
    print_optimize_report(&report);
    Ok(())
}

fn print_vacuum_report(report: &VacuumReport) {
    println!("table_version: {}", report.table_version);
    println!("older_than: {}", report.older_than.to_rfc3339());
    println!("mode: {}", report.mode.as_str());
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

async fn cmd_vacuum(table: &Path, older_than: DateTime<FixedOffset>, apply: bool) -> CliResult<()> {
    let location = TableLocation::parse(table.to_string_lossy().as_ref()).context(StorageSnafu)?;
    let table_handle = open_table(location, table).await?;
    let mode = if apply {
        VacuumMode::Apply
    } else {
        VacuumMode::DryRun
    };
    let report = match table_handle
        .vacuum(older_than.with_timezone(&Utc), mode)
        .await
    {
        Ok(report) => report,
        Err(source) => {
            if let timeseries_table_format::table::TableError::Vacuum {
                source: VacuumError::Delete { partial_report, .. },
            } = &source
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
    sql: String,
    opts: QueryOpts,
    pager: bool,
) -> CliResult<()> {
    let session = engine.prepare_session().await?;
    if let Some(name) = session.table_name() {
        let quoted = query::quote_identifier(name);
        eprintln!("Registered table as '{}' (quoted: {quoted})", name);
    }

    let res = session.run_query(&sql, &opts).await?;
    if pager {
        if let Some(rendered) = render_preview(&res, &opts) {
            page_output(&rendered)?;
        }
        if let Some(message) = preview_message(&res, &opts) {
            println!("{message}");
        }
        write_query_summary(&res, &opts, &mut std::io::stdout())?;
    } else {
        print_query_result(&res, &opts)?;
    }
    Ok(())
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
    cmd_query_with_engine(engine.as_ref(), args.sql, opts, args.pager).await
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

        Command::Optimize { table } => cmd_optimize(&table).await,

        Command::Vacuum {
            table,
            older_than,
            apply,
        } => cmd_vacuum(&table, older_than, apply).await,

        Command::Query {
            table,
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
