use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use chrono::Local;
use clap::{Parser, ValueEnum};
use rustyline::{DefaultEditor, error::ReadlineError};
use snafu::ResultExt;
use terminal_size::terminal_size;
use timeseries_table_format::{
    metadata::{
        index::{IndexKind, IndexSpec},
        table::TableMeta,
    },
    storage::StorageLocation,
    table::{OpenTableError, TableError, TimeSeriesTable},
};
use tokio::{
    io::{stderr, stdout},
    runtime::Handle,
};

use crate::{
    AppendOptions, AppendStatus, BackendArg, HistoryOptions, IndexTypeArg, OnExisting,
    append_parquet_file,
    engine::{Engine, QuerySession},
    error::{CliError, CliResult, CreateTableSnafu, OpenTableSnafu},
    make_engine, open_table, parse_commit_metadata_prefix, parse_integer_index_granularity,
    parse_table_root, parse_time_index_granularity, print_commit_history,
    query::{OutputFormat, QueryOpts, default_table_name, print_query_result, quote_identifier},
    write_output,
};

type BoxedEngine = Box<dyn Engine<Error = CliError>>;
type BoxedSession = Box<dyn QuerySession<Error = CliError>>;

#[allow(dead_code)]
struct TokenSpan {
    value: String,
    start: usize,
    end: usize,
}

enum CommandAction {
    Continue,
    Break,
}

#[allow(dead_code)]
struct CommandResult {
    action: CommandAction,
    query_result: Option<crate::query::QueryResult>,
}

struct ShellContext {
    table_root: PathBuf,
    engine: BoxedEngine,
    table: timeseries_table_format::table::TimeSeriesTable,
    session: BoxedSession,
    timing: bool,
    pager: bool,
    table_name: String,
    alias: Option<String>,
    last_status: Option<StatusInfo>,
}

impl ShellContext {
    async fn refresh_query_session_if_changed(&mut self, table_changed: bool) -> CliResult<()> {
        if table_changed {
            self.session = self.engine.prepare_session_from_table(&self.table).await?;
        }
        Ok(())
    }
}

struct StatusInfo {
    label: String,
    elapsed: Option<Duration>,
    timestamp: chrono::DateTime<chrono::Local>,
}

const HELP: &str = r#"commands:
  refresh
  append [--on-existing reject|keep_existing|keep_new] [--commit-metadata JSON] <parquet_path>
  history [--limit N]
  query [--max-rows N] [--format csv|jsonl] [--output PATH] [--timing] [--explain] [--] <sql>
  explain [--max-rows N] [--format csv|jsonl] [--output PATH] [--timing] [--] <sql>
  \timing           toggle per-command elapsed time
  \pager            toggle pager output (less -S)
  clear | cls
  alias <name>      set prompt alias (SQL alias rewrite too)
  alias             show current alias
  alias --clear     reset alias to default
  help
  exit | quit
notes:
  - use `--` to separate flags from SQL (e.g. SQL with leading `--`)

"#;

fn use_color() -> bool {
    std::env::var_os("NO_COLOR").is_none() && std::env::var("TERM").ok().as_deref() != Some("dumb")
}

fn strip_ansi_len(s: &str) -> usize {
    let mut len = 0;
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && matches!(chars.peek(), Some('[')) {
            chars.next();
            for c in chars.by_ref() {
                if c == 'm' {
                    break;
                }
            }
            continue;
        }
        len += 1;
    }
    len
}

fn format_elapsed(elapsed: Duration) -> String {
    if elapsed.as_millis() < 1000 {
        format!("{}ms", elapsed.as_millis())
    } else {
        format!("{:.2}s", elapsed.as_secs_f64())
    }
}

fn render_status_line(ctx: &ShellContext, width: usize, color: bool) -> String {
    let display_name = ctx.alias.as_deref().unwrap_or(&ctx.table_name);

    let mut flags = Vec::new();
    if ctx.timing {
        flags.push("timing");
    }
    if ctx.pager {
        flags.push("pager");
    }
    let flag_text = if flags.is_empty() {
        String::new()
    } else {
        format!(" [{}]", flags.join(","))
    };

    let (accent, dim, bold, reset) = if color {
        ("\x1b[38;5;45m", "\x1b[2m", "\x1b[1m", "\x1b[0m")
    } else {
        ("", "", "", "")
    };

    let left = format!("{accent}+-{reset} {bold}{display_name}{reset}{dim}{flag_text}{reset}");

    let right = ctx.last_status.as_ref().map(|status| {
        let time_str = status.timestamp.format("%I:%M:%S %p").to_string();
        let mut parts = Vec::new();
        parts.push(status.label.clone());
        if let Some(elapsed) = status.elapsed {
            parts.push(format_elapsed(elapsed));
        }
        parts.push(time_str);
        let payload = parts.join(" | ");
        format!("{dim}[{payload}]{reset}")
    });

    let mut line = left;
    if let Some(right) = right {
        let left_len = strip_ansi_len(&line);
        let right_len = strip_ansi_len(&right);
        if width > left_len + right_len + 1 {
            line.push_str(&" ".repeat(width - left_len - right_len));
            line.push_str(&right);
        } else {
            line.push(' ');
            line.push_str(&right);
        }
    }

    line
}

fn format_status_line(ctx: &ShellContext) -> Option<String> {
    let (width, _) = terminal_size().map(|(w, h)| (w.0 as usize, h.0 as usize))?;
    Some(render_status_line(ctx, width, use_color()))
}

fn format_prompt() -> String {
    if use_color() {
        "\x1b[38;5;39m>>\x1b[0m ".to_string()
    } else {
        ">> ".to_string()
    }
}

fn set_status(ctx: &mut ShellContext, label: &str, elapsed: Option<Duration>) {
    ctx.last_status = Some(StatusInfo {
        label: label.to_string(),
        elapsed,
        timestamp: Local::now(),
    });
}

fn query_elapsed(
    run_result: &Result<crate::query::QueryResult, CliError>,
    run_start: Instant,
) -> Duration {
    match run_result {
        Ok(res) => res.elapsed.unwrap_or_else(|| run_start.elapsed()),
        Err(_) => run_start.elapsed(),
    }
}

fn table_log_exists(root: &Path) -> bool {
    root.join("_timeseries_log").exists()
}

fn prompt_line(prompt: &str) -> CliResult<String> {
    print!("{prompt}");
    io::stdout()
        .flush()
        .map_err(|e| CliError::PathInvariantNoSource {
            message: format!("failed to flush stdout: {e}"),
            path: None,
        })?;

    let mut input = String::new();
    let count = io::stdin()
        .read_line(&mut input)
        .map_err(|e| CliError::PathInvariantNoSource {
            message: format!("failed to read input: {e}"),
            path: None,
        })?;
    if count == 0 {
        return Err(CliError::PathInvariantNoSource {
            message: "end of input while setting up the shell".into(),
            path: None,
        });
    }
    Ok(input.trim_end_matches(['\r', '\n']).to_string())
}

fn prompt_path(prompt: &str) -> CliResult<PathBuf> {
    loop {
        let input = prompt_line(prompt)?;
        if !input.trim().is_empty() {
            return Ok(PathBuf::from(input));
        }
    }
}

fn prompt_trimmed_non_empty(prompt: &str) -> CliResult<String> {
    loop {
        if let Some(input) = prompt_optional(prompt)? {
            return Ok(input);
        }
    }
}

fn prompt_optional(prompt: &str) -> CliResult<Option<String>> {
    let input = prompt_line(prompt)?;
    let trimmed = input.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_string()))
    }
}

async fn create_table_interactive(table_root: &Path) -> CliResult<TimeSeriesTable> {
    println!("table not found; creating new table...");
    let index_column = prompt_trimmed_non_empty("index column name: ")?;
    let index_type = loop {
        let value = prompt_trimmed_non_empty("index type (timestamp, int64, uint64): ")?;
        match IndexTypeArg::from_str(&value, false) {
            Ok(index_type) => break index_type,
            Err(_) => {
                println!("Invalid index type '{value}': expected timestamp, int64, or uint64")
            }
        }
    };
    let kind = match index_type {
        IndexTypeArg::Timestamp => {
            let index_granularity = loop {
                let spec = prompt_trimmed_non_empty(
                    "index granularity (time interval, e.g. 1ns, 1us, 1ms, 1s, 1m, 1h, 1d): ",
                )?;
                match parse_time_index_granularity(&spec) {
                    Ok(index_granularity) => break index_granularity,
                    Err(error) => println!("{error}"),
                }
            };
            let timezone = prompt_optional("timezone (optional, IANA TZ): ")?;
            IndexKind::Timestamp {
                index_granularity,
                timezone,
            }
        }
        IndexTypeArg::Int64 | IndexTypeArg::UInt64 => {
            let index_granularity = loop {
                let spec = prompt_trimmed_non_empty(
                    "index granularity (positive integer in index-value units): ",
                )?;
                match parse_integer_index_granularity(&spec, index_type) {
                    Ok(index_granularity) => break index_granularity,
                    Err(error) => println!("{error}"),
                }
            };
            match index_type {
                IndexTypeArg::Int64 => IndexKind::Int64 { index_granularity },
                IndexTypeArg::UInt64 => IndexKind::UInt64 { index_granularity },
                IndexTypeArg::Timestamp => unreachable!(),
            }
        }
    };
    let entities = prompt_optional("entity columns (comma-separated, optional): ")?
        .map(|s| {
            s.split(',')
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let index = IndexSpec {
        column: index_column,
        entity_columns: entities,
        kind,
    };
    let meta = TableMeta::new_time_series(index);
    let location = parse_table_root(table_root)?;
    let table = TimeSeriesTable::create(location, meta)
        .await
        .context(CreateTableSnafu {
            table: table_root.display().to_string(),
        })?;

    println!("created table at {}", table_root.display());
    Ok(table)
}

fn parse_shell_append(mut input: &str) -> Result<(AppendOptions, &Path), String> {
    let mut on_existing = None;
    let mut commit_metadata = None;
    loop {
        input = input.trim();
        let (flag, rest) = input.split_once(char::is_whitespace).unwrap_or((input, ""));
        match flag {
            "--on-existing" => {
                if on_existing.is_some() {
                    return Err("duplicate --on-existing".into());
                }
                let (mode, remaining) = rest
                    .trim_start()
                    .split_once(char::is_whitespace)
                    .unwrap_or((rest.trim_start(), ""));
                on_existing = Some(OnExisting::from_str(mode, false)?);
                input = remaining;
            }
            "--commit-metadata" => {
                if commit_metadata.is_some() {
                    return Err("duplicate --commit-metadata".into());
                }
                let (metadata, remaining) = parse_commit_metadata_prefix(rest)?;
                if !remaining.is_empty() && !remaining.starts_with(char::is_whitespace) {
                    return Err("expected whitespace after the commit metadata".into());
                }
                commit_metadata = Some(metadata);
                input = remaining;
            }
            "" => return Err("expected a Parquet path".into()),
            _ => {
                return Ok((
                    AppendOptions {
                        on_existing: on_existing.unwrap_or_default(),
                        commit_metadata,
                    },
                    Path::new(input),
                ));
            }
        }
    }
}

async fn append_shell_input(
    table: &mut TimeSeriesTable,
    table_root: &Path,
    input: &str,
) -> CliResult<AppendStatus> {
    let (options, path) =
        parse_shell_append(input).map_err(|reason| CliError::InvalidShellAppend { reason })?;
    table.refresh().await.context(OpenTableSnafu {
        table: table_root.display().to_string(),
    })?;
    append_parquet_file(table, table_root, path, options).await
}

async fn append_first_segment(table_root: &Path, table: &mut TimeSeriesTable) -> CliResult<()> {
    loop {
        let input = prompt_line(
            "first segment parquet path (optional: --on-existing MODE, --commit-metadata JSON): ",
        )?;
        if input.trim().is_empty() {
            continue;
        }
        match append_shell_input(table, table_root, &input).await {
            Ok(status) => {
                status.print("appended", None).await?;
                break;
            }
            Err(error) => println!("{error}"),
        }
    }

    Ok(())
}

#[cfg(test)]
async fn build_context(
    table_root: PathBuf,
    backend: BackendArg,
) -> CliResult<(ShellContext, String)> {
    // Parse location once.
    let location = parse_table_root(&table_root)?;

    // Cached mutable table handle for refresh/append.
    let table = open_table(location, table_root.as_path()).await?;

    context_from_table(table_root, backend, table).await
}

async fn context_from_table(
    table_root: PathBuf,
    backend: BackendArg,
    table: TimeSeriesTable,
) -> CliResult<(ShellContext, String)> {
    // Cached query session built from the same in-memory table snapshot.
    let engine = make_engine(backend.into(), table_root.as_path());
    let session = engine.prepare_session_from_table(&table).await?;

    let table_name = session
        .table_name()
        .map(|s| s.to_string())
        .unwrap_or_else(|| default_table_name(&table_root));

    Ok((
        ShellContext {
            table_root,
            engine,
            table,
            session,
            timing: false,
            pager: false,
            table_name: table_name.clone(),
            alias: None,
            last_status: None,
        },
        table_name,
    ))
}

fn is_valid_alias(alias: &str) -> bool {
    let mut chars = alias.chars();
    let first = match chars.next() {
        Some(c) => c,
        None => return false,
    };

    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }

    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn rewrite_sql_alias(sql: &str, alias: &str, actual: &str) -> String {
    if alias == actual {
        return sql.to_string();
    }

    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_single = false;

    while let Some(ch) = chars.next() {
        if ch == '\'' {
            out.push(ch);
            if in_single {
                if matches!(chars.peek().copied(), Some('\'')) {
                    if let Some(next) = chars.next() {
                        out.push(next);
                    }
                } else {
                    in_single = false;
                }
            } else {
                in_single = true;
            }
            continue;
        }

        if in_single {
            out.push(ch);
            continue;
        }

        if ch == '"' {
            let mut buf = String::new();
            while let Some(n) = chars.next() {
                if n == '"' {
                    if let Some('"') = chars.peek().copied() {
                        // Escaped quote inside identifier.
                        chars.next();
                        buf.push('"');
                        continue;
                    }
                    break;
                }
                buf.push(n);
            }
            if buf == alias {
                out.push_str(&quote_identifier(actual));
            } else {
                out.push('"');
                out.push_str(&buf.replace('"', "\"\""));
                out.push('"');
            }
            continue;
        }

        if ch == '-' && matches!(chars.peek().copied(), Some('-')) {
            // Line comment: copy through end of line.
            out.push(ch);
            if let Some(next) = chars.next() {
                out.push(next);
            } else {
                continue;
            }

            for n in chars.by_ref() {
                out.push(n);
                if n == '\n' {
                    break;
                }
            }
            continue;
        }

        if ch == '/' && matches!(chars.peek().copied(), Some('*')) {
            // Block comment: copy through closing */
            out.push(ch);
            if let Some(next) = chars.next() {
                out.push(next);
            } else {
                continue;
            }
            while let Some(n) = chars.next() {
                out.push(n);
                if n == '*' && matches!(chars.peek().copied(), Some('/')) {
                    if let Some(close) = chars.next() {
                        out.push(close);
                    }
                    break;
                }
            }
            continue;
        }

        if ch.is_ascii_alphanumeric() || ch == '_' {
            let mut ident = String::new();
            ident.push(ch);
            while let Some(n) = chars.peek().copied() {
                if n.is_ascii_alphanumeric() || n == '_' {
                    ident.push(n);
                    chars.next();
                } else {
                    break;
                }
            }
            if ident == alias {
                out.push_str(actual);
            } else {
                out.push_str(&ident);
            }
            continue;
        }

        out.push(ch);
    }

    out
}

fn lex_with_spans(input: &str) -> Result<Vec<TokenSpan>, String> {
    let mut i = 0;
    let mut tokens = Vec::new();
    let len = input.len();

    while i < len {
        while i < len {
            let ch = match input[i..].chars().next() {
                Some(ch) => ch,
                None => break,
            };
            if ch.is_ascii_whitespace() {
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        if i >= len {
            break;
        }

        let start = i;
        let mut value = String::new();
        let mut quote = None;
        if let Some(ch) = input[i..].chars().next()
            && (ch == '"' || ch == '\'')
        {
            quote = Some(ch);
            i += ch.len_utf8();
        }

        if let Some(q) = quote {
            let mut closed = false;
            while i < len {
                let ch = match input[i..].chars().next() {
                    Some(ch) => ch,
                    None => break,
                };
                if ch == q {
                    i += ch.len_utf8();
                    closed = true;
                    break;
                }
                if ch == '\\' {
                    i += ch.len_utf8();
                    if i >= len {
                        return Err("unterminated escape in quoted token".to_string());
                    }
                    let esc = input[i..]
                        .chars()
                        .next()
                        .ok_or_else(|| "unterminated escape in quoted token".to_string())?;
                    value.push(esc);
                    i += esc.len_utf8();
                    continue;
                }
                value.push(ch);
                i += ch.len_utf8();
            }
            if !closed {
                return Err("unterminated quoted token".to_string());
            }
        } else {
            while i < len {
                let ch = match input[i..].chars().next() {
                    Some(ch) => ch,
                    None => break,
                };
                if ch.is_ascii_whitespace() {
                    break;
                }
                if ch == '\\' {
                    i += ch.len_utf8();
                    if i >= len {
                        return Err("unterminated escape in token".to_string());
                    }
                    let esc = input[i..]
                        .chars()
                        .next()
                        .ok_or_else(|| "unterminated escape in token".to_string())?;
                    value.push(esc);
                    i += esc.len_utf8();
                    continue;
                }
                value.push(ch);
                i += ch.len_utf8();
            }
        }

        let end = i;
        tokens.push(TokenSpan { value, start, end });
    }

    Ok(tokens)
}

fn parse_format(raw: &str) -> Result<OutputFormat, String> {
    match raw.to_ascii_lowercase().as_str() {
        "csv" => Ok(OutputFormat::Csv),
        "jsonl" => Ok(OutputFormat::Jsonl),
        other => Err(format!("unknown format: {other}")),
    }
}

fn parse_sql_command(
    rest: &str,
    default_max_rows: usize,
    default_timing: bool,
    allow_explain_flag: bool,
) -> Result<(String, QueryOpts), String> {
    let tokens = lex_with_spans(rest)?;
    if tokens.is_empty() {
        return Err("missing SQL".to_string());
    }

    let mut opts = QueryOpts {
        explain: false,
        timing: default_timing,
        max_rows: default_max_rows,
        output: None,
        format: OutputFormat::Csv,
    };

    let mut i = 0;
    let mut sql_start: Option<usize> = None;
    while i < tokens.len() {
        let token = &tokens[i].value;
        if token == "--" {
            if i + 1 >= tokens.len() {
                return Err("missing SQL after `--`".to_string());
            }
            sql_start = Some(tokens[i + 1].start);
            break;
        }

        if token.starts_with("--") {
            if let Some(v) = token.strip_prefix("--max-rows=") {
                opts.max_rows = v
                    .parse::<usize>()
                    .map_err(|_| "invalid --max-rows value".to_string())?;
                i += 1;
                continue;
            }
            if let Some(v) = token.strip_prefix("--format=") {
                opts.format = parse_format(v)?;
                i += 1;
                continue;
            }
            if let Some(v) = token.strip_prefix("--output=") {
                opts.output = Some(PathBuf::from(v));
                i += 1;
                continue;
            }
            if token == "--max-rows" {
                if i + 1 >= tokens.len() {
                    return Err("missing value for --max-rows".to_string());
                }
                opts.max_rows = tokens[i + 1]
                    .value
                    .parse::<usize>()
                    .map_err(|_| "invalid --max-rows value".to_string())?;
                i += 2;
                continue;
            }
            if token == "--format" {
                if i + 1 >= tokens.len() {
                    return Err("missing value for --format".to_string());
                }
                opts.format = parse_format(&tokens[i + 1].value)?;
                i += 2;
                continue;
            }
            if token == "--output" {
                if i + 1 >= tokens.len() {
                    return Err("missing value for --output".to_string());
                }
                opts.output = Some(PathBuf::from(tokens[i + 1].value.as_str()));
                i += 2;
                continue;
            }
            if token == "--timing" {
                opts.timing = true;
                i += 1;
                continue;
            }
            if token == "--explain" && allow_explain_flag {
                opts.explain = true;
                i += 1;
                continue;
            }

            return Err(format!("unknown flag: {token}"));
        }

        sql_start = Some(tokens[i].start);
        break;
    }

    let sql_start = sql_start.ok_or_else(|| "missing SQL".to_string())?;
    let sql = rest[sql_start..].trim();
    if sql.is_empty() {
        return Err("missing SQL".to_string());
    }

    Ok((sql.to_string(), opts))
}

async fn process_command(ctx: &mut ShellContext, trimmed: &str) -> CliResult<CommandResult> {
    if trimmed == "exit" || trimmed == "quit" {
        return Ok(CommandResult {
            action: CommandAction::Break,
            query_result: None,
        });
    }

    if trimmed == "help" {
        write_output(stdout(), HELP).await?;
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == "clear" || trimmed == "cls" {
        write_output(stdout(), "\x1b[2J\x1b[H").await?;
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == "alias" {
        match &ctx.alias {
            Some(name) => write_output(stdout(), &format!("alias: {name}\n")).await?,
            None => write_output(stdout(), "alias: (default)\n").await?,
        }
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == "unalias" || trimmed == "alias --clear" {
        ctx.alias = None;
        write_output(stdout(), "alias: (default)\n").await?;
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if let Some(rest) = trimmed.strip_prefix("alias ") {
        let name = rest.trim();
        if name.is_empty() {
            write_output(stdout(), "alias requires a name\n").await?;
        } else if !is_valid_alias(name) {
            write_output(stdout(), "alias must match [A-Za-z_][A-Za-z0-9_]*\n").await?;
        } else {
            ctx.alias = Some(name.to_string());
            write_output(stdout(), &format!("alias: {name}\n")).await?;
        }
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == r"\timing" || trimmed == r"\\timing" {
        ctx.timing = !ctx.timing;
        write_output(
            stdout(),
            &format!("timing: {}\n", if ctx.timing { "on" } else { "off" }),
        )
        .await?;
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == r"\pager" || trimmed == r"\\pager" {
        ctx.pager = !ctx.pager;
        write_output(
            stdout(),
            &format!("pager: {}\n", if ctx.pager { "on" } else { "off" }),
        )
        .await?;
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed.split_whitespace().next() == Some("history") {
        match HistoryOptions::try_parse_from(trimmed.split_whitespace()) {
            Ok(options) => {
                let start = Instant::now();
                let result = match ctx.table.refresh().await.context(OpenTableSnafu {
                    table: ctx.table_root.display().to_string(),
                }) {
                    Ok(changed) => {
                        ctx.refresh_query_session_if_changed(changed).await?;
                        print_commit_history(&ctx.table, &ctx.table_root, options.limit).await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    write_output(stdout(), &format!("{error}\n")).await?;
                }
                let elapsed = start.elapsed();
                set_status(ctx, "history", Some(elapsed));
                if ctx.timing {
                    write_output(
                        stderr(),
                        &format!("history elapsed_ms: {}\n", elapsed.as_millis()),
                    )
                    .await?;
                }
            }
            Err(error) => write_output(stdout(), &format!("{error}")).await?,
        }
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if trimmed == "refresh" {
        let start = Instant::now();
        let changed = ctx.table.refresh().await.map_err(|e| CliError::OpenTable {
            table: ctx.table_root.display().to_string(),
            source: Box::new(e),
        });

        match changed {
            Ok(changed) => {
                if ctx.timing {
                    write_output(
                        stdout(),
                        &format!(
                            "refreshed: {} (elapsed_ms: {})\n",
                            changed,
                            start.elapsed().as_millis()
                        ),
                    )
                    .await?;
                } else {
                    write_output(stdout(), &format!("refreshed: {changed}\n")).await?;
                }

                ctx.refresh_query_session_if_changed(changed).await?;
            }
            Err(e) => write_output(stdout(), &format!("{e}\n")).await?,
        }

        set_status(ctx, "refresh", Some(start.elapsed()));
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if let Some(rest) = trimmed.strip_prefix("append ") {
        let start = Instant::now();
        match append_shell_input(&mut ctx.table, &ctx.table_root, rest.trim()).await {
            Ok(status) => {
                status
                    .print("appended", ctx.timing.then(|| start.elapsed()))
                    .await?;
                ctx.session = ctx.engine.prepare_session_from_table(&ctx.table).await?;
            }

            Err(error) => write_output(stdout(), &format!("{error}\n")).await?,
        }

        set_status(ctx, "append", Some(start.elapsed()));
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: None,
        });
    }

    if let Some(rest) = trimmed.strip_prefix("query") {
        if !rest.is_empty() && !rest.starts_with(' ') {
            write_output(stdout(), "unknown command. type 'help'.\n").await?;
            return Ok(CommandResult {
                action: CommandAction::Continue,
                query_result: None,
            });
        }

        let rest = rest.trim();
        let (sql, opts) = match parse_sql_command(rest, 10, ctx.timing, true) {
            Ok(res) => res,
            Err(e) => {
                write_output(stdout(), &format!("{e}\n")).await?;
                return Ok(CommandResult {
                    action: CommandAction::Continue,
                    query_result: None,
                });
            }
        };

        // Refresh before queries so results track new commits.
        let refresh_start = Instant::now();
        let refreshed = match ctx.table.refresh().await {
            Ok(changed) => {
                ctx.refresh_query_session_if_changed(changed).await?;
                changed
            }

            Err(e) => {
                write_output(
                    stdout(),
                    &format!(
                        "{}\n",
                        CliError::OpenTable {
                            table: ctx.table_root.display().to_string(),
                            source: Box::new(e),
                        }
                    ),
                )
                .await?;
                return Ok(CommandResult {
                    action: CommandAction::Continue,
                    query_result: None,
                });
            }
        };
        let refresh_elapsed = refresh_start.elapsed();

        let sql = if let Some(alias) = ctx.alias.as_deref() {
            rewrite_sql_alias(sql.trim(), alias, &ctx.table_name)
        } else {
            sql.trim().to_string()
        };

        let run_start = Instant::now();
        let run_result = ctx.session.run_query(sql.trim(), &opts).await;
        let query_elapsed = query_elapsed(&run_result, run_start);
        let (label, elapsed) = if refreshed {
            ("query+refresh", query_elapsed + refresh_elapsed)
        } else {
            ("query", query_elapsed)
        };
        set_status(ctx, label, Some(elapsed));

        let res = match run_result {
            Ok(res) => {
                let _ = print_query_result(&res, &opts, ctx.pager).await;
                Some(res)
            }
            Err(e) => {
                write_output(stdout(), &format!("{e}\n")).await?;
                None
            }
        };
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: res,
        });
    }

    if let Some(rest) = trimmed.strip_prefix("explain") {
        if !rest.is_empty() && !rest.starts_with(' ') {
            write_output(stdout(), "unknown command. type 'help'.\n").await?;
            return Ok(CommandResult {
                action: CommandAction::Continue,
                query_result: None,
            });
        }

        let rest = rest.trim();
        let (sql, mut opts) = match parse_sql_command(rest, 1000, ctx.timing, false) {
            Ok(res) => res,
            Err(e) => {
                write_output(stdout(), &format!("{e}\n")).await?;
                return Ok(CommandResult {
                    action: CommandAction::Continue,
                    query_result: None,
                });
            }
        };

        // Refresh before queries so results track new commits.
        let refresh_start = Instant::now();
        let refreshed = match ctx.table.refresh().await {
            Ok(changed) => {
                ctx.refresh_query_session_if_changed(changed).await?;
                changed
            }
            Err(e) => {
                write_output(
                    stdout(),
                    &format!(
                        "{}\n",
                        CliError::OpenTable {
                            table: ctx.table_root.display().to_string(),
                            source: Box::new(e),
                        }
                    ),
                )
                .await?;
                return Ok(CommandResult {
                    action: CommandAction::Continue,
                    query_result: None,
                });
            }
        };
        let refresh_elapsed = refresh_start.elapsed();

        // plan-only: just run an EXPLAIN statement through the same session
        let sql = if let Some(alias) = ctx.alias.as_deref() {
            rewrite_sql_alias(sql.trim(), alias, &ctx.table_name)
        } else {
            sql.trim().to_string()
        };

        let explain_sql = format!("EXPLAIN {}", sql.trim());
        opts.explain = false; // because we are explicitly running EXPLAIN

        let run_start = Instant::now();
        let run_result = ctx.session.run_query(&explain_sql, &opts).await;
        let query_elapsed = query_elapsed(&run_result, run_start);
        let (label, elapsed) = if refreshed {
            ("explain+refresh", query_elapsed + refresh_elapsed)
        } else {
            ("explain", query_elapsed)
        };
        set_status(ctx, label, Some(elapsed));

        let res = match run_result {
            Ok(res) => {
                let _ = print_query_result(&res, &opts, ctx.pager).await;
                Some(res)
            }
            Err(e) => {
                write_output(stdout(), &format!("{e}\n")).await?;
                None
            }
        };
        return Ok(CommandResult {
            action: CommandAction::Continue,
            query_result: res,
        });
    }

    write_output(stdout(), "unknown command. type 'help'.\n").await?;
    Ok(CommandResult {
        action: CommandAction::Continue,
        query_result: None,
    })
}

fn open_shell(
    handle: &Handle,
    table_root: Option<PathBuf>,
    backend: BackendArg,
) -> CliResult<(ShellContext, String)> {
    let table_root = match table_root {
        Some(path) => path,
        None => prompt_path("table root path: ")?,
    };

    let location = parse_table_root(&table_root)?;
    let mut table = match handle.block_on(open_table(location.clone(), &table_root)) {
        Ok(table) => table,
        Err(CliError::OpenTable { source, .. })
            if matches!(source.as_ref(), TableError::Open { source }
                if matches!(source.as_ref(), OpenTableError::EmptyTable))
                && !matches!(location.storage(), StorageLocation::Local(root) if table_log_exists(root)) =>
        {
            handle.block_on(create_table_interactive(&table_root))?
        }
        Err(error) => return Err(error),
    };

    if table.state().table_meta.logical_schema().is_none() {
        println!("table has no schema yet; please append the first segment.");
        handle.block_on(append_first_segment(&table_root, &mut table))?;
    }

    handle.block_on(context_from_table(table_root, backend, table))
}

fn append_session_history(
    rl: &mut DefaultEditor,
    path: &Path,
    added: usize,
) -> rustyline::Result<()> {
    use rustyline::history::{FileHistory, History};

    if added == 0 {
        return Ok(());
    }
    // Rustyline's append falls back to truncate-before-lock for a missing
    // file or a full buffer of new entries. Keep both paths non-destructive.
    #[cfg(unix)]
    if !path.try_exists()? {
        use std::os::unix::fs::PermissionsExt;

        // Publish with owner read/write access already set, even under a restrictive umask.
        // Concurrent first-time savers must append to the same file.
        let new_history = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
        new_history
            .as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o600))?;
        match new_history.persist_noclobber(path) {
            Ok(_) => (),
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.error.into()),
        }
    }
    #[cfg(not(unix))]
    std::fs::File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    if added < rustyline::Config::default().max_history_size() {
        return rl.append_history(path);
    }

    let mut history = FileHistory::new();
    let mut entries = rl.history().iter();
    if let Some(first) = entries.next() {
        history.add(first)?;
        history.append(path)?;
    }
    for entry in entries {
        history.add(entry)?;
    }
    history.append(path)
}

async fn run_shell(
    mut ctx: ShellContext,
    table_name: String,
    history: Option<PathBuf>,
) -> CliResult<()> {
    let history_path = history.or_else(|| match ctx.table.location().storage() {
        StorageLocation::Local(root) => Some(root.join(".ts_table_history")),
        #[cfg(feature = "s3")]
        StorageLocation::S3(_) => None,
    });

    // rustyline editor
    let mut rl = DefaultEditor::new().map_err(|e| CliError::PathInvariantNoSource {
        message: format!("failed to initialize readline: {e}"),
        path: None,
    })?;

    if let Some(history_path) = &history_path
        && let Err(e) = rl.load_history(history_path)
    {
        write_output(
            stderr(),
            &format!(
                "warning: failed to load history from {}: {e}\n",
                history_path.display()
            ),
        )
        .await?;
    }

    write_output(
        stdout(),
        &format!(
            "ts-table shell\ntable: {}\nregistered as: {} (quoted: {})\ntype 'help' for commands\n\n",
            ctx.table_root.display(), table_name, quote_identifier(&table_name)
        ),
    )
    .await?;

    let mut added = 0;
    loop {
        if let Some(line) = format_status_line(&ctx) {
            write_output(stdout(), &format!("{line}\n")).await?;
        }
        let prompt = format_prompt();

        // A redirected display does not need raw terminal input.
        let line = if io::stdin().is_terminal() && !io::stdout().is_terminal() {
            read_plain_line(&prompt)
        } else {
            rl.readline(&prompt)
        };
        let line = match line {
            Ok(l) => l,
            Err(ReadlineError::Interrupted) => {
                // Ctrl-C
                write_output(stdout(), "^C\n").await?;
                break;
            }
            Err(ReadlineError::Eof) => {
                // Ctrl-D
                write_output(stdout(), "^D\n").await?;
                break;
            }
            Err(e) => {
                write_output(stdout(), &format!("readline error: {e}\n")).await?;
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        // Save to history best-effort
        if rl.add_history_entry(trimmed).unwrap_or(false) {
            added += 1;
        }

        let result = process_command(&mut ctx, trimmed).await?;
        if matches!(result.action, CommandAction::Break) {
            break;
        }
    }

    if let Some(history_path) = &history_path
        && let Err(e) = append_session_history(&mut rl, history_path, added)
    {
        write_output(
            stderr(),
            &format!(
                "warning: failed to save history to {}: {e}\n",
                history_path.display()
            ),
        )
        .await?;
    }

    Ok(())
}

fn read_plain_line(prompt: &str) -> rustyline::Result<String> {
    let mut stdout = io::stdout();
    stdout.write_all(prompt.as_bytes())?;
    stdout.flush()?;
    let mut line = String::new();
    match io::stdin().read_line(&mut line)? {
        0 => Err(ReadlineError::Eof),
        _ => Ok(line),
    }
}

/// Run blocking terminal input and history operations on a dedicated blocking task.
pub async fn cmd_shell(
    table_root: Option<PathBuf>,
    history: Option<PathBuf>,
    backend: BackendArg,
) -> CliResult<()> {
    let handle = Handle::current();
    tokio::task::spawn_blocking(move || {
        let (ctx, table_name) = open_shell(&handle, table_root, backend)?;
        handle.block_on(run_shell(ctx, table_name, history))
    })
    .await
    .map_err(|error| CliError::PathInvariantNoSource {
        message: format!("shell thread failed: {error}"),
        path: None,
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use timeseries_table_format::{
        metadata::logical_schema::{
            LogicalDataType, LogicalField, LogicalSchema, LogicalTimestampUnit,
        },
        metadata::{
            index::{IndexKind, IndexSpec, TimeIndexGranularity},
            table::TableMeta,
        },
        storage::TableLocation,
        table::TimeSeriesTable,
    };

    mod test_common {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/common.rs"
        ));
    }

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn make_status_ctx() -> TestResult<(ShellContext, TempDir)> {
        let tmp = TempDir::new()?;
        let table_root = tmp.path().to_path_buf();
        let location = parse_table_root(&table_root)?;
        let meta = make_table_meta()?;

        let rt = tokio::runtime::Runtime::new()?;
        let (ctx, _) = rt.block_on(async {
            TimeSeriesTable::create(location.clone(), meta)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;
            build_context(table_root.clone(), BackendArg::DataFusion)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
        })?;

        Ok((ctx, tmp))
    }

    fn make_table_meta() -> TestResult<TableMeta> {
        let index = IndexSpec {
            column: "ts".to_string(),
            entity_columns: vec!["symbol".to_string()],
            kind: IndexKind::Timestamp {
                index_granularity: TimeIndexGranularity::Minutes(1),
                timezone: None,
            },
        };

        let logical_schema = LogicalSchema::new(vec![
            LogicalField {
                metadata: Default::default(),
                name: "ts".to_string(),
                data_type: LogicalDataType::Timestamp {
                    unit: LogicalTimestampUnit::Millis,
                    timezone: None,
                },
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "symbol".to_string(),
                data_type: LogicalDataType::Utf8,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "price".to_string(),
                data_type: LogicalDataType::Float64,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "volume".to_string(),
                data_type: LogicalDataType::Int64,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "is_trade".to_string(),
                data_type: LogicalDataType::Bool,
                nullable: false,
            },
            LogicalField {
                metadata: Default::default(),
                name: "venue".to_string(),
                data_type: LogicalDataType::Utf8,
                nullable: true,
            },
            LogicalField {
                metadata: Default::default(),
                name: "payload".to_string(),
                data_type: LogicalDataType::Binary,
                nullable: false,
            },
        ])?;

        Ok(TableMeta::new_time_series_with_schema(
            index,
            logical_schema,
        ))
    }

    async fn build_table_with_rows(rows: usize) -> TestResult<TempDir> {
        let tmp = TempDir::new()?;
        let location = TableLocation::local(tmp.path());
        let mut table = TimeSeriesTable::create(location.clone(), make_table_meta()?).await?;

        let rel = "data/segment.parquet";
        test_common::write_parquet_rows(&tmp.path().join(rel), rows)?;
        append_parquet_file(
            &mut table,
            tmp.path(),
            &tmp.path().join(rel),
            Default::default(),
        )
        .await?;

        Ok(tmp)
    }

    fn query_sql(table_name: &str) -> String {
        format!(
            "query SELECT * FROM {} ORDER BY ts",
            quote_identifier(table_name)
        )
    }

    #[cfg(feature = "test-counters")]
    fn explain_sql(table_name: &str) -> String {
        format!(
            "explain SELECT * FROM {} ORDER BY ts",
            quote_identifier(table_name)
        )
    }

    #[tokio::test]
    async fn history_updates_status_with_timing_off() -> TestResult<()> {
        let tmp = build_table_with_rows(1).await?;
        let (mut ctx, _) = build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;
        process_command(&mut ctx, "history --limit 0").await?;
        let status = ctx.last_status.expect("last command status");
        assert_eq!(status.label, "history");
        assert!(status.elapsed.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn shell_query_auto_refreshes_after_external_append() -> TestResult<()> {
        let tmp = build_table_with_rows(4).await?;
        let (mut ctx, table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let res = process_command(&mut ctx, &query_sql(&table_name))
            .await?
            .query_result
            .expect("query result");
        assert_eq!(res.total_rows, 4);

        let rel = "data/segment2.parquet";
        test_common::write_parquet_rows_with_base(&tmp.path().join(rel), 3, 1_700_000_100_000)?;
        let location = TableLocation::local(tmp.path());
        let mut other = TimeSeriesTable::open(location).await?;
        append_parquet_file(
            &mut other,
            tmp.path(),
            &tmp.path().join(rel),
            Default::default(),
        )
        .await?;

        let res = process_command(&mut ctx, &query_sql(&table_name))
            .await?
            .query_result
            .expect("query result");
        assert_eq!(res.total_rows, 7);

        Ok(())
    }

    #[tokio::test]
    async fn shell_append_then_query_sees_new_rows() -> TestResult<()> {
        let tmp = build_table_with_rows(5).await?;
        let (mut ctx, table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let rel = tmp.path().join("data/segment2.parquet");
        test_common::write_parquet_rows_with_base(&rel, 6, 1_700_000_100_000)?;

        let append_cmd = format!("append {}", rel.display());
        process_command(&mut ctx, &append_cmd).await?;

        let res = process_command(&mut ctx, &query_sql(&table_name))
            .await?
            .query_result
            .expect("query result");
        assert_eq!(res.total_rows, 11);

        Ok(())
    }

    #[cfg(feature = "test-counters")]
    #[tokio::test(flavor = "current_thread")]
    async fn shell_explain_auto_refreshes() -> TestResult<()> {
        use timeseries_table_format::transaction_log::table_state::reset_rebuild_table_state_count;

        let tmp = build_table_with_rows(2).await?;
        let (mut ctx, table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let rel = "data/segment2.parquet";
        test_common::write_parquet_rows_with_base(&tmp.path().join(rel), 3, 1_700_000_100_000)?;
        let location = TableLocation::local(tmp.path());
        let mut other = TimeSeriesTable::open(location.clone()).await?;
        append_parquet_file(
            &mut other,
            tmp.path(),
            &tmp.path().join(rel),
            Default::default(),
        )
        .await?;

        let current_version = other.current_version().await?;
        assert!(current_version > ctx.table.state().version);

        reset_rebuild_table_state_count();
        let res = process_command(&mut ctx, &explain_sql(&table_name))
            .await?
            .query_result
            .expect("explain result");
        assert!(!res.columns.is_empty());
        assert_eq!(ctx.table.state().version, current_version);

        Ok(())
    }

    #[cfg(feature = "test-counters")]
    #[tokio::test(flavor = "current_thread")]
    async fn shell_refresh_noop_does_not_rebuild() -> TestResult<()> {
        use timeseries_table_format::transaction_log::table_state::{
            rebuild_table_state_count, reset_rebuild_table_state_count,
        };

        let tmp = build_table_with_rows(1).await?;
        let (mut ctx, _table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        reset_rebuild_table_state_count();
        process_command(&mut ctx, "refresh").await?;
        assert_eq!(rebuild_table_state_count(), 0);

        Ok(())
    }

    #[cfg(feature = "test-counters")]
    #[tokio::test(flavor = "current_thread")]
    async fn shell_history_reuses_snapshot_until_an_external_append() -> TestResult<()> {
        use timeseries_table_format::transaction_log::table_state::{
            rebuild_table_state_count, reset_rebuild_table_state_count,
        };
        let tmp = build_table_with_rows(1).await?;
        let (mut ctx, table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let path = tmp.path().join("next.parquet");
        test_common::write_parquet_rows_with_base(&path, 2, 1_700_000_100_000)?;
        let mut writer = TimeSeriesTable::open(TableLocation::local(tmp.path())).await?;
        append_parquet_file(&mut writer, tmp.path(), &path, AppendOptions::default()).await?;

        reset_rebuild_table_state_count();
        process_command(&mut ctx, "history --limit 1").await?;
        assert_eq!(ctx.table.state().version, writer.state().version);
        assert_eq!(rebuild_table_state_count(), 1);
        process_command(&mut ctx, "history --limit 1").await?;
        let rows = process_command(&mut ctx, &query_sql(&table_name))
            .await?
            .query_result
            .expect("query result")
            .total_rows;
        assert_eq!(rows, 3);
        assert_eq!(rebuild_table_state_count(), 1);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shell_timing_toggle_sets_query_elapsed() -> TestResult<()> {
        let tmp = build_table_with_rows(3).await?;
        let (mut ctx, table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        process_command(&mut ctx, r"\timing").await?;
        let res = process_command(&mut ctx, &query_sql(&table_name))
            .await?
            .query_result
            .expect("query result");

        assert!(res.elapsed.is_some());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shell_exit_and_quit_break() -> TestResult<()> {
        let tmp = build_table_with_rows(1).await?;
        let (mut ctx, _table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let res = process_command(&mut ctx, "exit").await?;
        assert!(matches!(res.action, CommandAction::Break));

        let res = process_command(&mut ctx, "quit").await?;
        assert!(matches!(res.action, CommandAction::Break));

        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shell_help_and_unknown_continue() -> TestResult<()> {
        let tmp = build_table_with_rows(1).await?;
        let (mut ctx, _table_name) =
            build_context(tmp.path().to_path_buf(), BackendArg::DataFusion).await?;

        let res = process_command(&mut ctx, "help").await?;
        assert!(matches!(res.action, CommandAction::Continue));

        let res = process_command(&mut ctx, "not-a-command").await?;
        assert!(matches!(res.action, CommandAction::Continue));

        Ok(())
    }

    #[test]
    fn alias_validation_rejects_invalid_names() {
        assert!(is_valid_alias("t"));
        assert!(is_valid_alias("_t2"));
        assert!(!is_valid_alias(""));
        assert!(!is_valid_alias("2bad"));
        assert!(!is_valid_alias("bad-name"));
        assert!(!is_valid_alias("bad name"));
        assert!(!is_valid_alias("bad;drop"));
    }

    #[test]
    fn alias_rewrite_replaces_identifiers_only() {
        let sql = "select * from t where note = 't' and tt = 1";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(
            rewritten,
            "select * from nyc_hvfhv where note = 't' and tt = 1"
        );
    }

    #[test]
    fn alias_rewrite_handles_quoted_identifiers() {
        let sql = "select * from \"t\" join \"other\" on \"t\".id = other.id";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(
            rewritten,
            "select * from \"nyc_hvfhv\" join \"other\" on \"nyc_hvfhv\".id = other.id"
        );
    }

    #[test]
    fn alias_rewrite_skips_line_comments() {
        let sql = "select * from t -- alias t\nwhere t.id = 1";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(
            rewritten,
            "select * from nyc_hvfhv -- alias t\nwhere nyc_hvfhv.id = 1"
        );
    }

    #[test]
    fn alias_rewrite_skips_block_comments() {
        let sql = "select * from t /* alias t */ where t.id = 1";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(
            rewritten,
            "select * from nyc_hvfhv /* alias t */ where nyc_hvfhv.id = 1"
        );
    }

    #[test]
    fn alias_rewrite_handles_comment_markers_in_strings() {
        let sql = "select '-- not comment' as note, '/* nope */' as note2 from t";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(
            rewritten,
            "select '-- not comment' as note, '/* nope */' as note2 from nyc_hvfhv"
        );
    }

    #[test]
    fn alias_rewrite_handles_escaped_single_quotes() {
        let sql = "select 'it''s fine' as note from t";
        let rewritten = rewrite_sql_alias(sql, "t", "nyc_hvfhv");
        assert_eq!(rewritten, "select 'it''s fine' as note from nyc_hvfhv");
    }

    #[test]
    fn table_log_exists_detects_log_dir() -> TestResult {
        let tmp = TempDir::new()?;
        assert!(!table_log_exists(tmp.path()));
        std::fs::create_dir_all(tmp.path().join("_timeseries_log"))?;
        assert!(table_log_exists(tmp.path()));
        Ok(())
    }

    #[test]
    fn parse_time_index_granularity_accepts_and_rejects() {
        assert!(parse_time_index_granularity("1s").is_ok());
        assert!(parse_time_index_granularity("1m").is_ok());
        assert!(parse_time_index_granularity("1h").is_ok());
        assert!(parse_time_index_granularity("1d").is_ok());
        assert!(parse_time_index_granularity("1x").is_err());
        assert!(parse_time_index_granularity("bogus").is_err());
    }

    #[test]
    fn shell_query_parses_flags_and_sql() -> TestResult<()> {
        let (sql, opts) = parse_sql_command(
            "--max-rows 0 --format jsonl --output \"out.jsonl\" --timing SELECT \"my table\" FROM t",
            10,
            false,
            true,
        )?;

        assert_eq!(opts.max_rows, 0);
        assert!(matches!(opts.format, OutputFormat::Jsonl));
        assert_eq!(opts.output, Some(PathBuf::from("out.jsonl")));
        assert!(opts.timing);
        assert!(!opts.explain);
        assert_eq!(sql, "SELECT \"my table\" FROM t");

        Ok(())
    }

    #[test]
    fn shell_query_supports_double_dash_separator() -> TestResult<()> {
        let (sql, _opts) = parse_sql_command(
            "--max-rows=1 -- SELECT --not-a-flag FROM t",
            10,
            false,
            true,
        )?;
        assert_eq!(sql, "SELECT --not-a-flag FROM t");
        Ok(())
    }

    #[test]
    fn shell_query_accepts_explain_flag() -> TestResult<()> {
        let (sql, opts) = parse_sql_command("--explain SELECT 1", 10, false, true)?;
        assert!(opts.explain);
        assert_eq!(sql, "SELECT 1");
        Ok(())
    }

    #[test]
    fn shell_explain_rejects_explain_flag() -> TestResult<()> {
        let err = parse_sql_command("--explain SELECT 1", 1000, false, false).unwrap_err();
        assert!(err.contains("unknown flag"));
        Ok(())
    }

    #[test]
    fn status_line_right_aligns_when_space_allows() -> TestResult {
        let (mut ctx, _tmp) = make_status_ctx()?;
        ctx.alias = Some("alias".to_string());
        ctx.timing = true;
        ctx.pager = true;
        ctx.last_status = Some(StatusInfo {
            label: "query".to_string(),
            elapsed: Some(Duration::from_millis(12)),
            timestamp: Local::now(),
        });

        let line = render_status_line(&ctx, 80, false);
        assert!(line.contains("alias"));
        assert!(line.contains("[timing,pager]"));
        assert!(line.contains("[query | 12ms"));
        assert!(line.len() <= 80);
        assert!(line.ends_with(']'));
        Ok(())
    }

    #[test]
    fn status_line_omits_right_block_without_status() -> TestResult {
        let (mut ctx, _tmp) = make_status_ctx()?;
        ctx.alias = Some("alias".to_string());

        let line = render_status_line(&ctx, 40, false);
        assert!(line.contains("alias"));
        assert!(!line.contains('['));
        Ok(())
    }

    #[test]
    fn status_line_no_color_has_no_ansi() -> TestResult {
        let (mut ctx, _tmp) = make_status_ctx()?;
        ctx.last_status = Some(StatusInfo {
            label: "refresh".to_string(),
            elapsed: Some(Duration::from_millis(5)),
            timestamp: Local::now(),
        });

        let line = render_status_line(&ctx, 60, false);
        assert!(!line.contains('\u{1b}'));
        Ok(())
    }

    #[test]
    fn format_elapsed_formats_ms_and_seconds() {
        assert_eq!(format_elapsed(Duration::from_millis(950)), "950ms");
        assert_eq!(format_elapsed(Duration::from_millis(1500)), "1.50s");
    }

    #[test]
    fn query_elapsed_prefers_result_elapsed() {
        let result = Ok(crate::query::QueryResult {
            columns: vec![],
            preview_rows: vec![],
            total_rows: 0,
            elapsed: Some(Duration::from_millis(7)),
        });
        let elapsed = query_elapsed(&result, Instant::now());
        assert_eq!(elapsed, Duration::from_millis(7));
    }

    #[test]
    fn query_elapsed_uses_run_start_when_missing() {
        let result = Ok(crate::query::QueryResult {
            columns: vec![],
            preview_rows: vec![],
            total_rows: 0,
            elapsed: None,
        });
        let start = Instant::now();
        std::thread::sleep(Duration::from_millis(5));
        let elapsed = query_elapsed(&result, start);
        assert!(elapsed >= Duration::from_millis(5));
    }
    #[test]
    fn shell_query_preserves_unicode_tokens() -> TestResult<()> {
        let (sql, opts) =
            parse_sql_command("--output café.jsonl SELECT café FROM t", 10, false, true)?;
        assert_eq!(opts.output, Some(PathBuf::from("café.jsonl")));
        assert_eq!(sql, "SELECT café FROM t");
        Ok(())
    }

    #[test]
    fn shell_query_preserves_unicode_in_quoted_tokens() -> TestResult<()> {
        let (sql, opts) = parse_sql_command(
            "--output \"mañana-Δ.jsonl\" SELECT 'naïve' AS note FROM \"tést\"",
            10,
            false,
            true,
        )?;
        assert_eq!(opts.output, Some(PathBuf::from("mañana-Δ.jsonl")));
        assert_eq!(sql, "SELECT 'naïve' AS note FROM \"tést\"");
        Ok(())
    }
}
