use crate::decoder::Decoder;
use crate::type_mapping::validate_native_type;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{ChangeTransaction, Source, SourceCursor, V04Transaction, ValidatedTransaction};
use mysql_common::packets::Sid;
use mysql_driver::binlog::events::{Event, EventData};
use mysql_driver::{BinlogDumpFlags, BinlogRequest, Conn, OptsBuilder, Row, prelude::Queryable};
use std::{
    fs::{File, OpenOptions},
    io::{self, BufWriter, Write},
    path::PathBuf,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Debug, Clone)]
pub struct BinlogPosition {
    pub file: String,
    pub position: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinlogStartMode {
    Auto,
    Gtid,
    Position,
}

impl BinlogStartMode {
    pub fn label(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Gtid => "gtid",
            Self::Position => "position",
        }
    }
}

/// Explicit configuration; this library never reads process environment variables.
pub struct BinlogConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub server_id: u32,
    pub start_mode: BinlogStartMode,
    pub start: Option<BinlogPosition>,
    pub gtid_set: Option<String>,
    /// Last verified binlog position paired with a historical GTID checkpoint.
    pub schema_history_start: Option<BinlogPosition>,
    pub non_blocking: bool,
    /// Protocol event limit; a partial final transaction is an error.
    pub max_events: Option<usize>,
    /// Maximum history events inspected while proving schema metadata at startup or DDL.
    pub max_schema_history_scan_events: usize,
    /// Optional local append-only log of raw Replication Protocol events.
    pub binlog_log_path: Option<PathBuf>,
    /// Cancellation discards a buffered, uncommitted transaction. Resume from the caller's checkpoint.
    pub stop: Option<Arc<AtomicBool>>,
    /// Fail closed on schema/statement events when used by a row-only replication worker.
    pub reject_statements: bool,
    /// Only decode these tables. Empty means unrestricted capture for the CLI.
    pub tables: Vec<(String, String)>,
}
impl BinlogConfig {
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: password.into(),
            server_id: 2_000_000_u32.saturating_add(std::process::id()),
            start_mode: BinlogStartMode::Auto,
            start: None,
            gtid_set: None,
            schema_history_start: None,
            non_blocking: false,
            max_events: None,
            max_schema_history_scan_events: DEFAULT_MAX_SCHEMA_HISTORY_SCAN_EVENTS,
            binlog_log_path: None,
            stop: None,
            reject_statements: true,
            tables: Vec::new(),
        }
    }
}

/// Blocking iterator of complete committed transactions. Errors end the stream.
/// Protocol controls and DDL are not emitted by this row-only capture iteration.
pub struct BinlogStream {
    native: mysql_driver::BinlogStream,
    decoder: Decoder,
    source: Source,
    start: BinlogPosition,
    start_mode: BinlogStartMode,
    count: usize,
    max_events: Option<usize>,
    raw_log: Option<BufWriter<File>>,
    raw_file: String,
    raw_position: u64,
    ended: bool,
    stop: Option<Arc<AtomicBool>>,
    start_gtid_set: Option<String>,
}
impl BinlogStream {
    pub fn start_gtid_set(&self) -> Option<&str> {
        self.start_gtid_set.as_deref()
    }
    pub fn source(&self) -> &Source {
        &self.source
    }
    pub fn start_position(&self) -> &BinlogPosition {
        &self.start
    }
    pub fn start_mode(&self) -> BinlogStartMode {
        self.start_mode
    }
    pub fn protocol_events(&self) -> usize {
        self.count
    }
}
impl Iterator for BinlogStream {
    type Item = io::Result<ChangeTransaction>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        loop {
            if self
                .stop
                .as_ref()
                .is_some_and(|stop| stop.load(Ordering::Acquire))
            {
                self.ended = true;
                return None;
            }
            if self.max_events.is_some_and(|limit| self.count >= limit) {
                self.ended = true;
                return self.decoder.ensure_complete().err().map(Err);
            }
            match self.native.next() {
                None => {
                    self.ended = true;
                    return self.decoder.ensure_complete().err().map(Err);
                }
                Some(Err(error)) => {
                    self.ended = true;
                    if self
                        .stop
                        .as_ref()
                        .is_some_and(|stop| stop.load(Ordering::Acquire))
                    {
                        return None;
                    }
                    return Some(Err(io::Error::other(error)));
                }
                Some(Ok(event)) => {
                    self.count += 1;
                    if let Err(error) = self.log_raw_event(&event) {
                        self.ended = true;
                        return Some(Err(error));
                    }
                    match self.decoder.decode(&event) {
                        Ok(Some(tx)) if tx.changes.is_empty() => return Some(Ok(tx)),
                        Ok(Some(tx)) => match validate_change_event(tx) {
                            Ok(validated) => return Some(Ok(validated.transaction().clone())),
                            Err(error) => {
                                self.ended = true;
                                return Some(Err(error));
                            }
                        },
                        Ok(None) => {}
                        Err(error) => {
                            self.ended = true;
                            return Some(Err(error));
                        }
                    }
                }
            }
        }
    }
}

/// Validate one decoded MySQL transaction at the SourceAdapter boundary.
pub fn validate_change_event(tx: ChangeTransaction) -> io::Result<ValidatedTransaction> {
    let validated = change_event::validate(tx).map_err(io::Error::other)?;
    mysql_source_contract::validate_source(&validated, mysql_source_contract::MysqlVersion::V57)
        .map_err(io::Error::other)?;
    for column in validated
        .transaction()
        .changes
        .iter()
        .flat_map(|change| change.before.iter().chain(change.after.iter()))
        .flatten()
    {
        validate_native_type(&column.native_type).map_err(io::Error::other)?;
    }
    Ok(validated)
}

impl BinlogStream {
    /// Return the next non-empty, fully validated v0.3 transaction.
    pub fn next_change_event(&mut self) -> io::Result<Option<ValidatedTransaction>> {
        loop {
            match self.next() {
                None => return Ok(None),
                Some(Err(error)) => return Err(error),
                Some(Ok(transaction)) if transaction.changes.is_empty() => continue,
                Some(Ok(transaction)) => return validate_change_event(transaction).map(Some),
            }
        }
    }
}

impl change_event::SourceAdapter for BinlogStream {
    type Error = io::Error;

    fn next_transaction(&mut self) -> io::Result<Option<ValidatedTransaction>> {
        self.next_change_event()
    }
}
impl change_event::V04SourceAdapter for BinlogStream {
    fn next_v04_transaction(&mut self) -> io::Result<Option<V04Transaction>> {
        self.next_change_event()?
            .map(|transaction| self.decoder.v04_transaction(transaction))
            .transpose()
    }
}
impl std::iter::FusedIterator for BinlogStream {}

impl BinlogStream {
    fn log_raw_event(&mut self, event: &Event) -> io::Result<()> {
        let header = event.header();
        let event_type = header
            .event_type()
            .map(|value| format!("{value:?}"))
            .unwrap_or_else(|error| format!("UNKNOWN_EVENT({})", error.0));
        let rotation = match event.read_data() {
            Ok(Some(EventData::RotateEvent(rotate))) => {
                Some((rotate.name().into_owned(), rotate.position()))
            }
            _ => None,
        };
        let event_position = rotation.as_ref().map_or(self.raw_position, |_| 0);
        let next_position = rotation
            .as_ref()
            .map_or(u64::from(header.log_pos()), |(_, position)| *position);
        if let Some(log) = self.raw_log.as_mut() {
            writeln!(
                log,
                "[{sequence:06}] file={file} event_position={event_position} next_position={next_position} timestamp={timestamp} type={event_type} server_id={server_id} event_size={event_size} flags=0x{flags:04X} payload_bytes={payload_bytes}",
                sequence = self.count,
                file = self.raw_file,
                event_position = event_position,
                next_position = next_position,
                timestamp = header.timestamp(),
                server_id = header.server_id(),
                event_size = header.event_size(),
                flags = header.flags_raw(),
                payload_bytes = event.data().len(),
            )?;
            log.flush()?;
        }
        if let Some((file, position)) = rotation {
            self.raw_file = file;
            self.raw_position = position;
        } else {
            self.raw_position = u64::from(header.log_pos());
        }
        Ok(())
    }
}

/// Only metadata queries and replication-session setup are executed on the source.
pub fn binlog(config: BinlogConfig) -> io::Result<BinlogStream> {
    if config.server_id == 0
        || config.max_events == Some(0)
        || config.max_schema_history_scan_events == 0
    {
        return Err(io::Error::other(
            "server_id, max_events, and max_schema_history_scan_events must be greater than zero",
        ));
    }
    if config
        .start
        .as_ref()
        .is_some_and(|p| p.file.is_empty() || p.position < 4 || p.position > u32::MAX as u64)
    {
        return Err(io::Error::other("invalid binlog file/position"));
    }
    if config
        .schema_history_start
        .as_ref()
        .is_some_and(|p| p.file.is_empty() || p.position < 4 || p.position > u32::MAX as u64)
    {
        return Err(io::Error::other(
            "invalid schema-history binlog file/position",
        ));
    }
    if config.start.is_some() && config.gtid_set.is_some() {
        return Err(io::Error::other(
            "binlog position and GTID set are mutually exclusive",
        ));
    }
    if config.start_mode == BinlogStartMode::Gtid && config.start.is_some() {
        return Err(io::Error::other(
            "GTID start mode cannot be combined with binlog file/position",
        ));
    }
    if config.start_mode == BinlogStartMode::Position && config.gtid_set.is_some() {
        return Err(io::Error::other(
            "position start mode cannot be combined with a GTID set",
        ));
    }
    let opts = OptsBuilder::new()
        .ip_or_hostname(Some(config.host.clone()))
        .tcp_port(config.port)
        .user(Some(config.user))
        .pass(Some(config.password))
        .tcp_connect_timeout(Some(Duration::from_secs(10)))
        .read_timeout(Some(Duration::from_secs(30)))
        .write_timeout(Some(Duration::from_secs(10)));
    let mut conn = Conn::new(opts.clone()).map_err(|e| {
        io::Error::other(format!(
            "could not connect to MySQL at {}:{}: {e}",
            config.host, config.port
        ))
    })?;
    let (version, log_bin, format, image, server_uuid): (String, u8, String, String, String) = conn
        .query_first(
            "SELECT VERSION(), @@GLOBAL.log_bin, @@GLOBAL.binlog_format,
            @@GLOBAL.binlog_row_image, @@GLOBAL.server_uuid",
        )
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("source preflight returned no row"))?;
    if !version.starts_with("5.7.") {
        return Err(io::Error::other(format!(
            "mysql_5_7 requires MySQL 5.7; source is {version}"
        )));
    }
    if log_bin != 1 || format != "ROW" || image != "FULL" {
        return Err(io::Error::other(
            "mysql_5_7 requires log_bin=ON, binlog_format=ROW, binlog_row_image=FULL",
        ));
    }
    let status = "SHOW MASTER STATUS";
    let (file, position, _, _, executed_gtids): (String, u64, String, String, String) = conn
        .query_first(status)
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("SHOW MASTER STATUS returned no binlog"))?;
    let current_position = BinlogPosition { file, position };
    let gtid_mode: String = conn
        .query_first("SELECT @@GLOBAL.GTID_MODE")
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("GTID preflight returned no row"))?;
    let schema_snapshot_cursor = current_position.clone();
    let (start_mode, start, sids) = resolve_start(
        config.start_mode,
        config.start,
        config.gtid_set.as_deref(),
        current_position,
        &gtid_mode,
        &executed_gtids,
    )?;
    let historical_gtid_start = config
        .gtid_set
        .as_deref()
        .is_some_and(|set| normalize_gtid_set(set) != normalize_gtid_set(&executed_gtids));
    let start_gtid_set = (start_mode == BinlogStartMode::Gtid)
        .then(|| config.gtid_set.clone().unwrap_or(executed_gtids.clone()));
    let metadata = Conn::new(opts).map_err(io::Error::other)?;
    let mut raw_log = config
        .binlog_log_path
        .map(|path| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map(BufWriter::new)
        })
        .transpose()?;
    if let Some(log) = raw_log.as_mut() {
        writeln!(
            log,
            "# stream_start mode={} file={} position={} source_version={} server_uuid={}",
            start_mode.label(),
            start.file,
            start.position,
            version,
            server_uuid
        )?;
        log.flush()?;
    }
    conn.query_drop("SET SESSION time_zone = '+00:00'")
        .map_err(io::Error::other)?;
    conn.query_drop("SET @master_heartbeat_period = 1000000000")
        .map_err(io::Error::other)?;
    let mut request = BinlogRequest::new(config.server_id)
        .with_filename(start.file.as_bytes().to_vec())
        .with_pos(start.position);
    if start_mode == BinlogStartMode::Gtid {
        request = request
            .with_filename(Vec::new())
            .with_pos(4u64)
            .with_use_gtid(true)
            .with_sids(sids);
    }
    if config.non_blocking {
        request = request.with_flags(BinlogDumpFlags::BINLOG_DUMP_NON_BLOCK);
    }
    let native = conn.get_binlog_stream(request).map_err(io::Error::other)?;
    let source = Source {
        kind: "mysql".into(),
        version: version.clone(),
        id: server_uuid.clone(),
    };
    let mut decoder = Decoder::new(start.file.clone(), metadata, version, server_uuid)?;
    decoder.reject_statements = config.reject_statements;
    decoder.max_schema_history_scan_events = config.max_schema_history_scan_events;
    decoder.configure_capture_tables(config.tables)?;
    let bootstrap_cursor = current_binlog_position(decoder.metadata_mut(), status)?;
    let capture_tables = decoder.capture_tables.clone();
    if start_mode == BinlogStartMode::Position {
        reject_unverifiable_schema_backlog(
            decoder.metadata_mut(),
            &start,
            &bootstrap_cursor,
            &capture_tables,
            config.max_schema_history_scan_events,
        )?;
    } else if let Some(history_start) = config.schema_history_start.as_ref() {
        reject_unverifiable_schema_backlog(
            decoder.metadata_mut(),
            history_start,
            &bootstrap_cursor,
            &capture_tables,
            config.max_schema_history_scan_events,
        )?;
    } else if historical_gtid_start {
        return Err(io::Error::other(
            "historical GTID start requires schema_history_start to verify schema history",
        ));
    } else {
        // ON_PERMISSIVE can write anonymous transactions without changing
        // GTID_EXECUTED. Check the position interval around the catalog
        // snapshot so those DDL commits cannot escape the history guard.
        reject_unverifiable_schema_backlog(
            decoder.metadata_mut(),
            &schema_snapshot_cursor,
            &bootstrap_cursor,
            &capture_tables,
            config.max_schema_history_scan_events,
        )?;
    }
    Ok(BinlogStream {
        native,
        decoder,
        source,
        start: start.clone(),
        start_mode,
        count: 0,
        max_events: config.max_events,
        raw_log,
        raw_file: start.file.clone(),
        raw_position: start.position,
        ended: false,
        stop: config.stop,
        start_gtid_set,
    })
}

pub(crate) fn current_binlog_position(
    conn: &mut Conn,
    status_statement: &str,
) -> io::Result<BinlogPosition> {
    let (file, position, _, _, _): (String, u64, String, String, String) = conn
        .query_first(status_statement)
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("binlog status returned no current position"))?;
    Ok(BinlogPosition { file, position })
}

pub(crate) const DEFAULT_MAX_SCHEMA_HISTORY_SCAN_EVENTS: usize = 100_000;

/// A live INFORMATION_SCHEMA snapshot cannot describe an earlier TABLE_MAP if
/// DDL occurred between the requested cursor and decoder initialization. Scan
/// that finite backlog before yielding any rows and fail closed on matching DDL.
pub(crate) fn reject_unverifiable_schema_backlog(
    conn: &mut Conn,
    start: &BinlogPosition,
    end: &BinlogPosition,
    tables: &[(String, String)],
    max_events: usize,
) -> io::Result<()> {
    if start.file == end.file && start.position == end.position {
        return Ok(());
    }
    if start.file == end.file && start.position > end.position {
        return Err(io::Error::other(
            "requested binlog cursor is ahead of the source",
        ));
    }
    let log_rows: Vec<Row> = conn.query("SHOW BINARY LOGS").map_err(io::Error::other)?;
    let files = log_rows
        .iter()
        .map(|row| {
            row.get::<String, usize>(0)
                .ok_or_else(|| io::Error::other("SHOW BINARY LOGS returned an invalid file name"))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let start_index = files
        .iter()
        .position(|file| file == &start.file)
        .ok_or_else(|| io::Error::other("requested binlog file is no longer available"))?;
    let end_index = files
        .iter()
        .position(|file| file == &end.file)
        .ok_or_else(|| io::Error::other("current binlog file is missing from SHOW BINARY LOGS"))?;
    if start_index > end_index || (start_index == end_index && start.position > end.position) {
        return Err(io::Error::other(
            "requested binlog cursor is ahead of the source",
        ));
    }

    let mut scanned_events = 0usize;
    for (index, file) in files
        .iter()
        .enumerate()
        .take(end_index + 1)
        .skip(start_index)
    {
        let mut from = if index == start_index {
            start.position
        } else {
            4
        };
        let file_limit = if index == end_index {
            end.position
        } else {
            u64::MAX
        };
        loop {
            if from >= file_limit {
                break;
            }
            let escaped_file = file.replace('\'', "''");
            let statement =
                format!("SHOW BINLOG EVENTS IN '{escaped_file}' FROM {from} LIMIT 1000");
            let rows: Vec<Row> = conn.query(statement).map_err(io::Error::other)?;
            if rows.is_empty() {
                break;
            }
            let mut next_from = from;
            let mut reached_limit = false;
            for row in &rows {
                let event_position = row.get::<u64, usize>(1).ok_or_else(|| {
                    io::Error::other("SHOW BINLOG EVENTS returned an invalid position")
                })?;
                let event_type = row.get::<String, usize>(2).ok_or_else(|| {
                    io::Error::other("SHOW BINLOG EVENTS returned an invalid event type")
                })?;
                let event_end = row.get::<u64, usize>(4).ok_or_else(|| {
                    io::Error::other("SHOW BINLOG EVENTS returned an invalid end position")
                })?;
                if event_position >= file_limit || event_end > file_limit {
                    reached_limit = true;
                    break;
                }
                scanned_events = scanned_events.checked_add(1).ok_or_else(|| {
                    io::Error::other("schema-history scan event count overflowed")
                })?;
                if scanned_events > max_events {
                    return Err(io::Error::other(format!(
                        "cannot verify schema history within {max_events} binlog events; increase max_schema_history_scan_events or resume from a later verified checkpoint"
                    )));
                }
                if event_type.eq_ignore_ascii_case("Query") {
                    let query = row.get::<String, usize>(5).ok_or_else(|| {
                        io::Error::other(
                            "SHOW BINLOG EVENTS returned a Query event without readable SQL; refusing to verify schema history",
                        )
                    })?;
                    if query_may_change_captured_schema(&query, tables) {
                        return Err(io::Error::other(format!(
                            "schema DDL exists after binlog cursor {}:{} and before the catalog snapshot; refusing to bind rows to an unverifiable definition",
                            start.file, start.position
                        )));
                    }
                }
                next_from = event_end;
            }
            if reached_limit || rows.len() < 1000 || next_from <= from {
                break;
            }
            from = next_from;
        }
    }
    Ok(())
}

pub(crate) fn query_may_change_captured_schema(query: &str, tables: &[(String, String)]) -> bool {
    query_may_change_captured_schema_with_schema(query, tables, None)
}

pub(crate) fn query_starts_with_schema_ddl(query: &str) -> bool {
    let bytes = query.as_bytes();
    let mut statement_start = 0;
    let mut cursor = 0;
    let mut quote = None;

    while cursor < bytes.len() {
        let byte = bytes[cursor];
        if let Some(delimiter) = quote {
            if byte == b'\\' {
                cursor = (cursor + 2).min(bytes.len());
                continue;
            }
            if byte == delimiter {
                if bytes.get(cursor + 1) == Some(&delimiter) {
                    cursor += 2;
                    continue;
                }
                quote = None;
            }
            cursor += 1;
            continue;
        }

        match byte {
            b'\'' | b'"' | b'`' => {
                quote = Some(byte);
                cursor += 1;
            }
            b'/' if bytes.get(cursor + 1) == Some(&b'*') => {
                let comment = &query[cursor + 2..];
                let Some(end) = comment.find("*/") else {
                    return false;
                };
                cursor += end + 4;
            }
            b'#' => cursor = line_comment_end(bytes, cursor + 1),
            b'-' if bytes.get(cursor + 1) == Some(&b'-')
                && bytes
                    .get(cursor + 2)
                    .is_some_and(|next| next.is_ascii_whitespace() || next.is_ascii_control()) =>
            {
                cursor = line_comment_end(bytes, cursor + 2);
            }
            b';' => {
                if statement_starts_with_schema_ddl(&query[statement_start..cursor]) {
                    return true;
                }
                statement_start = cursor + 1;
                cursor += 1;
            }
            _ => cursor += 1,
        }
    }

    statement_starts_with_schema_ddl(&query[statement_start..])
}

fn line_comment_end(bytes: &[u8], mut cursor: usize) -> usize {
    while cursor < bytes.len() && bytes[cursor] != b'\n' {
        cursor += 1;
    }
    cursor
}

fn statement_starts_with_schema_ddl(statement: &str) -> bool {
    let mut remaining = statement.trim_start();
    loop {
        if let Some(after_open) = remaining.strip_prefix("/*") {
            let Some(end) = after_open.find("*/") else {
                return false;
            };
            let comment = &after_open[..end];
            if let Some(executable) = comment.strip_prefix('!') {
                let executable = executable
                    .trim_start_matches(|character: char| character.is_ascii_digit())
                    .trim_start();
                if first_word_is_schema_ddl(executable) {
                    return true;
                }
                if query_starts_with_schema_ddl(executable) {
                    return true;
                }
            }
            remaining = after_open[end + 2..].trim_start();
            continue;
        }

        if let Some(after_hash) = remaining.strip_prefix('#') {
            remaining = after_hash
                .find('\n')
                .map(|end| &after_hash[end + 1..])
                .unwrap_or_default()
                .trim_start();
            continue;
        }

        if remaining.starts_with("--")
            && remaining
                .as_bytes()
                .get(2)
                .is_some_and(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            remaining = remaining[2..]
                .find('\n')
                .map(|end| &remaining[2 + end + 1..])
                .unwrap_or_default()
                .trim_start();
            continue;
        }

        return first_word_is_schema_ddl(remaining);
    }
}

fn first_word_is_schema_ddl(statement: &str) -> bool {
    let end = statement
        .find(|character: char| !character.is_ascii_alphabetic())
        .unwrap_or(statement.len());
    matches!(
        statement[..end].to_ascii_lowercase().as_str(),
        "alter" | "create" | "drop" | "rename" | "truncate"
    )
}

pub(crate) fn query_may_change_captured_schema_with_schema(
    query: &str,
    tables: &[(String, String)],
    event_schema: Option<&str>,
) -> bool {
    if query.trim().is_empty() {
        return true;
    }
    let mut default_schema = event_schema
        .filter(|schema| !schema.is_empty())
        .map(str::to_ascii_lowercase);
    for part in query
        .split(';')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        let normalized = normalize_sql_identifiers(part);
        if let Some(schema) = normalized.strip_prefix("use ") {
            default_schema = Some(schema.trim().to_owned());
            continue;
        }

        if is_query_control_statement(&normalized) {
            continue;
        }
        if tables.is_empty() {
            return true;
        }

        let selected_schemas = tables
            .iter()
            .map(|(schema, _)| schema.to_ascii_lowercase())
            .collect::<std::collections::HashSet<_>>();
        if selected_schemas
            .iter()
            .any(|schema| mentions_qualified_schema(&normalized, schema))
            || mentions_selected_database(&normalized, &selected_schemas)
        {
            return true;
        }

        let statement_is_schema_ddl = ["alter ", "create ", "drop ", "rename ", "truncate "]
            .iter()
            .any(|prefix| normalized.starts_with(prefix));
        if !statement_is_schema_ddl {
            // Query events outside the explicitly safe session/transaction
            // controls may contain schema changes the lightweight matcher
            // does not understand. Fail closed when their schema is unknown.
            if default_schema.is_none() {
                return true;
            }
        }

        if let Some(schema) = &default_schema {
            if selected_schemas.contains(schema) {
                return true;
            }
        } else if !has_qualified_identifier(&normalized) {
            // Without an explicit schema or Query event default database,
            // an unqualified statement could affect any selected table.
            return true;
        }
    }
    false
}

fn is_query_control_statement(statement: &str) -> bool {
    statement == "begin"
        || statement.starts_with("begin ")
        || statement == "start transaction"
        || statement.starts_with("start transaction ")
        || statement == "commit"
        || statement.starts_with("commit ")
        || statement == "rollback"
        || statement.starts_with("rollback ")
        || statement == "set"
        || statement.starts_with("set ")
        || statement.starts_with("xa ")
        || statement.starts_with("savepoint ")
        || statement.starts_with("release savepoint ")
}

fn mentions_qualified_schema(statement: &str, schema: &str) -> bool {
    let needle = format!("{schema}.");
    statement.match_indices(&needle).any(|(index, _)| {
        index == 0
            || statement[..index]
                .chars()
                .next_back()
                .is_some_and(|character| {
                    !character.is_ascii_alphanumeric() && character != '_' && character != '$'
                })
    })
}

fn mentions_selected_database(
    statement: &str,
    selected_schemas: &std::collections::HashSet<String>,
) -> bool {
    [
        "create database ",
        "alter database ",
        "drop database ",
        "create schema ",
        "alter schema ",
        "drop schema ",
    ]
    .iter()
    .filter_map(|prefix| statement.strip_prefix(prefix))
    .any(|database| {
        let database = database
            .strip_prefix("if not exists ")
            .or_else(|| database.strip_prefix("if exists "))
            .unwrap_or(database)
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .trim_matches(['`', '"']);
        selected_schemas.contains(database)
    })
}

pub(crate) fn position_from_cursor(cursor: &SourceCursor) -> io::Result<BinlogPosition> {
    if cursor.format != "mysql.binlog.file-position.v1" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported MySQL source cursor format",
        ));
    }
    let raw = URL_SAFE_NO_PAD.decode(&cursor.value).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid MySQL cursor: {error}"),
        )
    })?;
    let separator = raw.iter().position(|byte| *byte == 0).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "MySQL cursor has no file separator",
        )
    })?;
    if raw.len() != separator + 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MySQL cursor has an invalid position payload",
        ));
    }
    let file = String::from_utf8(raw[..separator].to_vec()).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid MySQL binlog name: {error}"),
        )
    })?;
    let mut position_bytes = [0_u8; 4];
    position_bytes.copy_from_slice(&raw[separator + 1..]);
    let position = u32::from_be_bytes(position_bytes);
    if file.is_empty() || position < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MySQL cursor has an invalid file or position",
        ));
    }
    Ok(BinlogPosition {
        file,
        position: u64::from(position),
    })
}

fn has_qualified_identifier(statement: &str) -> bool {
    let characters = statement.chars().collect::<Vec<_>>();
    characters.windows(3).any(|window| {
        window[1] == '.'
            && (window[0].is_ascii_alphabetic() || window[0] == '_' || window[0] == '$')
            && (window[2].is_ascii_alphabetic() || window[2] == '_' || window[2] == '$')
    })
}

fn normalize_sql_identifiers(value: &str) -> String {
    value.replace(['`', '"'], "").to_ascii_lowercase()
}

fn normalize_gtid_set(value: &str) -> String {
    value
        .split(',')
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(",")
}

fn resolve_start(
    requested_mode: BinlogStartMode,
    requested_position: Option<BinlogPosition>,
    requested_gtid: Option<&str>,
    current_position: BinlogPosition,
    gtid_mode: &str,
    executed_gtids: &str,
) -> io::Result<(BinlogStartMode, BinlogPosition, Vec<Sid<'static>>)> {
    match requested_mode {
        BinlogStartMode::Position => Ok((
            BinlogStartMode::Position,
            requested_position.unwrap_or(current_position),
            Vec::new(),
        )),
        BinlogStartMode::Gtid => {
            if !gtid_mode_enabled(gtid_mode) {
                return Err(io::Error::other(format!(
                    "GTID start requested but source GTID_MODE={gtid_mode}"
                )));
            }
            let value = requested_gtid.unwrap_or(executed_gtids);
            let sids = parse_gtid_set(value)?;
            Ok((BinlogStartMode::Gtid, current_position, sids))
        }
        BinlogStartMode::Auto => {
            if let Some(position) = requested_position {
                return Ok((BinlogStartMode::Position, position, Vec::new()));
            }
            if gtid_mode_enabled(gtid_mode) {
                let value = requested_gtid.unwrap_or(executed_gtids);
                let sids = parse_gtid_set(value)?;
                return Ok((BinlogStartMode::Gtid, current_position, sids));
            }
            Ok((BinlogStartMode::Position, current_position, Vec::new()))
        }
    }
}

fn gtid_mode_enabled(value: &str) -> bool {
    value.eq_ignore_ascii_case("ON") || value.eq_ignore_ascii_case("ON_PERMISSIVE")
}

fn parse_gtid_set(value: &str) -> io::Result<Vec<Sid<'static>>> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(str::trim)
        .filter(|sid| !sid.is_empty())
        .map(|sid| {
            Sid::from_str(sid).map_err(|error| {
                io::Error::other(format!("invalid GTID set entry {sid:?}: {error}"))
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current_position() -> BinlogPosition {
        BinlogPosition {
            file: "mysql-bin.000001".into(),
            position: 123,
        }
    }

    #[test]
    fn auto_prefers_gtid_when_enabled() {
        let (mode, position, sids) = resolve_start(
            BinlogStartMode::Auto,
            None,
            None,
            current_position(),
            "ON",
            "430c326c-ab91-11f1-a23b-0242ac160004:1-10",
        )
        .unwrap();
        assert_eq!(mode, BinlogStartMode::Gtid);
        assert_eq!(position.position, 123);
        assert_eq!(sids.len(), 1);
    }

    #[test]
    fn auto_falls_back_to_position_when_gtid_is_disabled() {
        let (mode, _, sids) = resolve_start(
            BinlogStartMode::Auto,
            None,
            None,
            current_position(),
            "OFF",
            "430c326c-ab91-11f1-a23b-0242ac160004:1-10",
        )
        .unwrap();
        assert_eq!(mode, BinlogStartMode::Position);
        assert!(sids.is_empty());
    }

    #[test]
    fn explicit_gtid_rejects_disabled_source() {
        let error = resolve_start(
            BinlogStartMode::Gtid,
            None,
            Some("430c326c-ab91-11f1-a23b-0242ac160004:1"),
            current_position(),
            "OFF",
            "",
        )
        .unwrap_err();
        assert!(error.to_string().contains("GTID_MODE=OFF"));
    }

    #[test]
    fn schema_ddl_detection_skips_leading_mysql_comments() {
        assert!(query_starts_with_schema_ddl(
            "/* migration */ ALTER TABLE CDC_test.items MODIFY value INT UNSIGNED"
        ));
        assert!(query_starts_with_schema_ddl(
            "/* migration; ticket 76 */ ALTER TABLE CDC_test.items MODIFY value INT UNSIGNED"
        ));
        assert!(query_starts_with_schema_ddl(
            "-- generated migration\nALTER TABLE CDC_test.items ADD COLUMN x INT"
        ));
        assert!(query_starts_with_schema_ddl(
            "# generated migration\nALTER TABLE CDC_test.items ADD COLUMN x INT"
        ));
        assert!(query_starts_with_schema_ddl(
            "/*!50700 ALTER TABLE CDC_test.items ADD COLUMN x INT */"
        ));
        assert!(query_starts_with_schema_ddl(
            "/*!50700 SET @migration=1; ALTER TABLE CDC_test.items ADD COLUMN x INT */"
        ));
        assert!(query_starts_with_schema_ddl(
            "USE other; /* migration */ DROP SCHEMA CDC_test"
        ));
        assert!(!query_starts_with_schema_ddl(
            "/* migration */ INSERT INTO CDC_test.items VALUES (1)"
        ));
        assert!(!query_starts_with_schema_ddl(
            "INSERT INTO CDC_test.items VALUES ('value; ALTER TABLE CDC_test.items')"
        ));
    }

    #[test]
    fn historical_ddl_in_selected_schema_is_rejected() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(query_may_change_captured_schema(
            "use `CDC_test`; ALTER TABLE `items` MODIFY `value` INT UNSIGNED",
            &tables
        ));
        assert!(query_may_change_captured_schema(
            "ALTER TABLE `CDC_test`.`items` MODIFY `value` INT UNSIGNED",
            &tables
        ));
        assert!(query_may_change_captured_schema(
            "USE other; ALTER TABLE CDC_test.items MODIFY value INT UNSIGNED",
            &tables
        ));
        assert!(query_may_change_captured_schema(
            "USE other; DROP SCHEMA CDC_test",
            &tables
        ));
    }

    #[test]
    fn ddl_in_unselected_schema_does_not_block_table_capture() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(!query_may_change_captured_schema(
            "use `other`; ALTER TABLE `unrelated` ADD COLUMN `x` INT",
            &tables
        ));
    }

    #[test]
    fn unqualified_ddl_without_default_schema_is_rejected_conservatively() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(query_may_change_captured_schema(
            "ALTER TABLE items ADD COLUMN x INT",
            &tables
        ));
    }

    #[test]
    fn index_changes_in_selected_schema_are_treated_as_ddl() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(query_may_change_captured_schema(
            "use CDC_test; CREATE UNIQUE INDEX uq_items ON items (value)",
            &tables
        ));
        assert!(query_may_change_captured_schema(
            "use CDC_test; DROP INDEX uq_items ON items",
            &tables
        ));
    }

    #[test]
    fn unknown_query_events_fail_closed_when_schema_is_unverifiable() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(query_may_change_captured_schema("", &tables));
        assert!(query_may_change_captured_schema(
            "ALTER TABLE items ADD COLUMN v DECIMAL DEFAULT 0.5",
            &tables
        ));
        assert!(query_may_change_captured_schema(
            "SOME FUTURE DDL items",
            &tables
        ));
        assert!(!query_may_change_captured_schema(
            "USE other; ALTER TABLE items ADD COLUMN v INT",
            &tables
        ));
        assert!(!query_may_change_captured_schema(
            "USE CDC_test; BEGIN; SET @x = 1; COMMIT",
            &tables
        ));
    }

    #[test]
    fn query_event_schema_is_used_when_sql_is_unqualified() {
        let tables = vec![("CDC_test".to_owned(), "items".to_owned())];
        assert!(query_may_change_captured_schema_with_schema(
            "ALTER TABLE items ADD COLUMN x INT",
            &tables,
            Some("CDC_test")
        ));
        assert!(!query_may_change_captured_schema_with_schema(
            "ALTER TABLE unrelated ADD COLUMN x INT",
            &tables,
            Some("other")
        ));
    }

    #[test]
    fn source_cursor_round_trips_to_binlog_position() {
        let mut raw = b"mysql-bin.000009\0".to_vec();
        raw.extend_from_slice(&1234_u32.to_be_bytes());
        let cursor = SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: URL_SAFE_NO_PAD.encode(raw),
            display: "mysql-bin.000009:1234".into(),
        };
        let position = position_from_cursor(&cursor).unwrap();
        assert_eq!(position.file, "mysql-bin.000009");
        assert_eq!(position.position, 1234);
    }
}
