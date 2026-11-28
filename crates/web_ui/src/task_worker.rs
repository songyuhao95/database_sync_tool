//! Connects a task to the version-owned capture and atomic Sink writer APIs.
use crate::{
    Error, Result, Store,
    catalog::EndpointRole,
    registry::AdapterKind,
    registry::{ConnectorDescriptor, V04SqlPlan},
    runtime_store::{Checkpoint, Endpoint},
    tasks::TableMapping,
};
use change_event::{
    ChangeTransaction, ColumnConversionPlan, CommitResolution, Datum, SnapshotBatch,
    SnapshotBoundary, SnapshotTable, TargetApplyErrorKind, TargetCapabilityFailure,
    V04SourceAdapter, V04TargetTableProbeSet, V04Transaction, ValidatedTransaction,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io,
    sync::mpsc::{Receiver, sync_channel},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

type Stream = Box<dyn Iterator<Item = io::Result<ChangeTransaction>>>;
type V04Stream = Box<dyn Iterator<Item = io::Result<V04Transaction>> + Send>;
type SnapshotStream = Box<dyn Iterator<Item = io::Result<SnapshotBatch>>>;
type SnapshotProgress<'a> = dyn FnMut(&SnapshotBatch, u64) -> io::Result<()> + 'a;

enum PostgresqlBatch {
    V03(ChangeTransaction),
    V04(V04Transaction),
}

#[derive(Clone, Copy)]
enum PostgresqlCaptureContract {
    V03,
    V04,
}

impl PostgresqlCaptureContract {
    fn publication_suffix(self) -> &'static str {
        match self {
            Self::V03 => "demo",
            Self::V04 => "v04",
        }
    }
}

macro_rules! mysql_binlog_config {
    ($adapter:ident, $endpoint:expr, $server_id:expr, $stop:expr, $mappings:expr, $dir:expr, $saved:expr, $mode:expr, $suffix:expr) => {{
        let endpoint = $endpoint;
        let mut config = $adapter::BinlogConfig::new(
            &endpoint.host,
            endpoint.port,
            &endpoint.user,
            &endpoint.password,
        );
        config.server_id = $server_id;
        config.stop = Some($stop.clone());
        config.reject_statements = true;
        config.tables = $mappings
            .iter()
            .map(|mapping| (mapping.source_schema.clone(), mapping.source_table.clone()))
            .collect();
        let suffix = $suffix;
        let log_file = if suffix.is_empty() {
            format!("mysql-{}-binlog.log", endpoint.version)
        } else {
            format!("mysql-{}-{}-binlog.log", endpoint.version, suffix)
        };
        config.binlog_log_path = Some($dir.join(log_file));
        config.start_mode = match $saved
            .map(|checkpoint| checkpoint.mode.as_str())
            .unwrap_or($mode)
        {
            "gtid" => $adapter::BinlogStartMode::Gtid,
            "binlog" => $adapter::BinlogStartMode::Position,
            _ => $adapter::BinlogStartMode::Auto,
        };
        if let Some(checkpoint) = $saved {
            if checkpoint.mode == "gtid" {
                config.gtid_set = checkpoint.gtid_set.clone();
                config.schema_history_start = Some($adapter::BinlogPosition {
                    file: checkpoint.file.clone(),
                    position: checkpoint.position,
                });
            } else {
                config.start = Some($adapter::BinlogPosition {
                    file: checkpoint.file.clone(),
                    position: checkpoint.position,
                });
            }
        }
        config.max_schema_history_scan_events = mysql_schema_history_scan_limit()?;
        config
    }};
}

fn validate_saved_source_identity(saved: Option<&Checkpoint>, source_uuid: &str) -> io::Result<()> {
    if saved.is_some_and(|checkpoint| checkpoint.source_uuid != source_uuid) {
        return Err(io::Error::other("source UUID changed; refusing to resume"));
    }
    Ok(())
}

fn mysql_start_checkpoint(
    source_uuid: String,
    gtid: bool,
    file: String,
    position: u64,
    gtid_set: Option<String>,
) -> Checkpoint {
    Checkpoint {
        source_uuid,
        sink_uuid: String::new(),
        mode: if gtid { "gtid" } else { "binlog" }.into(),
        file,
        position,
        gtid_set,
        applied_transactions: 0,
        applied_rows: 0,
        phase: "incremental".into(),
        snapshot_rows: 0,
    }
}

struct PostgresqlStream<T> {
    receiver: Option<Receiver<io::Result<T>>>,
    stop: Arc<AtomicBool>,
    reader_stop: Arc<AtomicBool>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl<T> Iterator for PostgresqlStream<T> {
    type Item = io::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.stop.load(Ordering::Acquire) {
                return None;
            }
            match self
                .receiver
                .as_ref()?
                .recv_timeout(std::time::Duration::from_millis(50))
            {
                Ok(transaction) => return Some(transaction),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return None,
            }
        }
    }
}

impl<T> Drop for PostgresqlStream<T> {
    fn drop(&mut self) {
        self.reader_stop.store(true, Ordering::Release);
        self.receiver.take();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

async fn wait_for_stop(stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Acquire) {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn parse_postgresql_lsn(value: &str) -> io::Result<u64> {
    let (upper, lower) = value
        .split_once('/')
        .ok_or_else(|| io::Error::other("invalid PostgreSQL LSN"))?;
    let upper = u64::from_str_radix(upper, 16).map_err(io::Error::other)?;
    let lower = u64::from_str_radix(lower, 16).map_err(io::Error::other)?;
    if upper > u32::MAX as u64 || lower > u32::MAX as u64 {
        return Err(io::Error::other("invalid PostgreSQL LSN"));
    }
    Ok((upper << 32) | lower)
}

fn postgresql_major(adapter: AdapterKind) -> Option<u16> {
    match adapter {
        AdapterKind::Postgresql15 => Some(15),
        AdapterKind::Postgresql16 => Some(16),
        AdapterKind::Postgresql17 => Some(17),
        _ => None,
    }
}

fn open_postgresql_replication(
    endpoint: &Endpoint,
    task_id: &str,
    saved: Option<&Checkpoint>,
    stop: &Arc<AtomicBool>,
    major: u16,
    contract: PostgresqlCaptureContract,
) -> io::Result<(PostgresqlStream<PostgresqlBatch>, Checkpoint)> {
    if let Some(saved) = saved
        && saved.mode != "postgresql_lsn"
    {
        return Err(io::Error::other(
            "目的端保存的位点不是 PostgreSQL Source 位点",
        ));
    }
    let digest = format!("{:x}", Sha256::digest(task_id.as_bytes()));
    let slot = format!("cdc_web_{}", &digest[..16]);
    let mut config = postgresql_15::Config::new(
        &endpoint.host,
        endpoint.port,
        &endpoint.database,
        &endpoint.user,
        &endpoint.password,
        format!("cdc_pg{major}_{}", contract.publication_suffix()),
        slot,
    );
    config.create_slot = saved.is_none();
    config.start_lsn = saved.map(|checkpoint| checkpoint.file.clone());
    config.expected_source_id = saved.map(|checkpoint| checkpoint.source_uuid.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(io::Error::other)?;
    let mut replication = runtime
        .block_on(postgresql_15::replication_for_version(config, major))
        .map_err(|error| {
            io::Error::new(
                if postgresql_15::retryable_capture_error(error.as_ref()) {
                    io::ErrorKind::ConnectionAborted
                } else {
                    io::ErrorKind::Other
                },
                error,
            )
        })?;
    drop(runtime);
    let source_uuid = replication.source().id.clone();
    let start_lsn = replication.start_lsn();
    let checkpoint = Checkpoint {
        source_uuid,
        sink_uuid: String::new(),
        mode: "postgresql_lsn".into(),
        file: start_lsn.clone(),
        position: parse_postgresql_lsn(&start_lsn)?,
        gtid_set: None,
        applied_transactions: 0,
        applied_rows: 0,
        phase: "incremental".into(),
        snapshot_rows: 0,
    };
    let (sender, receiver) = sync_channel(1);
    let reader_stop = Arc::new(AtomicBool::new(false));
    let reader_stop_thread = reader_stop.clone();
    let reader = std::thread::Builder::new()
        .name(format!(
            "cdc-pg-source-{}",
            &task_id[..task_id.len().min(8)]
        ))
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    let _ = sender.send(Err(io::Error::other(error)));
                    return;
                }
            };
            runtime.block_on(async move {
                let cancel = postgresql_15::CancellationToken::new();
                loop {
                    let cancel_for_read = cancel.clone();
                    let cancel_on_stop = cancel.clone();
                    let stop_wait = reader_stop_thread.clone();
                    tokio::select! {
                        result = async {
                            match contract {
                                PostgresqlCaptureContract::V04 => replication
                                    .next_v04_transaction(&cancel_for_read)
                                    .await
                                    .map(PostgresqlBatch::V04),
                                PostgresqlCaptureContract::V03 => replication
                                    .next_transaction(&cancel_for_read)
                                    .await
                                    .map(|transaction| {
                                        PostgresqlBatch::V03(
                                            transaction.transaction().clone(),
                                        )
                                    }),
                            }
                        } => match result {
                            Ok(transaction) => {
                                if sender.send(Ok(transaction)).is_err() {
                                    break;
                                }
                            }
                            Err(error) => {
                                if !reader_stop_thread.load(Ordering::Acquire) {
                                    let kind =
                                        if postgresql_15::retryable_capture_error(error.as_ref()) {
                                            io::ErrorKind::ConnectionAborted
                                        } else {
                                            io::ErrorKind::Other
                                        };
                                    let _ = sender.send(Err(io::Error::new(kind, error)));
                                }
                                break;
                            }
                        },
                        _ = async move {
                            wait_for_stop(stop_wait).await;
                            cancel_on_stop.cancel();
                        } => break,
                    }
                }
            });
        })
        .map_err(io::Error::other)?;
    Ok((
        PostgresqlStream {
            receiver: Some(receiver),
            stop: stop.clone(),
            reader_stop,
            reader: Some(reader),
        },
        checkpoint,
    ))
}

fn capture_postgresql_v03(
    endpoint: &Endpoint,
    task_id: &str,
    saved: Option<&Checkpoint>,
    stop: &Arc<AtomicBool>,
    major: u16,
) -> io::Result<(Stream, Checkpoint)> {
    let (stream, checkpoint) = open_postgresql_replication(
        endpoint,
        task_id,
        saved,
        stop,
        major,
        PostgresqlCaptureContract::V03,
    )?;
    let stream = stream.map(|item| {
        item.and_then(|batch| match batch {
            PostgresqlBatch::V03(transaction) => Ok(transaction),
            PostgresqlBatch::V04(_) => Err(io::Error::other(
                "PostgreSQL Source returned a v0.4 transaction to the v0.3 reader",
            )),
        })
    });
    Ok((Box::new(stream), checkpoint))
}

fn capture_postgresql_v04(
    endpoint: &Endpoint,
    task_id: &str,
    saved: Option<&Checkpoint>,
    stop: &Arc<AtomicBool>,
    major: u16,
) -> io::Result<(V04Stream, Checkpoint)> {
    let (stream, checkpoint) = open_postgresql_replication(
        endpoint,
        task_id,
        saved,
        stop,
        major,
        PostgresqlCaptureContract::V04,
    )?;
    let stream = stream.map(|item| {
        item.and_then(|batch| match batch {
            PostgresqlBatch::V04(transaction) => Ok(transaction),
            PostgresqlBatch::V03(_) => Err(io::Error::other(
                "PostgreSQL Source returned a v0.3 transaction to the v0.4 reader",
            )),
        })
    });
    Ok((Box::new(stream), checkpoint))
}

fn identify_postgresql_source(endpoint: &Endpoint, major: u16) -> io::Result<String> {
    let config = postgresql_15::Config::new(
        &endpoint.host,
        endpoint.port,
        &endpoint.database,
        &endpoint.user,
        &endpoint.password,
        format!("cdc_pg{major}_identity"),
        "cdc_web_identity",
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(io::Error::other)?;
    runtime
        .block_on(postgresql_15::identify_source_for_version(&config, major))
        .map(|source| source.id)
        .map_err(io::Error::other)
}

trait Sink {
    fn check_snapshot_targets(&mut self, tables: &[SnapshotTable]) -> io::Result<()>;
    fn prepare_snapshot(&mut self, boundary: &SnapshotBoundary) -> io::Result<Checkpoint>;
    fn copy_snapshot(
        &mut self,
        tables: &[SnapshotTable],
        batches: &mut dyn Iterator<Item = io::Result<SnapshotBatch>>,
        progress: &mut SnapshotProgress<'_>,
    ) -> io::Result<Checkpoint>;
    fn observe(&mut self, tx: &ChangeTransaction) -> io::Result<()>;
    fn checkpoint(&self) -> Option<Checkpoint>;
    fn initialize(&mut self, cp: &Checkpoint) -> io::Result<Checkpoint>;
    fn apply(
        &mut self,
        tx: &ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> io::Result<(Checkpoint, String, usize, bool)>;
    fn apply_v04_plan(
        &mut self,
        plan: &V04SqlPlan,
    ) -> io::Result<(Checkpoint, String, usize, bool)>;
    fn verify_v04_applied(&mut self, _plan: &V04SqlPlan) -> io::Result<()> {
        Err(io::Error::other("v0.4 outcome verification is unavailable"))
    }
    fn classify_apply_error(&self, error: &io::Error) -> TargetApplyErrorKind;
    fn resolve_commit_unknown(&mut self, tx: &ChangeTransaction) -> io::Result<CommitResolution>;
}
macro_rules! sink_adapter {
    ($adapter:ident, $variant:ident, $planner:expr) => {
        impl From<&$adapter::ReplicationCheckpoint> for Checkpoint {
            fn from(cp: &$adapter::ReplicationCheckpoint) -> Self {
                Self {
                    source_uuid: cp.source_uuid.clone(),
                    sink_uuid: cp.sink_uuid.clone(),
                    mode: cp.mode.clone(),
                    file: cp.file.clone(),
                    position: cp.position,
                    gtid_set: cp.gtid_set.clone(),
                    applied_transactions: cp.applied_transactions,
                    applied_rows: cp.applied_rows,
                    phase: cp.phase.clone(),
                    snapshot_rows: cp.snapshot_rows,
                }
            }
        }
        impl Sink for $adapter::CheckpointWriter {
            fn check_snapshot_targets(&mut self, tables: &[SnapshotTable]) -> io::Result<()> {
                self.check_snapshot_targets(tables)
            }
            fn prepare_snapshot(&mut self, boundary: &SnapshotBoundary) -> io::Result<Checkpoint> {
                self.prepare_snapshot(boundary)
                    .map(|cp| Checkpoint::from(&cp))
            }
            fn copy_snapshot(
                &mut self,
                tables: &[SnapshotTable],
                batches: &mut dyn Iterator<Item = io::Result<SnapshotBatch>>,
                progress: &mut SnapshotProgress<'_>,
            ) -> io::Result<Checkpoint> {
                self.copy_snapshot(tables, batches, progress)
                    .map(|cp| Checkpoint::from(&cp))
            }

            fn observe(&mut self, tx: &ChangeTransaction) -> io::Result<()> {
                self.observe(tx)
            }
            fn checkpoint(&self) -> Option<Checkpoint> {
                self.checkpoint().map(Checkpoint::from)
            }
            fn initialize(&mut self, cp: &Checkpoint) -> io::Result<Checkpoint> {
                self.initialize(&cp.mode, &cp.file, cp.position, cp.gtid_set.as_deref())
                    .map(|cp| Checkpoint::from(&cp))
            }
            fn apply(
                &mut self,
                tx: &ChangeTransaction,
                plans: &[ColumnConversionPlan],
            ) -> io::Result<(Checkpoint, String, usize, bool)> {
                if tx.changes.is_empty() {
                    let result = self.advance(tx)?;
                    return Ok((
                        Checkpoint::from(&result.checkpoint),
                        String::new(),
                        0,
                        result.already_applied,
                    ));
                }
                if plans.is_empty() || plans.iter().any(|plan| !plan.verify_digest()) {
                    return Err(io::Error::other(TargetCapabilityFailure::new(
                        "stored ColumnConversionPlan is missing or has an invalid digest",
                    )));
                }
                // The selected SinkAdapter owns the final plan-backed
                // conversion/rendering seam. Retries always start from the
                // original captured values and rebuild the same result
                // before opening the target transaction.
                let validated = change_event::validate(tx.clone()).map_err(io::Error::other)?;
                let plan = ($planner)(&validated, plans)?;
                let result = self.apply(&plan)?;
                Ok((
                    Checkpoint::from(&result.checkpoint),
                    plan.script(),
                    result.statements_executed,
                    result.already_applied,
                ))
            }

            fn apply_v04_plan(
                &mut self,
                plan: &V04SqlPlan,
            ) -> io::Result<(Checkpoint, String, usize, bool)> {
                let V04SqlPlan::$variant(sql_plan) = plan else {
                    return Err(io::Error::other(
                        "v0.4 SQL plan targets a different Sink version",
                    ));
                };
                let result = self.apply(sql_plan)?;
                Ok((
                    Checkpoint::from(&result.checkpoint),
                    sql_plan.script(),
                    result.statements_executed,
                    result.already_applied,
                ))
            }

            fn verify_v04_applied(&mut self, plan: &V04SqlPlan) -> io::Result<()> {
                let V04SqlPlan::$variant(sql_plan) = plan else {
                    return Err(io::Error::other(
                        "v0.4 SQL plan targets a different Sink version",
                    ));
                };
                self.verify_v04_applied(sql_plan)
            }

            fn classify_apply_error(&self, error: &io::Error) -> TargetApplyErrorKind {
                $adapter::classify_apply_error(error)
            }

            fn resolve_commit_unknown(
                &mut self,
                tx: &ChangeTransaction,
            ) -> io::Result<CommitResolution> {
                self.resolve_commit_unknown(tx)
            }
        }
    };
}
sink_adapter!(mysql_5_7, Mysql57, mysql_5_7::sql_with_plans);
sink_adapter!(mysql_8_0, Mysql80, mysql_8_0::sql_with_plans);
sink_adapter!(mysql_8_4, Mysql84, mysql_8_4::sql_with_plans);
sink_adapter!(postgresql_15, Postgresql15, postgresql_15::sql_with_plans);

type PostgresqlPlanner =
    fn(&ValidatedTransaction, &[ColumnConversionPlan]) -> io::Result<postgresql_15::SqlTransaction>;

struct VersionedPostgresqlSink {
    writer: postgresql_15::CheckpointWriter,
    planner: PostgresqlPlanner,
    adapter: AdapterKind,
}

impl VersionedPostgresqlSink {
    fn matching_v04_plan<'a>(
        &self,
        plan: &'a V04SqlPlan,
    ) -> io::Result<&'a postgresql_15::SqlTransaction> {
        match (self.adapter, plan) {
            (AdapterKind::Postgresql16, V04SqlPlan::Postgresql16(plan)) => Ok(plan),
            (AdapterKind::Postgresql17, V04SqlPlan::Postgresql17(plan)) => Ok(plan),
            _ => Err(io::Error::other(
                "v0.4 SQL plan targets a different Sink version",
            )),
        }
    }
}

impl Sink for VersionedPostgresqlSink {
    fn check_snapshot_targets(&mut self, tables: &[SnapshotTable]) -> io::Result<()> {
        self.writer.check_snapshot_targets(tables)
    }

    fn prepare_snapshot(&mut self, boundary: &SnapshotBoundary) -> io::Result<Checkpoint> {
        self.writer
            .prepare_snapshot(boundary)
            .map(|checkpoint| Checkpoint::from(&checkpoint))
    }

    fn copy_snapshot(
        &mut self,
        tables: &[SnapshotTable],
        batches: &mut dyn Iterator<Item = io::Result<SnapshotBatch>>,
        progress: &mut SnapshotProgress<'_>,
    ) -> io::Result<Checkpoint> {
        self.writer
            .copy_snapshot(tables, batches, progress)
            .map(|checkpoint| Checkpoint::from(&checkpoint))
    }

    fn observe(&mut self, tx: &ChangeTransaction) -> io::Result<()> {
        self.writer.observe(tx)
    }

    fn checkpoint(&self) -> Option<Checkpoint> {
        self.writer.checkpoint().map(Checkpoint::from)
    }

    fn initialize(&mut self, checkpoint: &Checkpoint) -> io::Result<Checkpoint> {
        self.writer
            .initialize(
                &checkpoint.mode,
                &checkpoint.file,
                checkpoint.position,
                checkpoint.gtid_set.as_deref(),
            )
            .map(|checkpoint| Checkpoint::from(&checkpoint))
    }

    fn apply(
        &mut self,
        tx: &ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> io::Result<(Checkpoint, String, usize, bool)> {
        if tx.changes.is_empty() {
            let result = self.writer.advance(tx)?;
            return Ok((
                Checkpoint::from(&result.checkpoint),
                String::new(),
                0,
                result.already_applied,
            ));
        }
        if plans.is_empty() || plans.iter().any(|plan| !plan.verify_digest()) {
            return Err(io::Error::other(TargetCapabilityFailure::new(
                "stored ColumnConversionPlan is missing or has an invalid digest",
            )));
        }
        let validated = change_event::validate(tx.clone()).map_err(io::Error::other)?;
        let plan = (self.planner)(&validated, plans)?;
        let result = self.writer.apply(&plan)?;
        Ok((
            Checkpoint::from(&result.checkpoint),
            plan.script(),
            result.statements_executed,
            result.already_applied,
        ))
    }

    fn apply_v04_plan(
        &mut self,
        plan: &V04SqlPlan,
    ) -> io::Result<(Checkpoint, String, usize, bool)> {
        let sql_plan = self.matching_v04_plan(plan)?;
        let result = self.writer.apply(sql_plan)?;
        Ok((
            Checkpoint::from(&result.checkpoint),
            sql_plan.script(),
            result.statements_executed,
            result.already_applied,
        ))
    }

    fn verify_v04_applied(&mut self, plan: &V04SqlPlan) -> io::Result<()> {
        let sql_plan = self.matching_v04_plan(plan)?;
        self.writer.verify_v04_applied(sql_plan)
    }

    fn classify_apply_error(&self, error: &io::Error) -> TargetApplyErrorKind {
        postgresql_15::classify_apply_error(error)
    }

    fn resolve_commit_unknown(&mut self, tx: &ChangeTransaction) -> io::Result<CommitResolution> {
        self.writer.resolve_commit_unknown(tx)
    }
}

fn open_versioned_postgresql_sink(
    endpoint: &Endpoint,
    id: &str,
    source_uuid: &str,
    binding: &str,
    planner: PostgresqlPlanner,
    adapter: AdapterKind,
) -> io::Result<Box<dyn Sink>> {
    let target_version = match adapter {
        AdapterKind::Postgresql16 => "16",
        AdapterKind::Postgresql17 => "17",
        _ => return Err(io::Error::other("expected a versioned PostgreSQL Sink")),
    };
    let config = postgresql_15::TargetConfig::new(
        &endpoint.host,
        &endpoint.database,
        &endpoint.user,
        &endpoint.password,
    )
    .with_port(endpoint.port);
    let writer = postgresql_15::CheckpointWriter::open_for_version(
        &config,
        id,
        source_uuid,
        binding,
        target_version,
    )?;
    Ok(Box::new(VersionedPostgresqlSink {
        writer,
        planner,
        adapter,
    }))
}

fn open_sink(
    endpoint: &Endpoint,
    id: &str,
    source_uuid: &str,
    binding: &str,
) -> io::Result<Box<dyn Sink>> {
    macro_rules! open {
        ($a:ident) => {{
            let config = $a::TargetConfig {
                host: endpoint.host.clone(),
                port: endpoint.port,
                user: endpoint.user.clone(),
                password: endpoint.password.clone(),
            };
            Ok(Box::new($a::CheckpointWriter::open(
                &config,
                id,
                source_uuid,
                binding,
            )?) as Box<dyn Sink>)
        }};
    }
    match endpoint.connector.adapter {
        AdapterKind::Mysql57 => open!(mysql_5_7),
        AdapterKind::Mysql80 => open!(mysql_8_0),
        AdapterKind::Mysql84 => open!(mysql_8_4),
        AdapterKind::Postgresql15 => {
            let config = postgresql_15::TargetConfig::new(
                &endpoint.host,
                &endpoint.database,
                &endpoint.user,
                &endpoint.password,
            )
            .with_port(endpoint.port);
            Ok(Box::new(postgresql_15::CheckpointWriter::open(
                &config,
                id,
                source_uuid,
                binding,
            )?))
        }
        AdapterKind::Postgresql16 => open_versioned_postgresql_sink(
            endpoint,
            id,
            source_uuid,
            binding,
            postgresql_16::sql_with_plans,
            AdapterKind::Postgresql16,
        ),
        AdapterKind::Postgresql17 => open_versioned_postgresql_sink(
            endpoint,
            id,
            source_uuid,
            binding,
            postgresql_17::sql_with_plans,
            AdapterKind::Postgresql17,
        ),
    }
}
fn capture(
    store: &Store,
    endpoint: &Endpoint,
    id: &str,
    mode: &str,
    saved: Option<&Checkpoint>,
    mappings: &[TableMapping],
    stop: &Arc<AtomicBool>,
) -> io::Result<(Stream, Checkpoint)> {
    let dir = store.log_dir.join(id);
    std::fs::create_dir_all(&dir)?;
    let digest = Sha256::digest(id.as_bytes());
    let server_id = u32::from_be_bytes(digest[..4].try_into().unwrap()).max(1);
    macro_rules! open {
        ($a:ident) => {{
            let config = mysql_binlog_config!(
                $a, endpoint, server_id, stop, mappings, dir, saved, mode, ""
            );
            let stream = $a::binlog(config)?;
            let source_uuid = stream.source().id.clone();
            validate_saved_source_identity(saved, &source_uuid)?;
            let start_mode = stream.start_mode();
            let start_file = stream.start_position().file.clone();
            let start_position = stream.start_position().position;
            let start_gtid_set = stream.start_gtid_set().map(str::to_owned);
            // Keep empty control transactions available for checkpoint observation,
            // while applying the version-owned Source Contract to every row batch.
            let stream = stream.map(|item| {
                item.and_then(|tx| {
                    if tx.changes.is_empty() {
                        Ok(tx)
                    } else {
                        $a::validate_change_event(tx)
                            .map(|validated| validated.transaction().clone())
                    }
                })
            });
            let cp = mysql_start_checkpoint(
                source_uuid,
                start_mode == $a::BinlogStartMode::Gtid,
                start_file,
                start_position,
                start_gtid_set,
            );
            Ok((Box::new(stream) as Stream, cp))
        }};
    }
    match endpoint.connector.adapter {
        AdapterKind::Mysql57 => open!(mysql_5_7),
        AdapterKind::Mysql80 => open!(mysql_8_0),
        AdapterKind::Mysql84 => open!(mysql_8_4),
        AdapterKind::Postgresql15 => capture_postgresql_v03(endpoint, id, saved, stop, 15),
        AdapterKind::Postgresql16 => capture_postgresql_v03(endpoint, id, saved, stop, 16),
        AdapterKind::Postgresql17 => capture_postgresql_v03(endpoint, id, saved, stop, 17),
    }
}

fn capture_v04(
    store: &Store,
    endpoint: &Endpoint,
    id: &str,
    mode: &str,
    saved: Option<&Checkpoint>,
    mappings: &[TableMapping],
    stop: &Arc<AtomicBool>,
) -> io::Result<(V04Stream, Checkpoint)> {
    let dir = store.log_dir.join(id);
    std::fs::create_dir_all(&dir)?;
    let digest = Sha256::digest(id.as_bytes());
    let server_id = u32::from_be_bytes(digest[..4].try_into().unwrap()).max(1);
    macro_rules! open_mysql {
        ($adapter:ident) => {{
            let config = mysql_binlog_config!(
                $adapter, endpoint, server_id, stop, mappings, dir, saved, mode, "v04"
            );
            let source = $adapter::binlog(config)?;
            let source_uuid = source.source().id.clone();
            validate_saved_source_identity(saved, &source_uuid)?;
            let start_mode = source.start_mode();
            let start_file = source.start_position().file.clone();
            let start_position = source.start_position().position;
            let start_gtid_set = source.start_gtid_set().map(str::to_owned);
            let checkpoint = mysql_start_checkpoint(
                source_uuid,
                start_mode == $adapter::BinlogStartMode::Gtid,
                start_file,
                start_position,
                start_gtid_set,
            );
            let mut source: Box<dyn V04SourceAdapter<Error = io::Error> + Send> = Box::new(source);
            let stream = std::iter::from_fn(move || source.next_v04_transaction().transpose());
            Ok((Box::new(stream) as V04Stream, checkpoint))
        }};
    }

    match endpoint.connector.adapter {
        AdapterKind::Mysql57 => open_mysql!(mysql_5_7),
        AdapterKind::Mysql80 => open_mysql!(mysql_8_0),
        AdapterKind::Mysql84 => open_mysql!(mysql_8_4),
        AdapterKind::Postgresql15 => capture_postgresql_v04(endpoint, id, saved, stop, 15),
        AdapterKind::Postgresql16 => capture_postgresql_v04(endpoint, id, saved, stop, 16),
        AdapterKind::Postgresql17 => capture_postgresql_v04(endpoint, id, saved, stop, 17),
    }
}

fn mysql_schema_history_scan_limit() -> io::Result<usize> {
    const DEFAULT: usize = 100_000;
    const VARIABLE: &str = "CDC_MYSQL_SCHEMA_HISTORY_SCAN_EVENTS";

    match std::env::var(VARIABLE) {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|limit| *limit > 0)
            .ok_or_else(|| io::Error::other(format!("{VARIABLE} must be a positive integer"))),
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT),
        Err(error) => Err(io::Error::other(format!(
            "could not read {VARIABLE}: {error}"
        ))),
    }
}
fn open_snapshot(
    endpoint: &Endpoint,
    mode: &str,
    tables: &[SnapshotTable],
    stop: &Arc<AtomicBool>,
) -> io::Result<(SnapshotStream, SnapshotBoundary)> {
    macro_rules! open {
        ($a:ident) => {{
            let mut config = $a::BinlogConfig::new(
                &endpoint.host,
                endpoint.port,
                &endpoint.user,
                &endpoint.password,
            );
            config.stop = Some(stop.clone());
            config.start_mode = match mode {
                "gtid" => $a::BinlogStartMode::Gtid,
                "binlog" => $a::BinlogStartMode::Position,
                _ => $a::BinlogStartMode::Auto,
            };
            let reader = $a::snapshot(config, tables.to_vec())?;
            let boundary = reader.boundary().clone();
            Ok((Box::new(reader) as SnapshotStream, boundary))
        }};
    }
    match endpoint.connector.adapter {
        AdapterKind::Mysql57 => open!(mysql_5_7),
        AdapterKind::Mysql80 => open!(mysql_8_0),
        AdapterKind::Mysql84 => open!(mysql_8_4),
        AdapterKind::Postgresql15 | AdapterKind::Postgresql16 | AdapterKind::Postgresql17 => Err(
            io::Error::other("PostgreSQL SourceAdapter 不提供 Web 全量快照"),
        ),
    }
}
fn project(mut tx: ChangeTransaction, mappings: &[TableMapping]) -> ChangeTransaction {
    tx.changes.retain_mut(|change| {
        let Some(mapping) = mappings
            .iter()
            .find(|m| m.source_schema == change.schema && m.source_table == change.table)
        else {
            return false;
        };
        if !mapping.columns.is_empty() {
            for row in [&mut change.before, &mut change.after]
                .into_iter()
                .flatten()
            {
                row.retain(|c| mapping.columns.contains(&c.name));
            }
        }
        true
    });
    tx
}
fn failure(error: impl std::fmt::Display) -> Error {
    Error::Validation(error.to_string())
}

const MAX_APPLY_RETRIES: u8 = 3;
const MAX_SOURCE_RECONNECTS: u8 = 5;

fn next_v04_with_source_recovery(
    stream: &mut V04Stream,
    checkpoint: &Checkpoint,
    stop: &Arc<AtomicBool>,
    mut reopen: impl FnMut(&Checkpoint) -> io::Result<(V04Stream, Checkpoint)>,
) -> io::Result<Option<V04Transaction>> {
    let mut attempts = 0;
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(None);
        }
        match stream.next() {
            Some(Ok(batch)) => return Ok(Some(batch)),
            None => return Ok(None),
            Some(Err(error))
                if checkpoint.mode == "postgresql_lsn"
                    && error.kind() == io::ErrorKind::ConnectionAborted
                    && attempts < MAX_SOURCE_RECONNECTS =>
            {
                // The Sink checkpoint is durable. Drop the old stream before
                // reopening its slot, then replay from that exact position.
                drop(std::mem::replace(stream, Box::new(std::iter::empty())));
                let _ = error;
                loop {
                    attempts += 1;
                    if stop.load(Ordering::Acquire) {
                        return Ok(None);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(
                        200 * (1_u64 << (attempts - 1)),
                    ));
                    match reopen(checkpoint) {
                        Ok((replacement, resumed)) => {
                            if resumed.source_uuid != checkpoint.source_uuid
                                || resumed.mode != checkpoint.mode
                                || resumed.position != checkpoint.position
                            {
                                return Err(io::Error::other(
                                    "Source resume did not preserve the durable Sink checkpoint",
                                ));
                            }
                            *stream = replacement;
                            attempts = 0;
                            break;
                        }
                        Err(_) if attempts < MAX_SOURCE_RECONNECTS => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            Some(Err(error)) => return Err(error),
        }
    }
}

#[derive(Serialize)]
struct PlanDiagnostic {
    digest: String,
    configuration_revision: String,
    capability: String,
    rule: String,
    qualification: change_event::QualificationLevel,
    risk: change_event::RiskLevel,
    #[serde(skip_serializing_if = "Option::is_none")]
    risk_code: Option<String>,
    target_type: String,
}

#[derive(Serialize)]
struct ApplyDiagnostic<'a> {
    task_id: &'a str,
    source_transaction_id: &'a str,
    source_cursor: &'a str,
    source_cursor_format: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    object: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    field: Option<String>,
    plan_set_digest: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<PlanDiagnostic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    risk: Option<change_event::RiskLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_category: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_type: Option<String>,
    reason: String,
    retry_advice: &'static str,
    kind: TargetApplyErrorKind,
    class: change_event::FailureClass,
    phase: change_event::FailurePhase,
    retry: change_event::RetryClassification,
    code: String,
}

fn apply_diagnostic(
    task_id: &str,
    transaction: &ChangeTransaction,
    plan_set_digest: Option<&str>,
    plans: &[ColumnConversionPlan],
    kind: TargetApplyErrorKind,
    error: &io::Error,
) -> String {
    let failure = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<TargetCapabilityFailure>());
    let plan = failure
        .and_then(|failure| failure.source_field_lineage.as_deref())
        .and_then(|lineage| {
            plans
                .iter()
                .find(|plan| plan.source_field.lineage_id == lineage)
        })
        .or_else(|| {
            if kind != TargetApplyErrorKind::Conversion {
                return None;
            }
            transaction
                .changes
                .iter()
                .flat_map(|change| change.before.iter().chain(change.after.iter()))
                .flatten()
                .find_map(|column| {
                    let lineage = format!(
                        "catalog:{}.{}.{}",
                        transaction.changes.first()?.schema,
                        transaction.changes.first()?.table,
                        column.name
                    );
                    plans
                        .iter()
                        .find(|plan| plan.source_field.lineage_id == lineage)
                })
        });
    let field = failure
        .and_then(|failure| failure.source_field_lineage.as_deref())
        .and_then(|lineage| lineage.rsplit('.').next().map(str::to_owned))
        .or_else(|| {
            plan.and_then(|plan| {
                plan.source_field
                    .lineage_id
                    .rsplit('.')
                    .next()
                    .map(str::to_owned)
            })
        });
    let value_category = field.as_deref().and_then(|field| {
        transaction
            .changes
            .iter()
            .flat_map(|change| change.before.iter().chain(change.after.iter()))
            .flatten()
            .find(|column| column.name == field)
            .map(|column| match &column.datum {
                Datum::Value(_) => "value",
                Datum::Null => "null",
                Datum::Unchanged => "unchanged",
                Datum::Unavailable => "unavailable",
                Datum::SourceRepresentationEnvelope(_) => "source_representation",
            })
    });
    let plan_summary = plan.map(|plan| PlanDiagnostic {
        digest: plan.plan_digest.clone(),
        configuration_revision: plan.configuration_revision.clone(),
        capability: plan.capability_code.clone(),
        rule: format!("{}@{}", plan.rule.id, plan.rule.version),
        qualification: plan.qualification,
        risk: plan.risk,
        risk_code: plan.risk_code.clone(),
        target_type: plan.target.native_type.clone(),
    });
    let reason = failure
        .and_then(|failure| failure.cause.clone())
        .unwrap_or_else(|| match kind {
            TargetApplyErrorKind::Conversion => {
                "the saved conversion plan rejected a captured value".into()
            }
            TargetApplyErrorKind::Capability => {
                "the target capability or saved plan is not valid for this route".into()
            }
            TargetApplyErrorKind::Constraint => {
                "the target rejected the complete transaction because of a constraint".into()
            }
            TargetApplyErrorKind::Sql => {
                "the target rejected the transaction; driver details are intentionally redacted"
                    .into()
            }
            TargetApplyErrorKind::Connection => {
                "the target connection failed before the transaction was durably acknowledged"
                    .into()
            }
            TargetApplyErrorKind::LockTimeout => {
                "the target transaction lost a lock or deadlock retry window".into()
            }
            TargetApplyErrorKind::CommitUnknown => {
                "the target commit acknowledgement was lost and requires checkpoint resolution"
                    .into()
            }
            TargetApplyErrorKind::CheckpointConflict => {
                "the authoritative target checkpoint changed outside this route".into()
            }
        });
    let retry_classification = failure
        .map(|failure| failure.retry)
        .unwrap_or_else(|| kind.retry_classification());
    let retry_advice = match retry_classification {
        change_event::RetryClassification::Retryable => {
            "retry the complete transaction from the last durable checkpoint"
        }
        change_event::RetryClassification::CommitUnknown => {
            "resolve the target checkpoint/control record; never blindly retry the commit"
        }
        change_event::RetryClassification::NotRetryable => {
            "route is blocked; fix or requalify the saved plan before resuming"
        }
    };
    serde_json::to_string(&ApplyDiagnostic {
        task_id,
        source_transaction_id: &transaction.id,
        source_cursor: &transaction.commit_cursor.display,
        source_cursor_format: &transaction.commit_cursor.format,
        object: {
            let objects = transaction
                .changes
                .iter()
                .map(|change| format!("{}.{}", change.schema, change.table))
                .collect::<BTreeSet<_>>();
            (!objects.is_empty()).then(|| objects.into_iter().collect::<Vec<_>>().join(","))
        },
        field,
        plan_set_digest,
        risk: plan.map(|plan| plan.risk),
        value_category,
        target_type: plan.map(|plan| plan.target.native_type.clone()),
        plan: plan_summary,
        reason,
        retry_advice,
        kind,
        class: failure
            .map(|failure| failure.class)
            .unwrap_or_else(|| kind.failure_class()),
        phase: failure
            .map(|failure| failure.phase)
            .unwrap_or_else(|| kind.phase()),
        retry: retry_classification,
        code: failure
            .map(|failure| failure.code.clone())
            .unwrap_or_else(|| kind.stable_code().to_owned()),
    })
    .unwrap_or_else(|_| kind.stable_code().to_owned())
}

fn safe_change_event_log(validated: &change_event::ValidatedTransaction) -> String {
    let transaction = validated.transaction();
    format!(
        "transaction={} source_kind={} source_version={} source_id={} changes={} begin_cursor={} commit_cursor={}\n",
        transaction.id,
        transaction.source.kind,
        transaction.source.version,
        transaction.source.id,
        transaction.changes.len(),
        transaction.begin_cursor.display,
        transaction.commit_cursor.display,
    )
}

fn validate_runtime_plans(
    task: &crate::tasks::ReplicationTask,
    tx: &ChangeTransaction,
    source: &Endpoint,
    sink: &Endpoint,
) -> io::Result<()> {
    let expected_revision = format!("{}:r{}", task.id, task.configuration_revision);
    if task.plans.is_empty() {
        return Err(io::Error::other(TargetCapabilityFailure::new(
            "task has no saved ColumnConversionPlan",
        )));
    }
    let expected_plan_set_digest = crate::tasks::computed_plan_set_digest(task);
    if task.plan_set_digest.as_deref() != Some(expected_plan_set_digest.as_str()) {
        return Err(io::Error::other(
            TargetCapabilityFailure::new(
                "saved ColumnConversionPlan set digest does not match the active route",
            )
            .with_code("target_capability.plan_set_digest_invalid")
            .with_route(task.id.clone())
            .with_plan_digest(expected_plan_set_digest),
        ));
    }
    for plan in &task.plans {
        if !plan.verify_digest()
            || plan.route_id != task.id
            || plan.configuration_revision != expected_revision
            || plan.source_connector.kind != source.connector.identity.kind
            || plan.source_connector.version != source.connector.identity.version
            || plan.sink_connector.kind != sink.connector.identity.kind
            || plan.sink_connector.version != sink.connector.identity.version
        {
            return Err(io::Error::other(TargetCapabilityFailure::new(
                "saved ColumnConversionPlan does not match the active route",
            )));
        }
    }
    for change in &tx.changes {
        let Some(mapping) = task.mappings.iter().find(|mapping| {
            mapping.source_schema == change.schema && mapping.source_table == change.table
        }) else {
            return Err(io::Error::other(TargetCapabilityFailure::new(
                "source transaction contains a table outside the active Route Projection",
            )));
        };
        let source_prefix = format!("catalog:{}.{}.", change.schema, change.table);
        let target_prefix = format!("catalog:{}.{}.", mapping.sink_schema, mapping.sink_table);
        for column in change.before.iter().chain(change.after.iter()).flatten() {
            let Some(_plan) = task.plans.iter().find(|plan| {
                plan.source_field.lineage_id == format!("{source_prefix}{}", column.name)
                    && plan
                        .target_field
                        .lineage_id
                        .ends_with(&format!(".{}", column.name))
                    && plan.target_field.lineage_id.starts_with(&target_prefix)
            }) else {
                return Err(io::Error::other(TargetCapabilityFailure::new(
                    "source transaction field has no saved ColumnConversionPlan",
                )));
            };
            // The saved plan fixes the destination representation, but it does
            // not prove that every runtime value fits it. The versioned Sink
            // prepares the selected representation, and the target database
            // decides whether the value is accepted inside the
            // Apply Transaction.  A database rejection therefore rolls back
            // DML and the checkpoint together.
        }
    }
    Ok(())
}

fn classify_endpoint_error(endpoint: &Endpoint, error: &io::Error) -> TargetApplyErrorKind {
    match endpoint.connector.adapter {
        AdapterKind::Mysql57 => mysql_5_7::classify_apply_error(error),
        AdapterKind::Mysql80 => mysql_8_0::classify_apply_error(error),
        AdapterKind::Mysql84 => mysql_8_4::classify_apply_error(error),
        AdapterKind::Postgresql15 | AdapterKind::Postgresql16 | AdapterKind::Postgresql17 => {
            postgresql_15::classify_apply_error(error)
        }
    }
}

fn run_v04_incremental(
    store: &Store,
    actor: i64,
    task: &crate::tasks::ReplicationTask,
    source: &Endpoint,
    sink: &Endpoint,
    source_uuid: &str,
    binding: &str,
    saved: Option<&Checkpoint>,
    mut writer: Option<Box<dyn Sink>>,
    stop: &Arc<AtomicBool>,
) -> Result<()> {
    let (mut stream, initial) = capture_v04(
        store,
        source,
        &task.id,
        &task.start_mode,
        saved,
        &task.mappings,
        stop,
    )
    .map_err(failure)?;
    if initial.source_uuid != source_uuid {
        return Err(Error::Conflict("检查期间源实例身份发生变化"));
    }
    let cp = writer
        .as_mut()
        .expect("Sink writer exists")
        .initialize(&initial)
        .map_err(failure)?;
    store.save_checkpoint(&task.id, &cp, 0)?;
    store.mark_running(&task.id, &cp)?;
    store.log_task(
        &task.id,
        "info",
        &format!(
            "{}：{} {}:{}；v0.4 定义绑定复制已启动",
            if saved.is_some() {
                "恢复同步"
            } else {
                "开始增量同步"
            },
            cp.mode,
            cp.file,
            cp.position
        ),
    )?;

    let mut durable = cp;
    let mut last_filtered = None;
    loop {
        let item = next_v04_with_source_recovery(&mut stream, &durable, stop, |checkpoint| {
            store
                .log_task(
                    &task.id,
                    "info",
                    &format!(
                        "Source 连接中断，从目的端已提交位点 {}:{} 恢复",
                        checkpoint.file, checkpoint.position
                    ),
                )
                .map_err(io::Error::other)?;
            capture_v04(
                store,
                source,
                &task.id,
                &task.start_mode,
                Some(checkpoint),
                &task.mappings,
                stop,
            )
        })
        .map_err(failure)?;
        let Some(batch) = item else {
            break;
        };
        if stop.load(Ordering::Acquire) {
            break;
        }
        let tx = batch.transaction().transaction().clone();
        let validated = change_event::validate(tx.clone()).map_err(failure)?;
        let plan = match store.plan_v04_batch_for_task(actor, task, &batch) {
            Ok(plan) => plan,
            Err(error) => {
                let error = io::Error::other(error.to_string());
                let diagnostic = apply_diagnostic(
                    &task.id,
                    &tx,
                    task.plan_set_digest.as_deref(),
                    &task.plans,
                    TargetApplyErrorKind::Capability,
                    &error,
                );
                store.log_task(&task.id, "error", &diagnostic)?;
                return Err(Error::Blocked(diagnostic));
            }
        };
        let Some(plan) = plan else {
            writer
                .as_mut()
                .expect("Sink writer exists")
                .observe(&tx)
                .map_err(failure)?;
            last_filtered = Some(tx);
            continue;
        };
        store.append_task_file(
            &task.id,
            "change_event.log",
            &safe_change_event_log(&validated),
        )?;
        let (cp, sql, rows, replayed) = match apply_v04_with_recovery(
            &mut writer,
            sink,
            &task.id,
            source_uuid,
            binding,
            &tx,
            &plan,
            stop,
        ) {
            Ok(result) => result,
            Err(error) => {
                if error.kind() == io::ErrorKind::Interrupted {
                    return Ok(());
                }
                let kind = classify_endpoint_error(sink, &error);
                let diagnostic = apply_diagnostic(
                    &task.id,
                    &tx,
                    task.plan_set_digest.as_deref(),
                    &task.plans,
                    kind,
                    &error,
                );
                store.log_task(&task.id, "error", &diagnostic)?;
                return Err(match kind.retry_classification() {
                    change_event::RetryClassification::NotRetryable
                    | change_event::RetryClassification::CommitUnknown => {
                        Error::Blocked(diagnostic)
                    }
                    change_event::RetryClassification::Retryable => Error::Validation(diagnostic),
                });
            }
        };
        store.save_checkpoint(&task.id, &cp, rows)?;
        durable = cp.clone();
        last_filtered = None;
        if !replayed {
            store.append_task_file(
                &task.id,
                "write.log",
                &format!(
                    "transaction={} rows={} plan_set_digest={} outcome={}\n",
                    tx.id,
                    rows,
                    task.plan_set_digest.as_deref().unwrap_or("unknown"),
                    plan.outcome().unwrap_or("missing"),
                ),
            )?;
            store.append_task_file(&task.id, "sql.log", &sql)?;
        }
        store.log_task(
            &task.id,
            "info",
            &format!(
                "{}v0.4事务 {}，{} 行；位点 {}:{}；结果 {}",
                if replayed {
                    "跳过已提交"
                } else {
                    "已提交"
                },
                tx.id,
                rows,
                cp.file,
                cp.position,
                plan.outcome().unwrap_or("unknown")
            ),
        )?;
    }
    if !stop.load(Ordering::Acquire) {
        return Err(Error::Validation(
            "Source v0.4 事务流已结束；进度保留，可重新启动".into(),
        ));
    }
    if let Some(tx) = last_filtered {
        let result = apply_with_recovery(
            &mut writer,
            sink,
            &task.id,
            source_uuid,
            binding,
            &tx,
            &task.plans,
            stop,
        );
        let (cp, _, _, _) = match result {
            Ok(result) => result,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Ok(()),
            Err(error) => {
                let kind = classify_endpoint_error(sink, &error);
                let diagnostic = apply_diagnostic(
                    &task.id,
                    &tx,
                    task.plan_set_digest.as_deref(),
                    &task.plans,
                    kind,
                    &error,
                );
                store.log_task(&task.id, "error", &diagnostic)?;
                return Err(Error::Blocked(diagnostic));
            }
        };
        store.save_checkpoint(&task.id, &cp, 0)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn apply_with_recovery(
    writer: &mut Option<Box<dyn Sink>>,
    endpoint: &Endpoint,
    task_id: &str,
    source_uuid: &str,
    binding: &str,
    tx: &ChangeTransaction,
    plans: &[ColumnConversionPlan],
    stop: &Arc<AtomicBool>,
) -> io::Result<(Checkpoint, String, usize, bool)> {
    let mut reopen = || open_sink(endpoint, task_id, source_uuid, binding);
    apply_with_recovery_using(writer, &mut reopen, tx, plans, stop)
}

fn apply_with_recovery_using(
    writer: &mut Option<Box<dyn Sink>>,
    reopen: &mut dyn FnMut() -> io::Result<Box<dyn Sink>>,
    tx: &ChangeTransaction,
    plans: &[ColumnConversionPlan],
    stop: &Arc<AtomicBool>,
) -> io::Result<(Checkpoint, String, usize, bool)> {
    apply_with_recovery_action(
        writer,
        reopen,
        tx,
        stop,
        &|sink| sink.apply(tx, plans),
        None,
    )
}

fn apply_v04_with_recovery_using(
    writer: &mut Option<Box<dyn Sink>>,
    reopen: &mut dyn FnMut() -> io::Result<Box<dyn Sink>>,
    tx: &ChangeTransaction,
    plan: &V04SqlPlan,
    stop: &AtomicBool,
) -> io::Result<(Checkpoint, String, usize, bool)> {
    if plan.source_transaction_id() != tx.id
        || plan.source_uuid() != tx.source.id
        || plan.commit_cursor() != &tx.commit_cursor
    {
        return Err(io::Error::other(
            "v0.4 SQL plan source transaction identity or cursor mismatch",
        ));
    }
    if plan.outcome().is_none() {
        return Err(io::Error::other(
            "v0.4 SQL plan has no durable conversion outcome summary",
        ));
    }
    apply_with_recovery_action(
        writer,
        reopen,
        tx,
        stop,
        &|sink| sink.apply_v04_plan(plan),
        Some(&|sink: &mut dyn Sink| sink.verify_v04_applied(plan)),
    )
}

fn apply_v04_with_recovery(
    writer: &mut Option<Box<dyn Sink>>,
    endpoint: &Endpoint,
    task_id: &str,
    source_uuid: &str,
    binding: &str,
    tx: &ChangeTransaction,
    plan: &V04SqlPlan,
    stop: &AtomicBool,
) -> io::Result<(Checkpoint, String, usize, bool)> {
    let mut reopen = || open_sink(endpoint, task_id, source_uuid, binding);
    apply_v04_with_recovery_using(writer, &mut reopen, tx, plan, stop)
}

fn apply_v04_route_with_recovery_using(
    writer: &mut Option<Box<dyn Sink>>,
    reopen: &mut dyn FnMut() -> io::Result<Box<dyn Sink>>,
    batch: &V04Transaction,
    sink: &ConnectorDescriptor,
    mappings: &[TableMapping],
    targets: &[V04TargetTableProbeSet],
    stop: &AtomicBool,
) -> io::Result<Option<(Checkpoint, String, usize, bool)>> {
    let Some(plan) = sink.plan_v04_route(batch, mappings, targets)? else {
        return Ok(None);
    };
    apply_v04_with_recovery_using(
        writer,
        reopen,
        batch.transaction().transaction(),
        &plan,
        stop,
    )
    .map(Some)
}

type SinkApplyOutcome = (Checkpoint, String, usize, bool);
type SinkApplyAction<'a> = dyn Fn(&mut dyn Sink) -> io::Result<SinkApplyOutcome> + 'a;
type SinkVerifyAction<'a> = dyn Fn(&mut dyn Sink) -> io::Result<()> + 'a;

fn apply_with_recovery_action(
    writer: &mut Option<Box<dyn Sink>>,
    reopen: &mut dyn FnMut() -> io::Result<Box<dyn Sink>>,
    tx: &ChangeTransaction,
    stop: &AtomicBool,
    apply: &SinkApplyAction<'_>,
    verify_applied: Option<&SinkVerifyAction<'_>>,
) -> io::Result<SinkApplyOutcome> {
    let mut retries = 0u8;
    loop {
        if stop.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "task stopped before the Sink Apply Transaction began",
            ));
        }
        let mut active = writer
            .take()
            .ok_or_else(|| io::Error::other("Sink writer is unavailable"))?;
        match apply(active.as_mut()) {
            Ok(result) => {
                *writer = Some(active);
                return Ok(result);
            }
            Err(error) => {
                let kind = active.classify_apply_error(&error);
                if kind == TargetApplyErrorKind::CommitUnknown {
                    // The old connection may not be usable and must release
                    // its task lock before a fresh authoritative read.
                    drop(active);
                    let mut recovered = match reopen() {
                        Ok(writer) => writer,
                        Err(_) => return Err(error),
                    };
                    let resolution = match recovered.resolve_commit_unknown(tx) {
                        Ok(resolution) => resolution,
                        Err(_) => return Err(error),
                    };
                    match resolution {
                        CommitResolution::Applied => {
                            if let Some(verify) = verify_applied {
                                verify(recovered.as_mut())?;
                            }
                            let checkpoint = recovered.checkpoint().ok_or(error)?;
                            *writer = Some(recovered);
                            return Ok((checkpoint, String::new(), 0, true));
                        }
                        CommitResolution::Unprovable => return Err(error),
                        CommitResolution::NotApplied => {
                            // This is a proven negative result, so one full
                            // replay is safe. A second unknown result remains
                            // unknown and is surfaced to the operator.
                            if stop.load(Ordering::Acquire) {
                                return Err(io::Error::new(
                                    io::ErrorKind::Interrupted,
                                    "task stopped before replaying the Sink Apply Transaction",
                                ));
                            }
                            match apply(recovered.as_mut()) {
                                Ok(result) => {
                                    *writer = Some(recovered);
                                    return Ok(result);
                                }
                                Err(replay_error) => {
                                    *writer = Some(recovered);
                                    return Err(replay_error);
                                }
                            }
                        }
                    }
                }
                if kind.is_retryable() && retries < MAX_APPLY_RETRIES {
                    retries += 1;
                    drop(active);
                    let backoff = std::time::Duration::from_millis(50 * (1u64 << retries));
                    std::thread::sleep(backoff);
                    if stop.load(Ordering::Acquire) {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "task stopped before retrying the Sink Apply Transaction",
                        ));
                    }
                    *writer = Some(reopen()?);
                    continue;
                }
                *writer = Some(active);
                return Err(error);
            }
        }
    }
}

pub(crate) fn run(store: &Store, actor: i64, id: &str, stop: &Arc<AtomicBool>) -> Result<()> {
    let task = store.task(id)?;
    store.log_task(id, "info", "正在检查库表与目的端 CDC.log_info")?;
    // start_task validated the saved plan before atomically activating this
    // configuration revision. Active tasks cannot be requalified, so repeating
    // the remote catalog/probe preflight here only delays worker startup.
    let source = store.endpoint_for_database(
        &task.source_id,
        task.source_revision,
        "reader",
        (!task.source_database.is_empty()).then_some(task.source_database.as_str()),
    )?;
    let sink = store.endpoint_for_database(
        &task.sink_id,
        task.sink_revision,
        "writer",
        (!task.sink_database.is_empty()).then_some(task.sink_database.as_str()),
    )?;
    let source_uuid = if let Some(major) = postgresql_major(source.connector.adapter) {
        identify_postgresql_source(&source, major).map_err(failure)?
    } else {
        store
            .catalog_connection_for_database(
                actor,
                &task.source_id,
                EndpointRole::Source,
                (!task.source_database.is_empty()).then_some(task.source_database.as_str()),
            )?
            .server_uuid
    };
    let binding_data = serde_json::to_vec(&(
        &task.source_id,
        &task.sink_id,
        task.source_database.clone(),
        task.sink_database.clone(),
        task.start_mode.clone(),
        &task.mappings,
        task.configuration_revision,
        task.plan_set_digest.clone(),
    ))
    .map_err(failure)?;
    let binding = format!("{:x}", Sha256::digest(binding_data));
    let mut writer = Some(open_sink(&sink, id, &source_uuid, &binding).map_err(failure)?);
    let mut saved = writer.as_ref().and_then(|writer| writer.checkpoint());
    crate::tasks::require_checkpoint_recovery_evidence(&task, saved.is_some())?;
    if saved.is_none() && task.runtime.checkpoint.is_some() {
        return Err(Error::Conflict(
            "目的端 CDC.log_info 中的任务进度丢失，禁止从最新位置重新开始",
        ));
    }
    let mut preopened_source = if !crate::tasks::task_uses_v04_runtime(task.plan_version.as_deref())
        && matches!(
            source.connector.adapter,
            AdapterKind::Postgresql15 | AdapterKind::Postgresql16 | AdapterKind::Postgresql17
        ) {
        Some(
            capture_postgresql_v03(
                &source,
                id,
                saved.as_ref(),
                stop,
                postgresql_major(source.connector.adapter).expect("PostgreSQL adapter"),
            )
            .map_err(failure)?,
        )
    } else {
        None
    };
    if stop.load(Ordering::Acquire) {
        return Ok(());
    }
    if source.connector.capabilities.supports_snapshot
        && saved.as_ref().is_none_or(|cp| cp.phase == "snapshot")
    {
        let tables: Vec<_> = task
            .mappings
            .iter()
            .map(|m| SnapshotTable {
                schema: m.source_schema.clone(),
                table: m.source_table.clone(),
                columns: m.columns.clone(),
            })
            .collect();
        writer
            .as_mut()
            .expect("Sink writer exists")
            .check_snapshot_targets(&tables)
            .map_err(failure)?;
        store.log_task(id,"info","首次全量：短暂全局读锁 → 取得 GTID/文件位点 → 建立共同快照 → 立即解锁；源端读取账号执行")?;
        let (mut snapshot, boundary) = match open_snapshot(&source, &task.start_mode, &tables, stop)
        {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(()),
            result => result.map_err(failure)?,
        };
        if boundary.source.id != source_uuid {
            return Err(Error::Conflict("快照源实例身份发生变化"));
        }
        let cp = writer
            .as_mut()
            .expect("Sink writer exists")
            .prepare_snapshot(&boundary)
            .map_err(failure)?;
        store.save_checkpoint(id, &cp, 0)?;
        store.mark_running(id, &cp)?;
        store.log_task(
            id,
            "info",
            &format!("源端全局读锁已释放。快照边界 {}", boundary.cursor.display),
        )?;
        let result = writer.as_mut().expect("Sink writer exists").copy_snapshot(
            &tables,
            &mut snapshot,
            &mut |batch, rows| {
                if stop.load(Ordering::Acquire) {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "snapshot cancelled",
                    ));
                }
                let message = format!(
                    "全量读取 {}.{}，累计暂存 {rows} 行（尚未提交）",
                    batch.schema, batch.table
                );
                store
                    .snapshot_progress(id, &message)
                    .map_err(io::Error::other)?;
                store
                    .log_task(id, "info", &message)
                    .map_err(io::Error::other)?;
                Ok(())
            },
        );
        drop(snapshot); // Release the common read view before starting binlog capture.
        let cp = match result {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                store.snapshot_progress(id, "全量已取消；未提交数据已回滚，下次启动重新全量")?;
                store.log_task(id, "info", "全量已取消；目的端全量事务已回滚")?;
                return Ok(());
            }
            result => result.map_err(failure)?,
        };
        store.save_checkpoint(id, &cp, 0)?;
        let message = format!(
            "全量已提交 {} 行；全量数据与进入增量的位点已原子提交",
            cp.snapshot_rows
        );
        store.log_task(id, "info", &message)?;
        store.append_task_file(id, "write.log", &format!("-- {message}"))?;
        saved = Some(cp);
        if stop.load(Ordering::Acquire) {
            return Ok(());
        }
    }
    if !source.connector.capabilities.supports_snapshot && saved.is_none() {
        store.log_task(
            id,
            "info",
            "PostgreSQL SourceAdapter 当前只提供增量复制；任务将从复制槽位起点开始读取",
        )?;
    }
    if crate::tasks::task_uses_v04_runtime(task.plan_version.as_deref()) {
        return run_v04_incremental(
            store,
            actor,
            &task,
            &source,
            &sink,
            &source_uuid,
            &binding,
            saved.as_ref(),
            writer,
            stop,
        );
    }
    let (mut stream, initial) = if let Some(source) = preopened_source.take() {
        source
    } else {
        capture(
            store,
            &source,
            id,
            &task.start_mode,
            saved.as_ref(),
            &task.mappings,
            stop,
        )
        .map_err(failure)?
    };
    if initial.source_uuid != source_uuid {
        return Err(Error::Conflict("检查期间源实例身份发生变化"));
    }
    let cp = writer
        .as_mut()
        .expect("Sink writer exists")
        .initialize(&initial)
        .map_err(failure)?;
    store.save_checkpoint(id, &cp, 0)?;
    store.mark_running(id, &cp)?;
    store.log_task(
        id,
        "info",
        &format!(
            "{}：{} {}:{}；复制进度以目的端 CDC.log_info 为准",
            if saved.is_some() {
                "恢复同步"
            } else {
                "开始增量同步"
            },
            cp.mode,
            cp.file,
            cp.position
        ),
    )?;
    let mut last_filtered = None;
    for item in &mut stream {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let tx = project(item.map_err(failure)?, &task.mappings);
        // No business effect: leaving the durable cursor behind is safe to replay.
        // Do not write a new Sink control transaction in response to control-only traffic.
        if tx.changes.is_empty() {
            writer
                .as_mut()
                .expect("Sink writer exists")
                .observe(&tx)
                .map_err(failure)?;
            last_filtered = Some(tx);
            continue;
        }
        let validated = change_event::validate(tx.clone()).map_err(failure)?;
        if let Err(error) = validate_runtime_plans(&task, &tx, &source, &sink) {
            let diagnostic = apply_diagnostic(
                id,
                &tx,
                task.plan_set_digest.as_deref(),
                &task.plans,
                TargetApplyErrorKind::Capability,
                &error,
            );
            store.log_task(id, "error", &diagnostic)?;
            return Err(Error::Blocked(diagnostic));
        }
        store.append_task_file(id, "change_event.log", &safe_change_event_log(&validated))?;
        let (cp, _sql, rows, replayed) = match apply_with_recovery(
            &mut writer,
            &sink,
            id,
            &source_uuid,
            &binding,
            &tx,
            &task.plans,
            stop,
        ) {
            Ok(result) => result,
            Err(error) => {
                if error.kind() == io::ErrorKind::Interrupted {
                    return Ok(());
                }
                let kind = classify_endpoint_error(&sink, &error);
                let diagnostic = apply_diagnostic(
                    id,
                    &tx,
                    task.plan_set_digest.as_deref(),
                    &task.plans,
                    kind,
                    &error,
                );
                store.log_task(id, "error", &diagnostic)?;
                return Err(match kind.retry_classification() {
                    change_event::RetryClassification::NotRetryable
                    | change_event::RetryClassification::CommitUnknown => {
                        Error::Blocked(diagnostic)
                    }
                    change_event::RetryClassification::Retryable => Error::Validation(diagnostic),
                });
            }
        };
        // A failure in local logging cannot roll back an already committed Sink transaction.
        // On restart its counters and cursor are recovered from the Sink.
        store.save_checkpoint(id, &cp, rows)?;
        last_filtered = None;
        if !replayed {
            store.append_task_file(
                id,
                "write.log",
                &format!(
                    "transaction={} rows={} plan_set_digest={}\n",
                    tx.id,
                    rows,
                    task.plan_set_digest.as_deref().unwrap_or("unknown"),
                ),
            )?;
        }
        store.log_task(
            id,
            "info",
            &format!(
                "{}事务 {}，{} 行；位点 {}:{}",
                if replayed {
                    "跳过已提交"
                } else {
                    "已提交"
                },
                tx.id,
                rows,
                cp.file,
                cp.position
            ),
        )?;
    }
    if !stop.load(Ordering::Acquire) {
        return Err(Error::Validation(
            "源端 binlog 流已结束；进度保留，可重新启动".into(),
        ));
    }
    if let Some(tx) = last_filtered {
        let result = apply_with_recovery(
            &mut writer,
            &sink,
            id,
            &source_uuid,
            &binding,
            &tx,
            &task.plans,
            stop,
        );
        let (cp, _, _, _) = match result {
            Ok(result) => result,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Ok(()),
            Err(error) => {
                let kind = classify_endpoint_error(&sink, &error);
                let diagnostic = apply_diagnostic(
                    id,
                    &tx,
                    task.plan_set_digest.as_deref(),
                    &task.plans,
                    kind,
                    &error,
                );
                store.log_task(id, "error", &diagnostic)?;
                return Err(match kind.retry_classification() {
                    change_event::RetryClassification::NotRetryable
                    | change_event::RetryClassification::CommitUnknown => {
                        Error::Blocked(diagnostic)
                    }
                    change_event::RetryClassification::Retryable => Error::Validation(diagnostic),
                });
            }
        };
        store.save_checkpoint(id, &cp, 0)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "qualification_recovery_tests.rs"]
mod qualification_recovery_tests;

#[cfg(test)]
#[path = "live_v04_recovery_tests.rs"]
mod live_v04_recovery_tests;

#[cfg(test)]
#[path = "live_v04_capture_tests.rs"]
mod live_v04_capture_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use change_event::{
        ColumnDatum, ConnectorIdentity, DefinitionReference, FailurePolicy, LocatorImpact,
        LogicalValue, LossAssessment, Operation, PlanConfirmationState, QualificationLevel,
        RiskLevel, RowChange, RuleReference, Source, SourceCursor, TargetRepresentation,
    };
    use std::sync::Mutex;

    #[test]
    fn idle_postgresql_stream_stops_without_another_source_transaction() {
        let (_sender, receiver) = sync_channel::<io::Result<PostgresqlBatch>>(1);
        let stop = Arc::new(AtomicBool::new(false));
        let mut stream = PostgresqlStream {
            receiver: Some(receiver),
            stop: Arc::clone(&stop),
            reader_stop: Arc::new(AtomicBool::new(false)),
            reader: None,
        };
        let stopped = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(100));
            stop.store(true, Ordering::Release);
        });
        let start = std::time::Instant::now();
        assert!(stream.next().is_none());
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
        stopped.join().unwrap();
    }

    #[test]
    fn transient_v04_source_disconnect_reopens_at_durable_checkpoint() {
        let mut checkpoint = test_checkpoint();
        checkpoint.mode = "postgresql_lsn".into();
        checkpoint.file = "0/100".into();
        checkpoint.position = parse_postgresql_lsn(&checkpoint.file).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mut stream: V04Stream = Box::new(std::iter::once(Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "source socket closed",
        ))));
        let mut reopened = 0;
        let next = next_v04_with_source_recovery(&mut stream, &checkpoint, &stop, |saved| {
            assert_eq!(saved.file, "0/100");
            assert_eq!(saved.position, checkpoint.position);
            reopened += 1;
            Ok((Box::new(std::iter::empty()), saved.clone()))
        })
        .unwrap();
        assert!(next.is_none());
        assert_eq!(
            reopened, 1,
            "transient Source failure must reopen the stream"
        );
    }

    fn test_checkpoint() -> Checkpoint {
        Checkpoint {
            source_uuid: "source".into(),
            sink_uuid: "sink".into(),
            mode: "binlog".into(),
            file: "binlog.000001".into(),
            position: 200,
            gtid_set: None,
            applied_transactions: 1,
            applied_rows: 1,
            phase: "incremental".into(),
            snapshot_rows: 0,
        }
    }

    fn test_transaction() -> ChangeTransaction {
        let cursor = |display: &str| SourceCursor {
            format: "test.cursor".into(),
            value: display.into(),
            display: display.into(),
        };
        ChangeTransaction {
            source: Source {
                kind: "test".into(),
                version: "1".into(),
                id: "source".into(),
            },
            id: "source:transaction-1".into(),
            begin_cursor: cursor("100"),
            commit_cursor: cursor("200"),
            changes: vec![RowChange {
                database: None,
                operation: Operation::Insert,
                schema: "source".into(),
                table: "items".into(),
                source_cursor: cursor("150"),
                source_timestamp: 1,
                schema_basis: "test".into(),
                before: None,
                after: Some(Vec::new()),
            }],
        }
    }

    fn diagnostic_plan() -> ColumnConversionPlan {
        let mut plan = ColumnConversionPlan {
            format: "cdc.column-conversion-plan.v1".into(),
            route_id: "task-1".into(),
            configuration_revision: "task-1:r1".into(),
            source_field: DefinitionReference::new(
                "catalog:source.items.message",
                "source-definition",
            ),
            target_field: DefinitionReference::new(
                "catalog:sink.items.message",
                "target-definition",
            ),
            source_connector: ConnectorIdentity::new("mysql", "5.7"),
            sink_connector: ConnectorIdentity::new("postgresql", "15"),
            source_build: None,
            target_build: None,
            source_mapping_id: "mysql.text".into(),
            source_mapping_version: "1".into(),
            target: TargetRepresentation::new("character varying(40)"),
            rule: RuleReference {
                id: "text.value_preserved".into(),
                version: "1".into(),
            },
            rule_digest: "rule-digest".into(),
            capability_code: "postgresql15.text.varchar".into(),
            capability_manifest_digest: "manifest-digest".into(),
            target_probe_digest: None,
            qualification: QualificationLevel::RangeChecked,
            risk: RiskLevel::Low,
            risk_code: Some("text.length".into()),
            loss: LossAssessment::default(),
            examples: Vec::new(),
            locator_impact: LocatorImpact::NotUsed,
            confirmation: PlanConfirmationState::NotRequired,
            parameters: std::collections::BTreeMap::new(),
            failure_policy: FailurePolicy::Reject,
            input_digest: "input-digest".into(),
            plan_digest: String::new(),
        };
        plan.plan_digest = plan.computed_digest();
        plan
    }

    struct InjectedSink {
        checkpoint: Checkpoint,
        fail_once: bool,
        attempts: Arc<Mutex<Vec<(String, usize)>>>,
        unknown_resolution: Option<CommitResolution>,
        verification_error: bool,
        verified: Arc<AtomicBool>,
        stop_on_resolution: Option<Arc<AtomicBool>>,
    }

    impl Sink for InjectedSink {
        fn check_snapshot_targets(&mut self, _tables: &[SnapshotTable]) -> io::Result<()> {
            Ok(())
        }

        fn prepare_snapshot(&mut self, _boundary: &SnapshotBoundary) -> io::Result<Checkpoint> {
            Ok(self.checkpoint.clone())
        }

        fn copy_snapshot(
            &mut self,
            _tables: &[SnapshotTable],
            _batches: &mut dyn Iterator<Item = io::Result<SnapshotBatch>>,
            _progress: &mut SnapshotProgress<'_>,
        ) -> io::Result<Checkpoint> {
            Ok(self.checkpoint.clone())
        }

        fn observe(&mut self, _tx: &ChangeTransaction) -> io::Result<()> {
            Ok(())
        }

        fn checkpoint(&self) -> Option<Checkpoint> {
            Some(self.checkpoint.clone())
        }

        fn initialize(&mut self, checkpoint: &Checkpoint) -> io::Result<Checkpoint> {
            self.checkpoint = checkpoint.clone();
            Ok(self.checkpoint.clone())
        }

        fn apply(
            &mut self,
            tx: &ChangeTransaction,
            _plans: &[ColumnConversionPlan],
        ) -> io::Result<(Checkpoint, String, usize, bool)> {
            self.attempts
                .lock()
                .expect("fault-injection attempt log should not be poisoned")
                .push((tx.id.clone(), tx.changes.len()));
            if self.fail_once {
                self.fail_once = false;
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "injected connection failure",
                ));
            }
            Ok((
                self.checkpoint.clone(),
                "complete transaction".into(),
                tx.changes.len(),
                false,
            ))
        }

        fn apply_v04_plan(
            &mut self,
            plan: &crate::registry::V04SqlPlan,
        ) -> io::Result<(Checkpoint, String, usize, bool)> {
            self.attempts
                .lock()
                .expect("fault-injection attempt log should not be poisoned")
                .push((
                    plan.source_transaction_id().to_owned(),
                    plan.statements().len(),
                ));
            if self.fail_once {
                self.fail_once = false;
                if self.unknown_resolution.is_some() {
                    return Err(io::Error::other("injected commit unknown"));
                }
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "injected v0.4 connection failure",
                ));
            }
            Ok((
                self.checkpoint.clone(),
                "complete v0.4 transaction".into(),
                plan.statements().len(),
                false,
            ))
        }

        fn classify_apply_error(&self, error: &io::Error) -> TargetApplyErrorKind {
            if error.to_string() == "injected commit unknown" {
                TargetApplyErrorKind::CommitUnknown
            } else if error.kind() == io::ErrorKind::TimedOut {
                TargetApplyErrorKind::Connection
            } else {
                TargetApplyErrorKind::Sql
            }
        }

        fn resolve_commit_unknown(
            &mut self,
            _tx: &ChangeTransaction,
        ) -> io::Result<CommitResolution> {
            if let Some(stop) = &self.stop_on_resolution {
                stop.store(true, Ordering::Release);
            }
            Ok(self
                .unknown_resolution
                .unwrap_or(CommitResolution::Unprovable))
        }

        fn verify_v04_applied(&mut self, _plan: &V04SqlPlan) -> io::Result<()> {
            self.verified.store(true, Ordering::Release);
            if self.verification_error {
                return Err(io::Error::other("injected durable outcome mismatch"));
            }
            Ok(())
        }
    }

    #[test]
    fn fault_injection_replays_complete_source_transaction_after_connection_failure() {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let initial = InjectedSink {
            checkpoint: test_checkpoint(),
            fail_once: true,
            attempts: attempts.clone(),
            unknown_resolution: None,
            verification_error: false,
            verified: Arc::new(AtomicBool::new(false)),
            stop_on_resolution: None,
        };
        let reopened = attempts.clone();
        let mut writer: Option<Box<dyn Sink>> = Some(Box::new(initial));
        let mut reopen = || {
            Ok(Box::new(InjectedSink {
                checkpoint: test_checkpoint(),
                fail_once: false,
                attempts: reopened.clone(),
                unknown_resolution: None,
                verification_error: false,
                verified: Arc::new(AtomicBool::new(false)),
                stop_on_resolution: None,
            }) as Box<dyn Sink>)
        };
        let stop = Arc::new(AtomicBool::new(false));
        let transaction = test_transaction();
        let (_, _, rows, replayed) =
            apply_with_recovery_using(&mut writer, &mut reopen, &transaction, &[], &stop)
                .expect("the complete transaction should recover after the injected failure");

        let attempts = attempts
            .lock()
            .expect("fault-injection attempt log should not be poisoned")
            .clone();
        assert_eq!(
            attempts,
            vec![(transaction.id.clone(), 1), (transaction.id, 1)]
        );
        assert_eq!(rows, 1);
        assert!(!replayed);
    }

    #[test]
    fn v04_fault_injection_replays_the_complete_plan_after_connection_failure() {
        use change_event::{V04JsonReader, V04TargetTableProbeSet};
        use flate2::read::GzDecoder;
        use std::io::{Cursor, Read};

        let source = include_str!(
            "../../../tests/fixtures/v04-source-transactions/mysql_5_7_all_types_dml_v04.jsonl"
        );
        let batch = V04JsonReader::new(Cursor::new(source))
            .next_transaction()
            .unwrap()
            .unwrap();
        let compressed = include_bytes!(
            "../../../tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz"
        );
        let mut decoded = Vec::new();
        GzDecoder::new(&compressed[..])
            .read_to_end(&mut decoded)
            .unwrap();
        let targets: std::collections::BTreeMap<String, V04TargetTableProbeSet> =
            serde_json::from_slice(&decoded).unwrap();
        let mut target = targets["mysql_5_7__mysql_5_7"].clone();
        target.binding.source_definition_fingerprint = batch.definitions()[0].fingerprint.clone();
        let sink = crate::registry::SinkRegistry.find("mysql", "5.7").unwrap();
        let plan = sink.plan_v04_for_targets(&batch, &[target]).unwrap();
        let route_target = targets["mysql_5_7__mysql_5_7"].clone();
        let mapping = TableMapping {
            source_schema: batch.definitions()[0].schema.clone(),
            source_table: batch.definitions()[0].table.clone(),
            sink_schema: route_target.binding.target_schema.clone(),
            sink_table: route_target.binding.target_table.clone(),
            columns: vec!["id".into(), "tiny_signed".into()],
            conversion_options: std::collections::BTreeMap::new(),
        };
        let mut route_target = route_target;
        route_target.binding.source_definition_fingerprint =
            batch.definitions()[0].fingerprint.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let mut writer: Option<Box<dyn Sink>> = Some(Box::new(InjectedSink {
            checkpoint: test_checkpoint(),
            fail_once: true,
            attempts: attempts.clone(),
            unknown_resolution: None,
            verification_error: false,
            verified: Arc::new(AtomicBool::new(false)),
            stop_on_resolution: None,
        }));
        let reopened = attempts.clone();
        let mut reopen = || {
            Ok(Box::new(InjectedSink {
                checkpoint: test_checkpoint(),
                fail_once: false,
                attempts: reopened.clone(),
                unknown_resolution: None,
                verification_error: false,
                verified: Arc::new(AtomicBool::new(false)),
                stop_on_resolution: None,
            }) as Box<dyn Sink>)
        };
        let source_tx = batch.transaction().transaction();
        let (_, _, rows, replayed) = apply_v04_route_with_recovery_using(
            &mut writer,
            &mut reopen,
            &batch,
            sink,
            std::slice::from_ref(&mapping),
            std::slice::from_ref(&route_target),
            &AtomicBool::new(false),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![(source_tx.id.clone(), 1), (source_tx.id.clone(), 1),]
        );
        assert_eq!(rows, 1);
        assert!(!replayed);
        let unrelated_mapping = TableMapping {
            source_schema: "unrelated".into(),
            ..mapping.clone()
        };
        assert!(
            apply_v04_route_with_recovery_using(
                &mut writer,
                &mut reopen,
                &batch,
                sink,
                &[unrelated_mapping],
                &[],
                &AtomicBool::new(false),
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(attempts.lock().unwrap().len(), 2);
        let mut wrong_source = source_tx.clone();
        wrong_source.source.id = "different-source".into();
        assert!(
            apply_v04_with_recovery_using(
                &mut writer,
                &mut reopen,
                &wrong_source,
                &plan,
                &AtomicBool::new(false),
            )
            .is_err()
        );
        let mut wrong_cursor = source_tx.clone();
        wrong_cursor.commit_cursor.value = "different-cursor".into();
        assert!(
            apply_v04_with_recovery_using(
                &mut writer,
                &mut reopen,
                &wrong_cursor,
                &plan,
                &AtomicBool::new(false),
            )
            .is_err()
        );
        assert_eq!(attempts.lock().unwrap().len(), 2);
        let mut wrong_tx = source_tx.clone();
        wrong_tx.id = "different-source-transaction".into();
        assert!(
            apply_v04_with_recovery_using(
                &mut writer,
                &mut reopen,
                &wrong_tx,
                &plan,
                &AtomicBool::new(false),
            )
            .is_err()
        );
        assert_eq!(attempts.lock().unwrap().len(), 2);
    }

    #[test]
    fn v04_unknown_commit_requires_durable_outcome_and_honors_stop_before_replay() {
        use change_event::{V04JsonReader, V04TargetTableProbeSet};
        use flate2::read::GzDecoder;
        use std::io::{Cursor, Read};

        let source = include_str!(
            "../../../tests/fixtures/v04-source-transactions/mysql_5_7_all_types_dml_v04.jsonl"
        );
        let batch = V04JsonReader::new(Cursor::new(source))
            .next_transaction()
            .unwrap()
            .unwrap();
        let compressed = include_bytes!(
            "../../../tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz"
        );
        let mut decoded = Vec::new();
        GzDecoder::new(&compressed[..])
            .read_to_end(&mut decoded)
            .unwrap();
        let targets: std::collections::BTreeMap<String, V04TargetTableProbeSet> =
            serde_json::from_slice(&decoded).unwrap();
        let mut target = targets["mysql_5_7__mysql_5_7"].clone();
        target.binding.source_definition_fingerprint = batch.definitions()[0].fingerprint.clone();
        let sink = crate::registry::SinkRegistry.find("mysql", "5.7").unwrap();
        let plan = sink.plan_v04_for_targets(&batch, &[target]).unwrap();
        let tx = batch.transaction().transaction();

        for (resolution, verification_error, stop_during_resolution) in [
            (CommitResolution::Applied, true, false),
            (CommitResolution::Applied, false, false),
            (CommitResolution::NotApplied, false, true),
        ] {
            let attempts = Arc::new(Mutex::new(Vec::new()));
            let verified = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let mut writer: Option<Box<dyn Sink>> = Some(Box::new(InjectedSink {
                checkpoint: test_checkpoint(),
                fail_once: true,
                attempts: attempts.clone(),
                unknown_resolution: Some(resolution),
                verification_error,
                verified: verified.clone(),
                stop_on_resolution: None,
            }));
            let mut reopen = || {
                Ok(Box::new(InjectedSink {
                    checkpoint: test_checkpoint(),
                    fail_once: false,
                    attempts: attempts.clone(),
                    unknown_resolution: Some(resolution),
                    verification_error,
                    verified: verified.clone(),
                    stop_on_resolution: stop_during_resolution.then_some(stop.clone()),
                }) as Box<dyn Sink>)
            };
            let result =
                apply_v04_with_recovery_using(&mut writer, &mut reopen, tx, &plan, stop.as_ref());
            if verification_error {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("durable outcome mismatch")
                );
                assert!(verified.load(Ordering::Acquire));
                assert_eq!(attempts.lock().unwrap().len(), 1);
            } else if stop_during_resolution {
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted);
                assert_eq!(attempts.lock().unwrap().len(), 1);
            } else {
                assert!(result.unwrap().3);
                assert!(verified.load(Ordering::Acquire));
                assert_eq!(attempts.lock().unwrap().len(), 1);
            }
        }
    }

    #[test]
    fn apply_diagnostic_identifies_plan_context_without_logging_the_value() {
        let mut transaction = test_transaction();
        transaction.changes[0].after = Some(vec![ColumnDatum {
            ordinal: 0,
            name: "message".into(),
            native_type: "varchar(40)".into(),
            primary_key_ordinal: None,
            generated: false,
            collation: None,
            datum: change_event::Datum::Value(LogicalValue::Text {
                charset: "utf8mb4".into(),
                bytes_base64url: "c2Vuc2l0aXZlLXZhbHVl".into(),
                text: Some("sensitive-value".into()),
            }),
        }]);
        let plan = diagnostic_plan();
        let mut failure = TargetCapabilityFailure::new("the value exceeds the qualified length");
        failure.source_field_lineage = Some(plan.source_field.lineage_id.clone());
        failure.target_field_lineage = Some(plan.target_field.lineage_id.clone());
        let error = io::Error::other(
            failure
                .with_code("target_capability.length_exceeded")
                .with_route("task-1")
                .with_plan_digest(plan.plan_digest.clone()),
        );

        let diagnostic = apply_diagnostic(
            "task-1",
            &transaction,
            Some("plan-set-digest"),
            std::slice::from_ref(&plan),
            TargetApplyErrorKind::Conversion,
            &error,
        );
        let value: serde_json::Value =
            serde_json::from_str(&diagnostic).expect("diagnostic should be JSON");
        assert_eq!(value["task_id"], "task-1");
        assert_eq!(value["source_cursor"], "200");
        assert_eq!(value["object"], "source.items");
        assert_eq!(value["field"], "message");
        assert_eq!(value["plan"]["digest"], plan.plan_digest);
        assert_eq!(value["plan"]["target_type"], "character varying(40)");
        assert_eq!(value["value_category"], "value");
        assert_eq!(value["reason"], "the value exceeds the qualified length");
        assert_eq!(
            value["retry_advice"],
            "route is blocked; fix or requalify the saved plan before resuming"
        );
        assert!(!diagnostic.contains("sensitive-value"));
        assert!(!diagnostic.contains("c2Vuc2l0aXZlLXZhbHVl"));
    }
}
