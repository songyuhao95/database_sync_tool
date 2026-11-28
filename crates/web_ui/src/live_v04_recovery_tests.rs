use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    ColumnDatum, Datum, LogicalType, LogicalValue, Operation, RowChange, Source, SourceCursor,
    V04ColumnDefinition, V04TableDefinition, V04Transaction, validate,
};
use mysql_driver::{Conn, OptsBuilder, TxOpts, prelude::Queryable};
use std::{
    env,
    error::Error as StdError,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

type TestResult = std::result::Result<(), Box<dyn StdError + Send + Sync>>;

fn target_config(version: &str) -> io::Result<mysql_5_7::TargetConfig> {
    let mut config = mysql_5_7::TargetConfig::new(
        env::var("CDC_MYSQL_HOST").unwrap_or_else(|_| "192.168.0.10".into()),
        env::var("CDC_MYSQL_WRITER_USER").unwrap_or_else(|_| "mysql_writer".into()),
        env::var("CDC_MYSQL_WRITER_PASSWORD").map_err(io::Error::other)?,
    );
    let port_key = match version {
        "5.7" => "CDC_MYSQL57_PORT",
        "8.0" => "CDC_MYSQL80_PORT",
        "8.4" => "CDC_MYSQL84_PORT",
        _ => return Err(io::Error::other("unsupported MySQL Sink version")),
    };
    config.port = env::var(port_key)
        .map_err(io::Error::other)?
        .parse()
        .map_err(io::Error::other)?;
    Ok(config)
}

fn connect(config: &mysql_5_7::TargetConfig) -> mysql_driver::Result<Conn> {
    Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(config.host.clone()))
            .tcp_port(config.port)
            .user(Some(config.user.clone()))
            .pass(Some(config.password.clone())),
    )
}

struct Cleanup {
    config: mysql_5_7::TargetConfig,
    task: String,
    table: String,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Ok(mut conn) = connect(&self.config) {
            let _ = conn.exec_drop(
                "DELETE FROM CDC.conversion_outcome WHERE task_id=?",
                (&self.task,),
            );
            let _ = conn.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&self.task,));
            let _ = conn.query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{}`", self.table));
        }
    }
}

fn cursor(position: u32) -> SourceCursor {
    let mut bytes = b"mysql-bin.000001\0".to_vec();
    bytes.extend_from_slice(&position.to_be_bytes());
    SourceCursor {
        format: "mysql.binlog.file-position.v1".into(),
        value: URL_SAFE_NO_PAD.encode(bytes),
        display: format!("mysql-bin.000001:{position}"),
    }
}

fn insert_batch(table: &str) -> io::Result<V04Transaction> {
    let definition = V04TableDefinition {
        source: Source {
            kind: "mysql".into(),
            version: "5.7.44".into(),
            id: "mysql-source-recovery".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: table.into(),
        effective_cursor: cursor(4),
        codec_version: "mysql-5.7.source-type-mapping.v1".into(),
        server_build: "5.7.44".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "id".into(),
            native_type: "bigint".into(),
            logical_type: Some(LogicalType::integer(true, 64)),
            primary_key_ordinal: Some(0),
            unique_constraint_member: Some(true),
            unique_singleton_full_value: None,
            nullable: false,
            generated: false,
            source_type_identity: None,
            collation: None,
        }],
        fingerprint: String::new(),
    }
    .seal();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "mysql-source-recovery:43".into(),
        begin_cursor: cursor(4),
        commit_cursor: cursor(150),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: cursor(4),
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: "id".into(),
                native_type: "bigint".into(),
                primary_key_ordinal: Some(0),
                generated: false,
                collation: None,
                datum: Datum::Value(LogicalValue::Integer {
                    signed: true,
                    bits: 64,
                    value: "7".into(),
                }),
            }]),
        }],
    })
    .map_err(io::Error::other)?;
    V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .map_err(io::Error::other)
}

#[derive(Clone, Copy, Debug)]
enum FaultMoment {
    BeforeCommit,
    AfterCommit,
}

impl std::fmt::Display for FaultMoment {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeforeCommit => formatter.write_str("injected connection loss before COMMIT"),
            Self::AfterCommit => formatter.write_str("injected acknowledgment loss after COMMIT"),
        }
    }
}

impl StdError for FaultMoment {}

fn lose_connection_before_commit(
    config: &mysql_5_7::TargetConfig,
    task: &str,
    table: &str,
    transaction_id: &str,
) -> io::Result<()> {
    let mut conn = connect(config).map_err(io::Error::other)?;
    let mut transaction = conn
        .start_transaction(TxOpts::default())
        .map_err(io::Error::other)?;
    transaction
        .query_drop(format!("INSERT INTO CDC_test.`{table}` (id) VALUES (7)"))
        .map_err(io::Error::other)?;
    transaction
        .exec_drop(
            "INSERT INTO CDC.conversion_outcome(task_id,source_transaction_id,summary) VALUES(?,?,?)",
            (task, transaction_id, "{}"),
        )
        .map_err(io::Error::other)?;
    transaction
        .exec_drop(
            "UPDATE CDC.log_info SET binlog_position=150,last_transaction_id=?,revision=revision+1,applied_transactions=applied_transactions+1,applied_rows=applied_rows+1 WHERE task_id=?",
            (transaction_id, task),
        )
        .map_err(io::Error::other)?;
    let connection_id: u64 = transaction
        .query_first("SELECT CONNECTION_ID()")
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("MySQL connection ID is missing"))?;
    let mut killer = connect(config).map_err(io::Error::other)?;
    killer
        .query_drop(format!("KILL CONNECTION {connection_id}"))
        .map_err(io::Error::other)?;
    drop(transaction);
    drop(conn);
    Ok(())
}

struct ConnectionLossSink {
    inner: Box<dyn Sink>,
    fault: Option<FaultMoment>,
    config: mysql_5_7::TargetConfig,
    task: String,
    table: String,
    verified: Arc<AtomicBool>,
    resolutions: Arc<Mutex<Vec<CommitResolution>>>,
}

impl Sink for ConnectionLossSink {
    fn check_snapshot_targets(&mut self, tables: &[SnapshotTable]) -> io::Result<()> {
        self.inner.check_snapshot_targets(tables)
    }

    fn prepare_snapshot(&mut self, boundary: &SnapshotBoundary) -> io::Result<Checkpoint> {
        self.inner.prepare_snapshot(boundary)
    }

    fn copy_snapshot(
        &mut self,
        tables: &[SnapshotTable],
        batches: &mut dyn Iterator<Item = io::Result<SnapshotBatch>>,
        progress: &mut SnapshotProgress<'_>,
    ) -> io::Result<Checkpoint> {
        self.inner.copy_snapshot(tables, batches, progress)
    }

    fn observe(&mut self, tx: &ChangeTransaction) -> io::Result<()> {
        self.inner.observe(tx)
    }

    fn checkpoint(&self) -> Option<Checkpoint> {
        self.inner.checkpoint()
    }

    fn initialize(&mut self, cp: &Checkpoint) -> io::Result<Checkpoint> {
        self.inner.initialize(cp)
    }

    fn apply(
        &mut self,
        tx: &ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> io::Result<(Checkpoint, String, usize, bool)> {
        self.inner.apply(tx, plans)
    }

    fn apply_v04_plan(
        &mut self,
        plan: &V04SqlPlan,
    ) -> io::Result<(Checkpoint, String, usize, bool)> {
        match self.fault.take() {
            Some(FaultMoment::BeforeCommit) => {
                lose_connection_before_commit(
                    &self.config,
                    &self.task,
                    &self.table,
                    plan.source_transaction_id(),
                )?;
                Err(io::Error::other(FaultMoment::BeforeCommit))
            }
            Some(FaultMoment::AfterCommit) => {
                self.inner.apply_v04_plan(plan)?;
                Err(io::Error::other(FaultMoment::AfterCommit))
            }
            None => self.inner.apply_v04_plan(plan),
        }
    }

    fn verify_v04_applied(&mut self, plan: &V04SqlPlan) -> io::Result<()> {
        self.inner.verify_v04_applied(plan)?;
        self.verified.store(true, Ordering::Release);
        Ok(())
    }

    fn classify_apply_error(&self, error: &io::Error) -> TargetApplyErrorKind {
        if error
            .get_ref()
            .and_then(|source| source.downcast_ref::<FaultMoment>())
            .is_some()
        {
            TargetApplyErrorKind::CommitUnknown
        } else {
            self.inner.classify_apply_error(error)
        }
    }

    fn resolve_commit_unknown(&mut self, tx: &ChangeTransaction) -> io::Result<CommitResolution> {
        let resolution = self.inner.resolve_commit_unknown(tx)?;
        self.resolutions.lock().unwrap().push(resolution);
        Ok(resolution)
    }
}

#[test]
#[ignore = "requires the configured MySQL 5.7 Sink test instance"]
fn mysql57_post_commit_ack_simulation_uses_worker_helper() -> TestResult {
    run_recovery("5.7", FaultMoment::AfterCommit)
}

#[test]
#[ignore = "requires the configured MySQL 5.7 Sink test instance"]
fn mysql57_manual_rollback_worker_helper_replays_once() -> TestResult {
    run_recovery("5.7", FaultMoment::BeforeCommit)
}

#[test]
#[ignore = "requires the configured MySQL 8.0 Sink test instance"]
fn mysql80_post_commit_ack_simulation_uses_worker_helper() -> TestResult {
    run_recovery("8.0", FaultMoment::AfterCommit)
}

#[test]
#[ignore = "requires the configured MySQL 8.0 Sink test instance"]
fn mysql80_manual_rollback_worker_helper_replays_once() -> TestResult {
    run_recovery("8.0", FaultMoment::BeforeCommit)
}

#[test]
#[ignore = "requires the configured MySQL 8.4 Sink test instance"]
fn mysql84_post_commit_ack_simulation_uses_worker_helper() -> TestResult {
    run_recovery("8.4", FaultMoment::AfterCommit)
}

#[test]
#[ignore = "requires the configured MySQL 8.4 Sink test instance"]
fn mysql84_manual_rollback_worker_helper_replays_once() -> TestResult {
    run_recovery("8.4", FaultMoment::BeforeCommit)
}

fn versioned_config<T>(config: &mysql_5_7::TargetConfig) -> T
where
    T: FromMysqlRecoveryConfig,
{
    T::from_recovery_config(config)
}

trait FromMysqlRecoveryConfig {
    fn from_recovery_config(config: &mysql_5_7::TargetConfig) -> Self;
}

macro_rules! versioned_config {
    ($module:ident) => {
        impl FromMysqlRecoveryConfig for $module::TargetConfig {
            fn from_recovery_config(config: &mysql_5_7::TargetConfig) -> Self {
                Self {
                    host: config.host.clone(),
                    port: config.port,
                    user: config.user.clone(),
                    password: config.password.clone(),
                }
            }
        }
    };
}
versioned_config!(mysql_8_0);
versioned_config!(mysql_8_4);

fn recovery_plan(
    version: &str,
    config: &mysql_5_7::TargetConfig,
    batch: &V04Transaction,
    table: &str,
) -> io::Result<V04SqlPlan> {
    match version {
        "5.7" => {
            let probe = mysql_5_7::probe_target(config, "CDC_test", table, "id")?;
            Ok(V04SqlPlan::Mysql57(
                mysql_5_7::SinkAdapter::new().plan_v04_with_probes(batch, &[probe])?,
            ))
        }
        "8.0" => {
            let config = versioned_config::<mysql_8_0::TargetConfig>(config);
            let probe = mysql_8_0::probe_target(&config, "CDC_test", table, "id")?;
            Ok(V04SqlPlan::Mysql80(
                mysql_8_0::SinkAdapter::new().plan_v04_with_probes(batch, &[probe])?,
            ))
        }
        "8.4" => {
            let config = versioned_config::<mysql_8_4::TargetConfig>(config);
            let probe = mysql_8_4::probe_target(&config, "CDC_test", table, "id")?;
            Ok(V04SqlPlan::Mysql84(
                mysql_8_4::SinkAdapter::new().plan_v04_with_probes(batch, &[probe])?,
            ))
        }
        _ => Err(io::Error::other("unsupported MySQL Sink version")),
    }
}

fn open_recovery_writer(
    version: &str,
    config: &mysql_5_7::TargetConfig,
    task: &str,
    source_id: &str,
    binding: &str,
    initialize: bool,
) -> io::Result<Box<dyn Sink>> {
    macro_rules! open {
        ($module:ident, $config:expr) => {{
            let mut writer = $module::CheckpointWriter::open(&$config, task, source_id, binding)?;
            if initialize {
                writer.initialize("binlog", "mysql-bin.000001", 4, None)?;
            }
            Ok(Box::new(writer) as Box<dyn Sink>)
        }};
    }
    match version {
        "5.7" => open!(mysql_5_7, config.clone()),
        "8.0" => open!(
            mysql_8_0,
            versioned_config::<mysql_8_0::TargetConfig>(config)
        ),
        "8.4" => open!(
            mysql_8_4,
            versioned_config::<mysql_8_4::TargetConfig>(config)
        ),
        _ => Err(io::Error::other("unsupported MySQL Sink version")),
    }
}

fn run_recovery(version: &str, fault: FaultMoment) -> TestResult {
    let config = target_config(version)?;
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let task = format!("v04_recovery_{tag}");
    let table = format!("v04_recovery_{tag}");
    let _cleanup = Cleanup {
        config: config.clone(),
        task: task.clone(),
        table: table.clone(),
    };
    let mut admin = connect(&config)?;
    admin.query_drop(format!(
        "CREATE TABLE CDC_test.`{table}` (id BIGINT NOT NULL PRIMARY KEY) ENGINE=InnoDB"
    ))?;
    let batch = insert_batch(&table)?;
    let plan = recovery_plan(version, &config, &batch, &table)?;
    let binding = "a".repeat(64);
    let initial = open_recovery_writer(
        version,
        &config,
        &task,
        &batch.definitions()[0].source.id,
        &binding,
        true,
    )?;
    let verified = Arc::new(AtomicBool::new(false));
    let resolutions = Arc::new(Mutex::new(Vec::new()));
    let mut writer: Option<Box<dyn Sink>> = Some(Box::new(ConnectionLossSink {
        inner: initial,
        fault: Some(fault),
        config: config.clone(),
        task: task.clone(),
        table: table.clone(),
        verified: verified.clone(),
        resolutions: resolutions.clone(),
    }));
    let mut reopen = || {
        if matches!(fault, FaultMoment::BeforeCommit) {
            let mut observer = connect(&config).map_err(io::Error::other)?;
            let row_count: u64 = observer
                .query_first(format!("SELECT COUNT(*) FROM CDC_test.`{table}`"))
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("target row count is missing"))?;
            let position: u64 = observer
                .exec_first(
                    "SELECT binlog_position FROM CDC.log_info WHERE task_id=?",
                    (&task,),
                )
                .map_err(io::Error::other)?
                .ok_or_else(|| io::Error::other("target checkpoint is missing"))?;
            let outcome: Option<String> = observer
                .exec_first(
                    "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                    (&task, plan.source_transaction_id()),
                )
                .map_err(io::Error::other)?;
            if row_count != 0 || position != 4 || outcome.is_some() {
                return Err(io::Error::other(
                    "pre-COMMIT disconnect did not roll back all target records",
                ));
            }
        }
        Ok(Box::new(ConnectionLossSink {
            inner: open_recovery_writer(
                version,
                &config,
                &task,
                &batch.definitions()[0].source.id,
                &binding,
                false,
            )?,
            fault: None,
            config: config.clone(),
            task: task.clone(),
            table: table.clone(),
            verified: verified.clone(),
            resolutions: resolutions.clone(),
        }) as Box<dyn Sink>)
    };
    let (checkpoint, _, rows, replayed) = apply_v04_with_recovery_using(
        &mut writer,
        &mut reopen,
        batch.transaction().transaction(),
        &plan,
        &AtomicBool::new(false),
    )?;
    assert_eq!(checkpoint.position, 150);
    assert_eq!(checkpoint.applied_transactions, 1);
    assert_eq!(checkpoint.applied_rows, 1);
    assert_eq!(
        rows,
        if matches!(fault, FaultMoment::AfterCommit) {
            0
        } else {
            1
        }
    );
    assert_eq!(replayed, matches!(fault, FaultMoment::AfterCommit));
    assert_eq!(
        verified.load(Ordering::Acquire),
        matches!(fault, FaultMoment::AfterCommit)
    );
    assert_eq!(
        *resolutions.lock().unwrap(),
        vec![if matches!(fault, FaultMoment::AfterCommit) {
            CommitResolution::Applied
        } else {
            CommitResolution::NotApplied
        }]
    );
    let row_count: u64 = admin
        .query_first(format!("SELECT COUNT(*) FROM CDC_test.`{table}`"))?
        .unwrap();
    assert_eq!(row_count, 1);
    let outcome: Option<String> = admin.exec_first(
        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
        (&task, plan.source_transaction_id()),
    )?;
    assert!(outcome.is_some());
    drop(writer);
    drop(admin);
    drop(_cleanup);
    let mut observer = connect(&config)?;
    let remaining_tables: u64 = observer.exec_first(
        "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='CDC_test' AND TABLE_NAME=?",
        (&table,),
    )?.unwrap();
    let remaining_checkpoints: u64 = observer
        .exec_first(
            "SELECT COUNT(*) FROM CDC.log_info WHERE task_id=?",
            (&task,),
        )?
        .unwrap();
    let remaining_outcomes: u64 = observer
        .exec_first(
            "SELECT COUNT(*) FROM CDC.conversion_outcome WHERE task_id=?",
            (&task,),
        )?
        .unwrap();
    assert_eq!(
        (remaining_tables, remaining_checkpoints, remaining_outcomes),
        (0, 0, 0)
    );
    Ok(())
}
