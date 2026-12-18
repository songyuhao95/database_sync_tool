use super::*;
use crate::registry::SourceRegistry;
use change_event::{Datum, LogicalValue};
use mysql_driver::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::{
    path::PathBuf,
    sync::mpsc::sync_channel,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct TempStoreDir(PathBuf);

impl TempStoreDir {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "cdc-web-v04-capture-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempStoreDir {
    fn drop(&mut self) {
        if self.0.parent() == Some(std::env::temp_dir().as_path())
            && self
                .0
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("cdc-web-v04-capture-"))
        {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

struct DropSourceTable {
    host: String,
    port: u16,
    user: String,
    password: String,
    table: String,
}

impl Drop for DropSourceTable {
    fn drop(&mut self) {
        if let Ok(mut connection) = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(self.host.clone()))
                .tcp_port(self.port)
                .user(Some(self.user.clone()))
                .pass(Some(self.password.clone())),
        ) {
            let _ =
                connection.query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{}`", self.table));
        }
    }
}

#[test]
#[ignore = "requires the configured MySQL Source test instances"]
fn live_web_mysql_capture_publishes_v04_definition_bound_transactions() {
    let host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let writer_user = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    let writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let reader_user = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    let reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    for (version, port_key) in [
        ("5.7", "CDC_MYSQL57_PORT"),
        ("8.0", "CDC_MYSQL80_PORT"),
        ("8.4", "CDC_MYSQL84_PORT"),
    ] {
        let port = std::env::var(port_key).unwrap().parse::<u16>().unwrap();
        let safe_version = version.replace('.', "_");
        let table = format!("web_v04_capture_{safe_version}_{nonce}");
        let _cleanup = DropSourceTable {
            host: host.clone(),
            port,
            user: writer_user.clone(),
            password: writer_password.clone(),
            table: table.clone(),
        };
        let mut writer = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(host.clone()))
                .tcp_port(port)
                .user(Some(writer_user.clone()))
                .pass(Some(writer_password.clone())),
        )
        .unwrap();
        writer
            .query_drop(format!("CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, amount DECIMAL(30,8) NOT NULL) ENGINE=InnoDB"))
            .unwrap();

        let reader = Endpoint {
            host: host.clone(),
            port,
            version: version.into(),
            database: "CDC_test".into(),
            user: reader_user.clone(),
            password: reader_password.clone(),
            connector: SourceRegistry.find("mysql", version).unwrap(),
        };
        let dir = TempStoreDir::new();
        let store = Store::open(dir.path().join("web.sqlite"), [7; 32]).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mapping = TableMapping {
            source_schema: "CDC_test".into(),
            source_table: table.clone(),
            sink_schema: "CDC_test".into(),
            sink_table: table.clone(),
            columns: vec!["id".into(), "amount".into()],
            conversion_options: Default::default(),
        };
        let (stream, checkpoint) = capture_v04(
            &store,
            &reader,
            &format!("web_v04_capture_{safe_version}_{nonce}"),
            "auto",
            None,
            &[mapping],
            &stop,
        )
        .unwrap();
        writer
            .query_drop(format!(
                "INSERT INTO CDC_test.`{table}` VALUES (7, 12345678901234567890.12345678)"
            ))
            .unwrap();
        let batch =
            next_v04_transaction_with_timeout(stream, stop.clone(), Duration::from_secs(20))
                .unwrap();
        assert_eq!(batch.transaction().transaction().changes.len(), 1);
        assert_eq!(batch.definitions().len(), 1);
        assert_eq!(batch.definitions()[0].table, table);
        batch.definitions()[0].verify().unwrap();
        let amount = batch.transaction().transaction().changes[0]
            .after
            .as_ref()
            .unwrap()
            .iter()
            .find(|column| column.name == "amount")
            .unwrap();
        assert_eq!(
            amount.datum,
            Datum::Value(LogicalValue::Decimal {
                unscaled: "1234567890123456789012345678".into(),
                scale: 8,
            })
        );
        assert_eq!(
            batch.transaction().transaction().source.id,
            checkpoint.source_uuid
        );
        stop.store(true, Ordering::Release);
        drop(store);
        drop(dir);
        drop(writer);
    }
}

#[test]
#[ignore = "requires the configured PostgreSQL Source test instances"]
fn live_web_postgresql_capture_publishes_v04_definition_bound_transactions() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    for version in ["15", "16", "17"] {
        let host = pg_setting(version, "HOST", "192.168.0.10");
        let port = pg_setting(version, "PORT", "54321").parse::<u16>().unwrap();
        let admin_user = pg_setting(version, "ADMIN_USER", "postgres");
        let reader_user = pg_setting(version, "READER_USER", "postgresql_reader");
        let password = pg_setting(version, "TEST_PASSWORD", "");
        assert!(
            !password.is_empty(),
            "PostgreSQL {version} password is required"
        );
        let major = version.parse::<u16>().unwrap();
        let table = format!("web_v04_capture_pg{version}_{nonce}");
        let publication = format!("cdc_pg{major}_v04");
        let task_id = format!("web_v04_capture_pg{version}_{nonce}");
        let slot_digest = format!("{:x}", Sha256::digest(task_id.as_bytes()));
        let slot = format!("cdc_web_{}", &slot_digest[..16]);
        let mut cleanup = DropPostgresqlSource {
            host: host.clone(),
            port,
            admin_user: admin_user.clone(),
            password: password.clone(),
            table: table.clone(),
            publication: publication.clone(),
            slot,
            drop_publication: false,
        };
        let options = pg_options(&host, port, &admin_user, &password);
        let setup_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        setup_runtime.block_on(async {
            let mut admin = PgConnection::connect_with(&options).await.unwrap();
            sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
                .execute(&mut admin)
                .await
                .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, amount numeric(30,8) NOT NULL)"
            )))
            .execute(&mut admin)
            .await
            .unwrap();
            let publication_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)",
            )
            .bind(&publication)
            .fetch_one(&mut admin)
            .await
            .unwrap();
            if publication_exists {
                let table_published: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname=$1 AND schemaname='CDC_test' AND tablename=$2)",
                )
                .bind(&publication)
                .bind(&table)
                .fetch_one(&mut admin)
                .await
                .unwrap();
                if !table_published {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "ALTER PUBLICATION {publication} ADD TABLE \"CDC_test\".\"{table}\""
                    )))
                    .execute(&mut admin)
                    .await
                    .unwrap();
                }
            } else {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "CREATE PUBLICATION {publication} FOR TABLE \"CDC_test\".\"{table}\""
                )))
                .execute(&mut admin)
                .await
                .unwrap();
                cleanup.drop_publication = true;
            }
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "GRANT USAGE ON SCHEMA \"CDC_test\" TO \"{}\"",
                reader_user.replace('"', "\"\"")
            )))
            .execute(&mut admin)
            .await
            .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "GRANT SELECT ON \"CDC_test\".\"{table}\" TO \"{}\"",
                reader_user.replace('"', "\"\"")
            )))
            .execute(&mut admin)
            .await
            .unwrap();
        });
        drop(setup_runtime);

        let reader = Endpoint {
            host: host.clone(),
            port,
            version: format!("{version}.0"),
            database: "CDC_test".into(),
            user: reader_user,
            password: password.clone(),
            connector: SourceRegistry.find("postgresql", version).unwrap(),
        };
        let dir = TempStoreDir::new();
        let store = Store::open(dir.path().join("web.sqlite"), [8; 32]).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mapping = TableMapping {
            source_schema: "CDC_test".into(),
            source_table: table.clone(),
            sink_schema: "CDC_test".into(),
            sink_table: table.clone(),
            columns: vec!["id".into(), "amount".into()],
            conversion_options: Default::default(),
        };
        let (stream, checkpoint) = capture_v04(
            &store,
            &reader,
            &task_id,
            "auto",
            None,
            &[mapping.clone()],
            &stop,
        )
        .unwrap();
        let insert_options = pg_options(&host, port, &admin_user, &password);
        let insert_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        insert_runtime.block_on(async {
            let mut admin = PgConnection::connect_with(&insert_options).await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO \"CDC_test\".\"{table}\" VALUES (7, 12345678901234567890.12345678)"
            )))
            .execute(&mut admin)
            .await
            .unwrap();
        });
        drop(insert_runtime);

        let (stream, batch) = next_v04_transaction_retaining_stream_with_timeout(
            stream,
            stop.clone(),
            Duration::from_secs(20),
            |stream| stream.next().transpose(),
        )
        .unwrap();
        assert_eq!(batch.transaction().transaction().changes.len(), 1);
        assert_eq!(batch.definitions().len(), 1);
        assert_eq!(batch.definitions()[0].table, table);
        batch.definitions()[0].verify().unwrap();
        let amount = batch.transaction().transaction().changes[0]
            .after
            .as_ref()
            .unwrap()
            .iter()
            .find(|column| column.name == "amount")
            .unwrap();
        assert_eq!(
            amount.datum,
            Datum::Value(LogicalValue::Decimal {
                unscaled: "1234567890123456789012345678".into(),
                scale: 8,
            })
        );
        assert_eq!(
            batch.transaction().transaction().source.id,
            checkpoint.source_uuid
        );
        let mut durable = checkpoint;
        durable.file = batch
            .transaction()
            .transaction()
            .commit_cursor
            .value
            .clone();
        durable.position = parse_postgresql_lsn(&durable.file).unwrap();
        let fault_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        fault_runtime.block_on(async {
            let mut admin = PgConnection::connect_with(&insert_options).await.unwrap();
            let active_pid: i32 = sqlx::query_scalar(
                "SELECT active_pid FROM pg_replication_slots WHERE slot_name=$1",
            )
            .bind(&cleanup.slot)
            .fetch_one(&mut admin)
            .await
            .unwrap();
            assert!(
                sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
                    .bind(active_pid)
                    .fetch_one(&mut admin)
                    .await
                    .unwrap()
            );
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO \"CDC_test\".\"{table}\" VALUES (8, 98765432101234567890.12345678)"
            )))
            .execute(&mut admin)
            .await
            .unwrap();
        });
        drop(fault_runtime);
        let (stream, resumed) = next_v04_transaction_retaining_stream_with_timeout(
            stream,
            stop.clone(),
            Duration::from_secs(30),
            |stream| {
                next_v04_with_source_recovery(stream, &durable, &stop, |saved| {
                    capture_v04(
                        &store,
                        &reader,
                        &task_id,
                        "auto",
                        Some(saved),
                        &[mapping.clone()],
                        &stop,
                    )
                })
            },
        )
        .unwrap();
        let second = &resumed.transaction().transaction().changes;
        assert_eq!(second.len(), 1);
        assert!(second[0].after.as_ref().unwrap().iter().any(|column| {
            column.name == "id"
                && column.datum
                    == Datum::Value(LogicalValue::Integer {
                        signed: true,
                        bits: 64,
                        value: "8".into(),
                    })
        }));
        stop.store(true, Ordering::Release);
        drop(stream);
        drop(store);
        drop(dir);
        drop(cleanup);
    }
}

fn next_v04_transaction_retaining_stream_with_timeout(
    stream: V04Stream,
    stop: Arc<AtomicBool>,
    timeout: Duration,
    next: impl FnOnce(&mut V04Stream) -> io::Result<Option<V04Transaction>> + Send,
) -> io::Result<(V04Stream, V04Transaction)> {
    std::thread::scope(|scope| {
        let (sender, receiver) = sync_channel(1);
        let reader = scope.spawn(move || {
            let mut stream = stream;
            let result = next(&mut stream).and_then(|item| {
                item.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "v0.4 stream ended")
                })
            });
            let _ = sender.send((stream, result));
        });
        let received = match receiver.recv_timeout(timeout) {
            Ok((stream, result)) => {
                reader
                    .join()
                    .map_err(|_| io::Error::other("v0.4 source reader panicked"))?;
                result.map(|batch| (stream, batch))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                stop.store(true, Ordering::Release);
                let _ = reader.join();
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "v0.4 source did not recover before the live-test deadline",
                ))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let _ = reader.join();
                Err(io::Error::other("v0.4 source reader exited unexpectedly"))
            }
        };
        received
    })
}

fn next_v04_transaction_with_timeout(
    mut stream: V04Stream,
    stop: Arc<AtomicBool>,
    timeout: Duration,
) -> io::Result<V04Transaction> {
    let (sender, receiver) = sync_channel(1);
    let reader = std::thread::spawn(move || {
        let result = stream
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "v0.4 source stream ended"))
            .and_then(|item| item);
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(timeout) {
        Ok(result) => {
            reader
                .join()
                .map_err(|_| io::Error::other("v0.4 source reader thread panicked"))?;
            result
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            stop.store(true, Ordering::Release);
            // All Source implementations receive this same stop flag. MySQL's
            // configured socket read timeout bounds an in-flight native read;
            // PostgreSQL observes cancellation from its polling stream.
            let _ = reader.join();
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "v0.4 source did not publish a transaction before the live-test deadline",
            ))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(io::Error::other(
            "v0.4 source reader exited without returning a transaction",
        )),
    }
}

#[test]
fn v04_source_timeout_stops_and_joins_reader() {
    let stop = Arc::new(AtomicBool::new(false));
    let reader_stop = stop.clone();
    let stream: V04Stream = Box::new(std::iter::from_fn(move || {
        while !reader_stop.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        None
    }));
    let started = Instant::now();
    let error = next_v04_transaction_with_timeout(stream, stop.clone(), Duration::from_millis(10))
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(stop.load(Ordering::Acquire));
    assert!(started.elapsed() < Duration::from_secs(1));
}

fn pg_setting(version: &str, key: &str, default: &str) -> String {
    let name = if version == "15" {
        format!("PG_CDC_{key}")
    } else {
        format!("PG_CDC{version}_{key}")
    };
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn pg_options(host: &str, port: u16, user: &str, password: &str) -> PgConnectOptions {
    PgConnectOptions::new()
        .host(host)
        .port(port)
        .username(user)
        .password(password)
        .database("CDC_test")
        .ssl_mode(sqlx::postgres::PgSslMode::Prefer)
}

struct DropPostgresqlSource {
    host: String,
    port: u16,
    admin_user: String,
    password: String,
    table: String,
    publication: String,
    slot: String,
    drop_publication: bool,
}

impl Drop for DropPostgresqlSource {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            let options = pg_options(&self.host, self.port, &self.admin_user, &self.password);
            runtime.block_on(async {
                if let Ok(mut admin) = PgConnection::connect_with(&options).await {
                    let _ = sqlx::query(
                        "SELECT pg_drop_replication_slot($1) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1 AND NOT active)",
                    )
                    .bind(&self.slot)
                    .fetch_optional(&mut admin)
                    .await;
                    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TABLE IF EXISTS \"CDC_test\".\"{}\"",
                        self.table
                    )))
                    .execute(&mut admin)
                    .await;
                    if self.drop_publication {
                        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP PUBLICATION IF EXISTS {}",
                            self.publication
                        )))
                        .execute(&mut admin)
                        .await;
                    }
                }
            });
        }
    }
}
