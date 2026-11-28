use change_event::{Datum, SourceRepresentationEnvelope, V04JsonReader, json_v04};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection};
use std::{error::Error, io, time::Duration};

#[path = "support/postgres_env.rs"]
mod postgres_env;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

fn mysql_setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

#[tokio::test]
#[ignore = "requires PostgreSQL 16 Source and MySQL 5.7/8.0/8.4 Sink test instances"]
async fn pg16_money_v04_to_all_mysql_sinks_preserves_source_representation() -> TestResult {
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_money_mysql_{tag}");
    let publication = format!("v04_money_mysql_pub_{tag}");
    let slot = format!("v04moneyms{tag}");
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD")?;
    let source_admin_user = postgres_env::setting("16", "ADMIN_USER", "postgres");
    let source_reader_user = postgres_env::setting("16", "READER_USER", "postgresql_reader");
    let mut source_admin = PgConnection::connect_with(&postgres_env::options(
        "16",
        &source_admin_user,
        &source_password,
    ))
    .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut source_admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, amount money NOT NULL)"
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA \"CDC_test\" TO \"{}\"",
        source_reader_user.replace('"', "\"\"")
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT ON \"CDC_test\".\"{table}\" TO \"{}\"",
        source_reader_user.replace('"', "\"\"")
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE PUBLICATION {publication} FOR TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut source_admin)
    .await?;
    let source_port: u16 = postgres_env::setting("16", "PORT", "54321").parse()?;
    let mut config = postgresql_16::Config::new(
        postgres_env::setting("16", "HOST", "192.168.0.10"),
        source_port,
        "CDC_test",
        source_reader_user,
        &source_password,
        &publication,
        &slot,
    );
    config.create_slot = true;
    let mut capture = postgresql_16::replication(config).await?;
    let start_lsn = capture.start_lsn();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"CDC_test\".\"{table}\"(id,amount) VALUES(7,1.25::money)"
    )))
    .execute(&mut source_admin)
    .await?;
    let cancel = postgresql_16::CancellationToken::new();
    let worker_cancel = cancel.clone();
    let mut worker =
        tokio::spawn(async move { capture.next_v04_transaction(&worker_cancel).await });
    let batch = match tokio::time::timeout(Duration::from_secs(20), &mut worker).await {
        Ok(result) => result??,
        Err(error) => {
            cancel.cancel();
            let _ = worker.await;
            return Err(error.into());
        }
    };
    assert_eq!(
        batch.definitions()[0]
            .columns
            .iter()
            .find(|column| column.name == "id")
            .unwrap()
            .unique_constraint_member,
        Some(true),
        "PostgreSQL primary key membership is recorded"
    );
    assert_eq!(
        batch.definitions()[0]
            .columns
            .iter()
            .find(|column| column.name == "amount")
            .unwrap()
            .unique_constraint_member,
        Some(false),
        "PostgreSQL confirms the raw money column is outside unique indexes"
    );
    let replay = V04JsonReader::new(io::Cursor::new(json_v04(&batch)?))
        .next_transaction()?
        .ok_or_else(|| io::Error::other("missing v0.4 money transaction"))?;
    let Datum::SourceRepresentationEnvelope(envelope) = &replay.transaction().transaction().changes
        [0]
    .after
    .as_ref()
    .ok_or_else(|| io::Error::other("missing after image"))?[1]
        .datum
    else {
        return Err(io::Error::other("money did not carry source representation").into());
    };
    let envelope = envelope.clone();
    let (high, low) = start_lsn
        .split_once('/')
        .ok_or_else(|| io::Error::other("invalid start LSN"))?;
    let start_position = (u64::from_str_radix(high, 16)? << 32) | u64::from_str_radix(low, 16)?;
    let source_id = replay.transaction().transaction().source.id.clone();
    let transaction_id = replay.transaction().transaction().id.clone();
    let host = mysql_setting("CDC_MYSQL_HOST", "192.168.0.10");
    let user = mysql_setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
    let password = std::env::var("CDC_MYSQL_WRITER_PASSWORD")?;

    macro_rules! apply_to_mysql {
        ($adapter:ident, $port_name:literal, $default_port:literal) => {{
            let port: u16 = mysql_setting($port_name, $default_port).parse()?;
            let mut conn = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            conn.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}`(id BIGINT PRIMARY KEY, amount LONGBLOB NOT NULL) ENGINE=InnoDB"
            ))?;
            let result = (|| -> TestResult {
                let mut target = $adapter::TargetConfig::new(&host, &user, &password);
                target.port = port;
                let probes = [
                    $adapter::probe_target(&target, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "amount")?,
                ];
                let plan = $adapter::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?;
                let task = format!("v04moneyms_{tag}_{port}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &target,
                    &task,
                    &source_id,
                    &"e".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", &start_lsn, start_position, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert!(!applied.already_applied);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: Vec<u8> = conn
                    .query_first(format!(
                        "SELECT amount FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing MySQL money carrier"))?;
                let restored: SourceRepresentationEnvelope = serde_json::from_slice(&stored)?;
                restored.validate()?;
                assert_eq!(restored, envelope);
                let summary: String = conn
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, &transaction_id),
                    )?
                    .ok_or_else(|| io::Error::other("missing MySQL conversion outcome"))?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(
                    summary["outcome"],
                    "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
                );
                drop(checkpoint);
                conn.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                conn.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = conn.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
        }};
    }
    apply_to_mysql!(mysql_5_7, "CDC_MYSQL57_PORT", "33061");
    apply_to_mysql!(mysql_8_0, "CDC_MYSQL80_PORT", "33062");
    apply_to_mysql!(mysql_8_4, "CDC_MYSQL84_PORT", "33063");

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP PUBLICATION {publication}"
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND NOT active",
    )
    .bind(&slot)
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut source_admin)
    .await?;
    Ok(())
}
