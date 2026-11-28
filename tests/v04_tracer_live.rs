use change_event::{LogicalValue, V04JsonReader, V04SourceAdapter, json_v04};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use postgresql_15::{CheckpointWriter, SinkAdapter, TargetConfig, probe_target};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::{
    env,
    io::Cursor,
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "support/postgres_env.rs"]
mod postgres_env;

const DECIMAL_VALUE: &str = "12345678901234567890123456789012345.123456789012345678901234567890";

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn mysql_connection(
    user: &str,
    password: &str,
    port: u16,
) -> Result<Conn, Box<dyn std::error::Error>> {
    Ok(Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
            .tcp_port(port)
            .user(Some(user))
            .pass(Some(password)),
    )?)
}

#[tokio::test]
#[ignore = "requires configured MySQL 5.7 and PostgreSQL 15 live test instances"]
async fn mysql57_v04_definition_to_pg15_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
    let mysql_port: u16 = setting("CDC_MYSQL57_PORT", "33061").parse()?;
    let pg_port: u16 = setting("PG_CDC_PORT", "54321").parse()?;
    let mysql_reader_user = setting("CDC_MYSQL_READER_USER", "mysql_reader");
    let mysql_reader_password = env::var("CDC_MYSQL_READER_PASSWORD")?;
    let mysql_writer_user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
    let mysql_writer_password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
    let pg_admin_user = setting("PG_CDC_ADMIN_USER", "postgres");
    let pg_writer_user = setting("PG_CDC_WRITER_USER", "postgresql_writer");
    let pg_password = env::var("PG_CDC_TEST_PASSWORD")?;
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("v04_tracer_{tag}");
    let task = format!("v04_tracer_{tag}");
    let mut mysql_writer =
        mysql_connection(&mysql_writer_user, &mysql_writer_password, mysql_port)?;
    mysql_writer.query_drop(format!(
        "CREATE TABLE CDC_test.`{table}`(id BIGINT NOT NULL PRIMARY KEY, set_value SET('alpha','beta'), unsigned_value BIGINT UNSIGNED NOT NULL, amount DECIMAL(65,30) NOT NULL) ENGINE=InnoDB"
    ))?;
    let mut mysql_reader =
        mysql_connection(&mysql_reader_user, &mysql_reader_password, mysql_port)?;
    let (file, position, _, _, _): (String, u64, String, String, String) = mysql_reader
        .query_first("SHOW MASTER STATUS")?
        .ok_or("missing master status")?;

    let mut pg_admin = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&setting("PG_CDC_HOST", "192.168.0.10"))
            .port(pg_port)
            .database("CDC_test")
            .username(&pg_admin_user)
            .password(&pg_password),
    )
    .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut pg_admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY CHECK(id <> 8), set_value text, unsigned_value numeric(20,0) NOT NULL, amount numeric(65,30) NOT NULL)"
    )))
    .execute(&mut pg_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
        pg_writer_user.replace('"', "\"\"")
    )))
    .execute(&mut pg_admin)
    .await?;

    mysql_writer.query_drop(format!(
        "INSERT INTO CDC_test.`{table}`(id,set_value,unsigned_value,amount) VALUES (7,'alpha,beta',18446744073709551615,{DECIMAL_VALUE})"
    ))?;
    mysql_writer.query_drop(format!(
        "INSERT INTO CDC_test.`{table}`(id,set_value,unsigned_value,amount) VALUES (8,'beta',1,1)"
    ))?;
    let mut config = mysql_5_7::BinlogConfig::new(
        setting("CDC_MYSQL_HOST", "192.168.0.10"),
        mysql_port,
        mysql_reader_user,
        mysql_reader_password,
    );
    config.start_mode = mysql_5_7::BinlogStartMode::Position;
    config.start = Some(mysql_5_7::BinlogPosition {
        file: file.clone(),
        position,
    });
    config.non_blocking = true;
    config.max_events = Some(10_000);
    config.tables = vec![("CDC_test".into(), table.clone())];
    let mut source = mysql_5_7::binlog(config)?;
    let batch = source
        .next_v04_transaction()?
        .ok_or("no v0.4 source transaction")?;
    let rejected_batch = source
        .next_v04_transaction()?
        .ok_or("no second v0.4 transaction")?;
    let json = json_v04(&batch)?;
    let replay = V04JsonReader::new(Cursor::new(json))
        .next_transaction()?
        .ok_or("no replay transaction")?;
    let pg_target = TargetConfig::new(
        setting("PG_CDC_HOST", "192.168.0.10"),
        "CDC_test",
        pg_writer_user,
        pg_password,
    )
    .with_port(pg_port);
    let probes = [
        probe_target(&pg_target, "CDC_test", &table, "id").await?,
        probe_target(&pg_target, "CDC_test", &table, "set_value").await?,
        probe_target(&pg_target, "CDC_test", &table, "unsigned_value").await?,
        probe_target(&pg_target, "CDC_test", &table, "amount").await?,
    ];
    let plan = SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?;
    let rejected_plan = SinkAdapter::new().plan_v04_with_probes(&rejected_batch, &probes)?;
    let source_id = replay.transaction().transaction().source.id.clone();
    let transaction_id = replay.transaction().transaction().id.clone();
    let rejected_id = rejected_batch.transaction().transaction().id.clone();
    let cleanup_task = task.clone();
    let applied = std::thread::spawn(move || -> std::io::Result<(bool, bool)> {
        let mut writer = CheckpointWriter::open(&pg_target, &task, &source_id, &"a".repeat(64))?;
        writer.initialize("binlog", &file, position, None)?;
        let first = writer.apply(&plan)?;
        let committed_position = first.checkpoint.position;
        assert!(writer.apply(&rejected_plan).is_err());
        assert_eq!(writer.checkpoint().unwrap().position, committed_position);
        let second = writer.apply(&plan)?;
        Ok((first.already_applied, second.already_applied))
    })
    .join()
    .map_err(|_| "checkpoint writer panicked")??;
    assert_eq!(applied, (false, true));
    let copied: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(copied, 1);
    let rejected_rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"CDC_test\".\"{table}\" WHERE id=8"
    )))
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(rejected_rows, 0, "target SQL failure rolled back DML");
    let carrier: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT set_value FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(
        serde_json::from_str::<LogicalValue>(&carrier)?,
        LogicalValue::Set {
            members: vec!["alpha".into(), "beta".into()]
        }
    );
    let unsigned_value: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT unsigned_value::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(unsigned_value, "18446744073709551615");
    let amount: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT amount::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(amount, DECIMAL_VALUE);
    let outcome: String = sqlx::query_scalar(
        "SELECT summary->>'outcome' FROM cdc.conversion_outcome WHERE source_transaction_id=$1",
    )
    .bind(&transaction_id)
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(outcome, "CARRIER_VERIFIED_NATIVE_UNVERIFIED");
    let rejected_outcomes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
    )
    .bind(&cleanup_task)
    .bind(&rejected_id)
    .fetch_one(&mut pg_admin)
    .await?;
    assert_eq!(rejected_outcomes, 0);
    sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&cleanup_task)
        .execute(&mut pg_admin)
        .await?;
    sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&cleanup_task)
        .execute(&mut pg_admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut pg_admin)
    .await?;
    mysql_writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"))?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires configured MySQL 5.7 and PostgreSQL 16/17 live test instances"]
async fn mysql57_unsigned_64_v04_to_pg16_and_pg17_checkpoints()
-> Result<(), Box<dyn std::error::Error>> {
    let mysql_port: u16 = setting("CDC_MYSQL57_PORT", "33061").parse()?;
    let reader_user = setting("CDC_MYSQL_READER_USER", "mysql_reader");
    let reader_password = env::var("CDC_MYSQL_READER_PASSWORD")?;
    let writer_user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
    let writer_password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("v04_unsigned_{tag}");
    let mut mysql_writer = mysql_connection(&writer_user, &writer_password, mysql_port)?;
    mysql_writer.query_drop(format!(
        "CREATE TABLE CDC_test.`{table}`(id BIGINT NOT NULL PRIMARY KEY, unsigned_value BIGINT UNSIGNED NOT NULL, amount DECIMAL(65,30) NOT NULL) ENGINE=InnoDB"
    ))?;
    let mut mysql_reader = mysql_connection(&reader_user, &reader_password, mysql_port)?;
    let (file, position, _, _, _): (String, u64, String, String, String) = mysql_reader
        .query_first("SHOW MASTER STATUS")?
        .ok_or("missing master status")?;
    mysql_writer.query_drop(format!(
        "INSERT INTO CDC_test.`{table}`(id,unsigned_value,amount) VALUES (7,18446744073709551615,{DECIMAL_VALUE})"
    ))?;
    let mut config = mysql_5_7::BinlogConfig::new(
        setting("CDC_MYSQL_HOST", "192.168.0.10"),
        mysql_port,
        reader_user,
        reader_password,
    );
    config.start_mode = mysql_5_7::BinlogStartMode::Position;
    config.start = Some(mysql_5_7::BinlogPosition {
        file: file.clone(),
        position,
    });
    config.non_blocking = true;
    config.max_events = Some(10_000);
    config.tables = vec![("CDC_test".into(), table.clone())];
    let mut source = mysql_5_7::binlog(config)?;
    let batch = source
        .next_v04_transaction()?
        .ok_or("no v0.4 unsigned transaction")?;
    let replay = V04JsonReader::new(Cursor::new(json_v04(&batch)?))
        .next_transaction()?
        .ok_or("no v0.4 replay transaction")?;

    for major in ["16", "17"] {
        let password = env::var(postgres_env::env_name(major, "TEST_PASSWORD"))?;
        let admin_user = postgres_env::setting(major, "ADMIN_USER", "postgres");
        let writer_user = postgres_env::setting(major, "WRITER_USER", "postgresql_writer");
        let port: u16 = postgres_env::setting(major, "PORT", "54321").parse()?;
        let host = postgres_env::setting(major, "HOST", "192.168.0.10");
        let mut admin =
            PgConnection::connect_with(&postgres_env::options(major, &admin_user, &password))
                .await?;
        sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
            .execute(&mut admin)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, unsigned_value numeric(20,0) NOT NULL, amount numeric(65,30) NOT NULL)"
        )))
        .execute(&mut admin)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let target = TargetConfig::new(host, "CDC_test", writer_user, password).with_port(port);
        let probes = if major == "16" {
            [
                postgresql_16::probe_target(&target, "CDC_test", &table, "id").await?,
                postgresql_16::probe_target(&target, "CDC_test", &table, "unsigned_value").await?,
                postgresql_16::probe_target(&target, "CDC_test", &table, "amount").await?,
            ]
        } else {
            [
                postgresql_17::probe_target(&target, "CDC_test", &table, "id").await?,
                postgresql_17::probe_target(&target, "CDC_test", &table, "unsigned_value").await?,
                postgresql_17::probe_target(&target, "CDC_test", &table, "amount").await?,
            ]
        };
        let plan = if major == "16" {
            postgresql_16::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?
        } else {
            postgresql_17::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?
        };
        let task = format!("v04_unsigned_{tag}_pg{major}");
        let source_id = replay.transaction().transaction().source.id.clone();
        let transaction_id = replay.transaction().transaction().id.clone();
        let target_for_apply = target.clone();
        let task_for_apply = task.clone();
        let file_for_apply = file.clone();
        let version = major.to_owned();
        let already_applied = std::thread::spawn(move || -> std::io::Result<(bool, bool)> {
            let mut checkpoint = CheckpointWriter::open_for_version(
                &target_for_apply,
                &task_for_apply,
                &source_id,
                &"a".repeat(64),
                &version,
            )?;
            checkpoint.initialize("binlog", &file_for_apply, position, None)?;
            let first = checkpoint.apply(&plan)?;
            let second = checkpoint.apply(&plan)?;
            Ok((first.already_applied, second.already_applied))
        })
        .join()
        .map_err(|_| "checkpoint writer panicked")??;
        assert_eq!(already_applied, (false, true));
        let stored: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT unsigned_value::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
        )))
        .fetch_one(&mut admin)
        .await?;
        assert_eq!(stored, "18446744073709551615");
        let amount: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT amount::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
        )))
        .fetch_one(&mut admin)
        .await?;
        assert_eq!(amount, DECIMAL_VALUE);
        let outcome: String = sqlx::query_scalar(
            "SELECT summary->>'outcome' FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
        )
        .bind(&task)
        .bind(&transaction_id)
        .fetch_one(&mut admin)
        .await?;
        assert_eq!(outcome, "NATIVE_UNVERIFIED");
        sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
            .bind(&task)
            .execute(&mut admin)
            .await?;
        sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
            .bind(&task)
            .execute(&mut admin)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        )))
        .execute(&mut admin)
        .await?;
    }
    mysql_writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"))?;
    Ok(())
}
