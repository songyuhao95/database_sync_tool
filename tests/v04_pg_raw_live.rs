use change_event::{Datum, Operation, SourceRepresentationEnvelope, V04JsonReader, json_v04};
use postgresql_15::{CheckpointWriter, SinkAdapter, TargetConfig, probe_target};
use sqlx::{Connection, PgConnection};
use std::{error::Error, io, time::Duration};

#[path = "support/postgres_env.rs"]
mod postgres_env;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::test]
#[ignore = "requires configured PostgreSQL 16 Source and PostgreSQL 15 Sink test instances"]
async fn pg16_money_v04_to_pg15_verified_source_representation() -> TestResult {
    pg_money_v04_between_postgresql_versions("16", "15").await
}

#[tokio::test]
#[ignore = "requires configured PostgreSQL 16 Source and PostgreSQL 17 Sink test instances"]
async fn pg16_money_v04_to_pg17_verified_source_representation() -> TestResult {
    pg_money_v04_between_postgresql_versions("16", "17").await
}

#[tokio::test]
#[ignore = "requires configured PostgreSQL 15 Source and PostgreSQL 16 Sink test instances"]
async fn pg15_money_v04_to_pg16_verified_source_representation() -> TestResult {
    pg_money_v04_between_postgresql_versions("15", "16").await
}

async fn pg_money_v04_between_postgresql_versions(
    source_major: &str,
    sink_major: &str,
) -> TestResult {
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_money_{tag}");
    let publication = format!("v04_money_pub_{tag}");
    let slot = format!("v04money{tag}");
    let source_password = std::env::var(postgres_env::env_name(source_major, "TEST_PASSWORD"))?;
    let source_admin_user = postgres_env::setting(source_major, "ADMIN_USER", "postgres");
    let source_reader_user =
        postgres_env::setting(source_major, "READER_USER", "postgresql_reader");
    let mut source_admin = PgConnection::connect_with(&postgres_env::options(
        source_major,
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
    let source_port: u16 = postgres_env::setting(source_major, "PORT", "54321").parse()?;
    let mut config = postgresql_15::Config::new(
        postgres_env::setting(source_major, "HOST", "192.168.0.10"),
        source_port,
        "CDC_test",
        source_reader_user,
        &source_password,
        &publication,
        &slot,
    );
    config.create_slot = true;
    let mut capture = match source_major {
        "15" => postgresql_15::replication(config).await?,
        "16" => postgresql_16::replication(config).await?,
        _ => return Err(io::Error::other("unsupported PostgreSQL Source version").into()),
    };
    let start_lsn = capture.start_lsn();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"CDC_test\".\"{table}\"(id,amount) VALUES(7,1.25::money)"
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"CDC_test\".\"{table}\" SET amount=2.50::money WHERE id=7"
    )))
    .execute(&mut source_admin)
    .await?;
    let cancel = postgresql_15::CancellationToken::new();
    let worker_cancel = cancel.clone();
    let mut worker = tokio::spawn(async move {
        let insert = capture.next_v04_transaction(&worker_cancel).await?;
        let update = capture.next_v04_transaction(&worker_cancel).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>((insert, update))
    });
    let (batch, update_batch) =
        match tokio::time::timeout(Duration::from_secs(30), &mut worker).await {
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
    let envelope = match &replay.transaction().transaction().changes[0]
        .after
        .as_ref()
        .ok_or_else(|| io::Error::other("missing after image"))?[1]
        .datum
    {
        Datum::SourceRepresentationEnvelope(value) => value.clone(),
        _ => return Err(io::Error::other("money needs a source representation envelope").into()),
    };
    let update_replay = V04JsonReader::new(io::Cursor::new(json_v04(&update_batch)?))
        .next_transaction()?
        .ok_or_else(|| io::Error::other("missing v0.4 money update transaction"))?;
    assert!(matches!(
        update_replay.transaction().transaction().changes[0].operation,
        Operation::Update
    ));
    let update_envelope = match &update_replay.transaction().transaction().changes[0]
        .after
        .as_ref()
        .ok_or_else(|| io::Error::other("missing update after image"))?[1]
        .datum
    {
        Datum::SourceRepresentationEnvelope(value) => value.clone(),
        _ => {
            return Err(
                io::Error::other("money update needs a source representation envelope").into(),
            );
        }
    };
    assert_ne!(update_envelope.payload_sha256, envelope.payload_sha256);

    let target_password = std::env::var(postgres_env::env_name(sink_major, "TEST_PASSWORD"))?;
    let target_admin_user = postgres_env::setting(sink_major, "ADMIN_USER", "postgres");
    let target_writer_user = postgres_env::setting(sink_major, "WRITER_USER", "postgresql_writer");
    let mut target_admin = PgConnection::connect_with(&postgres_env::options(
        sink_major,
        &target_admin_user,
        &target_password,
    ))
    .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut target_admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, amount bytea NOT NULL)"
    )))
    .execute(&mut target_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
        target_writer_user.replace('"', "\"\"")
    )))
    .execute(&mut target_admin)
    .await?;
    let target_port: u16 = postgres_env::setting(sink_major, "PORT", "54321").parse()?;
    let target = TargetConfig::new(
        postgres_env::setting(sink_major, "HOST", "192.168.0.10"),
        "CDC_test",
        target_writer_user,
        target_password,
    )
    .with_port(target_port);
    let probes = match sink_major {
        "15" => [
            probe_target(&target, "CDC_test", &table, "id").await?,
            probe_target(&target, "CDC_test", &table, "amount").await?,
        ],
        "16" => [
            postgresql_16::probe_target(&target, "CDC_test", &table, "id").await?,
            postgresql_16::probe_target(&target, "CDC_test", &table, "amount").await?,
        ],
        "17" => [
            postgresql_17::probe_target(&target, "CDC_test", &table, "id").await?,
            postgresql_17::probe_target(&target, "CDC_test", &table, "amount").await?,
        ],
        _ => return Err(io::Error::other("unsupported PostgreSQL Sink version").into()),
    };
    let plan = match sink_major {
        "15" => SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?,
        "16" => postgresql_16::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?,
        "17" => postgresql_17::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?,
        _ => return Err(io::Error::other("unsupported PostgreSQL Sink version").into()),
    };
    let update_plan = match sink_major {
        "15" => SinkAdapter::new().plan_v04_with_probes(&update_replay, &probes)?,
        "16" => postgresql_16::SinkAdapter::new().plan_v04_with_probes(&update_replay, &probes)?,
        "17" => postgresql_17::SinkAdapter::new().plan_v04_with_probes(&update_replay, &probes)?,
        _ => return Err(io::Error::other("unsupported PostgreSQL Sink version").into()),
    };
    let task = format!("v04_money_{tag}");
    let source_id = replay.transaction().transaction().source.id.clone();
    let transaction_id = replay.transaction().transaction().id.clone();
    let update_transaction_id = update_replay.transaction().transaction().id.clone();
    let (high, low) = start_lsn
        .split_once('/')
        .ok_or_else(|| io::Error::other("invalid start LSN"))?;
    let start_position = (u64::from_str_radix(high, 16)? << 32) | u64::from_str_radix(low, 16)?;
    let task_for_apply = task.clone();
    let sink_major_for_apply = sink_major.to_owned();
    let applied = std::thread::spawn(move || -> io::Result<(bool, bool, bool, bool)> {
        let mut checkpoint = CheckpointWriter::open_for_version(
            &target,
            &task_for_apply,
            &source_id,
            &"a".repeat(64),
            &sink_major_for_apply,
        )?;
        checkpoint.initialize("postgresql_lsn", &start_lsn, start_position, None)?;
        let first = checkpoint.apply(&plan)?;
        let second = checkpoint.apply(&plan)?;
        let update = checkpoint.apply(&update_plan)?;
        let update_again = checkpoint.apply(&update_plan)?;
        Ok((
            first.already_applied,
            second.already_applied,
            update.already_applied,
            update_again.already_applied,
        ))
    })
    .join()
    .map_err(|_| io::Error::other("checkpoint writer panicked"))??;
    assert_eq!(applied, (false, true, false, true));
    let stored: Vec<u8> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT amount FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut target_admin)
    .await?;
    let stored_envelope: SourceRepresentationEnvelope = serde_json::from_slice(&stored)?;
    assert_eq!(stored_envelope, update_envelope);
    stored_envelope.validate()?;
    let outcome: String = sqlx::query_scalar(
        "SELECT summary->>'outcome' FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
    )
    .bind(&task)
    .bind(&transaction_id)
    .fetch_one(&mut target_admin)
    .await?;
    assert_eq!(outcome, "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED");
    let update_outcome: String = sqlx::query_scalar(
        "SELECT summary->>'outcome' FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
    )
    .bind(&task)
    .bind(&update_transaction_id)
    .fetch_one(&mut target_admin)
    .await?;
    assert_eq!(
        update_outcome,
        "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
    );
    sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&task)
        .execute(&mut target_admin)
        .await?;
    sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&task)
        .execute(&mut target_admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut target_admin)
    .await?;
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

#[tokio::test]
#[ignore = "requires configured PostgreSQL 16 Source test instance"]
async fn pg16_v04_expression_unique_index_membership_is_unknown() -> TestResult {
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_expr_{tag}");
    let publication = format!("v04_expr_pub_{tag}");
    let slot = format!("v04expr{tag}");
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
        "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, payload text NOT NULL)"
    )))
    .execute(&mut source_admin)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE UNIQUE INDEX \"{table}_lower_payload\" ON \"CDC_test\".\"{table}\" (lower(payload))"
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

    let result = async {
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
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"CDC_test\".\"{table}\"(id,payload) VALUES(7,'Mixed Case')"
        )))
        .execute(&mut source_admin)
        .await?;
        let cancel = postgresql_16::CancellationToken::new();
        let batch = tokio::time::timeout(
            Duration::from_secs(20),
            capture.next_v04_transaction(&cancel),
        )
        .await??;
        assert_eq!(
            batch.definitions()[0]
                .columns
                .iter()
                .find(|column| column.name == "id")
                .unwrap()
                .unique_constraint_member,
            Some(true),
            "the direct primary key remains identified"
        );
        assert_eq!(
            batch.definitions()[0]
                .columns
                .iter()
                .find(|column| column.name == "payload")
                .unwrap()
                .unique_constraint_member,
            None,
            "expression index membership cannot be attributed to a base column"
        );
        TestResult::Ok(())
    }
    .await;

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
    result?;
    Ok(())
}
