use change_event::{Datum, LogicalValue, V04JsonReader, V04Transaction, validate};
use sqlx::{Connection, PgConnection};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    io::{self, Cursor},
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "support/postgres_env.rs"]
mod postgres_env;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::test]
#[ignore = "requires a live PostgreSQL 15 Sink"]
async fn pg16_canonical_temporal_values_apply_and_read_back_on_pg15() -> TestResult {
    let captured =
        include_str!("fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl");
    let batch = V04JsonReader::new(Cursor::new(captured))
        .next_transaction()?
        .ok_or("missing PostgreSQL 16 canonical INSERT")?;
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("pg15_temporal_{nonce}");
    let mut definition = batch.definitions()[0].clone();
    definition.table = table.clone();
    let definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    for change in &mut transaction.changes {
        change.table = table.clone();
    }
    let renamed = V04Transaction::new(
        validate(transaction).map_err(io::Error::other)?,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )?;
    let selected = [
        "id",
        "date_value",
        "time_value",
        "timetz_value",
        "timestamp_value",
        "timestamptz_value",
        "interval_value",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    let route = BTreeMap::from([((definition.schema.clone(), table.clone()), selected.clone())]);
    let projected = renamed
        .project_for_route(&route)?
        .ok_or("canonical temporal INSERT was filtered")?;
    let sink = postgresql_15::SinkAdapter::new();
    let columns = definition
        .columns
        .iter()
        .filter(|column| selected.contains(&column.name))
        .map(|column| {
            let recommendation = sink.recommend_v04_column(&definition, &column.name)?;
            assert_eq!(
                recommendation.representation, "NATIVE",
                "{} must use PostgreSQL's native temporal type",
                column.name
            );
            let suffix = if column.name == "id" {
                " PRIMARY KEY"
            } else {
                ""
            };
            Ok::<_, io::Error>(format!(
                "\"{}\" {}{suffix}",
                column.name, recommendation.native_type
            ))
        })
        .collect::<io::Result<Vec<_>>>()?;

    let password = std::env::var("PG_CDC_TEST_PASSWORD")?;
    let admin_user = postgres_env::setting("15", "ADMIN_USER", "postgres");
    let writer_user = postgres_env::setting("15", "WRITER_USER", "postgresql_writer");
    let mut admin =
        PgConnection::connect_with(&postgres_env::options("15", &admin_user, &password)).await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\" ({})",
        columns.join(", ")
    )))
    .execute(&mut admin)
    .await?;

    let task = format!("pg15_temporal_{nonce}");
    let result = async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting("15", "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(postgres_env::setting("15", "PORT", "54321").parse()?);
        let mut probes = Vec::new();
        for name in &selected {
            probes.push(
                postgresql_15::probe_target_for_version(&target, "CDC_test", &table, name, "15")
                    .await?,
            );
        }
        let plan = sink.plan_v04_with_probes(&projected, &probes)?;
        let summary = plan
            .v04_outcome_summary()
            .ok_or("missing temporal conversion outcome")?;
        assert_eq!(summary.fields.len(), 7);
        assert!(
            summary
                .fields
                .iter()
                .all(|field| field.representation == change_event::ConversionRepresentationClass::Native)
        );

        let mut finite_transaction = batch.transaction().transaction().clone();
        finite_transaction.id.push_str(":finite-instant");
        finite_transaction.begin_cursor.value = "0/5B8A7F00".into();
        finite_transaction.begin_cursor.display = "0/5B8A7F00".into();
        finite_transaction.commit_cursor.value = "0/5B8A7F30".into();
        finite_transaction.commit_cursor.display = "0/5B8A7F30".into();
        let change = finite_transaction
            .changes
            .first_mut()
            .ok_or("canonical temporal transaction has no row change")?;
        change.table = table.clone();
        let after = change
            .after
            .as_mut()
            .ok_or("canonical temporal INSERT has no after image")?;
        let id = after
            .iter_mut()
            .find(|datum| datum.name == "id")
            .ok_or("canonical temporal INSERT has no id")?;
        id.datum = Datum::Value(LogicalValue::Integer {
            signed: true,
            bits: 64,
            value: "2".into(),
        });
        let instant = after
            .iter_mut()
            .find(|datum| datum.name == "timestamptz_value")
            .ok_or("canonical temporal INSERT has no timestamptz_value")?;
        instant.datum = Datum::Value(LogicalValue::Instant {
            unix_seconds: "1700000000".into(),
            nanoseconds: 123_456_000,
        });
        let finite_batch = V04Transaction::new(
            validate(finite_transaction).map_err(io::Error::other)?,
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )?;
        let finite_projected = finite_batch
            .project_for_route(&route)?
            .ok_or("finite instant INSERT was filtered")?;
        let finite_plan = sink.plan_v04_with_probes(&finite_projected, &probes)?;

        let source_id = projected.transaction().transaction().source.id.clone();
        let task_for_apply = task.clone();
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool, bool)> {
            let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                &target,
                &task_for_apply,
                &source_id,
                &"c".repeat(64),
                "15",
            )?;
            checkpoint.initialize("postgresql_lsn", "0/0", 0, None)?;
            let first = checkpoint.apply(&plan)?;
            let duplicate = checkpoint.apply(&plan)?;
            let finite = checkpoint.apply(&finite_plan)?;
            Ok((
                first.already_applied,
                duplicate.already_applied,
                finite.already_applied,
            ))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true, false));

        sqlx::query("SET TIME ZONE 'Pacific/Auckland'")
            .execute(&mut admin)
            .await?;
        let (date, local_time, offset_time, local_datetime, instant, interval_months, interval_days, interval_hours, interval_minutes, interval_seconds, offset_seconds): (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
        ) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT date_value::text, time_value::text, timetz_value::text, timestamp_value::text, timestamptz_value::text, \
             (extract(year FROM interval_value) * 12 + extract(month FROM interval_value))::text, \
             extract(day FROM interval_value)::text, extract(hour FROM interval_value)::text, \
             extract(minute FROM interval_value)::text, extract(second FROM interval_value)::text, \
             extract(timezone FROM timetz_value)::text \
             FROM \"CDC_test\".\"{table}\" WHERE id = 1"
        )))
        .fetch_one(&mut admin)
        .await?;
        assert_eq!(date, "0001-01-01 BC");
        assert!(local_time.starts_with("24:00:00"), "{local_time}");
        assert!(offset_time.contains("+05:30"), "{offset_time}");
        assert_eq!(offset_seconds, "19800");
        assert_eq!(local_datetime, "0001-01-01 01:02:03 BC");
        assert_eq!(instant, "infinity");
        assert_eq!(interval_months, "27");
        assert_eq!(interval_days, "4");
        assert_eq!(interval_hours, "5");
        assert_eq!(interval_minutes, "6");
        assert_eq!(interval_seconds, "7.123456");
        let finite_epoch_microseconds: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT trim_scale(extract(epoch FROM timestamptz_value) * 1000000)::text \
             FROM \"CDC_test\".\"{table}\" WHERE id = 2"
        )))
        .fetch_one(&mut admin)
        .await?;
        assert_eq!(finite_epoch_microseconds, "1700000000123456");

        let applied_count: i64 =
            sqlx::query_scalar("SELECT applied_transactions FROM cdc.log_info WHERE task_id=$1")
                .bind(&task)
                .fetch_one(&mut admin)
                .await?;
        assert_eq!(applied_count, 2);
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    }
    .await;
    let outcome_cleanup = sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let checkpoint_cleanup = sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let table_cleanup = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut admin)
    .await;
    result?;
    outcome_cleanup?;
    checkpoint_cleanup?;
    table_cleanup?;
    Ok(())
}
