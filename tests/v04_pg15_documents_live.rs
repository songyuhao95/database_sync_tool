use change_event::{Datum, LogicalValue, V04JsonReader, V04Transaction};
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
async fn pg16_canonical_json_xml_to_pg15_applies_and_reads_back() -> TestResult {
    let captured =
        include_str!("fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl");
    let batch = V04JsonReader::new(Cursor::new(captured))
        .next_transaction()?
        .ok_or("missing PostgreSQL 16 canonical INSERT")?;
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("pg15_documents_{nonce}");
    let mut definition = batch.definitions()[0].clone();
    definition.table = table.clone();
    let definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    for change in &mut transaction.changes {
        change.table = table.clone();
    }
    let renamed = V04Transaction::new(
        change_event::validate(transaction).map_err(io::Error::other)?,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )?;
    let selected = BTreeSet::from([
        "id".to_owned(),
        "json_value".to_owned(),
        "jsonb_value".to_owned(),
        "xml_value".to_owned(),
    ]);
    let route = BTreeMap::from([((definition.schema.clone(), table.clone()), selected.clone())]);
    let projected = renamed
        .project_for_route(&route)?
        .ok_or("canonical INSERT was filtered")?;
    let sink = postgresql_15::SinkAdapter::new();
    let columns = definition
        .columns
        .iter()
        .filter(|column| selected.contains(&column.name))
        .map(|column| {
            let recommendation = sink.recommend_v04_column(&definition, &column.name)?;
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
    let task = format!("pg15_documents_{nonce}");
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
        let planned = plan
            .v04_outcome_summary()
            .ok_or("missing conversion outcome")?;
        assert_eq!(planned.fields.len(), 4);
        assert!(plan.parameters().flatten().count() >= 4);
        let source_id = projected.transaction().transaction().source.id.clone();
        let task_for_apply = task.clone();
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool)> {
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
            Ok((first.already_applied, duplicate.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));

        let (json_text, jsonb_text, xml_text): (String, String, String) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT json_value, jsonb_value::text, xml_value FROM \"CDC_test\".\"{table}\""
            )))
            .fetch_one(&mut admin)
            .await?;
        let after = projected.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("missing INSERT after image")?;
        for (name, stored) in [("json_value", json_text), ("xml_value", xml_text)] {
            let expected = after
                .iter()
                .find(|column| column.name == name)
                .ok_or("missing carrier input")?;
            let Datum::Value(value) = &expected.datum else {
                return Err(io::Error::other("carrier input was not a LogicalValue").into());
            };
            assert_eq!(serde_json::from_str::<LogicalValue>(&stored)?, *value);
        }
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&jsonb_text)?,
            serde_json::json!({"n": 1})
        );
        let persisted: String =
            sqlx::query_scalar("SELECT summary::text FROM cdc.conversion_outcome WHERE task_id=$1")
                .bind(&task)
                .fetch_one(&mut admin)
                .await?;
        let summary: serde_json::Value = serde_json::from_str(&persisted)?;
        for (name, representation, result) in [
            ("json_value", "LOGICAL_CARRIER", "LOGICAL_CARRIER_VERIFIED"),
            ("xml_value", "LOGICAL_CARRIER", "LOGICAL_CARRIER_VERIFIED"),
            ("jsonb_value", "NATIVE", "NATIVE_UNVERIFIED"),
        ] {
            let field = summary["fields"]
                .as_array()
                .ok_or("missing outcome fields")?
                .iter()
                .find(|field| field["column"] == name)
                .ok_or("missing document outcome")?;
            assert_eq!(field["representation"], representation, "{name}");
            assert_eq!(field["result"], result, "{name}");
        }
        let applied_count: i64 =
            sqlx::query_scalar("SELECT applied_transactions FROM cdc.log_info WHERE task_id=$1")
                .bind(&task)
                .fetch_one(&mut admin)
                .await?;
        assert_eq!(applied_count, 1);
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
