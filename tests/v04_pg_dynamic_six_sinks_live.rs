use change_event::{Datum, LogicalValue, SourceRepresentationEnvelope, V04JsonReader, json_v04};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection, Row, ValueRef};
use std::{error::Error, io};

#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/postgres_recursive_capture.rs"]
mod postgres_recursive_capture;
#[path = "support/type_qualification_evidence.rs"]
mod type_qualification_evidence;
#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

struct EvidenceSummary<'a> {
    outcome: &'a str,
    source_definition_fingerprint: &'a str,
    target_column_fingerprint: &'a str,
    target_probe_digest: &'a str,
    rule_version: &'a str,
    fields: &'a [change_event::ConversionFieldOutcome],
}

fn mysql_setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn carrier_column_type(name: &str, mysql: bool) -> &'static str {
    match (name, mysql) {
        ("id", true) => "BIGINT PRIMARY KEY",
        ("id", false) => "bigint PRIMARY KEY",
        ("catalog_internal", true) => "LONGBLOB NOT NULL",
        ("catalog_internal", false) => "bytea NOT NULL",
        ("nullable_marker", true) => "LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
        ("nullable_marker", false) => "text",
        (_, true) => "LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL",
        (_, false) => "text NOT NULL",
    }
}

fn mysql_target_ddl(table: &str, columns: &[change_event::V04ColumnDefinition]) -> String {
    let columns = columns
        .iter()
        .map(|column| {
            format!(
                "`{}` {}",
                column.name,
                carrier_column_type(&column.name, true)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("CREATE TABLE CDC_test.`{table}`({columns}) ENGINE=InnoDB")
}

fn pg_target_ddl(table: &str, columns: &[change_event::V04ColumnDefinition]) -> String {
    let columns = columns
        .iter()
        .map(|column| {
            format!(
                "\"{}\" {}",
                column.name,
                carrier_column_type(&column.name, false)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("CREATE TABLE \"CDC_test\".\"{table}\"({columns})")
}

fn replay(captured: &change_event::V04Transaction) -> TestResult<change_event::V04Transaction> {
    V04JsonReader::new(io::Cursor::new(json_v04(captured)?))
        .next_transaction()?
        .ok_or_else(|| io::Error::other("v0.4 JSON replay omitted a dynamic transaction").into())
}

fn expected_insert<'a>(
    batch: &'a change_event::V04Transaction,
    column: &str,
) -> TestResult<&'a Datum> {
    Ok(&batch.transaction().transaction().changes[0]
        .after
        .as_ref()
        .ok_or("missing dynamic INSERT after image")?
        .iter()
        .find(|field| field.name == column)
        .ok_or_else(|| io::Error::other(format!("missing {column} in captured row")))?
        .datum)
}

fn verify_carrier(column: &str, bytes: &[u8], expected: &Datum) -> TestResult {
    match expected {
        Datum::Value(value) => {
            let stored: LogicalValue = serde_json::from_slice(bytes)?;
            assert_eq!(&stored, value, "{column} logical carrier changed");
        }
        Datum::SourceRepresentationEnvelope(envelope) => {
            let stored: SourceRepresentationEnvelope = serde_json::from_slice(bytes)?;
            stored.validate()?;
            assert_eq!(&stored, envelope, "{column} raw carrier changed");
        }
        other => {
            return Err(io::Error::other(format!("unexpected {column} datum: {other:?}")).into());
        }
    }
    Ok(())
}

fn lsn_position(lsn: &str) -> TestResult<u64> {
    let (upper, lower) = lsn.split_once('/').ok_or("invalid PostgreSQL LSN")?;
    Ok((u64::from_str_radix(upper, 16)? << 32) | u64::from_str_radix(lower, 16)?)
}

fn verify_durable_outcome(persisted: &str, expected: EvidenceSummary<'_>) -> TestResult {
    let stored: serde_json::Value = serde_json::from_str(persisted)?;
    let planned = serde_json::json!({
        "summary_format": change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT,
        "outcome": expected.outcome,
        "source_definition_fingerprint": expected.source_definition_fingerprint,
        "target_column_fingerprint": expected.target_column_fingerprint,
        "target_probe_digest": expected.target_probe_digest,
        "rule_version": expected.rule_version,
        "fields": expected.fields,
    });
    assert!(
        change_event::v04_outcome_identity_matches(&planned, &stored),
        "durable conversion summary differs from the planned field identities"
    );
    Ok(())
}

fn record_sink_evidence(
    source_major: u16,
    sink_id: &str,
    suite_id: &str,
    batch: &change_event::V04Transaction,
    summary: EvidenceSummary<'_>,
    recommendations: &[(String, String, String)],
    dynamic_type_ids_by_column: &std::collections::BTreeMap<String, String>,
) -> TestResult {
    let source_id = format!("postgresql_{source_major}");
    let source_transaction = batch.transaction().transaction();
    let source_definition = &batch.definitions()[0];
    let cursor = format!(
        "{}={}",
        source_transaction.commit_cursor.format, source_transaction.commit_cursor.value
    );
    let mut evidence = Vec::new();
    for column in &source_definition.columns {
        let (name, target_type, representation) = recommendations
            .iter()
            .find(|(name, _, _)| name == &column.name)
            .ok_or_else(|| io::Error::other(format!("missing {} recommendation", column.name)))?;
        let field = summary
            .fields
            .iter()
            .find(|field| field.column == *name)
            .ok_or_else(|| io::Error::other(format!("missing {} outcome", column.name)))?;
        if matches!(expected_insert(batch, &column.name)?, Datum::Null) {
            assert_eq!(
                field.result,
                change_event::ConversionFieldResult::SqlNullVerified,
                "{} native SQL NULL must be verified in the Sink transaction",
                column.name
            );
        }
        let mut type_ids =
            type_qualification_evidence::source_type_evidence_ids_for_column(&source_id, column);
        if let Some(exact_type_id) = dynamic_type_ids_by_column.get(&column.name) {
            type_ids.push(exact_type_id.clone());
        }
        type_ids.sort();
        type_ids.dedup();
        if type_ids.is_empty() {
            return Err(io::Error::other(format!(
                "{} has no type qualification identity",
                column.name
            ))
            .into());
        }
        for type_id in type_ids {
            evidence.push(type_qualification_evidence::V04SinkColumnEvidence {
                type_id,
                column: column.name.clone(),
                source_declaration: column.native_type.clone(),
                parameter_axes: vec![],
                source_definition_fingerprint: summary.source_definition_fingerprint.into(),
                target_column_fingerprint: summary.target_column_fingerprint.into(),
                target_probe_digest: summary.target_probe_digest.into(),
                source_transaction_id: source_transaction.id.clone(),
                source_commit_cursor: cursor.clone(),
                sink_rule_version: summary.rule_version.into(),
                target_recommendation: target_type.clone(),
                target_storage_mode: representation.clone(),
                target_field_outcome: serde_json::to_value(field)?,
                external_readback_result: (field.result
                    == change_event::ConversionFieldResult::NativeUnverified)
                    .then(|| "NATIVE_EQUIVALENT".into()),
                outcome: match field.result {
                    change_event::ConversionFieldResult::SqlNullVerified => "NULL_PRESERVED",
                    change_event::ConversionFieldResult::NativeChanged => "NATIVE_CHANGED",
                    change_event::ConversionFieldResult::SourceRepresentationVerified => {
                        "SOURCE_REPRESENTATION_PRESERVED"
                    }
                    _ => "VALUE_PRESERVED",
                }
                .into(),
            });
        }
    }
    type_qualification_evidence::record_v04_sink_live_type_evidence(
        &source_id,
        sink_id,
        suite_id,
        evidence,
        source_definition,
    )?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires PostgreSQL 15/16/17 Sources and all six Sink instances"]
async fn recursive_dynamic_v04_insert_update_delete_to_all_sinks() -> TestResult {
    for source_major in [15, 16, 17] {
        let captured = postgres_recursive_capture::capture_recursive_types(source_major).await?;
        let batches = captured
            .transactions
            .iter()
            .map(replay)
            .collect::<TestResult<Vec<_>>>()?;
        assert_eq!(batches.len(), 3);
        let definition = &batches[0].definitions()[0];
        let table = &captured.table_name;
        let source_id = &batches[0].transaction().transaction().source.id;
        let host = mysql_setting("CDC_MYSQL_HOST", "192.168.0.10");
        let user = mysql_setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
        let password = std::env::var("CDC_MYSQL_WRITER_PASSWORD")?;

        macro_rules! mysql_sink {
            ($adapter:ident, $port_env:literal, $default_port:literal, $sink_id:literal) => {{
                let port: u16 = mysql_setting($port_env, $default_port).parse()?;
                let mut conn = Conn::new(
                    OptsBuilder::new()
                        .ip_or_hostname(Some(host.clone()))
                        .tcp_port(port)
                        .user(Some(user.clone()))
                        .pass(Some(password.clone())),
                )?;
                conn.query_drop(mysql_target_ddl(table, &definition.columns))?;
                let result = (|| -> TestResult {
                    let mut target = $adapter::TargetConfig::new(&host, &user, &password);
                    target.port = port;
                    let probes = definition
                        .columns
                        .iter()
                        .map(|column| {
                            $adapter::probe_target(&target, "CDC_test", table, &column.name)
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let sink = $adapter::SinkAdapter::new();
                    let plans = batches
                        .iter()
                        .map(|batch| sink.plan_v04_with_probes(batch, &probes))
                        .collect::<Result<Vec<_>, _>>()?;
                    let summary = plans[0]
                        .v04_outcome_summary()
                        .ok_or("missing v0.4 outcome")?
                        .clone();
                    let recommendations = definition
                        .columns
                        .iter()
                        .map(|column| {
                            let recommendation =
                                sink.recommend_v04_column(definition, &column.name)?;
                            Ok((
                                column.name.clone(),
                                recommendation.native_type,
                                recommendation.representation.to_owned(),
                            ))
                        })
                        .collect::<io::Result<Vec<_>>>()?;
                    let task = format!("v04dynamic_{source_major}_{}_{}", $sink_id, table);
                    let mut checkpoint = $adapter::CheckpointWriter::open(
                        &target,
                        &task,
                        source_id,
                        &"d".repeat(64),
                    )?;
                    checkpoint.initialize("postgresql_lsn", "0/0", 0, None)?;
                    assert!(!checkpoint.apply(&plans[0])?.already_applied);
                    for column in &definition.columns {
                        if matches!(column.name.as_str(), "id" | "nullable_marker") {
                            continue;
                        }
                        let bytes: Vec<u8> = conn
                            .query_first(format!(
                                "SELECT `{}` FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or_else(|| {
                                io::Error::other(format!("missing {} carrier", column.name))
                            })?;
                        verify_carrier(
                            &column.name,
                            &bytes,
                            expected_insert(&batches[0], &column.name)?,
                        )?;
                    }
                    let null_value: Option<String> = conn
                        .query_first(format!(
                            "SELECT nullable_marker FROM CDC_test.`{table}` WHERE id=1"
                        ))?
                        .ok_or("missing dynamic row")?;
                    assert_eq!(null_value, None);
                    assert!(checkpoint.apply(&plans[0])?.already_applied);
                    assert!(!checkpoint.apply(&plans[1])?.already_applied);
                    let updated: String = conn
                        .query_first(format!(
                            "SELECT nullable_marker FROM CDC_test.`{table}` WHERE id=1"
                        ))?
                        .ok_or("missing updated dynamic row")?;
                    assert_eq!(updated, "now-present");
                    assert!(!checkpoint.apply(&plans[2])?.already_applied);
                    let count: u64 = conn
                        .query_first(format!("SELECT COUNT(*) FROM CDC_test.`{table}`"))?
                        .ok_or("missing row count")?;
                    assert_eq!(count, 0);
                    let persisted: (String, u64, String, u64) = conn
                        .exec_first(
                            "SELECT binlog_file,binlog_position,last_transaction_id,applied_transactions FROM CDC.log_info WHERE task_id=?",
                            (&task,),
                        )?
                        .ok_or("missing durable checkpoint")?;
                    let last_transaction = batches[2].transaction().transaction();
                    assert_eq!(persisted.0, last_transaction.commit_cursor.value);
                    assert_eq!(persisted.1, lsn_position(&persisted.0)?);
                    assert_eq!(persisted.2, last_transaction.id);
                    assert_eq!(persisted.3, 3);
                    let outcome_count: u64 = conn
                        .exec_first(
                            "SELECT COUNT(*) FROM CDC.conversion_outcome WHERE task_id=?",
                            (&task,),
                        )?
                        .ok_or("missing durable outcomes")?;
                    assert_eq!(outcome_count, 3);
                    for (batch, plan) in batches.iter().zip(&plans) {
                        let source_transaction_id = &batch.transaction().transaction().id;
                        let persisted_summary: String = conn.exec_first(
                            "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                            (&task, source_transaction_id),
                        )?.ok_or("missing transaction-specific durable outcome")?;
                        let expected = plan.v04_outcome_summary().ok_or("missing planned outcome")?;
                        verify_durable_outcome(&persisted_summary, EvidenceSummary {
                            outcome: expected.outcome,
                            source_definition_fingerprint: &expected.source_definition_fingerprint,
                            target_column_fingerprint: &expected.target_column_fingerprint,
                            target_probe_digest: &expected.target_probe_digest,
                            rule_version: &expected.rule_version,
                            fields: &expected.fields,
                        })?;
                    }
                    record_sink_evidence(
                        source_major,
                        $sink_id,
                        &format!(
                            "v04_pg_dynamic_six_sinks_live.postgresql_{source_major}_to_{}",
                            $sink_id
                        ),
                        &batches[0],
                        EvidenceSummary {
                            outcome: summary.outcome,
                            source_definition_fingerprint: &summary.source_definition_fingerprint,
                            target_column_fingerprint: &summary.target_column_fingerprint,
                            target_probe_digest: &summary.target_probe_digest,
                            rule_version: &summary.rule_version,
                            fields: &summary.fields,
                        },
                        &recommendations,
                        &captured.dynamic_type_ids_by_column,
                    )?;
                    drop(checkpoint);
                    conn.exec_drop(
                        "DELETE FROM CDC.conversion_outcome WHERE task_id=?",
                        (&task,),
                    )?;
                    conn.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                    Ok(())
                })();
                let cleanup = conn.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
                result?;
                cleanup?;
            }};
        }
        mysql_sink!(mysql_5_7, "CDC_MYSQL57_PORT", "33061", "mysql_5_7");
        mysql_sink!(mysql_8_0, "CDC_MYSQL80_PORT", "33062", "mysql_8_0");
        mysql_sink!(mysql_8_4, "CDC_MYSQL84_PORT", "33063", "mysql_8_4");

        for sink_major in [15, 16, 17] {
            let major = match sink_major {
                15 => "15",
                16 => "16",
                17 => "17",
                _ => unreachable!(),
            };
            let target_password = std::env::var(postgres_env::env_name(major, "TEST_PASSWORD"))?;
            let admin_user = postgres_env::setting(major, "ADMIN_USER", "postgres");
            let writer_user = postgres_env::setting(major, "WRITER_USER", "postgresql_writer");
            let mut admin = PgConnection::connect_with(&postgres_env::options(
                major,
                &admin_user,
                &target_password,
            ))
            .await?;
            let composite = sqlx::query(
                "SELECT ROW(NULL::integer, NULL::integer)::record AS value, \
                 ROW(NULL::integer, NULL::integer)::record IS NULL AS sql_predicate",
            )
            .fetch_one(&mut admin)
            .await?;
            assert!(composite.try_get::<bool, _>("sql_predicate")?);
            assert!(!composite.try_get_raw("value")?.is_null());
            sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
                .execute(&mut admin)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(pg_target_ddl(
                table,
                &definition.columns,
            )))
            .execute(&mut admin)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
                writer_user.replace('"', "\"\"")
            )))
            .execute(&mut admin)
            .await?;
            let target = postgresql_15::TargetConfig::new(
                postgres_env::setting(major, "HOST", "192.168.0.10"),
                "CDC_test",
                writer_user,
                target_password,
            )
            .with_port(postgres_env::setting(major, "PORT", "54321").parse()?);
            let result = async {
                let mut probes = Vec::new();
                for column in &definition.columns {
                    probes.push(postgresql_15::probe_target_for_version(&target, "CDC_test", table, &column.name, major).await?);
                }
                let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
                let mut plans = batches.iter().map(|batch| sink.plan_v04_with_probes(batch, &probes))
                    .collect::<Result<Vec<_>, _>>()?;
                let summary = plans[0].v04_outcome_summary().ok_or("missing v0.4 outcome")?.clone();
                let planned_summaries = plans.iter()
                    .map(|plan| plan.v04_outcome_summary().cloned().ok_or_else(|| io::Error::other("missing planned outcome")))
                    .collect::<io::Result<Vec<_>>>()?;
                let recommendations = definition.columns.iter().map(|column| {
                    let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                    Ok((column.name.clone(), recommendation.native_type, recommendation.representation.to_owned()))
                }).collect::<io::Result<Vec<_>>>()?;
                let task = format!("v04dynamic_{source_major}_pg{sink_major}_{table}");
                let first = plans.remove(0);
                let target_for_insert = target.clone();
                let task_for_insert = task.clone();
                let source_for_insert = source_id.clone();
                let first_duplicate = std::thread::spawn(move || -> io::Result<bool> {
                    let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                        &target_for_insert, &task_for_insert, &source_for_insert, &"d".repeat(64), major
                    )?;
                    checkpoint.initialize("postgresql_lsn", "0/0", 0, None)?;
                    assert!(!checkpoint.apply(&first)?.already_applied);
                    Ok(checkpoint.apply(&first)?.already_applied)
                }).join().map_err(|_| io::Error::other("checkpoint worker panicked"))??;
                assert!(first_duplicate);
                let inserted_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT id FROM \"CDC_test\".\"{table}\" WHERE id=1"
                ))).fetch_one(&mut admin).await?;
                assert_eq!(inserted_id, 1);
                for column in &definition.columns {
                    if matches!(column.name.as_str(), "id" | "nullable_marker") { continue; }
                    let bytes: Vec<u8> = if column.name == "catalog_internal" {
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\" FROM \"CDC_test\".\"{table}\" WHERE id=1", column.name
                        ))).fetch_one(&mut admin).await?
                    } else {
                        let text: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\" FROM \"CDC_test\".\"{table}\" WHERE id=1", column.name
                        ))).fetch_one(&mut admin).await?;
                        text.into_bytes()
                    };
                    verify_carrier(&column.name, &bytes, expected_insert(&batches[0], &column.name)?)?;
                }
                let null_value: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT nullable_marker FROM \"CDC_test\".\"{table}\" WHERE id=1"
                ))).fetch_one(&mut admin).await?;
                assert_eq!(null_value, None);
                let target_for_remaining = target.clone();
                let task_for_remaining = task.clone();
                let source_for_remaining = source_id.clone();
                let applied = std::thread::spawn(move || -> io::Result<u64> {
                    let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                        &target_for_remaining, &task_for_remaining, &source_for_remaining, &"d".repeat(64), major
                    )?;
                    for plan in &plans { assert!(!checkpoint.apply(plan)?.already_applied); }
                    Ok(checkpoint.checkpoint().ok_or_else(|| io::Error::other("missing checkpoint"))?.applied_transactions)
                }).join().map_err(|_| io::Error::other("checkpoint worker panicked"))??;
                assert_eq!(applied, 3);
                let persisted: (String, i64, String, i64) = sqlx::query_as(
                    "SELECT binlog_file,binlog_position,last_transaction_id,applied_transactions FROM cdc.log_info WHERE task_id=$1"
                ).bind(&task).fetch_one(&mut admin).await?;
                let last_transaction = batches[2].transaction().transaction();
                assert_eq!(persisted.0, last_transaction.commit_cursor.value);
                assert_eq!(u64::try_from(persisted.1)?, lsn_position(&persisted.0)?);
                assert_eq!(persisted.2, last_transaction.id);
                assert_eq!(persisted.3, 3);
                let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM \"CDC_test\".\"{table}\""
                ))).fetch_one(&mut admin).await?;
                assert_eq!(count, 0);
                let outcome_count: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM cdc.conversion_outcome WHERE task_id=$1"
                ).bind(&task).fetch_one(&mut admin).await?;
                assert_eq!(outcome_count, 3);
                for (batch, expected) in batches.iter().zip(&planned_summaries) {
                    let persisted_summary: String = sqlx::query_scalar(
                        "SELECT summary::text FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2"
                    ).bind(&task).bind(&batch.transaction().transaction().id).fetch_one(&mut admin).await?;
                    verify_durable_outcome(&persisted_summary, EvidenceSummary {
                        outcome: expected.outcome,
                        source_definition_fingerprint: &expected.source_definition_fingerprint,
                        target_column_fingerprint: &expected.target_column_fingerprint,
                        target_probe_digest: &expected.target_probe_digest,
                        rule_version: &expected.rule_version,
                        fields: &expected.fields,
                    })?;
                }
                record_sink_evidence(source_major, &format!("postgresql_{sink_major}"),
                    &format!("v04_pg_dynamic_six_sinks_live.postgresql_{source_major}_to_postgresql_{sink_major}"),
                    &batches[0], EvidenceSummary {
                        outcome: summary.outcome,
                        source_definition_fingerprint: &summary.source_definition_fingerprint,
                        target_column_fingerprint: &summary.target_column_fingerprint,
                        target_probe_digest: &summary.target_probe_digest,
                        rule_version: &summary.rule_version,
                        fields: &summary.fields,
                    }, &recommendations, &captured.dynamic_type_ids_by_column)?;
                sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1").bind(&task).execute(&mut admin).await?;
                sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1").bind(&task).execute(&mut admin).await?;
                TestResult::Ok(())
            }.await;
            let cleanup = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".\"{table}\""
            )))
            .execute(&mut admin)
            .await;
            result?;
            cleanup?;
        }
    }
    Ok(())
}
