use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{Datum, LogicalValue, V04JsonReader, V04SourceAdapter, json_v04};
use mysql::prelude::Queryable;
use sqlx::{Connection, PgConnection};
use std::{collections::BTreeSet, env, error::Error, io};

#[path = "support/decimal_readback.rs"]
mod decimal_readback;
#[path = "support/mysql_contract.rs"]
mod mysql_contract;
#[path = "support/mysql_inventory.rs"]
mod mysql_inventory;
#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/type_qualification_evidence.rs"]
mod type_qualification_evidence;
#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;
use decimal_readback::{decimal_key, decimal_readback_key};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

fn finish_route_after_cleanup(
    result: std::thread::Result<TestResult>,
    cleanup_errors: Vec<String>,
) -> TestResult {
    let result = match result {
        Ok(result) => result,
        Err(panic) => {
            for error in cleanup_errors {
                eprintln!("cleanup failed after test panic: {error}");
            }
            std::panic::resume_unwind(panic);
        }
    };
    if cleanup_errors.is_empty() {
        return result;
    }
    let cleanup = cleanup_errors.join("; ");
    match result {
        Ok(()) => Err(io::Error::other(format!("test cleanup failed: {cleanup}")).into()),
        Err(error) => {
            Err(io::Error::other(format!("{error}; test cleanup failed: {cleanup}")).into())
        }
    }
}

fn duration_key(
    negative: bool,
    hours: u64,
    minutes: u8,
    seconds: u8,
    microsecond: u32,
) -> io::Result<(String, i64)> {
    let micros = i128::from(hours)
        .checked_mul(3_600_000_000)
        .and_then(|value| value.checked_add(i128::from(minutes) * 60_000_000))
        .and_then(|value| value.checked_add(i128::from(seconds) * 1_000_000))
        .and_then(|value| value.checked_add(i128::from(microsecond)))
        .ok_or_else(|| io::Error::other("duration microseconds overflow"))?;
    decimal_key(&format!("{}{micros}", if negative { "-" } else { "" }), 6)
}

fn mysql_time_readback_key(text: &str) -> io::Result<(String, i64)> {
    let (negative, text) = match text.strip_prefix('-') {
        Some(text) => (true, text),
        None => (false, text),
    };
    let parts = text.split(':').collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(io::Error::other(
            "MySQL TIME readback lacks three components",
        ));
    }
    let (seconds, fraction) = parts[2].split_once('.').unwrap_or((parts[2], ""));
    if fraction.len() > 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(io::Error::other(
            "MySQL TIME readback has invalid microseconds",
        ));
    }
    let microsecond = format!("{fraction:0<6}")
        .parse::<u32>()
        .map_err(io::Error::other)?;
    duration_key(
        negative,
        parts[0].parse::<u64>().map_err(io::Error::other)?,
        parts[1].parse::<u8>().map_err(io::Error::other)?,
        seconds.parse::<u8>().map_err(io::Error::other)?,
        microsecond,
    )
}

fn assert_updated_values(varchar: &str, enum_carrier: &str, set_carrier: &str) -> TestResult {
    assert_eq!(varchar, "after");
    assert_eq!(
        serde_json::from_str::<LogicalValue>(enum_carrier)?,
        LogicalValue::Enum {
            label: "gamma".into()
        }
    );
    assert_eq!(
        serde_json::from_str::<LogicalValue>(set_carrier)?,
        LogicalValue::Set {
            members: vec!["b".into()]
        }
    );
    Ok(())
}

fn record_verified_sink_fields(
    source_connector_id: &str,
    sink_connector_id: &str,
    definition: &change_event::V04TableDefinition,
    transaction: &change_event::ChangeTransaction,
    summary: &serde_json::Value,
    native_readback_verified: &BTreeSet<String>,
    recommend: impl Fn(&str) -> io::Result<(String, String)>,
) -> TestResult {
    let summary_string = |key| -> TestResult<String> {
        Ok(summary[key]
            .as_str()
            .ok_or_else(|| io::Error::other(format!("persisted outcome lacks {key}")))?
            .into())
    };
    let inserted = transaction.changes[0]
        .after
        .as_ref()
        .ok_or("missing source INSERT after image")?;
    let fields = summary["fields"]
        .as_array()
        .ok_or("persisted outcome has no field list")?;
    if fields.len() != inserted.len() {
        return Err(io::Error::other("persisted outcome field count differs from INSERT").into());
    }
    let names = fields
        .iter()
        .map(|field| {
            field["column"]
                .as_str()
                .ok_or_else(|| io::Error::other("persisted outcome field has no column name"))
        })
        .collect::<io::Result<BTreeSet<_>>>()?;
    if names.len() != fields.len() {
        return Err(io::Error::other("persisted outcome contains duplicate columns").into());
    }
    let mut evidence = Vec::new();
    for column in inserted {
        let source_column = definition
            .columns
            .iter()
            .find(|declared| declared.name == column.name)
            .ok_or("source field absent from table definition")?;
        let field = fields
            .iter()
            .find(|field| field["column"] == column.name)
            .ok_or("persisted outcome lacks source field")?;
        let field_result = field["result"]
            .as_str()
            .ok_or("persisted field lacks result")?;
        let (target_recommendation, target_storage_mode) = recommend(&column.name)?;
        let expected_class = match target_storage_mode.as_str() {
            "NATIVE" => "NATIVE",
            "COMMON_VALUE_CARRIER" => "LOGICAL_CARRIER",
            "SOURCE_REPRESENTATION_CARRIER" => "SOURCE_REPRESENTATION_CARRIER",
            other => {
                return Err(io::Error::other(format!(
                    "unknown recommended representation {other}"
                ))
                .into());
            }
        };
        if field["representation"] != expected_class {
            return Err(io::Error::other(format!(
                "{} persisted representation differs from recommendation",
                column.name
            ))
            .into());
        }
        let valid_result = match (&column.datum, expected_class, field_result) {
            (Datum::Null, _, "SQL_NULL_VERIFIED") => true,
            (
                Datum::Value(_) | Datum::SourceRepresentationEnvelope(_),
                "NATIVE",
                "NATIVE_EQUIVALENT" | "NATIVE_CHANGED" | "NATIVE_UNVERIFIED",
            ) => true,
            (Datum::Value(_), "LOGICAL_CARRIER", "LOGICAL_CARRIER_VERIFIED") => true,
            (
                Datum::SourceRepresentationEnvelope(_),
                "SOURCE_REPRESENTATION_CARRIER",
                "SOURCE_REPRESENTATION_VERIFIED",
            ) => true,
            _ => false,
        };
        if !valid_result {
            return Err(io::Error::other(format!(
                "{} persisted result is incompatible with its source value and representation",
                column.name
            ))
            .into());
        }
        if matches!(column.datum, Datum::Null) {
            continue;
        }
        let externally_verified = native_readback_verified.contains(&column.name);
        let external_readback_result = (field_result == "NATIVE_UNVERIFIED" && externally_verified)
            .then(|| "NATIVE_EQUIVALENT".into());
        let outcome = match field_result {
            "NATIVE_EQUIVALENT" | "LOGICAL_CARRIER_VERIFIED" => "VALUE_PRESERVED",
            "NATIVE_UNVERIFIED" if externally_verified => "VALUE_PRESERVED",
            "NATIVE_CHANGED" => "NATIVE_CHANGED",
            "SOURCE_REPRESENTATION_VERIFIED" => "SOURCE_REPRESENTATION_PRESERVED",
            "NATIVE_UNVERIFIED" => continue,
            other => {
                return Err(io::Error::other(format!(
                    "unexpected non-NULL persisted field result {other}"
                ))
                .into());
            }
        };
        let type_ids = type_qualification_evidence::source_native_type_ids(
            source_connector_id,
            [source_column.native_type.clone()],
        );
        if type_ids.is_empty() {
            return Err(io::Error::other(format!(
                "{} is absent from the source type inventory",
                source_column.native_type
            ))
            .into());
        }
        for type_id in type_ids {
            evidence.push(type_qualification_evidence::V04SinkColumnEvidence {
                type_id,
                column: column.name.clone(),
                source_declaration: source_column.native_type.clone(),
                parameter_axes: vec![],
                source_definition_fingerprint: summary_string("source_definition_fingerprint")?,
                target_column_fingerprint: summary_string("target_column_fingerprint")?,
                target_probe_digest: summary_string("target_probe_digest")?,
                source_transaction_id: transaction.id.clone(),
                source_commit_cursor: format!(
                    "{}={}",
                    transaction.commit_cursor.format, transaction.commit_cursor.value
                ),
                sink_rule_version: summary_string("rule_version")?,
                target_recommendation: target_recommendation.clone(),
                target_storage_mode: target_storage_mode.clone(),
                target_field_outcome: field.clone(),
                external_readback_result: external_readback_result.clone(),
                outcome: outcome.into(),
            });
        }
    }
    if !evidence.iter().any(|record| {
        record.column == "tiny_signed"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(io::Error::other("tiny_signed lacks external native-value readback").into());
    }
    if !evidence.iter().any(|record| {
        record.column == "text_value"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(io::Error::other("text_value lacks external native-value readback").into());
    }
    if !evidence.iter().any(|record| {
        record.column == "varbinary_value"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(
            io::Error::other("varbinary_value lacks external native-value readback").into(),
        );
    }
    if !evidence.iter().any(|record| {
        record.column == "decimal_scaled"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(io::Error::other("decimal_scaled lacks external native-value readback").into());
    }
    if !evidence.iter().any(|record| {
        record.column == "year_value"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(io::Error::other("year_value lacks external native-value readback").into());
    }
    if !evidence.iter().any(|record| {
        record.column == "time_value"
            && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
    }) {
        return Err(io::Error::other("time_value lacks external native-value readback").into());
    }
    if sink_connector_id.starts_with("postgresql_") {
        for column in [
            "float_plain",
            "float_precision",
            "float_precision_boundary",
            "float_precision_double",
            "float_scaled",
            "double_plain",
            "double_precision",
            "float_negative_zero",
            "double_negative_zero",
        ] {
            if !evidence.iter().any(|record| {
                record.column == column
                    && record.external_readback_result.as_deref() == Some("NATIVE_EQUIVALENT")
            }) {
                return Err(io::Error::other(format!(
                    "{column} lacks external native-value readback"
                ))
                .into());
            }
        }
    }
    let expected_columns = inserted
        .iter()
        .filter(|column| !matches!(column.datum, Datum::Null))
        .map(|column| column.name.as_str())
        .collect::<BTreeSet<_>>();
    let evidenced_columns = evidence
        .iter()
        .map(|record| record.column.as_str())
        .collect::<BTreeSet<_>>();
    if evidenced_columns != expected_columns {
        return Err(io::Error::other(format!(
            "{} -> {} lacks qualified live readback for: {}",
            source_connector_id,
            sink_connector_id,
            expected_columns
                .difference(&evidenced_columns)
                .copied()
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .into());
    }
    type_qualification_evidence::record_v04_sink_live_type_evidence(
        source_connector_id,
        sink_connector_id,
        "mysql.all_types_v04_dml_to_distinct_sinks",
        evidence,
        definition,
    )?;
    Ok(())
}

#[test]
#[ignore = "requires live MySQL 5.7/8.0/8.4 Sources and all six Sink versions"]
fn mysql_full_type_dml_applies_to_distinct_sinks() -> TestResult {
    for (source_version, port_env, default_port, status) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061", "SHOW MASTER STATUS"),
        ("8.0", "CDC_MYSQL80_PORT", "33062", "SHOW MASTER STATUS"),
        ("8.4", "CDC_MYSQL84_PORT", "33063", "SHOW BINARY LOG STATUS"),
    ] {
        let source_port: u16 = env::var(port_env)
            .unwrap_or_else(|_| default_port.into())
            .parse()?;
        check_mysql_source_to_distinct_sinks(source_version, source_port, status)?;
    }
    Ok(())
}

fn check_mysql_source_to_distinct_sinks(
    source_version: &str,
    source_port: u16,
    status: &str,
) -> TestResult {
    let mut source_table = mysql_contract::AllMysqlTypesTable::create(source_port);
    let mut source_reader = mysql_contract::connection(source_port, true);
    let (file, position, _, _, _): (String, u64, String, String, String) = source_reader
        .query_first(status)?
        .ok_or("missing MySQL binlog status")?;
    source_table.insert_update_delete()?;
    macro_rules! capture_with {
        ($adapter:ident) => {{
            let mut source_config = $adapter::BinlogConfig::new(
                env::var("CDC_MYSQL_HOST").unwrap_or_else(|_| "192.168.0.10".into()),
                source_port,
                env::var("CDC_MYSQL_READER_USER").unwrap_or_else(|_| "mysql_reader".into()),
                env::var("CDC_MYSQL_READER_PASSWORD")?,
            );
            source_config.start_mode = $adapter::BinlogStartMode::Position;
            source_config.start = Some($adapter::BinlogPosition {
                file: file.clone(),
                position,
            });
            source_config.non_blocking = true;
            source_config.max_events = Some(20_000);
            source_config.tables = vec![("CDC_test".into(), source_table.name.clone())];
            let mut source = $adapter::binlog(source_config)?;
            [
                source
                    .next_v04_transaction()?
                    .ok_or("missing all-types insert transaction")?,
                source
                    .next_v04_transaction()?
                    .ok_or("missing all-types update transaction")?,
                source
                    .next_v04_transaction()?
                    .ok_or("missing all-types delete transaction")?,
            ]
        }};
    }
    let captured = match source_version {
        "5.7" => capture_with!(mysql_5_7),
        "8.0" => capture_with!(mysql_8_0),
        "8.4" => capture_with!(mysql_8_4),
        _ => return Err(io::Error::other("unsupported MySQL source version").into()),
    };
    let replay = V04JsonReader::new(io::Cursor::new(json_v04(&captured[0])?))
        .next_transaction()?
        .ok_or("missing v0.4 replay")?;
    let update_replay = V04JsonReader::new(io::Cursor::new(json_v04(&captured[1])?))
        .next_transaction()?
        .ok_or("missing v0.4 update replay")?;
    let delete_replay = V04JsonReader::new(io::Cursor::new(json_v04(&captured[2])?))
        .next_transaction()?
        .ok_or("missing v0.4 delete replay")?;
    let definition = replay
        .definitions()
        .first()
        .ok_or("missing all-types definition")?;
    assert_eq!(
        definition.columns.len(),
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT
    );
    let source_transaction = replay.transaction().transaction();
    assert_eq!(source_transaction.changes.len(), 1);
    assert_eq!(
        source_transaction.changes[0].operation,
        change_event::Operation::Insert
    );
    assert_eq!(
        update_replay.transaction().transaction().changes[0].operation,
        change_event::Operation::Update
    );
    assert_eq!(
        delete_replay.transaction().transaction().changes[0].operation,
        change_event::Operation::Delete
    );
    let source_id = source_transaction.source.id.clone();
    let table = source_table.name.clone();

    for major in ["15", "16", "17"] {
        let password = env::var(postgres_env::env_name(major, "TEST_PASSWORD"))?;
        let admin_user = postgres_env::setting(major, "ADMIN_USER", "postgres");
        let writer_user = postgres_env::setting(major, "WRITER_USER", "postgresql_writer");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut admin = runtime.block_on(PgConnection::connect_with(&postgres_env::options(
            major,
            &admin_user,
            &password,
        )))?;
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let columns = definition
            .columns
            .iter()
            .map(|column| {
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                Ok::<_, io::Error>(format!(
                    "\"{}\" {} {}",
                    column.name,
                    recommendation.native_type,
                    if column.nullable { "NULL" } else { "NOT NULL" }
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        let requires_postgis = definition.columns.iter().any(|column| {
            sink.recommend_v04_column(definition, &column.name)
                .is_ok_and(|recommendation| recommendation.native_type == "geometry")
        });
        runtime.block_on(async {
            if requires_postgis {
                sqlx::query("CREATE EXTENSION IF NOT EXISTS postgis")
                    .execute(&mut admin)
                    .await?;
            }
            sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
                .execute(&mut admin)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE \"CDC_test\".\"{table}\" ({}, PRIMARY KEY (\"id\"))",
                columns.join(",")
            )))
            .execute(&mut admin)
            .await?;
            Ok::<_, sqlx::Error>(())
        })?;

        let task = format!("v04all_{table}");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> TestResult {
            runtime.block_on(async {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
                    writer_user.replace('"', "\"\"")
                )))
                .execute(&mut admin)
                .await
            })?;
            let target_port: u16 = postgres_env::setting(major, "PORT", "54321").parse()?;
            let probe_user = writer_user.clone();
            let probe_password = password.clone();
            let target = postgresql_15::TargetConfig::new(
                postgres_env::setting(major, "HOST", "192.168.0.10"),
                "CDC_test",
                writer_user,
                password,
            )
            .with_port(target_port);
            // Probe all columns through one writer session. Probing each column
            // on a fresh connection re-read the same catalog evidence 61 times.
            let probes = runtime.block_on(async {
                let names = definition
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>();
                let mut writer = PgConnection::connect_with(&postgres_env::options(
                    major,
                    &probe_user,
                    &probe_password,
                ))
                .await?;
                let mut probed = postgresql_15::probe_targets_on_connection_for_version(
                    &mut writer,
                    "CDC_test",
                    &table,
                    &names,
                    major,
                )
                .await?;
                let mut probes = Vec::with_capacity(names.len());
                for name in &names {
                    probes.push(probed.remove(name).ok_or_else(|| {
                        io::Error::other(format!("missing target capability probe for {name}"))
                    })?);
                }
                Ok::<_, Box<dyn Error + Send + Sync>>(probes)
            })?;
            let plan = sink.plan_v04_with_probes(&replay, &probes)?;
            let summary = plan
                .v04_outcome_summary()
                .ok_or("sink plan omitted its outcome summary")?
                .clone();
            assert_eq!(
                summary.fields.len(),
                mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT
            );
            let target_for_apply = target.clone();
            let task_for_apply = task.clone();
            let source_for_apply = source_id.clone();
            let file_for_apply = file.clone();
            let (first, second) = std::thread::spawn(move || -> io::Result<(bool, bool)> {
                let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                    &target_for_apply,
                    &task_for_apply,
                    &source_for_apply,
                    &"a".repeat(64),
                    major,
                )?;
                checkpoint.initialize("binlog", &file_for_apply, position, None)?;
                let first = checkpoint.apply(&plan)?;
                let second = checkpoint.apply(&plan)?;
                Ok((first.already_applied, second.already_applied))
            })
            .join()
            .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
            assert_eq!((first, second), (false, true));
            let (count, label, decimal, is_null): (i64, String, String, bool) =
            runtime.block_on(async {
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT (SELECT count(*) FROM \"CDC_test\".\"{table}\"), varchar_value, decimal_max_precision::text, null_marker IS NULL FROM \"CDC_test\".\"{table}\" WHERE id=1"
                )))
                .fetch_one(&mut admin)
                .await
            })?;
            assert_eq!(count, 1);
            assert_eq!(label, "base");
            assert_eq!(
                decimal,
                "99999999999999999999999999999999999.999999999999999999999999999999"
            );
            assert!(is_null);
            let stored_summary_json: String = runtime.block_on(async {
            sqlx::query_scalar(
                "SELECT summary::text FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
            )
            .bind(&task)
            .bind(&source_transaction.id)
            .fetch_one(&mut admin)
            .await
        })?;
            let stored_summary: serde_json::Value = serde_json::from_str(&stored_summary_json)?;
            assert_eq!(
                stored_summary["summary_format"],
                change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT
            );
            assert_eq!(
                stored_summary["fields"].as_array().map(Vec::len),
                Some(mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT)
            );
            let applied_transactions: i64 = runtime.block_on(async {
                sqlx::query_scalar("SELECT applied_transactions FROM cdc.log_info WHERE task_id=$1")
                    .bind(&task)
                    .fetch_one(&mut admin)
                    .await
            })?;
            assert_eq!(applied_transactions, 1);
            let inserted = source_transaction.changes[0]
                .after
                .as_ref()
                .ok_or("missing source INSERT after image")?;
            for column in inserted {
                if !column
                    .name
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
                {
                    return Err(
                        io::Error::other("source column is not a safe SQL identifier").into(),
                    );
                }
                let is_null: bool = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\" IS NULL FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    is_null,
                    matches!(column.datum, Datum::Null),
                    "{} target NULL presence differs from source",
                    column.name
                );
            }
            let mut native_readback_verified = BTreeSet::from([
                "id".into(),
                "varchar_value".into(),
                "decimal_max_precision".into(),
            ]);
            for column in inserted {
                let value = match &column.datum {
                    Datum::Value(LogicalValue::Integer { value, .. }) => value,
                    Datum::Value(LogicalValue::Text {
                        text: Some(value), ..
                    }) => value,
                    _ => continue,
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let readback: String = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    readback, *value,
                    "{} target native value differs from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Binary { bytes_base64url }) = &column.datum else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let readback: Vec<u8> = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\" FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    readback,
                    URL_SAFE_NO_PAD.decode(bytes_base64url)?,
                    "{} target native bytes differ from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Spatial {
                    format: change_event::SpatialFormat::Wkb,
                    bytes_base64url,
                    srid,
                    ..
                }) = &column.datum
                else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let expected_wkb = URL_SAFE_NO_PAD.decode(bytes_base64url)?;
                let byte_order = match expected_wkb.first() {
                    Some(0) => "XDR",
                    Some(1) => "NDR",
                    _ => return Err(io::Error::other("source WKB has invalid byte order").into()),
                };
                let (stored_wkb, stored_srid): (Vec<u8>, i32) = runtime.block_on(async {
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT ST_AsBinary(\"{}\", $1), ST_SRID(\"{}\") \
                         FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name, column.name
                    )))
                    .bind(byte_order)
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    stored_wkb, expected_wkb,
                    "{} target WKB differs from source",
                    column.name
                );
                assert_eq!(
                    Some(stored_srid),
                    *srid,
                    "{} target SRID differs from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Decimal { unscaled, scale }) = &column.datum else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let readback: String = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    decimal_readback_key(&readback)?,
                    decimal_key(unscaled, i64::from(*scale))?,
                    "{} target native decimal differs from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Year { value }) = &column.datum else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let readback: String = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    readback.parse::<i32>()?,
                    *value,
                    "{} target native year differs from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Duration {
                    negative,
                    hours,
                    minutes,
                    seconds,
                    microsecond,
                }) = &column.datum
                else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let readback: String = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT EXTRACT(EPOCH FROM \"{}\")::text FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    decimal_readback_key(&readback)?,
                    duration_key(*negative, *hours, *minutes, *seconds, *microsecond)?,
                    "{} target native duration differs from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            for column in inserted {
                let Datum::Value(LogicalValue::Float { bits, ieee754_hex }) = &column.datum else {
                    continue;
                };
                let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                if recommendation.representation != "NATIVE" {
                    continue;
                }
                let (native_type, send_function) = match bits {
                    32 => ("real", "float4send"),
                    64 => ("double precision", "float8send"),
                    _ => return Err(io::Error::other("unsupported source float width").into()),
                };
                assert_eq!(recommendation.native_type, native_type);
                let readback: String = runtime.block_on(async {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT pg_catalog.encode(pg_catalog.{send_function}(\"{}\"), 'hex') FROM \"CDC_test\".\"{table}\" WHERE id=1",
                        column.name
                    )))
                    .fetch_one(&mut admin)
                    .await
                })?;
                assert_eq!(
                    readback, *ieee754_hex,
                    "{} target native float bits differ from source",
                    column.name
                );
                native_readback_verified.insert(column.name.clone());
            }
            record_verified_sink_fields(
                &format!("mysql_{}", source_version.replace('.', "_")),
                &format!("postgresql_{major}"),
                definition,
                source_transaction,
                &stored_summary,
                &native_readback_verified,
                |column_name| {
                    let recommendation = sink.recommend_v04_column(definition, column_name)?;
                    Ok((
                        recommendation.native_type,
                        recommendation.representation.into(),
                    ))
                },
            )?;
            let update_plan = sink.plan_v04_with_probes(&update_replay, &probes)?;
            let delete_plan = sink.plan_v04_with_probes(&delete_replay, &probes)?;
            let apply_twice = |plan: postgresql_15::SqlTransaction| -> io::Result<[bool; 2]> {
                let target = target.clone();
                let task = task.clone();
                let source_id = source_id.clone();
                std::thread::spawn(move || -> io::Result<[bool; 2]> {
                    let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                        &target,
                        &task,
                        &source_id,
                        &"a".repeat(64),
                        major,
                    )?;
                    Ok([
                        checkpoint.apply(&plan)?.already_applied,
                        checkpoint.apply(&plan)?.already_applied,
                    ])
                })
                .join()
                .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))?
            };
            assert_eq!(apply_twice(update_plan)?, [false, true]);
            let updated: (String, String, String) = runtime.block_on(async {
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT varchar_value,enum_value,set_value FROM \"CDC_test\".\"{table}\" WHERE id=1"
                )))
                .fetch_one(&mut admin)
                .await
            })?;
            assert_updated_values(&updated.0, &updated.1, &updated.2)?;
            assert_eq!(apply_twice(delete_plan)?, [false, true]);
            let (remaining, applied_transactions, outcomes): (i64, i64, i64) =
                runtime.block_on(async {
                    let remaining = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                        "SELECT count(*) FROM \"CDC_test\".\"{table}\""
                    )))
                    .fetch_one(&mut admin)
                    .await?;
                    let applied_transactions = sqlx::query_scalar::<_, i64>(
                        "SELECT applied_transactions FROM cdc.log_info WHERE task_id=$1",
                    )
                    .bind(&task)
                    .fetch_one(&mut admin)
                    .await?;
                    let outcomes = sqlx::query_scalar::<_, i64>(
                        "SELECT count(*) FROM cdc.conversion_outcome WHERE task_id=$1",
                    )
                    .bind(&task)
                    .fetch_one(&mut admin)
                    .await?;
                    Ok::<_, sqlx::Error>((remaining, applied_transactions, outcomes))
                })?;
            assert_eq!((remaining, applied_transactions, outcomes), (0, 3, 3));
            Ok(())
        }));
        let (outcome_cleanup, checkpoint_cleanup) = runtime.block_on(async {
            let outcome = sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
                .bind(&task)
                .execute(&mut admin)
                .await;
            let checkpoint = sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
                .bind(&task)
                .execute(&mut admin)
                .await;
            (outcome, checkpoint)
        });
        let cleanup = runtime.block_on(async {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE IF EXISTS \"CDC_test\".\"{table}\""
            )))
            .execute(&mut admin)
            .await
        });
        let cleanup_errors = [
            outcome_cleanup
                .err()
                .map(|error| format!("outcome record: {error}")),
            checkpoint_cleanup
                .err()
                .map(|error| format!("checkpoint record: {error}")),
            cleanup.err().map(|error| format!("target table: {error}")),
        ]
        .into_iter()
        .flatten()
        .collect();
        finish_route_after_cleanup(result, cleanup_errors)?;
        println!(
            "PASS mysql_{source_version} -> postgresql_{major}: {}-column INSERT/UPDATE/DELETE applied and checked",
            mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT
        );
    }
    for (target_version, port_env, default_port) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061"),
        ("8.0", "CDC_MYSQL80_PORT", "33062"),
        ("8.4", "CDC_MYSQL84_PORT", "33063"),
    ] {
        let target_port: u16 = env::var(port_env)
            .unwrap_or_else(|_| default_port.into())
            .parse()?;
        if target_port == source_port {
            continue;
        }
        let mut conn = mysql_contract::connection(target_port, false);
        let host = env::var("CDC_MYSQL_HOST").unwrap_or_else(|_| "192.168.0.10".into());
        let user = env::var("CDC_MYSQL_WRITER_USER").unwrap_or_else(|_| "mysql_writer".into());
        let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
        macro_rules! apply_mysql {
            ($adapter:ident) => {{
                let sink = $adapter::SinkAdapter::new();
                let mut target = $adapter::TargetConfig::new(&host, &user, &password);
                target.port = target_port;
                let columns = definition
                    .columns
                    .iter()
                    .map(|column| {
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        Ok::<_, io::Error>(format!(
                            "`{}` {} {}",
                            column.name,
                            recommendation.native_type,
                            if column.nullable { "NULL" } else { "NOT NULL" }
                        ))
                    })
                    .collect::<io::Result<Vec<_>>>()?;
                conn.query_drop(format!(
                    "CREATE TABLE CDC_test.`{table}` ({}, PRIMARY KEY (`id`)) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
                    columns.join(",")
                ))?;
                let task = format!("v04all_{table}_{target_port}");
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> TestResult {
                    let probes = definition
                        .columns
                        .iter()
                        .map(|column| {
                            $adapter::probe_target(&target, "CDC_test", &table, &column.name)
                        })
                        .collect::<io::Result<Vec<_>>>()?;
                    let plan = change_event::V04SinkAdapter::plan_v04_with_probes(
                        &sink, &replay, &probes,
                    )?;
                    let summary = plan
                        .v04_outcome_summary()
                        .ok_or("sink plan omitted its outcome summary")?
                        .clone();
                    assert_eq!(
                        summary.fields.len(),
                        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT
                    );
                    let mut checkpoint = $adapter::CheckpointWriter::open(
                        &target,
                        &task,
                        &source_id,
                        &"a".repeat(64),
                    )?;
                    checkpoint.initialize("binlog", &file, position, None)?;
                    assert!(!checkpoint.apply(&plan)?.already_applied);
                    assert!(checkpoint.apply(&plan)?.already_applied);
                    let (count, label, decimal, is_null): (u64, String, String, u8) = conn
                        .query_first(format!(
                            "SELECT (SELECT COUNT(*) FROM CDC_test.`{table}`), varchar_value, CAST(decimal_max_precision AS CHAR), null_marker IS NULL FROM CDC_test.`{table}` WHERE id=1"
                        ))?
                        .ok_or("missing all-types MySQL target row")?;
                    assert_eq!(count, 1);
                    assert_eq!(label, "base");
                    assert_eq!(decimal, "99999999999999999999999999999999999.999999999999999999999999999999");
                    assert_eq!(is_null, 1);
                    let stored_summary_json: String = conn
                        .exec_first(
                            "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                            (&task, &source_transaction.id),
                        )?
                        .ok_or("missing persisted all-types outcome")?;
                    let stored_summary: serde_json::Value =
                        serde_json::from_str(&stored_summary_json)?;
                    assert_eq!(
                        stored_summary["summary_format"],
                        change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT
                    );
                    assert_eq!(
                        stored_summary["fields"].as_array().map(Vec::len),
                        Some(mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT)
                    );
                    let applied_transactions: u64 = conn
                        .exec_first(
                            "SELECT applied_transactions FROM CDC.log_info WHERE task_id=?",
                            (&task,),
                        )?
                        .ok_or("missing all-types checkpoint")?;
                    assert_eq!(applied_transactions, 1);
                    let inserted = source_transaction.changes[0]
                        .after
                        .as_ref()
                        .ok_or("missing source INSERT after image")?;
                    for column in inserted {
                        if !column
                            .name
                            .chars()
                            .all(|character| character.is_ascii_alphanumeric() || character == '_')
                        {
                            return Err(io::Error::other("source column is not a safe SQL identifier").into());
                        }
                        let is_null: u8 = conn
                            .query_first(format!(
                                "SELECT `{}` IS NULL FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            is_null != 0,
                            matches!(column.datum, Datum::Null),
                            "{} target NULL presence differs from source",
                            column.name
                        );
                    }
                    let mut native_readback_verified = BTreeSet::from([
                        "id".into(),
                        "varchar_value".into(),
                        "decimal_max_precision".into(),
                    ]);
                    for column in inserted {
                        let value = match &column.datum {
                            Datum::Value(LogicalValue::Integer { value, .. }) => value,
                            Datum::Value(LogicalValue::Text {
                                text: Some(value), ..
                            }) => value,
                            _ => continue,
                        };
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        if recommendation.representation != "NATIVE" {
                            continue;
                        }
                        let readback: String = conn
                            .query_first(format!(
                                "SELECT CAST(`{}` AS CHAR) FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            readback, *value,
                            "{} target native value differs from source",
                            column.name
                        );
                        native_readback_verified.insert(column.name.clone());
                    }
                    for column in inserted {
                        let Datum::Value(LogicalValue::Binary { bytes_base64url }) = &column.datum else {
                            continue;
                        };
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        if recommendation.representation != "NATIVE" {
                            continue;
                        }
                        let readback: Vec<u8> = conn
                            .query_first(format!(
                                "SELECT `{}` FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            readback,
                            URL_SAFE_NO_PAD.decode(bytes_base64url)?,
                            "{} target native bytes differ from source",
                            column.name
                        );
                        native_readback_verified.insert(column.name.clone());
                    }
                    for column in inserted {
                        let Datum::Value(LogicalValue::Decimal { unscaled, scale }) = &column.datum else {
                            continue;
                        };
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        if recommendation.representation != "NATIVE" {
                            continue;
                        }
                        let readback: String = conn
                            .query_first(format!(
                                "SELECT CAST(`{}` AS CHAR) FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            decimal_readback_key(&readback)?,
                            decimal_key(unscaled, i64::from(*scale))?,
                            "{} target native decimal differs from source",
                            column.name
                        );
                        native_readback_verified.insert(column.name.clone());
                    }
                    for column in inserted {
                        let Datum::Value(LogicalValue::Year { value }) = &column.datum else {
                            continue;
                        };
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        if recommendation.representation != "NATIVE" {
                            continue;
                        }
                        let readback: String = conn
                            .query_first(format!(
                                "SELECT CAST(`{}` AS CHAR) FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            readback.parse::<i32>()?,
                            *value,
                            "{} target native year differs from source",
                            column.name
                        );
                        native_readback_verified.insert(column.name.clone());
                    }
                    for column in inserted {
                        let Datum::Value(LogicalValue::Duration {
                            negative,
                            hours,
                            minutes,
                            seconds,
                            microsecond,
                        }) = &column.datum else {
                            continue;
                        };
                        let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                        if recommendation.representation != "NATIVE" {
                            continue;
                        }
                        let readback: String = conn
                            .query_first(format!(
                                "SELECT CAST(`{}` AS CHAR) FROM CDC_test.`{table}` WHERE id=1",
                                column.name
                            ))?
                            .ok_or("missing all-types MySQL target row")?;
                        assert_eq!(
                            mysql_time_readback_key(&readback)?,
                            duration_key(*negative, *hours, *minutes, *seconds, *microsecond)?,
                            "{} target native duration differs from source",
                            column.name
                        );
                        native_readback_verified.insert(column.name.clone());
                    }
                    record_verified_sink_fields(
                        &format!("mysql_{}", source_version.replace('.', "_")),
                        &format!("mysql_{}", target_version.replace('.', "_")),
                        definition,
                        source_transaction,
                        &stored_summary,
                        &native_readback_verified,
                        |column_name| {
                            let recommendation =
                                sink.recommend_v04_column(definition, column_name)?;
                            Ok((recommendation.native_type, recommendation.representation.into()))
                        },
                    )?;
                    let update_plan = change_event::V04SinkAdapter::plan_v04_with_probes(
                        &sink,
                        &update_replay,
                        &probes,
                    )?;
                    let delete_plan = change_event::V04SinkAdapter::plan_v04_with_probes(
                        &sink,
                        &delete_replay,
                        &probes,
                    )?;
                    assert!(!checkpoint.apply(&update_plan)?.already_applied);
                    assert!(checkpoint.apply(&update_plan)?.already_applied);
                    let updated: (String, String, String) = conn
                        .query_first(format!(
                            "SELECT varchar_value,enum_value,set_value FROM CDC_test.`{table}` WHERE id=1"
                        ))?
                        .ok_or("missing all-types MySQL row after UPDATE")?;
                    assert_updated_values(&updated.0, &updated.1, &updated.2)?;
                    assert!(!checkpoint.apply(&delete_plan)?.already_applied);
                    assert!(checkpoint.apply(&delete_plan)?.already_applied);
                    let remaining: u64 = conn
                        .query_first(format!("SELECT COUNT(*) FROM CDC_test.`{table}`"))?
                        .ok_or("missing all-types target table count")?;
                    let applied_transactions: u64 = conn
                        .exec_first(
                            "SELECT applied_transactions FROM CDC.log_info WHERE task_id=?",
                            (&task,),
                        )?
                        .ok_or("missing all-types checkpoint after DML")?;
                    let outcomes: u64 = conn
                        .exec_first(
                            "SELECT COUNT(*) FROM CDC.conversion_outcome WHERE task_id=?",
                            (&task,),
                        )?
                        .ok_or("missing all-types conversion outcome count")?;
                    assert_eq!((remaining, applied_transactions, outcomes), (0, 3, 3));
                    drop(checkpoint);
                    Ok(())
                }));
                let outcome_cleanup =
                    conn.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,));
                let checkpoint_cleanup =
                    conn.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,));
                let cleanup = conn.query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{table}`"));
                let cleanup_errors = [
                    outcome_cleanup.err().map(|error| format!("outcome record: {error}")),
                    checkpoint_cleanup.err().map(|error| format!("checkpoint record: {error}")),
                    cleanup.err().map(|error| format!("target table: {error}")),
                ]
                .into_iter()
                .flatten()
                .collect();
                finish_route_after_cleanup(result, cleanup_errors)?;
            }};
        }
        match target_version {
            "5.7" => apply_mysql!(mysql_5_7),
            "8.0" => apply_mysql!(mysql_8_0),
            "8.4" => apply_mysql!(mysql_8_4),
            _ => return Err(io::Error::other("unsupported MySQL target version").into()),
        }
        println!(
            "PASS mysql_{source_version} -> mysql_{target_version}: {}-column INSERT/UPDATE/DELETE applied and checked",
            mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT
        );
    }
    source_table.cleanup();
    Ok(())
}
