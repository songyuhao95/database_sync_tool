use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{Datum, JsonValue, LogicalValue, V04JsonReader, V04SourceAdapter, json_v04};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection};
use std::{env, error::Error, io};

#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/type_qualification_evidence.rs"]
mod type_qualification_evidence;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Copy)]
struct JsonRoute<'a> {
    table: &'a str,
    tag: u128,
    replay: &'a change_event::V04Transaction,
    expected: &'a LogicalValue,
    source_version: &'a str,
    source_id: &'a str,
    transaction_id: &'a str,
    file: &'a str,
    position: u64,
}

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn mysql_connection(port: u16, reader: bool) -> TestResult<Conn> {
    let role = if reader { "READER" } else { "WRITER" };
    Ok(Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
            .tcp_port(port)
            .user(Some(setting(
                &format!("CDC_MYSQL_{role}_USER"),
                if reader {
                    "mysql_reader"
                } else {
                    "mysql_writer"
                },
            )))
            .pass(Some(env::var(format!("CDC_MYSQL_{role}_PASSWORD"))?)),
    )?)
}

fn mysql_source(
    version: &str,
    port: u16,
    file: String,
    position: u64,
    table: String,
) -> io::Result<Box<dyn V04SourceAdapter<Error = io::Error>>> {
    let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
    let user = setting("CDC_MYSQL_READER_USER", "mysql_reader");
    let password = env::var("CDC_MYSQL_READER_PASSWORD").map_err(io::Error::other)?;
    macro_rules! start {
        ($adapter:ident) => {{
            let mut config = $adapter::BinlogConfig::new(host, port, user, password);
            config.start_mode = $adapter::BinlogStartMode::Position;
            config.start = Some($adapter::BinlogPosition { file, position });
            config.non_blocking = true;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new($adapter::binlog(config)?) as Box<dyn V04SourceAdapter<Error = io::Error>>)
        }};
    }
    match version {
        "5.7" => start!(mysql_5_7),
        "8.0" => start!(mysql_8_0),
        "8.4" => start!(mysql_8_4),
        _ => Err(io::Error::other("unsupported MySQL source version")),
    }
}

fn has_double_bits(value: &JsonValue, expected: &str) -> bool {
    match value {
        JsonValue::DoubleBits(bits) => bits == expected,
        JsonValue::Array(values) => values.iter().any(|value| has_double_bits(value, expected)),
        JsonValue::Object(entries) => entries
            .iter()
            .any(|entry| has_double_bits(&entry.value, expected)),
        _ => false,
    }
}

fn mysql_cursor_file_position(cursor: &change_event::SourceCursor) -> TestResult<(String, i64)> {
    assert_eq!(cursor.format, "mysql.binlog.file-position.v1");
    let bytes = URL_SAFE_NO_PAD.decode(&cursor.value)?;
    let split = bytes
        .iter()
        .position(|byte| *byte == 0)
        .ok_or("MySQL cursor has no file separator")?;
    let file = String::from_utf8(bytes[..split].to_vec())?;
    let position = u32::from_be_bytes(bytes[split + 1..].try_into()?);
    Ok((file, i64::from(position)))
}

fn mysql_cursor_at_next_position(
    cursor: &change_event::SourceCursor,
) -> TestResult<change_event::SourceCursor> {
    let (file, position) = mysql_cursor_file_position(cursor)?;
    let position = u32::try_from(position + 1)?;
    let mut bytes = file.as_bytes().to_vec();
    bytes.push(0);
    bytes.extend_from_slice(&position.to_be_bytes());
    Ok(change_event::SourceCursor {
        format: cursor.format.clone(),
        value: URL_SAFE_NO_PAD.encode(bytes),
        display: format!("{file}:{position}"),
    })
}

#[test]
#[ignore = "requires MySQL 5.7/8.0/8.4 Source and PostgreSQL 15/16/17 Sink instances"]
fn mysql_json_double_bits_to_all_postgresql_sinks_stays_reversible() -> TestResult {
    for (version, port_name, default_port) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061"),
        ("8.0", "CDC_MYSQL80_PORT", "33062"),
        ("8.4", "CDC_MYSQL84_PORT", "33063"),
    ] {
        json_source_to_postgresql_sinks(version, port_name, default_port)?;
    }
    Ok(())
}

fn json_source_to_postgresql_sinks(
    source_version: &str,
    port_name: &str,
    default_port: &str,
) -> TestResult {
    let source_port: u16 = setting(port_name, default_port).parse()?;
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_json_double_{tag}");
    let mut source_writer = mysql_connection(source_port, false)?;
    source_writer.query_drop(format!(
        "CREATE TABLE CDC_test.`{table}`(id BIGINT PRIMARY KEY, payload JSON NOT NULL) ENGINE=InnoDB"
    ))?;
    let result = (|| -> TestResult {
        let mut source_reader = mysql_connection(source_port, true)?;
        let status = if source_version == "8.4" {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };
        let (file, position, _, _, _): (String, u64, String, String, String) = source_reader
            .query_first(status)?
            .ok_or("missing binlog status")?;
        source_writer.exec_drop(
            format!("INSERT INTO CDC_test.`{table}`(id,payload) VALUES(7,?)"),
            (r#"{"nested":[0.125,-0.0],"label":"café"}"#,),
        )?;
        let mut source = mysql_source(
            source_version,
            source_port,
            file.clone(),
            position,
            table.clone(),
        )?;
        let batch = source
            .next_v04_transaction()?
            .ok_or("missing JSON v0.4 transaction")?;
        drop(source);
        let replay = V04JsonReader::new(io::Cursor::new(json_v04(&batch)?))
            .next_transaction()?
            .ok_or("missing JSON v0.4 replay")?;
        let definition = &replay.definitions()[0];
        let payload = definition
            .columns
            .iter()
            .find(|column| column.name == "payload")
            .ok_or("missing JSON source definition")?;
        assert!(payload.value_domain.is_none());
        let after = replay.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("missing JSON after image")?;
        let Datum::Value(expected @ LogicalValue::Json { value }) = &after[1].datum else {
            return Err(io::Error::other("MySQL JSON was not decoded as a value").into());
        };
        assert!(
            has_double_bits(value, &format!("{:016x}", 0.125_f64.to_bits())),
            "live JSON must contain the exact 0.125 IEEE-754 bits"
        );
        assert!(
            has_double_bits(value, &format!("{:016x}", (-0.0_f64).to_bits())),
            "live JSON must contain the negative-zero IEEE-754 bits"
        );
        let expected = expected.clone();
        let source_id = replay.transaction().transaction().source.id.clone();
        let transaction_id = replay.transaction().transaction().id.clone();

        let route = JsonRoute {
            table: &table,
            tag,
            replay: &replay,
            expected: &expected,
            source_version,
            source_id: &source_id,
            transaction_id: &transaction_id,
            file: &file,
            position,
        };
        for major in ["15", "16", "17"] {
            apply_to_postgresql(major, route)?;
        }
        Ok(())
    })();
    let cleanup = source_writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
    result?;
    cleanup?;
    Ok(())
}

fn apply_to_postgresql(major: &'static str, route: JsonRoute<'_>) -> TestResult {
    let JsonRoute {
        table,
        tag,
        replay,
        expected,
        source_version,
        source_id,
        transaction_id,
        file,
        position,
    } = route;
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
    runtime.block_on(async {
        sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
            .execute(&mut admin)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, payload text NOT NULL)"
        )))
        .execute(&mut admin)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT USAGE ON SCHEMA \"CDC_test\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        Ok::<_, sqlx::Error>(())
    })?;
    let result = (|| -> TestResult {
        let port: u16 = postgres_env::setting(major, "PORT", "54321").parse()?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting(major, "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(port);
        let probes = runtime.block_on(async {
            Ok::<_, io::Error>([
                postgresql_15::probe_target_for_version(&target, "CDC_test", table, "id", major)
                    .await?,
                postgresql_15::probe_target_for_version(
                    &target, "CDC_test", table, "payload", major,
                )
                .await?,
            ])
        })?;
        macro_rules! versioned_plan {
            ($sink:expr) => {{
                let sink = $sink;
                (
                    sink.recommend_v04_column(&replay.definitions()[0], "payload")?,
                    sink.plan_v04_with_probes(replay, &probes)?,
                )
            }};
        }
        let (recommendation, plan) = match major {
            "15" => versioned_plan!(postgresql_15::SinkAdapter::new()),
            "16" => versioned_plan!(postgresql_16::SinkAdapter::new()),
            "17" => versioned_plan!(postgresql_17::SinkAdapter::new()),
            _ => return Err(io::Error::other("unsupported PostgreSQL Sink version").into()),
        };
        assert_eq!(recommendation.native_type, "text");
        assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        let plan_summary = plan
            .v04_outcome_summary()
            .ok_or("v0.4 Sink plan omitted its outcome summary")?
            .clone();
        let task = format!("v04json_{tag}_pg{major}");
        let target_for_apply = target.clone();
        let source_for_apply = source_id.to_owned();
        let task_for_apply = task.clone();
        let file_for_apply = file.to_owned();
        let version = major.to_owned();
        let source_transaction = replay.transaction().transaction().clone();
        let mut conflicting_cursor = source_transaction.clone();
        conflicting_cursor.commit_cursor =
            mysql_cursor_at_next_position(&conflicting_cursor.commit_cursor)?;
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool)> {
            let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                &target_for_apply,
                &task_for_apply,
                &source_for_apply,
                &"a".repeat(64),
                &version,
            )?;
            checkpoint.initialize("binlog", &file_for_apply, position, None)?;
            let first = checkpoint.apply(&plan)?;
            drop(checkpoint);
            let mut reopened = postgresql_15::CheckpointWriter::open_for_version(
                &target_for_apply,
                &task_for_apply,
                &source_for_apply,
                &"a".repeat(64),
                &version,
            )?;
            let second = reopened.apply(&plan)?;
            assert_eq!(
                reopened.resolve_commit_unknown(&source_transaction)?,
                change_event::CommitResolution::Applied
            );
            assert_eq!(
                reopened.resolve_commit_unknown(&conflicting_cursor)?,
                change_event::CommitResolution::Unprovable,
                "the same transaction ID at another cursor is not proof of this commit"
            );
            Ok((first.already_applied, second.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));
        let durable_checkpoint: (String, i64, String, i64, i64) = runtime.block_on(async {
            sqlx::query_as(
                "SELECT binlog_file,binlog_position,last_transaction_id,applied_transactions,applied_rows FROM cdc.log_info WHERE task_id=$1",
            )
            .bind(&task)
            .fetch_one(&mut admin)
            .await
        })?;
        let (commit_file, commit_position) =
            mysql_cursor_file_position(&replay.transaction().transaction().commit_cursor)?;
        assert_eq!(durable_checkpoint.0, commit_file);
        assert_eq!(durable_checkpoint.1, commit_position);
        assert_eq!(durable_checkpoint.2, transaction_id);
        assert_eq!((durable_checkpoint.3, durable_checkpoint.4), (1, 1));
        let stored: String = runtime.block_on(async {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT payload FROM \"CDC_test\".\"{table}\" WHERE id=7"
            )))
            .fetch_one(&mut admin)
            .await
        })?;
        let restored: LogicalValue = serde_json::from_str(&stored)?;
        assert_eq!(&restored, expected);
        let summary: String = runtime.block_on(async {
            sqlx::query_scalar(
                "SELECT summary::text FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
            )
            .bind(&task)
            .bind(transaction_id)
            .fetch_one(&mut admin)
            .await
        })?;
        let summary: serde_json::Value = serde_json::from_str(&summary)?;
        let field = summary["fields"]
            .as_array()
            .ok_or("missing conversion fields")?
            .iter()
            .find(|field| field["column"] == "payload")
            .ok_or("missing JSON conversion field")?;
        assert_eq!(field["representation"], "LOGICAL_CARRIER");
        assert_eq!(field["result"], "LOGICAL_CARRIER_VERIFIED");
        let source_connector_id = format!("mysql_{}", source_version.replace('.', "_"));
        let sink_connector_id = format!("postgresql_{major}");
        let source_definition = replay
            .definitions()
            .first()
            .ok_or("missing JSON source definition")?;
        let source_column = source_definition
            .columns
            .iter()
            .find(|column| column.name == "payload")
            .ok_or("missing JSON source column")?;
        let type_ids = type_qualification_evidence::source_native_type_ids(
            &source_connector_id,
            [source_column.native_type.clone()],
        );
        if type_ids.is_empty() {
            return Err(
                io::Error::other("JSON source declaration is absent from inventory").into(),
            );
        }
        let source_transaction = replay.transaction().transaction();
        let source_commit_cursor = format!(
            "{}={}",
            source_transaction.commit_cursor.format, source_transaction.commit_cursor.value
        );
        let plan_field = plan_summary
            .fields
            .iter()
            .find(|field| field.column == "payload")
            .ok_or("plan omitted JSON field outcome")?;
        type_qualification_evidence::record_v04_sink_live_type_evidence(
            &source_connector_id,
            &sink_connector_id,
            &format!("v04_mysql_json_pg_live.{source_connector_id}_to_{sink_connector_id}"),
            type_ids.into_iter().map(|type_id| {
                type_qualification_evidence::V04SinkColumnEvidence {
                    type_id,
                    column: "payload".into(),
                    source_declaration: source_column.native_type.clone(),
                    parameter_axes: vec![],
                    source_definition_fingerprint: plan_summary
                        .source_definition_fingerprint
                        .clone(),
                    target_column_fingerprint: plan_summary.target_column_fingerprint.clone(),
                    target_probe_digest: plan_summary.target_probe_digest.clone(),
                    source_transaction_id: source_transaction.id.clone(),
                    source_commit_cursor: source_commit_cursor.clone(),
                    sink_rule_version: plan_summary.rule_version.clone(),
                    target_recommendation: recommendation.native_type.clone(),
                    target_storage_mode: recommendation.representation.to_owned(),
                    target_field_outcome: serde_json::to_value(plan_field)
                        .expect("serializable field"),
                    external_readback_result: None,
                    outcome: "VALUE_PRESERVED".into(),
                }
            }),
            source_definition,
        )?;
        runtime.block_on(async {
            sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
                .bind(&task)
                .execute(&mut admin)
                .await?;
            sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
                .bind(&task)
                .execute(&mut admin)
                .await?;
            Ok::<_, sqlx::Error>(())
        })?;
        Ok(())
    })();
    let cleanup = runtime.block_on(async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        )))
        .execute(&mut admin)
        .await
    });
    result?;
    cleanup?;
    Ok(())
}
