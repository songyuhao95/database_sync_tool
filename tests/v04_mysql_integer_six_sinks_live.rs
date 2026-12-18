use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{ColumnDatum, Datum, LogicalValue, V04JsonReader, V04SourceAdapter, json_v04};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection};
use std::{env, error::Error, io};

#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/type_qualification_evidence.rs"]
mod type_qualification_evidence;
#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const MYSQL_SOURCE_COLUMNS: &str = "id BIGINT PRIMARY KEY, s8 TINYINT NOT NULL, u8 TINYINT UNSIGNED NOT NULL, s16 SMALLINT NOT NULL, u16 SMALLINT UNSIGNED NOT NULL, s24 MEDIUMINT NOT NULL, u24 MEDIUMINT UNSIGNED NOT NULL, s32 INT NOT NULL, u32 INT UNSIGNED NOT NULL, s64 BIGINT NOT NULL, u64 BIGINT UNSIGNED NOT NULL, amount DECIMAL(65,30) NOT NULL, label VARCHAR(64) CHARACTER SET utf8mb4 NOT NULL, bytes VARBINARY(16) NOT NULL";
const MYSQL_TARGET_COLUMNS: &str = "id BIGINT PRIMARY KEY, s8 TINYINT NOT NULL, u8 TINYINT UNSIGNED NOT NULL, s16 SMALLINT NOT NULL, u16 SMALLINT UNSIGNED NOT NULL, s24 MEDIUMINT NOT NULL, u24 MEDIUMINT UNSIGNED NOT NULL, s32 INT NOT NULL, u32 INT UNSIGNED NOT NULL, s64 BIGINT NOT NULL, u64 BIGINT UNSIGNED NOT NULL, amount DECIMAL(65,30) NOT NULL, label LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, bytes LONGBLOB NOT NULL";
const POSTGRES_COLUMNS: &str = "id bigint PRIMARY KEY, s8 smallint NOT NULL, u8 smallint NOT NULL, s16 smallint NOT NULL, u16 integer NOT NULL, s24 integer NOT NULL, u24 integer NOT NULL, s32 integer NOT NULL, u32 bigint NOT NULL, s64 bigint NOT NULL, u64 numeric(20,0) NOT NULL, amount numeric(65,30) NOT NULL, label text NOT NULL, bytes bytea NOT NULL";
const INTEGER_VALUES: &str = "-128|255|-32768|65535|-8388608|16777215|-2147483648|4294967295|-9223372036854775808|18446744073709551615";
const DECIMAL_VALUE: &str = "99999999999999999999999999999999999.999999999999999999999999999999";
const SECOND_DECIMAL_VALUE: &str = "1.000000000000000000000000000001";
const COLUMN_NAMES: [&str; 14] = [
    "id", "s8", "u8", "s16", "u16", "s24", "u24", "s32", "u32", "s64", "u64", "amount", "label",
    "bytes",
];

fn assert_scalar_image(row: &[ColumnDatum], decimal: &str, label: &str, bytes: &[u8]) {
    let column = |name| {
        row.iter()
            .find(|column| column.name == name)
            .unwrap_or_else(|| panic!("missing captured {name} column"))
    };
    assert_eq!(
        column("amount").datum,
        Datum::Value(LogicalValue::Decimal {
            unscaled: decimal.replace('.', ""),
            scale: 30,
        })
    );
    assert!(
        matches!(&column("label").datum, Datum::Value(LogicalValue::Text { text: Some(value), .. }) if value == label)
    );
    assert!(
        matches!(&column("bytes").datum, Datum::Value(LogicalValue::Binary { bytes_base64url }) if URL_SAFE_NO_PAD.decode(bytes_base64url).is_ok_and(|decoded| decoded == bytes))
    );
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
    match version {
        "5.7" => {
            let mut config = mysql_5_7::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_5_7::BinlogStartMode::Position;
            config.start = Some(mysql_5_7::BinlogPosition { file, position });
            config.non_blocking = true;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_5_7::binlog(config)?))
        }
        "8.0" => {
            let mut config = mysql_8_0::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_0::BinlogStartMode::Position;
            config.start = Some(mysql_8_0::BinlogPosition { file, position });
            config.non_blocking = true;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_8_0::binlog(config)?))
        }
        "8.4" => {
            let mut config = mysql_8_4::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_4::BinlogStartMode::Position;
            config.start = Some(mysql_8_4::BinlogPosition { file, position });
            config.non_blocking = true;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_8_4::binlog(config)?))
        }
        _ => Err(io::Error::other("unsupported MySQL source version")),
    }
}

#[test]
#[ignore = "requires MySQL 5.7/8.0/8.4 Sources and five distinct Sink test instances per Source"]
fn mysql_integer_boundary_values_from_three_sources_to_distinct_sinks() -> TestResult {
    for (version, port_name, default_port) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061"),
        ("8.0", "CDC_MYSQL80_PORT", "33062"),
        ("8.4", "CDC_MYSQL84_PORT", "33063"),
    ] {
        integer_source_to_six_sinks(version, port_name, default_port)?;
    }
    Ok(())
}

fn integer_source_to_six_sinks(
    source_version: &str,
    port_name: &str,
    default_port: &str,
) -> TestResult {
    let source_port: u16 = setting(port_name, default_port).parse()?;
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_integer_{tag}");
    let mut source_writer = mysql_connection(source_port, false)?;
    source_writer.query_drop(format!(
        "CREATE TABLE CDC_test.`{table}` ({MYSQL_SOURCE_COLUMNS}) ENGINE=InnoDB"
    ))?;
    let mut source_reader = mysql_connection(source_port, true)?;
    let status = if source_version == "8.4" {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let (file, position, _, _, _): (String, u64, String, String, String) = source_reader
        .query_first(status)?
        .ok_or("missing binlog status")?;
    let insert_columns = COLUMN_NAMES
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(",");
    source_writer.query_drop(format!(
        "INSERT INTO CDC_test.`{table}` ({insert_columns}) VALUES (7,-128,255,-32768,65535,-8388608,16777215,-2147483648,4294967295,-9223372036854775808,18446744073709551615,{DECIMAL_VALUE},'café',X'00FF8001'),(8,-128,255,-32768,65535,-8388608,16777215,-2147483648,4294967295,-9223372036854775808,42,{SECOND_DECIMAL_VALUE},'second',X'7F00')"
    ))?;
    let mut source = mysql_source(
        source_version,
        source_port,
        file.clone(),
        position,
        table.clone(),
    )?;
    let batch = source
        .next_v04_transaction()?
        .ok_or("missing integer v0.4 transaction")?;
    drop(source);
    let replay = V04JsonReader::new(io::Cursor::new(json_v04(&batch)?))
        .next_transaction()?
        .ok_or("missing integer v0.4 replay")?;
    let after = replay.transaction().transaction().changes[0]
        .after
        .as_ref()
        .ok_or("missing integer after image")?;
    assert_eq!(replay.transaction().transaction().changes.len(), 2);
    let small_after = replay.transaction().transaction().changes[1]
        .after
        .as_ref()
        .ok_or("missing small unsigned integer after image")?;
    assert_eq!(
        small_after[10].datum,
        Datum::Value(LogicalValue::Integer {
            signed: false,
            bits: 64,
            value: "42".into(),
        })
    );
    let expected = [
        (true, 64, "7"),
        (true, 8, "-128"),
        (false, 8, "255"),
        (true, 16, "-32768"),
        (false, 16, "65535"),
        (true, 24, "-8388608"),
        (false, 24, "16777215"),
        (true, 32, "-2147483648"),
        (false, 32, "4294967295"),
        (true, 64, "-9223372036854775808"),
        (false, 64, "18446744073709551615"),
    ];
    assert_eq!(
        after.len(),
        14,
        "decimal, text and binary columns must be captured"
    );
    for (column, (signed, bits, value)) in after.iter().take(expected.len()).zip(expected) {
        assert_eq!(
            column.datum,
            Datum::Value(LogicalValue::Integer {
                signed,
                bits,
                value: value.into(),
            })
        );
    }
    assert_scalar_image(after, DECIMAL_VALUE, "café", &[0, 255, 128, 1]);
    assert_scalar_image(small_after, SECOND_DECIMAL_VALUE, "second", &[127, 0]);
    source_writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"))?;
    let source_id = replay.transaction().transaction().source.id.clone();

    for (target_version, target_port_name, target_default_port) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061"),
        ("8.0", "CDC_MYSQL80_PORT", "33062"),
        ("8.4", "CDC_MYSQL84_PORT", "33063"),
    ] {
        let target_port: u16 = setting(target_port_name, target_default_port).parse()?;
        // The checkpoint writer rejects a Source and Sink on the same MySQL
        // instance; a same-version route needs a separate target instance.
        if target_port == source_port {
            continue;
        }
        let mut conn = mysql_connection(target_port, false)?;
        conn.query_drop(format!(
            "CREATE TABLE CDC_test.`{table}` ({MYSQL_TARGET_COLUMNS}) ENGINE=InnoDB"
        ))?;
        let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
        let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
        let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
        macro_rules! apply_mysql {
            ($adapter:ident) => {{
                let mut target = $adapter::TargetConfig::new(&host, &user, &password);
                target.port = target_port;
                let probes = COLUMN_NAMES.iter().map(|column| {
                    $adapter::probe_target(&target, "CDC_test", &table, column)
                }).collect::<io::Result<Vec<_>>>()?;
                let sink = $adapter::SinkAdapter::new();
                let plan = change_event::V04SinkAdapter::plan_v04_with_probes(
                    &sink, &replay, &probes,
                )?;
                let summary = plan
                    .v04_outcome_summary()
                    .ok_or("v0.4 sink plan omitted its outcome summary")?
                    .clone();
                let task = format!("v04int_{tag}_{target_port}");
                let mut checkpoint = $adapter::CheckpointWriter::open(&target, &task, &source_id, &"a".repeat(64))?;
                checkpoint.initialize("binlog", &file, position, None)?;
                assert!(!checkpoint.apply(&plan)?.already_applied);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: String = conn.query_first(format!(
                    "SELECT CONCAT_WS('|', s8,u8,s16,u16,s24,u24,s32,u32,s64,u64) FROM CDC_test.`{table}` WHERE id=7"
                ))?.ok_or("missing MySQL integer row")?;
                assert_eq!(stored, INTEGER_VALUES);
                let small: String = conn.query_first(format!(
                    "SELECT CAST(u64 AS CHAR) FROM CDC_test.`{table}` WHERE id=8"
                ))?.ok_or("missing small unsigned MySQL integer row")?;
                assert_eq!(small, "42");
                for (id, decimal, label, bytes_hex) in [
                    (7, DECIMAL_VALUE, "café", "00FF8001"),
                    (8, SECOND_DECIMAL_VALUE, "second", "7F00"),
                ] {
                    let scalar_values: (String, String, String) = conn.exec_first(
                        format!("SELECT CAST(amount AS CHAR), label, HEX(bytes) FROM CDC_test.`{table}` WHERE id=?"),
                        (id,),
                    )?.ok_or("missing MySQL scalar row")?;
                    assert_eq!(scalar_values, (decimal.into(), label.into(), bytes_hex.into()));
                }
                let source_transaction = replay.transaction().transaction();
                let source_definition = replay.definitions().first().ok_or("missing v0.4 source definition")?;
                let source_commit_cursor = format!(
                    "{}={}",
                    source_transaction.commit_cursor.format,
                    source_transaction.commit_cursor.value
                );
                let source_connector_id = format!("mysql_{}", source_version.replace('.', "_"));
                let sink_connector_id = format!("mysql_{}", target_version.replace('.', "_"));
                let mut evidence = Vec::new();
                for column_name in COLUMN_NAMES {
                    let source_column = source_definition
                        .columns
                        .iter()
                        .find(|column| column.name == column_name)
                        .ok_or_else(|| io::Error::other(format!("missing source column {column_name}")))?;
                    let recommendation = $adapter::SinkAdapter::new()
                        .recommend_v04_column(source_definition, column_name)?;
                    let field_outcome = summary
                        .fields
                        .iter()
                        .find(|field| field.column == column_name)
                        .ok_or_else(|| io::Error::other(format!("missing v0.4 outcome for {column_name}")))?;
                    let type_ids = type_qualification_evidence::source_native_type_ids(
                        &source_connector_id,
                        [source_column.native_type.clone()],
                    );
                    if type_ids.is_empty() {
                        return Err(io::Error::other(format!(
                            "source declaration {} is absent from the native type inventory",
                            source_column.native_type
                        ))
                        .into());
                    }
                    for type_id in type_ids {
                        evidence.push(type_qualification_evidence::V04SinkColumnEvidence {
                            type_id,
                            column: column_name.to_owned(),
                            source_declaration: source_column.native_type.clone(),
                            parameter_axes: vec![],
                            source_definition_fingerprint: summary.source_definition_fingerprint.clone(),
                            target_column_fingerprint: summary.target_column_fingerprint.clone(),
                            target_probe_digest: summary.target_probe_digest.clone(),
                            source_transaction_id: source_transaction.id.clone(),
                            source_commit_cursor: source_commit_cursor.clone(),
                            sink_rule_version: summary.rule_version.clone(),
                            target_recommendation: recommendation.native_type.clone(),
                            target_storage_mode: recommendation.representation.to_owned(),
                            target_field_outcome: serde_json::to_value(field_outcome)?,
                            external_readback_result: (recommendation.representation == "NATIVE"
                                && field_outcome.result == change_event::ConversionFieldResult::NativeUnverified)
                                .then(|| "NATIVE_EQUIVALENT".into()),
                            outcome: match field_outcome.result {
                                change_event::ConversionFieldResult::NativeChanged => "NATIVE_CHANGED",
                                change_event::ConversionFieldResult::SourceRepresentationVerified => "SOURCE_REPRESENTATION_PRESERVED",
                                _ => "VALUE_PRESERVED",
                            }
                            .into(),
                        });
                    }
                }
                type_qualification_evidence::record_v04_sink_live_type_evidence(
                    &source_connector_id,
                    &sink_connector_id,
                    &format!("v04_mysql_integer_six_sinks_live.{source_connector_id}_to_{sink_connector_id}"),
                    evidence,
                    source_definition,
                )?;
                drop(checkpoint);
                conn.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                conn.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
            }};
        }
        match target_version {
            "5.7" => apply_mysql!(mysql_5_7),
            "8.0" => apply_mysql!(mysql_8_0),
            "8.4" => apply_mysql!(mysql_8_4),
            _ => unreachable!(),
        }
        conn.query_drop(format!("DROP TABLE CDC_test.`{table}`"))?;
    }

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
        runtime.block_on(async {
            sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
                .execute(&mut admin)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TABLE \"CDC_test\".\"{table}\" ({POSTGRES_COLUMNS})"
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
        let target_port: u16 = postgres_env::setting(major, "PORT", "54321").parse()?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting(major, "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(target_port);
        let probes = runtime.block_on(async {
            let mut result = Vec::new();
            for column in COLUMN_NAMES {
                result.push(
                    postgresql_15::probe_target_for_version(
                        &target, "CDC_test", &table, column, major,
                    )
                    .await?,
                );
            }
            Ok::<_, io::Error>(result)
        })?;
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let plan = sink.plan_v04_with_probes(&replay, &probes)?;
        let plan_summary = plan
            .v04_outcome_summary()
            .ok_or("v0.4 sink plan omitted its outcome summary")?
            .clone();
        let task = format!("v04int_{tag}_pg{major}");
        let target_for_apply = target.clone();
        let source_for_apply = source_id.clone();
        let task_for_apply = task.clone();
        let file_for_apply = file.clone();
        let version = major.to_owned();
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
            let second = checkpoint.apply(&plan)?;
            Ok((first.already_applied, second.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));
        let stored: String = runtime.block_on(async {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT s8::text||'|'||u8::text||'|'||s16::text||'|'||u16::text||'|'||s24::text||'|'||u24::text||'|'||s32::text||'|'||u32::text||'|'||s64::text||'|'||u64::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
            )))
            .fetch_one(&mut admin)
            .await
        })?;
        assert_eq!(stored, INTEGER_VALUES);
        let small: String = runtime.block_on(async {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT u64::text FROM \"CDC_test\".\"{table}\" WHERE id=8"
            )))
            .fetch_one(&mut admin)
            .await
        })?;
        assert_eq!(small, "42");
        for (id, decimal, label, bytes_hex) in [
            (7_i64, DECIMAL_VALUE, "café", "00ff8001"),
            (8_i64, SECOND_DECIMAL_VALUE, "second", "7f00"),
        ] {
            let scalar_values: (String, String, String) = runtime.block_on(async {
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT amount::text, label, encode(bytes,'hex') FROM \"CDC_test\".\"{table}\" WHERE id=$1"
                )))
                .bind(id)
                .fetch_one(&mut admin)
                .await
            })?;
            assert_eq!(
                scalar_values,
                (decimal.into(), label.into(), bytes_hex.into())
            );
        }
        let source_transaction = replay.transaction().transaction();
        let source_definition = replay
            .definitions()
            .first()
            .ok_or("missing v0.4 source definition")?;
        let source_connector_id = format!("mysql_{}", source_version.replace('.', "_"));
        let sink_connector_id = format!("postgresql_{major}");
        let source_commit_cursor = format!(
            "{}={}",
            source_transaction.commit_cursor.format, source_transaction.commit_cursor.value
        );
        let mut evidence = Vec::new();
        for column_name in COLUMN_NAMES {
            let source_column = source_definition
                .columns
                .iter()
                .find(|column| column.name == column_name)
                .ok_or_else(|| io::Error::other(format!("missing source column {column_name}")))?;
            let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(major)
                .recommend_v04_column(source_definition, column_name)?;
            let field_outcome = plan_summary
                .fields
                .iter()
                .find(|field| field.column == column_name)
                .ok_or_else(|| {
                    io::Error::other(format!("missing v0.4 outcome for {column_name}"))
                })?;
            let type_ids = type_qualification_evidence::source_native_type_ids(
                &source_connector_id,
                [source_column.native_type.clone()],
            );
            if type_ids.is_empty() {
                return Err(io::Error::other(format!(
                    "source declaration {} is absent from the native type inventory",
                    source_column.native_type
                ))
                .into());
            }
            for type_id in type_ids {
                evidence.push(type_qualification_evidence::V04SinkColumnEvidence {
                    type_id,
                    column: column_name.to_owned(),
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
                    target_field_outcome: serde_json::to_value(field_outcome)?,
                    external_readback_result: (recommendation.representation == "NATIVE"
                        && field_outcome.result
                            == change_event::ConversionFieldResult::NativeUnverified)
                        .then(|| "NATIVE_EQUIVALENT".into()),
                    outcome: match field_outcome.result {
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
            &source_connector_id,
            &sink_connector_id,
            &format!(
                "v04_mysql_integer_six_sinks_live.{source_connector_id}_to_{sink_connector_id}"
            ),
            evidence,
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
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".\"{table}\""
            )))
            .execute(&mut admin)
            .await?;
            Ok::<_, sqlx::Error>(())
        })?;
    }
    Ok(())
}
