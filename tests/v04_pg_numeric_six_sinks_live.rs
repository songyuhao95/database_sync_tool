use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{Datum, LogicalValue, V04JsonReader, V04Transaction, json_v04, validate};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection};
use std::{error::Error, io, time::Duration};

#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/type_qualification_evidence.rs"]
mod type_qualification_evidence;
#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
type PgNativeReadback = (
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
    String,
    String,
    String,
    String,
    String,
);

fn mysql_setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn remap_v04_table(batch: &V04Transaction, target_table: &str) -> TestResult<V04Transaction> {
    let mut definitions = batch.definitions().to_vec();
    if definitions.len() != 1 {
        return Err(io::Error::other("expected one source table definition").into());
    }
    let definition = &mut definitions[0];
    definition.table = target_table.into();
    *definition = definition.clone().seal();
    let definition_fingerprint = definition.fingerprint.clone();
    let mut transaction = batch.transaction().transaction().clone();
    for change in &mut transaction.changes {
        change.table = target_table.into();
    }
    let row_definitions = vec![definition_fingerprint; transaction.changes.len()];
    Ok(V04Transaction::new(
        validate(transaction)?,
        definitions,
        row_definitions,
    )?)
}

#[test]
fn parameterized_postgresql_numeric_maps_to_its_inventory_type_family() {
    assert_eq!(
        type_qualification_evidence::source_native_type_ids(
            "postgresql_15",
            ["numeric(80,40)".to_owned()]
        ),
        ["postgresql.numeric"]
    );
    assert_eq!(
        type_qualification_evidence::source_type_evidence_ids("postgresql_15", "integer[]"),
        ["dynamic:postgresql.arrays"]
    );
}

#[tokio::test]
#[ignore = "requires PostgreSQL 15/16/17 Sources and all six Sink test instances"]
async fn pg_numeric_uuid_boolean_v04_from_three_sources_to_six_sinks_round_trip() -> TestResult {
    for source_major in ["15", "16", "17"] {
        numeric_source_to_six_sinks(source_major).await?;
    }
    Ok(())
}

async fn numeric_source_to_six_sinks(source_major: &'static str) -> TestResult {
    const DECIMAL: &str =
        "1234567890123456789012345678901234567890.1234567890123456789012345678901234567890";
    const UNSCALED: &str =
        "12345678901234567890123456789012345678901234567890123456789012345678901234567890";
    const UNBOUNDED: &str = "12345678901234567890123456789012345678901234567890.12345678901234567890123456789012345678901234567890";
    const UNBOUNDED_UNSCALED: &str = "1234567890123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890";
    const BINARY_VALUE: [u8; 5] = [0, 1, 127, 128, 255];
    let tag = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let table = format!("v04_wide_decimal_{tag}");
    let publication = format!("v04_wide_decimal_pub_{tag}");
    let slot = format!("v04wd{tag}");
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
        "CREATE TABLE \"CDC_test\".\"{table}\"(id bigint PRIMARY KEY, amount numeric(80,40) NOT NULL, free_amount numeric NOT NULL, rounded_amount numeric(2,-3) NOT NULL, tiny_fraction numeric(3,5) NOT NULL, enabled boolean NOT NULL, uuid_value uuid NOT NULL, text_value text NOT NULL, binary_value bytea NOT NULL, float_value double precision NOT NULL, json_value jsonb NOT NULL, bit_value bit(10) NOT NULL, array_value integer[] NOT NULL, date_value date NOT NULL, time_value time(3) NOT NULL, local_datetime_value timestamp(3) NOT NULL, instant_value timestamptz(6) NOT NULL)"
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
        "17" => postgresql_17::replication(config).await?,
        _ => return Err(io::Error::other("unsupported PostgreSQL source version").into()),
    };
    let start_lsn = capture.start_lsn();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"CDC_test\".\"{table}\"(id,amount,free_amount,rounded_amount,tiny_fraction,enabled,uuid_value,text_value,binary_value,float_value,json_value,bit_value,array_value,date_value,time_value,local_datetime_value,instant_value) VALUES(7,{DECIMAL},{UNBOUNDED},12345,0.00123,true,'550e8400-e29b-41d4-a716-446655440000','café',decode('00017f80ff','hex'),'NaN','{{\"count\":9007199254740993,\"label\":\"café\"}}'::jsonb,B'1011000000','[2:3][0:0]={{{{11}},{{22}}}}'::integer[],DATE '2024-01-02',TIME '12:34:56.123',TIMESTAMP '2024-01-02 12:34:56.123',TIMESTAMPTZ '2100-01-02 12:34:56.123456+00')"
    )))
    .execute(&mut source_admin)
    .await?;
    let source_extremes: (String, String) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT rounded_amount::text, tiny_fraction::text FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut source_admin)
    .await?;
    assert_eq!(source_extremes, ("12000".into(), "0.00123".into()));
    let source_instant_seconds: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT extract(epoch FROM instant_value)::bigint FROM \"CDC_test\".\"{table}\" WHERE id=7"
    )))
    .fetch_one(&mut source_admin)
    .await?;
    let cancel = postgresql_15::CancellationToken::new();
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
    let replay = V04JsonReader::new(io::Cursor::new(json_v04(&batch)?))
        .next_transaction()?
        .ok_or_else(|| io::Error::other("missing v0.4 wide decimal transaction"))?;
    let expected = LogicalValue::Decimal {
        unscaled: UNSCALED.into(),
        scale: 40,
    };
    let Some(after) = &replay.transaction().transaction().changes[0].after else {
        return Err(io::Error::other("missing after image").into());
    };
    assert_eq!(after[1].datum, Datum::Value(expected.clone()));
    let free_expected = LogicalValue::Decimal {
        unscaled: UNBOUNDED_UNSCALED.into(),
        scale: 50,
    };
    assert_eq!(after[2].datum, Datum::Value(free_expected.clone()));
    let Datum::Value(rounded_expected) = &after[3].datum else {
        return Err(io::Error::other("negative-scale numeric was not decoded").into());
    };
    let Datum::Value(fraction_expected) = &after[4].datum else {
        return Err(io::Error::other("extended-scale numeric was not decoded").into());
    };
    assert!(matches!(rounded_expected, LogicalValue::Decimal { .. }));
    assert!(matches!(fraction_expected, LogicalValue::Decimal { .. }));
    assert_eq!(
        after[5].datum,
        Datum::Value(LogicalValue::Boolean { value: true })
    );
    let expected_uuid = LogicalValue::Uuid {
        value: "550e8400-e29b-41d4-a716-446655440000".into(),
    };
    assert_eq!(after[6].datum, Datum::Value(expected_uuid.clone()));
    let Datum::Value(LogicalValue::Text {
        charset,
        text: Some(text),
        ..
    }) = &after[7].datum
    else {
        return Err(io::Error::other("UTF-8 text was not captured as a logical value").into());
    };
    assert_eq!(charset.to_ascii_uppercase(), "UTF8");
    assert_eq!(text, "café");
    let Datum::Value(LogicalValue::Binary { bytes_base64url }) = &after[8].datum else {
        return Err(io::Error::other("binary value was not captured as a logical value").into());
    };
    assert_eq!(URL_SAFE_NO_PAD.decode(bytes_base64url)?, BINARY_VALUE);
    let Datum::Value(float_expected @ LogicalValue::Float { bits: 64, .. }) = &after[9].datum
    else {
        return Err(
            io::Error::other("floating point value was not captured as a logical value").into(),
        );
    };
    let LogicalValue::Float {
        bits: 64,
        ieee754_hex,
    } = float_expected
    else {
        unreachable!("the preceding pattern matches a 64-bit float")
    };
    let float_bits = u64::from_str_radix(ieee754_hex, 16)?;
    assert!(f64::from_bits(float_bits).is_nan());
    let Datum::Value(json_expected @ LogicalValue::Json { .. }) = &after[10].datum else {
        return Err(io::Error::other("JSON value was not captured as a logical value").into());
    };
    let bit_expected = LogicalValue::BitString {
        bytes_base64url: URL_SAFE_NO_PAD.encode([0xb0_u8, 0]),
        bit_length: 10,
        padding: change_event::BitPadding::Zero,
        bit_order: change_event::BitOrder::MsbFirst,
    };
    assert_eq!(after[11].datum, Datum::Value(bit_expected.clone()));
    let Datum::Value(array_expected @ LogicalValue::ArrayWithMetadata { .. }) = &after[12].datum
    else {
        return Err(io::Error::other("array value was not captured with shape metadata").into());
    };
    assert_eq!(
        after[13].datum,
        Datum::Value(LogicalValue::Date {
            year: 2024,
            month: 1,
            day: 2,
        })
    );
    assert_eq!(
        after[14].datum,
        Datum::Value(LogicalValue::LocalTime {
            hour: 12,
            minute: 34,
            second: 56,
            microsecond: 123_000,
        })
    );
    assert_eq!(
        after[15].datum,
        Datum::Value(LogicalValue::LocalDatetime {
            year: 2024,
            month: 1,
            day: 2,
            hour: 12,
            minute: 34,
            second: 56,
            microsecond: 123_000,
        })
    );
    let Datum::Value(
        instant_expected @ LogicalValue::Instant {
            unix_seconds,
            nanoseconds,
        },
    ) = &after[16].datum
    else {
        return Err(io::Error::other("instant value was not captured as an instant").into());
    };
    assert_eq!(unix_seconds, &source_instant_seconds.to_string());
    assert_eq!(*nanoseconds, 123_456_000);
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
        ($adapter:ident, $port_name:literal, $default_port:literal, $sink_id:literal) => {{
            let port: u16 = mysql_setting($port_name, $default_port).parse()?;
            let mut conn = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            conn.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}`(id BIGINT PRIMARY KEY, amount LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, free_amount LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, rounded_amount LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, tiny_fraction LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, enabled TINYINT(1) NOT NULL, uuid_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, text_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, binary_value LONGBLOB NOT NULL, float_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, json_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, bit_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, array_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, date_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, time_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, local_datetime_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, instant_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL) ENGINE=InnoDB"
            ))?;
            let result = (|| -> TestResult {
                let mut target = $adapter::TargetConfig::new(&host, &user, &password);
                target.port = port;
                let probes = [
                    $adapter::probe_target(&target, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "amount")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "free_amount")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "rounded_amount")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "tiny_fraction")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "enabled")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "uuid_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "text_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "binary_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "float_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "json_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "bit_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "array_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "date_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "time_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "local_datetime_value")?,
                    $adapter::probe_target(&target, "CDC_test", &table, "instant_value")?,
                ];
                let plan = $adapter::SinkAdapter::new().plan_v04_with_probes(&replay, &probes)?;
                let plan_summary = plan
                    .v04_outcome_summary()
                    .ok_or("v0.4 sink plan omitted its outcome summary")?
                    .clone();
                let task = format!("v04wd_{tag}_{port}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &target,
                    &task,
                    &source_id,
                    &"f".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", &start_lsn, start_position, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert!(!applied.already_applied);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: String = conn
                    .query_first(format!("SELECT amount FROM CDC_test.`{table}` WHERE id=7"))?
                    .ok_or_else(|| io::Error::other("missing wide decimal carrier"))?;
                let restored: LogicalValue = serde_json::from_str(&stored)?;
                assert_eq!(restored, expected);
                let free_stored: String = conn
                    .query_first(format!(
                        "SELECT free_amount FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing unbounded decimal carrier"))?;
                let free_restored: LogicalValue = serde_json::from_str(&free_stored)?;
                assert_eq!(free_restored, free_expected);
                let edge_stored: (String, String, i8) = conn
                    .query_first(format!(
                        "SELECT rounded_amount, tiny_fraction, enabled FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing numeric scale carriers"))?;
                assert_eq!(
                    &serde_json::from_str::<LogicalValue>(&edge_stored.0)?,
                    rounded_expected
                );
                assert_eq!(
                    &serde_json::from_str::<LogicalValue>(&edge_stored.1)?,
                    fraction_expected
                );
                assert_eq!(edge_stored.2, 1);
                let uuid_stored: String = conn
                    .query_first(format!(
                        "SELECT uuid_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing UUID logical carrier"))?;
                let restored_uuid: LogicalValue = serde_json::from_str(&uuid_stored)?;
                assert_eq!(restored_uuid, expected_uuid);
                let text_stored: String = conn
                    .query_first(format!(
                        "SELECT text_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing UTF-8 text value"))?;
                assert_eq!(text_stored, "café");
                let binary_stored: String = conn
                    .query_first(format!(
                        "SELECT HEX(binary_value) FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing binary value"))?;
                assert_eq!(binary_stored.to_ascii_lowercase(), "00017f80ff");
                let float_stored: String = conn
                    .query_first(format!(
                        "SELECT float_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing floating point carrier"))?;
                let restored_float: LogicalValue = serde_json::from_str(&float_stored)?;
                assert_eq!(restored_float, float_expected.clone());
                let json_stored: String = conn
                    .query_first(format!(
                        "SELECT json_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing JSON logical carrier"))?;
                let restored_json: LogicalValue = serde_json::from_str(&json_stored)?;
                assert_eq!(restored_json, json_expected.clone());
                let bit_stored: String = conn
                    .query_first(format!(
                        "SELECT bit_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing bit string carrier"))?;
                let restored_bits: LogicalValue = serde_json::from_str(&bit_stored)?;
                assert_eq!(restored_bits, bit_expected);
                let array_stored: String = conn
                    .query_first(format!(
                        "SELECT array_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or_else(|| io::Error::other("missing array shape carrier"))?;
                let restored_array: LogicalValue = serde_json::from_str(&array_stored)?;
                assert_eq!(restored_array, array_expected.clone());
                for (column, expected_value) in [
                    ("date_value", &after[13].datum),
                    ("time_value", &after[14].datum),
                    ("local_datetime_value", &after[15].datum),
                    ("instant_value", &after[16].datum),
                ] {
                    let stored: String = conn
                        .query_first(format!(
                            "SELECT `{column}` FROM CDC_test.`{table}` WHERE id=7"
                        ))?
                        .ok_or_else(|| io::Error::other(format!("missing {column} carrier")))?;
                    let restored: LogicalValue = serde_json::from_str(&stored)?;
                    let Datum::Value(expected_value) = expected_value else {
                        return Err(io::Error::other("temporal source value was not present").into());
                    };
                    assert_eq!(&restored, expected_value);
                }
                let summary: String = conn
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, &transaction_id),
                    )?
                    .ok_or_else(|| io::Error::other("missing conversion outcome"))?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(summary["outcome"], "CARRIER_VERIFIED_NATIVE_UNVERIFIED");
                let fields = summary["fields"]
                    .as_array()
                    .ok_or("durable conversion outcome is missing field results")?;
                let uuid_field = fields
                    .iter()
                    .find(|field| field["column"] == "uuid_value")
                    .ok_or("durable conversion outcome is missing the UUID field")?;
                assert_eq!(uuid_field["representation"], "LOGICAL_CARRIER");
                assert_eq!(uuid_field["result"], "LOGICAL_CARRIER_VERIFIED");
                let statement_diagnostic = &uuid_field["statement_diagnostics"][0];
                assert_eq!(statement_diagnostic["scope"], "STATEMENT");
                assert_eq!(statement_diagnostic["status"], "NO_WARNINGS");
                assert_eq!(statement_diagnostic["warning_count"], 0);
                let source_transaction = replay.transaction().transaction();
                let source_definition = replay.definitions().first().ok_or("missing v0.4 source definition")?;
                let source_commit_cursor = format!(
                    "{}={}",
                    source_transaction.commit_cursor.format,
                    source_transaction.commit_cursor.value
                );
                let source_connector_id = format!("postgresql_{source_major}");
                let mut evidence = Vec::new();
                for source_column in &source_definition.columns {
                    let recommendation = $adapter::SinkAdapter::new()
                        .recommend_v04_column(source_definition, &source_column.name)?;
                    let field_outcome = plan_summary
                        .fields
                        .iter()
                        .find(|field| field.column == source_column.name)
                        .ok_or_else(|| io::Error::other(format!("missing v0.4 outcome for {}", source_column.name)))?;
                    let type_ids =
                        type_qualification_evidence::source_type_evidence_ids_for_column(
                            &source_connector_id,
                            source_column,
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
                            column: source_column.name.clone(),
                            source_declaration: source_column.native_type.clone(),
                            parameter_axes: vec![],
                            source_definition_fingerprint: plan_summary.source_definition_fingerprint.clone(),
                            target_column_fingerprint: plan_summary.target_column_fingerprint.clone(),
                            target_probe_digest: plan_summary.target_probe_digest.clone(),
                            source_transaction_id: source_transaction.id.clone(),
                            source_commit_cursor: source_commit_cursor.clone(),
                            sink_rule_version: plan_summary.rule_version.clone(),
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
                    $sink_id,
                    &format!("v04_pg_numeric_six_sinks_live.{source_connector_id}_to_{}", $sink_id),
                    evidence,
                    source_definition,
                )?;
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
    apply_to_mysql!(mysql_5_7, "CDC_MYSQL57_PORT", "33061", "mysql_5_7");
    apply_to_mysql!(mysql_8_0, "CDC_MYSQL80_PORT", "33062", "mysql_8_0");
    apply_to_mysql!(mysql_8_4, "CDC_MYSQL84_PORT", "33063", "mysql_8_4");

    for major in ["15", "16", "17"] {
        let target_password = std::env::var(postgres_env::env_name(major, "TEST_PASSWORD"))?;
        let target_admin_user = postgres_env::setting(major, "ADMIN_USER", "postgres");
        let target_writer_user = postgres_env::setting(major, "WRITER_USER", "postgresql_writer");
        let mut target_admin = PgConnection::connect_with(&postgres_env::options(
            major,
            &target_admin_user,
            &target_password,
        ))
        .await?;
        let target_table = if major == source_major {
            format!("{table}_sink")
        } else {
            table.clone()
        };
        sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
            .execute(&mut target_admin)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE \"CDC_test\".\"{target_table}\"(id bigint PRIMARY KEY, amount numeric(80,40) NOT NULL, free_amount numeric NOT NULL, rounded_amount numeric(2,-3) NOT NULL, tiny_fraction numeric(3,5) NOT NULL, enabled boolean NOT NULL, uuid_value uuid NOT NULL, text_value text NOT NULL, binary_value bytea NOT NULL, float_value double precision NOT NULL, json_value jsonb NOT NULL, bit_value text NOT NULL, array_value text NOT NULL, date_value date NOT NULL, time_value time(3) NOT NULL, local_datetime_value timestamp(3) NOT NULL, instant_value timestamptz(6) NOT NULL)"
        )))
        .execute(&mut target_admin)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{target_table}\" TO \"{}\"",
            target_writer_user.replace('"', "\"\"")
        )))
        .execute(&mut target_admin)
        .await?;
        let target_port: u16 = postgres_env::setting(major, "PORT", "54321").parse()?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting(major, "HOST", "192.168.0.10"),
            "CDC_test",
            target_writer_user,
            target_password,
        )
        .with_port(target_port);
        let mut probes = Vec::new();
        for column in [
            "id",
            "amount",
            "free_amount",
            "rounded_amount",
            "tiny_fraction",
            "enabled",
            "uuid_value",
            "text_value",
            "binary_value",
            "float_value",
            "json_value",
            "bit_value",
            "array_value",
            "date_value",
            "time_value",
            "local_datetime_value",
            "instant_value",
        ] {
            probes.push(
                postgresql_15::probe_target_for_version(
                    &target,
                    "CDC_test",
                    &target_table,
                    column,
                    major,
                )
                .await?,
            );
        }
        let target_batch = if major == source_major {
            remap_v04_table(&replay, &target_table)?
        } else {
            replay.clone()
        };
        let plan = versioned_postgresql_sink::VersionedPostgresqlSink::new(major)
            .plan_v04_with_probes(&target_batch, &probes)?;
        let plan_summary = plan
            .v04_outcome_summary()
            .ok_or("v0.4 sink plan omitted its outcome summary")?
            .clone();
        let task = format!("v04wd_{tag}_pg{major}");
        let target_for_apply = target.clone();
        let task_for_apply = task.clone();
        let source_for_apply = source_id.clone();
        let lsn_for_apply = start_lsn.clone();
        let version = major.to_owned();
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool)> {
            let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                &target_for_apply,
                &task_for_apply,
                &source_for_apply,
                &"f".repeat(64),
                &version,
            )?;
            checkpoint.initialize("postgresql_lsn", &lsn_for_apply, start_position, None)?;
            let first = checkpoint.apply(&plan)?;
            let second = checkpoint.apply(&plan)?;
            Ok((first.already_applied, second.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));
        let stored: PgNativeReadback =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT amount::text, free_amount::text, rounded_amount::text, tiny_fraction::text, enabled::text, uuid_value::text, text_value, encode(binary_value,'hex'), float_value::text, json_value::text, bit_value, array_value, date_value::text, time_value::text, local_datetime_value::text, to_char(instant_value AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS.US') FROM \"CDC_test\".\"{target_table}\" WHERE id=7"
    )))
        .fetch_one(&mut target_admin)
        .await?;
        assert_eq!(stored.0, DECIMAL);
        assert_eq!(stored.1, UNBOUNDED);
        assert_eq!(stored.2, source_extremes.0);
        assert_eq!(stored.3, source_extremes.1);
        assert_eq!(stored.4, "true");
        assert_eq!(stored.5, "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(stored.6, "café");
        assert_eq!(stored.7, "00017f80ff");
        assert_eq!(stored.8, "NaN");
        let stored_json: serde_json::Value = serde_json::from_str(&stored.9)?;
        assert_eq!(
            stored_json,
            serde_json::json!({"count": 9007199254740993_u64, "label": "café"})
        );
        let restored_bits: LogicalValue = serde_json::from_str(&stored.10)?;
        assert_eq!(restored_bits, bit_expected);
        let restored_array: LogicalValue = serde_json::from_str(&stored.11)?;
        assert_eq!(restored_array, array_expected.clone());
        assert_eq!(stored.12, "2024-01-02");
        assert_eq!(stored.13, "12:34:56.123");
        assert_eq!(stored.14, "2024-01-02 12:34:56.123");
        let LogicalValue::Instant {
            unix_seconds: _,
            nanoseconds,
        } = instant_expected
        else {
            unreachable!("the captured temporal value is an instant")
        };
        assert_eq!(stored.15, "2100-01-02 12:34:56.123456");
        assert_eq!(*nanoseconds, 123_456_000);
        let summary: String = sqlx::query_scalar(
            "SELECT summary::text FROM cdc.conversion_outcome WHERE task_id=$1 AND source_transaction_id=$2",
        )
        .bind(&task)
        .bind(&transaction_id)
        .fetch_one(&mut target_admin)
        .await?;
        let summary: serde_json::Value = serde_json::from_str(&summary)?;
        assert_eq!(summary["outcome"], "CARRIER_VERIFIED_NATIVE_UNVERIFIED");
        let fields = summary["fields"]
            .as_array()
            .ok_or("durable conversion outcome is missing field results")?;
        let uuid_field = fields
            .iter()
            .find(|field| field["column"] == "uuid_value")
            .ok_or("durable conversion outcome is missing the UUID field")?;
        assert_eq!(uuid_field["representation"], "NATIVE");
        assert_eq!(uuid_field["result"], "NATIVE_UNVERIFIED");
        assert_eq!(uuid_field["statement_diagnostics"][0]["scope"], "STATEMENT");
        assert_eq!(
            uuid_field["statement_diagnostics"][0]["status"],
            "DIAGNOSTICS_UNAVAILABLE"
        );
        let json_field = fields
            .iter()
            .find(|field| field["column"] == "json_value")
            .ok_or("durable conversion outcome is missing the JSON field")?;
        assert_eq!(json_field["representation"], "NATIVE");
        assert_eq!(json_field["result"], "NATIVE_UNVERIFIED");
        let source_transaction = replay.transaction().transaction();
        let source_definition = target_batch
            .definitions()
            .first()
            .ok_or("missing v0.4 source definition")?;
        let source_connector_id = format!("postgresql_{source_major}");
        let sink_connector_id = format!("postgresql_{major}");
        let source_commit_cursor = format!(
            "{}={}",
            source_transaction.commit_cursor.format, source_transaction.commit_cursor.value
        );
        let mut evidence = Vec::new();
        for source_column in &source_definition.columns {
            let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(major)
                .recommend_v04_column(source_definition, &source_column.name)?;
            let field_outcome = plan_summary
                .fields
                .iter()
                .find(|field| field.column == source_column.name)
                .ok_or_else(|| {
                    io::Error::other(format!("missing v0.4 outcome for {}", source_column.name))
                })?;
            let type_ids = type_qualification_evidence::source_type_evidence_ids_for_column(
                &source_connector_id,
                source_column,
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
                    column: source_column.name.clone(),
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
            &format!("v04_pg_numeric_six_sinks_live.{source_connector_id}_to_{sink_connector_id}"),
            evidence,
            source_definition,
        )?;
        sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
            .bind(&task)
            .execute(&mut target_admin)
            .await?;
        sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
            .bind(&task)
            .execute(&mut target_admin)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{target_table}\""
        )))
        .execute(&mut target_admin)
        .await?;
    }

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
