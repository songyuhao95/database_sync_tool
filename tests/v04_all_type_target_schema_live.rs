use change_event::{
    ChangeTransaction, ColumnDatum, Datum, LogicalType, LogicalValue, Operation, RowChange,
    V04TableDefinition, V04TargetNameBinding, V04TargetTableProbeSet, V04Transaction, validate,
};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{Connection, PgConnection};
use std::{env, error::Error, fs, io, path::PathBuf, time::SystemTime};

#[path = "support/mysql_inventory.rs"]
mod mysql_inventory;
#[path = "support/postgres_env.rs"]
mod postgres_env;
#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const MYSQL_SOURCE_DEFINITIONS: [(&str, &str); 3] = [
    (
        "mysql_5_7",
        include_str!("fixtures/v04-source-definitions/mysql_5_7.json"),
    ),
    (
        "mysql_8_0",
        include_str!("fixtures/v04-source-definitions/mysql_8_0.json"),
    ),
    (
        "mysql_8_4",
        include_str!("fixtures/v04-source-definitions/mysql_8_4.json"),
    ),
];

const POSTGRESQL_SOURCE_DEFINITIONS: [(&str, &str); 3] = [
    (
        "postgresql_15",
        include_str!("fixtures/v04-source-definitions/postgresql_15.json"),
    ),
    (
        "postgresql_16",
        include_str!("fixtures/v04-source-definitions/postgresql_16.json"),
    ),
    (
        "postgresql_17",
        include_str!("fixtures/v04-source-definitions/postgresql_17.json"),
    ),
];

fn source_definitions(
    fixtures: [(&'static str, &'static str); 3],
    expected_columns: usize,
) -> TestResult<Vec<(&'static str, V04TableDefinition)>> {
    fixtures
        .into_iter()
        .map(|(source_id, json)| {
            let definition: V04TableDefinition = serde_json::from_str(json)?;
            definition.verify()?;
            if definition.columns.len() != expected_columns {
                return Err(io::Error::other(format!(
                    "{source_id} full-type definition has {} columns instead of {expected_columns}",
                    definition.columns.len(),
                ))
                .into());
            }
            if definition.columns.iter().any(|column| {
                !column
                    .name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
            }) {
                return Err(io::Error::other("fixture has an unsafe SQL identifier").into());
            }
            Ok((source_id, definition))
        })
        .collect()
}

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn table_name() -> TestResult<String> {
    Ok(format!(
        "v04_all_type_probe_{}",
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_nanos()
    ))
}

fn assert_probe_artifact(source_id: &str, target_id: &str) {
    let Ok(root) = env::var("CDC_TEST_ARTIFACT_DIR") else {
        return;
    };
    let path = PathBuf::from(root)
        .join("v04-target-probes")
        .join(format!("{source_id}__{target_id}.json"));
    assert!(
        path.is_file(),
        "missing live v0.4 target probe set: {}",
        path.display()
    );
}

fn record_probe_artifact(
    source_id: &str,
    target_id: &str,
    target: &V04TargetTableProbeSet,
) -> TestResult {
    let Ok(root) = env::var("CDC_TEST_ARTIFACT_DIR") else {
        return Ok(());
    };
    if !target
        .probes
        .iter()
        .all(|probe| probe.verify_digest() && probe.is_qualified())
    {
        return Err(io::Error::other("live target probe set has invalid evidence").into());
    }
    let directory = PathBuf::from(root).join("v04-target-probes");
    fs::create_dir_all(&directory)?;
    let path = directory.join(format!("{source_id}__{target_id}.json"));
    fs::write(&path, serde_json::to_vec(target)?)?;
    let replay: V04TargetTableProbeSet = serde_json::from_slice(&fs::read(&path)?)?;
    if replay != *target {
        return Err(io::Error::other("live target probe set changed during JSON replay").into());
    }
    Ok(())
}

// This is a catalog/plan smoke transaction. Real values, readback, and
// checkpoint behavior require the independent Source and Sink live suites.
fn all_type_presence_batch(definition: &V04TableDefinition) -> TestResult<V04Transaction> {
    let after = definition
        .columns
        .iter()
        .map(|column| {
            let datum = if column.name == "id" {
                let Some(LogicalType::Integer { signed, bits }) = column.logical_type.as_ref()
                else {
                    return Err(io::Error::other("all-type fixture id is not an integer"));
                };
                Datum::Value(LogicalValue::Integer {
                    signed: *signed,
                    bits: *bits,
                    value: "1".into(),
                })
            } else if column.name == "timestamp_value" && !column.nullable {
                Datum::Value(LogicalValue::Instant {
                    unix_seconds: "1609459200".into(),
                    nanoseconds: 0,
                })
            } else if column.nullable {
                Datum::Null
            } else {
                return Err(io::Error::other(format!(
                    "all-type fixture column {} needs a non-NULL value",
                    column.name
                )));
            };
            Ok(ColumnDatum {
                ordinal: column.ordinal,
                name: column.name.clone(),
                native_type: column.native_type.clone(),
                primary_key_ordinal: column.primary_key_ordinal,
                generated: column.generated,
                collation: column.collation.clone(),
                datum,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: format!("{}:all-type-presence", definition.source.id),
        begin_cursor: definition.effective_cursor.clone(),
        commit_cursor: definition.effective_cursor.clone(),
        changes: vec![RowChange {
            database: definition.database.clone(),
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: definition.effective_cursor.clone(),
            source_timestamp: 1_609_459_200,
            schema_basis: "live_catalog_fixture".into(),
            before: None,
            after: Some(after),
        }],
    })?;
    Ok(V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )?)
}

fn assert_field_outcomes_cover_definition(
    outcomes: &[change_event::ConversionFieldOutcome],
    definition: &V04TableDefinition,
    route: &str,
) {
    assert_eq!(
        outcomes.len(),
        definition.columns.len(),
        "{route} must record each field once"
    );
    assert_eq!(
        outcomes
            .iter()
            .map(|field| field.column.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        definition
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        "{route} must record every written field"
    );
}

fn check_mysql_target(
    source_id: &str,
    definition: &V04TableDefinition,
    target_version: &str,
    port_name: &str,
    default_port: &str,
) -> TestResult {
    let batch = all_type_presence_batch(definition)?;
    let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
    let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
    let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
    let port: u16 = setting(port_name, default_port).parse()?;
    let mut conn = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(host.clone()))
            .tcp_port(port)
            .user(Some(user.clone()))
            .pass(Some(password.clone())),
    )?;
    conn.query_drop(
        "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO'",
    )?;
    let table = table_name()?;
    macro_rules! check_adapter {
        ($adapter:ident) => {{
            let sink = $adapter::SinkAdapter::new();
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
            let result = (|| -> TestResult {
                let probe_columns = definition
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>();
                let probes = $adapter::probe_targets_with_connection(
                    &mut conn,
                    "CDC_test",
                    &table,
                    &probe_columns,
                )?;
                for column in &definition.columns {
                    let recommendation = sink.recommend_v04_column(definition, &column.name)?;
                    let probe = probes.get(&column.name).ok_or_else(|| {
                        io::Error::other(format!(
                            "target probe omitted column {}",
                            column.name
                        ))
                    })?;
                    if let Err(error) = sink.qualify_v04_column(&recommendation, probe) {
                        return Err(io::Error::other(format!(
                            "{source_id} -> mysql_{target_version} column {} recommended {} but probed {} (column={}, product={}, version={}, digest_valid={}, qualified={}, sql_mode={:?}): {error}",
                            column.name,
                            recommendation.native_type,
                            probe.column_metadata.native_type,
                            probe.column,
                            probe.target_build.product,
                            probe.target_build.version,
                            probe.verify_digest(),
                            probe.is_qualified(),
                            probe.session.settings.get("sql_mode"),
                        ))
                        .into());
                    }
                }
                let target = V04TargetTableProbeSet {
                    binding: V04TargetNameBinding {
                        source_definition_fingerprint: definition.fingerprint.clone(),
                        target_database: None,
                        target_schema: "CDC_test".into(),
                        target_table: table.clone(),
                    },
                    probes: probes.values().cloned().collect(),
                };
                let plan = sink.plan_v04_for_targets(&batch, std::slice::from_ref(&target))?;
                assert_eq!(plan.statements().count(), 1, "{source_id} -> mysql_{target_version}");
                assert_eq!(
                    plan.parameters().map(<[_]>::len).sum::<usize>(),
                    definition.columns.len(),
                    "{source_id} -> mysql_{target_version} must bind every written field"
                );
                let outcomes = &plan.v04_outcome_summary().unwrap().fields;
                assert_field_outcomes_cover_definition(
                    outcomes,
                    definition,
                    &format!("{source_id} -> mysql_{target_version}"),
                );
                record_probe_artifact(
                    source_id,
                    &format!("mysql_{}", target_version.replace('.', "_")),
                    &target,
                )?;
                Ok(())
            })();
            let cleanup = conn.query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{table}`"));
            result?;
            cleanup?;
        }};
    }
    match target_version {
        "5.7" => check_adapter!(mysql_5_7),
        "8.0" => check_adapter!(mysql_8_0),
        "8.4" => check_adapter!(mysql_8_4),
        _ => return Err(io::Error::other("unsupported MySQL target version").into()),
    }
    assert_probe_artifact(
        source_id,
        &format!("mysql_{}", target_version.replace('.', "_")),
    );
    println!(
        "PASS {source_id} -> mysql_{target_version}: {} columns qualify in the live catalog and plan one v0.4 INSERT with complete bound parameters and field outcomes",
        definition.columns.len()
    );
    Ok(())
}

async fn check_postgresql_target(
    source_id: &str,
    definition: &V04TableDefinition,
    major: &'static str,
) -> TestResult {
    let batch = all_type_presence_batch(definition)?;
    let password = env::var(postgres_env::env_name(major, "TEST_PASSWORD"))?;
    let admin_user = postgres_env::setting(major, "ADMIN_USER", "postgres");
    let writer_user = postgres_env::setting(major, "WRITER_USER", "postgresql_writer");
    let mut admin =
        PgConnection::connect_with(&postgres_env::options(major, &admin_user, &password)).await?;
    let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
    let requires_postgis = major == "15"
        && definition.source.kind == "mysql"
        && definition.columns.iter().any(|column| {
            sink.recommend_v04_column(definition, &column.name)
                .is_ok_and(|recommendation| recommendation.native_type == "geometry")
        });
    let postgis_installed: bool = if requires_postgis {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
            .fetch_one(&mut admin)
            .await?
    } else {
        true
    };
    if !postgis_installed {
        sqlx::query("CREATE EXTENSION postgis")
            .execute(&mut admin)
            .await?;
    }
    let table = table_name()?;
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
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\" ({}, PRIMARY KEY (\"id\"))",
        columns.join(",")
    )))
    .execute(&mut admin)
    .await?;
    let result = async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let probe_columns = definition
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let mut target_connection =
            PgConnection::connect_with(&postgres_env::options(major, &writer_user, &password))
                .await?;
        let probes = postgresql_15::probe_targets_on_connection_for_version(
            &mut target_connection,
            "CDC_test",
            &table,
            &probe_columns,
            major,
        )
        .await?;
        for column in &definition.columns {
            let recommendation = sink.recommend_v04_column(definition, &column.name)?;
            let probe = probes.get(&column.name).ok_or_else(|| {
                io::Error::other(format!("target probe omitted column {}", column.name))
            })?;
            if let Err(error) = sink.qualify_v04_column(&recommendation, probe) {
                return Err(io::Error::other(format!(
                    "{source_id} -> postgresql_{major} column {} recommended {} but probed {} (column={}, product={}, version={}, digest_valid={}, qualified={}, server_encoding={:?}, client_encoding={:?}): {error}",
                    column.name,
                    recommendation.native_type,
                    probe.column_metadata.native_type,
                    probe.column,
                    probe.target_build.product,
                    probe.target_build.version,
                    probe.verify_digest(),
                    probe.is_qualified(),
                    probe.session.settings.get("server_encoding"),
                    probe.session.settings.get("client_encoding"),
                ))
                .into());
            }
        }
        let target = V04TargetTableProbeSet {
            binding: V04TargetNameBinding {
                source_definition_fingerprint: definition.fingerprint.clone(),
                target_database: Some("CDC_test".into()),
                target_schema: "CDC_test".into(),
                target_table: table.clone(),
            },
            probes: probes.values().cloned().collect(),
        };
        let plan = sink.plan_v04_for_targets(&batch, std::slice::from_ref(&target))?;
        assert_eq!(plan.statements().count(), 1, "{source_id} -> postgresql_{major}");
        assert_eq!(
            plan.parameters().map(<[_]>::len).sum::<usize>(),
            definition
                .columns
                .iter()
                .filter(|column| !column.nullable)
                .count(),
            "{source_id} -> postgresql_{major} must bind every non-NULL value"
        );
        let outcomes = &plan.v04_outcome_summary().unwrap().fields;
        assert_field_outcomes_cover_definition(
            outcomes,
            definition,
            &format!("{source_id} -> postgresql_{major}"),
        );
        record_probe_artifact(source_id, &format!("postgresql_{major}"), &target)?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    }
    .await;
    let cleanup = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE IF EXISTS \"CDC_test\".\"{table}\""
    )))
    .execute(&mut admin)
    .await;
    let extension_cleanup = if postgis_installed {
        Ok(())
    } else {
        sqlx::query("DROP EXTENSION postgis")
            .execute(&mut admin)
            .await
            .map(|_| ())
    };
    result?;
    cleanup?;
    extension_cleanup?;
    assert_probe_artifact(source_id, &format!("postgresql_{major}"));
    println!(
        "PASS {source_id} -> postgresql_{major}: {} columns qualify in the live catalog and plan one v0.4 INSERT with bound non-NULL values and complete field outcomes",
        definition.columns.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires MySQL 5.7/8.0/8.4 and PostgreSQL 15/16/17 live target instances"]
async fn all_mysql_type_recommendations_create_and_probe_on_every_sink_version() -> TestResult {
    check_all_target_versions(
        MYSQL_SOURCE_DEFINITIONS,
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires MySQL 5.7/8.0/8.4 and PostgreSQL 15/16/17 live target instances"]
async fn all_postgresql_type_recommendations_create_and_probe_on_every_sink_version() -> TestResult
{
    check_all_target_versions(POSTGRESQL_SOURCE_DEFINITIONS, 154).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a live PostgreSQL 15 target and records six Source definitions"]
async fn six_source_type_recommendations_probe_postgresql15() -> TestResult {
    for (source_id, definition) in source_definitions(
        MYSQL_SOURCE_DEFINITIONS,
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
    )?
    .into_iter()
    .chain(source_definitions(POSTGRESQL_SOURCE_DEFINITIONS, 154)?)
    {
        check_postgresql_target(source_id, &definition, "15").await?;
    }
    Ok(())
}

async fn check_all_target_versions(
    fixtures: [(&'static str, &'static str); 3],
    expected_columns: usize,
) -> TestResult {
    for (source_id, definition) in source_definitions(fixtures, expected_columns)? {
        for (target_version, port_name, default_port) in [
            ("5.7", "CDC_MYSQL57_PORT", "33061"),
            ("8.0", "CDC_MYSQL80_PORT", "33062"),
            ("8.4", "CDC_MYSQL84_PORT", "33063"),
        ] {
            check_mysql_target(
                source_id,
                &definition,
                target_version,
                port_name,
                default_port,
            )?;
        }
        for major in ["15", "16", "17"] {
            check_postgresql_target(source_id, &definition, major).await?;
        }
    }
    Ok(())
}
