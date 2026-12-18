use super::{instance_input, store};
use crate::{
    Error, Store,
    model::NewUser,
    tasks::{FieldPreviewInput, TableMapping, TaskInput},
};
use axum::{
    body::Body,
    http::{StatusCode, header},
};
use mysql_driver::{Conn, OptsBuilder, prelude::Queryable};
use sqlx::{
    Connection as _, Executor as _, PgConnection, Row as _,
    postgres::{PgConnectOptions, PgSslMode},
};
use tower::ServiceExt;
#[path = "../../../tests/support/postgres_builtin_fixtures.rs"]
mod postgres_builtin_fixtures;
use postgres_builtin_fixtures::BUILTINS;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "../../../tests/support/type_qualification_evidence.rs"]
mod type_qualification_evidence;

struct MysqlFixtureTables {
    endpoints: Vec<(String, u16)>,
    user: String,
    password: String,
    table: String,
}

async fn login_web_admin(app: &axum::Router) -> (String, String) {
    let login = app
        .clone()
        .oneshot(
            super::request("POST", "/api/auth/login")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({"username":"admin","password":"admin"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::OK);
    let cookie = login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let login_body = super::response_json(login).await;
    let csrf = login_body["csrf_token"]
        .as_str()
        .expect("admin login returns a CSRF token")
        .to_owned();
    (cookie, csrf)
}

#[derive(Clone)]
struct V04WebPreviewRoute {
    admin_id: i64,
    source_connector_id: String,
    sink_connector_id: String,
    source_id: String,
    sink_id: String,
    source_database: String,
    sink_database: String,
    table: String,
}

#[derive(Clone)]
struct V04WebPreviewField {
    name: String,
    source_native_type: String,
    source_type_identity: Option<String>,
    source_type_ids: Vec<String>,
    recommendation: change_event::V04TargetRecommendation,
    observed_native_type: String,
}

fn v04_web_preview_expectations(
    store: &Arc<Store>,
    route: &V04WebPreviewRoute,
    source_table: &crate::catalog::CatalogTable,
    source_definition: &change_event::V04TableDefinition,
    sink_connector: &crate::registry::ConnectorDescriptor,
    source_type_ids_by_column: Option<&BTreeMap<String, Vec<String>>>,
) -> Vec<V04WebPreviewField> {
    let mut sink_catalog = store
        .catalog_connection(
            route.admin_id,
            &route.sink_id,
            crate::catalog::EndpointRole::Sink,
        )
        .unwrap();
    let sink_table = sink_catalog
        .table("CDC_test", &route.table)
        .unwrap()
        .unwrap();
    source_table
        .columns
        .iter()
        .map(|column| {
            let definition_column = source_definition
                .columns
                .iter()
                .find(|candidate| candidate.name == column.name)
                .unwrap_or_else(|| panic!("Source definition is missing {}", column.name));
            let source_type_ids = source_type_ids_by_column
                .and_then(|ids| ids.get(&column.name).cloned())
                .unwrap_or_else(|| {
                    type_qualification_evidence::source_type_evidence_ids_for_column(
                        &route.source_connector_id,
                        definition_column,
                    )
                });
            assert!(
                !source_type_ids.is_empty(),
                "{} has no inventory or exact catalog type identity: connector={} native_type={} source_identity={:?}",
                column.name,
                route.source_connector_id,
                definition_column.native_type,
                definition_column.source_type_identity
            );
            let observed = sink_table
                .columns
                .iter()
                .find(|candidate| candidate.name == column.name)
                .unwrap_or_else(|| panic!("Sink fixture is missing {}", column.name));
            V04WebPreviewField {
                name: column.name.clone(),
                source_native_type: column.column_type.clone(),
                source_type_identity: definition_column.source_type_identity.clone(),
                source_type_ids,
                recommendation: sink_connector
                    .recommend_v04_type(source_definition, &column.name)
                    .unwrap(),
                observed_native_type: observed.column_type.clone(),
            }
        })
        .collect()
}

async fn assert_v04_web_preview_fields(
    store: &Arc<Store>,
    route: &V04WebPreviewRoute,
    fields: &[V04WebPreviewField],
    preview_only: bool,
) {
    let app = crate::router(
        store.clone(),
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    let mut assessments = Vec::with_capacity(fields.len());
    let batch_size = std::env::var("CDC_WEB_PREVIEW_BATCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| (1..=64).contains(value))
        .unwrap_or(16);
    for (batch_index, batch) in fields.chunks(batch_size).enumerate() {
        if batch_index % 7 == 0 {
            eprintln!(
                "v0.4 Web preview fields {}/{}",
                batch_index * batch_size + 1,
                fields.len()
            );
        }
        let mut tasks = tokio::task::JoinSet::new();
        for expected in batch.iter().cloned() {
            let app = app.clone();
            let cookie = cookie.clone();
            let csrf = csrf.clone();
            let route = route.clone();
            tasks.spawn(async move {
                let column = &expected.name;
                let response = app
                    .oneshot(
                        super::request("POST", "/api/compatibility/preview")
                            .header(header::ORIGIN, "http://127.0.0.1:8080")
                            .header(header::COOKIE, &cookie)
                            .header("x-csrf-token", &csrf)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                serde_json::json!({
                                    "draft_id": format!("v04-preview-{}", route.table),
                                    "source_id": route.source_id,
                                    "sink_id": route.sink_id,
                                    "source_database": route.source_database,
                                    "sink_database": route.sink_database,
                                    "source_revision": 1,
                                    "sink_revision": 1,
                                    "schema": "CDC_test",
                                    "table": route.table,
                                    "column": column,
                                    "parameters": {},
                                    "confirmations": []
                                })
                                .to_string(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024)
                    .await
                    .unwrap_or_else(|error| panic!("{column}: Web preview body: {error}"));
                let preview: serde_json::Value = serde_json::from_slice(&body)
                    .unwrap_or_else(|error| panic!("{column}: Web preview JSON: {error}"));
                assert_eq!(status, StatusCode::OK, "{column}: {preview}");
                let assessment: change_event::V04TargetAssessment =
                    serde_json::from_value(preview["v04_assessment"].clone())
                        .unwrap_or_else(|error| panic!("{column}: {error}; {preview}"));
                assert!(assessment.verify_digest(), "{column}");
                assert_eq!(
                    assessment.recommendation.contract, expected.recommendation.contract,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.source_column, expected.recommendation.source_column,
                    "{column}"
                );
                assert!(
                    assessment
                        .recommendation
                        .source_definition_fingerprint
                        .len()
                        == 64
                        && assessment
                            .recommendation
                            .source_definition_fingerprint
                            .bytes()
                            .all(|byte| byte.is_ascii_hexdigit()),
                    "{column}: Web recommendation must bind a SHA-256 Source definition fingerprint"
                );
                assert_eq!(
                    assessment
                        .recommendation
                        .source_definition_fingerprint,
                    expected.recommendation.source_definition_fingerprint,
                    "{column}: Web recommendation must bind the Source definition used to derive the expected recommendation"
                );
                assert_eq!(
                    assessment.recommendation.target, expected.recommendation.target,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.native_declaration,
                    expected.recommendation.native_declaration,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.key_parameters,
                    expected.recommendation.key_parameters,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.representation,
                    expected.recommendation.representation,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.input_expression_id,
                    expected.recommendation.input_expression_id,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.input_expression,
                    expected.recommendation.input_expression,
                    "{column}"
                );
                assert_eq!(
                    assessment.recommendation.required_conditions,
                    expected.recommendation.required_conditions,
                    "{column}"
                );
                let native_postgis = route.sink_connector_id == "postgresql_15"
                    && route.source_connector_id.starts_with("mysql_")
                    && expected.recommendation.native_declaration == "geometry";
                if native_postgis {
                    assert_eq!(assessment.recommendation.native_declaration, "geometry");
                    assert_eq!(
                        assessment.recommendation.representation,
                        change_event::ConversionRepresentationClass::Native
                    );
                    assert_eq!(
                        assessment.recommendation.required_conditions.get("extension"),
                        Some(&"postgis".to_owned())
                    );
                    assert!(assessment
                        .recommendation
                        .required_conditions
                        .get("input_functions")
                        .is_some_and(|functions| functions.contains("ST_GeomFromWKB")));
                    assert_eq!(
                        assessment.observed_column.extension.as_deref(),
                        Some("postgis")
                    );
                }
                assert_eq!(
                    assessment.recommendation.explanation, expected.recommendation.explanation,
                    "{column}"
                );
                if native_postgis {
                    assert_eq!(assessment.observed_native_type, "geometry", "{column}");
                    assert!(
                        expected.observed_native_type.ends_with(".geometry")
                            || expected.observed_native_type == "geometry",
                        "{column}: {}",
                        expected.observed_native_type
                    );
                } else {
                    assert_eq!(
                        assessment.observed_native_type, expected.observed_native_type,
                        "{column}"
                    );
                }
                assert_eq!(
                    preview["target"]["column_type"].as_str().unwrap(),
                    expected.observed_native_type,
                    "{column}"
                );
                assert!(assessment.qualified, "{column}: {assessment:?}");
                assessment
            });
        }
        let mut first_failure = None;
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(assessment) => assessments.push(assessment),
                Err(error) => {
                    first_failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = first_failure {
            panic!("Web preview batch failed: {error}");
        }
    }
    assert_eq!(assessments.len(), fields.len());
    if let Some(directory) = std::env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        assessments.sort_by(|left, right| {
            left.recommendation
                .source_column
                .cmp(&right.recommendation.source_column)
        });
        let receipt_fields = assessments
            .iter()
            .map(|assessment| {
                let expected = fields
                    .iter()
                    .find(|field| field.name == assessment.recommendation.source_column)
                    .unwrap();
                serde_json::json!({
                    "column": expected.name,
                    "source_native_type": expected.source_native_type,
                    "source_type_identity": expected.source_type_identity,
                    "source_type_ids": expected.source_type_ids,
                    "expected_source_definition_fingerprint": expected.recommendation.source_definition_fingerprint,
                    "observed_native_type": expected.observed_native_type,
                    "assessment": assessment
                })
            })
            .collect::<Vec<_>>();
        let suite = if preview_only {
            "v04_web_preview_to"
        } else {
            "v04_live_catalog_preview_to"
        };
        let receipt = serde_json::json!({
            "schema": "cdc.v04-web-preview-receipt.v1",
            "api": "POST /api/compatibility/preview",
            "suite_id": format!("{}.{suite}_{}", route.source_connector_id, route.sink_connector_id),
            "source_connector_id": route.source_connector_id,
            "sink_connector_id": route.sink_connector_id,
            "source_id": route.source_id,
            "sink_id": route.sink_id,
            "source_database": route.source_database,
            "sink_database": route.sink_database,
            "schema_name": "CDC_test",
            "table": route.table,
            "source_catalog_field_count": fields.len(),
            "fields": receipt_fields
        });
        let file_name = format!("v04-web-preview-{}.json", route.table);
        std::fs::write(
            directory.join(file_name),
            serde_json::to_vec_pretty(&receipt).unwrap(),
        )
        .unwrap();
    }
}

#[test]
#[ignore = "requires the configured MySQL 5.7 Sink test instance"]
fn live_web_v04_plans_from_the_actual_target_catalog() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use change_event::{
        ChangeTransaction, ColumnDatum, Datum, LogicalType, LogicalValue, Operation, RowChange,
        Source, SourceCursor, V04ColumnDefinition, V04TableDefinition, V04Transaction, validate,
    };

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_v04_probe_{nonce}");
    let host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let port = std::env::var("CDC_MYSQL57_PORT").unwrap().parse().unwrap();
    let writer_user = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    let writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let mut target = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(host.clone()))
            .tcp_port(port)
            .user(Some(writer_user.clone()))
            .pass(Some(writer_password.clone())),
    )
    .unwrap();
    target
        .query_drop(format!(
            "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY)"
        ))
        .unwrap();
    let _tables = MysqlFixtureTables {
        endpoints: vec![(host.clone(), port)],
        user: writer_user.clone(),
        password: writer_password.clone(),
        table: table.clone(),
    };

    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut sink_input = instance_input();
    sink_input.name = format!("v04-probe-sink-{nonce}");
    sink_input.host = host;
    sink_input.port = port;
    sink_input.writer_username = writer_user;
    sink_input.writer_password = Some(writer_password);
    sink_input.reader_username = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    sink_input.reader_password = Some(std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap());
    let sink = store.save_instance(admin, None, sink_input).unwrap();

    let cursor = |position: u32| {
        let mut bytes = b"mysql-bin.000001\0".to_vec();
        bytes.extend_from_slice(&position.to_be_bytes());
        SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: URL_SAFE_NO_PAD.encode(bytes),
            display: format!("mysql-bin.000001:{position}"),
        }
    };
    let definition = V04TableDefinition {
        source: Source {
            kind: "mysql".into(),
            version: "5.7.44".into(),
            id: "v04-web-source".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: table.clone(),
        effective_cursor: cursor(4),
        codec_version: "mysql-5.7.source-type-mapping.v2".into(),
        server_build: "5.7.44".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "id".into(),
            native_type: "bigint".into(),
            logical_type: Some(LogicalType::integer(true, 64)),
            primary_key_ordinal: Some(0),
            unique_constraint_member: Some(true),
            unique_singleton_full_value: None,
            nullable: false,
            generated: false,
            source_type_identity: None,
            collation: None,
        }],
        fingerprint: String::new(),
    }
    .seal();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "v04-web-source:1".into(),
        begin_cursor: cursor(4),
        commit_cursor: cursor(150),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: "CDC_test".into(),
            table: table.clone(),
            source_cursor: cursor(4),
            source_timestamp: 1,
            schema_basis: "catalog_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: "id".into(),
                native_type: "bigint".into(),
                primary_key_ordinal: Some(0),
                generated: false,
                collation: None,
                datum: Datum::Value(LogicalValue::Integer {
                    signed: true,
                    bits: 64,
                    value: "7".into(),
                }),
            }]),
        }],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )
    .unwrap();
    let mapping = TableMapping {
        source_schema: "CDC_test".into(),
        source_table: table.clone(),
        sink_schema: "CDC_test".into(),
        sink_table: table,
        columns: vec!["id".into()],
        conversion_options: BTreeMap::new(),
    };
    let plan = store
        .plan_v04_batch_for_sink(admin, &sink.id, "", &[mapping.clone()], &batch)
        .unwrap()
        .expect("selected source transaction has a target plan");
    assert_eq!(plan.source_transaction_id(), "v04-web-source:1");
    assert_eq!(plan.parameter_count(), 1);
    assert!(plan.outcome().is_some());
    target
        .query_drop(format!(
            "ALTER TABLE CDC_test.`{}` MODIFY COLUMN id VARCHAR(20) NOT NULL",
            _tables.table
        ))
        .unwrap();
    let mismatch = match store.plan_v04_batch_for_sink(admin, &sink.id, "", &[mapping], &batch) {
        Err(error) => error,
        Ok(_) => panic!("an incompatible actual target column must block v0.4 planning"),
    };
    let reason = mismatch.to_string().to_ascii_lowercase();
    assert!(
        reason.contains("bigint") && reason.contains("varchar"),
        "{reason}"
    );
    drop(target);
    drop(store);
    drop(dir);
}

impl Drop for MysqlFixtureTables {
    fn drop(&mut self) {
        for (host, port) in &self.endpoints {
            if let Ok(mut connection) = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(*port)
                    .user(Some(self.user.clone()))
                    .pass(Some(self.password.clone()))
                    .tcp_connect_timeout(Some(Duration::from_secs(5))),
            ) {
                let _ =
                    connection.query_drop(format!("DROP TABLE IF EXISTS CDC_test.{}", self.table));
            }
        }
    }
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 15; isolated tables and local SQLite"]
fn live_web_default_carrier_preview_create_start_and_readback() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_carrier_{nonce}");
    let carrier_fields = [
        ("payload", "mysql.json"),
        ("enum_value", "mysql.enum"),
        ("set_value", "mysql.set"),
        ("bit_value", "mysql.bit"),
    ];
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port = std::env::var("CDC_MYSQL57_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let pg_host = std::env::var("PG_CDC_HOST").unwrap();
    let pg_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pg_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let pg_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let pg_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let pg_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();
    let mut source = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    source
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE CDC_test.{table}(
                id BIGINT PRIMARY KEY,
                payload JSON NULL,
                enum_value ENUM('alpha','beta') NULL,
                set_value SET('a','b') NULL,
                bit_value BIT(8) NULL
             ) ENGINE=InnoDB"
        ))
        .unwrap();
    let pg_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut target = pg_runtime
        .block_on(PgConnection::connect_with(&options))
        .unwrap();
    pg_runtime
        .block_on(async {
            target
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE SCHEMA IF NOT EXISTS \"CDC_test\" AUTHORIZATION {pg_writer};
                     GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_writer};
                     CREATE SCHEMA IF NOT EXISTS cdc AUTHORIZATION {pg_writer};
                     GRANT USAGE,CREATE ON SCHEMA cdc TO {pg_writer};
                     CREATE TABLE \"CDC_test\".\"{table}\"(
                         id bigint PRIMARY KEY,
                         payload text,
                         enum_value text,
                         set_value text,
                         bit_value text
                     );
                     GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO {pg_writer}"
                ))))
                .await
        })
        .unwrap();
    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("carrier-source-{nonce}");
    source_input.host = mysql_host;
    source_input.port = mysql_port;
    source_input.version = "5.7".into();
    source_input.reader_username = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    source_input.reader_password = Some(mysql_reader_password);
    source_input.writer_username = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    source_input.writer_password = Some(mysql_writer_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("carrier-target-{nonce}");
    sink_input.host = pg_host;
    sink_input.port = pg_port;
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = pg_reader;
    sink_input.reader_password = Some(pg_password.clone());
    sink_input.writer_username = pg_writer.clone();
    sink_input.writer_password = Some(pg_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let draft_id = format!("carrier-{nonce}");
    let preview_input =
        |column: &str, parameters: BTreeMap<String, String>, confirmations| FieldPreviewInput {
            draft_id: draft_id.clone(),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: "CDC_test".into(),
            source_revision: 1,
            sink_revision: 1,
            schema: "CDC_test".into(),
            table: table.clone(),
            column: column.into(),
            parameters,
            confirmations,
        };
    let primary_key_preview = store
        .preview_field(admin, preview_input("id", BTreeMap::new(), vec![]))
        .unwrap();
    let v04_assessment = primary_key_preview
        .v04_assessment
        .expect("Web field preview should include the Sink-owned v0.4 assessment");
    assert!(v04_assessment.verify_digest());
    assert_eq!(v04_assessment.recommendation.native_declaration, "bigint");
    assert_eq!(v04_assessment.observed_native_type, "bigint");
    assert_eq!(
        v04_assessment.recommendation.representation,
        change_event::ConversionRepresentationClass::Native
    );
    assert!(
        v04_assessment.qualified,
        "the actual pre-created target column should qualify"
    );
    let mut conversion_options = BTreeMap::new();
    let mut selected_plans = Vec::new();
    for (column, type_id) in carrier_fields {
        eprintln!("WEB_CARRIER_PHASE preview {type_id}");
        let discovery = store
            .preview_field(admin, preview_input(column, BTreeMap::new(), vec![]))
            .unwrap();
        let candidate = discovery
            .available_candidates
            .iter()
            .find(|candidate| {
                candidate
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("logical_value_json")
            })
            .unwrap_or_else(|| panic!("Web must offer the {type_id} value carrier"));
        let parameters = BTreeMap::from([
            ("__rule_id".into(), candidate.rule.id.clone()),
            ("__rule_version".into(), candidate.rule.version.clone()),
        ]);
        let planned = store
            .preview_field(admin, preview_input(column, parameters.clone(), vec![]))
            .unwrap();
        let result = planned.result.unwrap();
        assert_eq!(
            result.status,
            change_event::CompatibilityStatus::Compatible,
            "{type_id} must receive an automatic conversion plan"
        );
        conversion_options.insert(column.to_owned(), parameters);
        selected_plans.push((type_id, result.plan.unwrap()));
    }
    let task_input = || TaskInput {
        draft_id: Some(draft_id.clone()),
        name: format!("live Web carrier {nonce}"),
        source_id: source_instance.id.clone(),
        sink_id: sink_instance.id.clone(),
        source_database: String::new(),
        sink_database: "CDC_test".into(),
        source_revision: 1,
        sink_revision: 1,
        start_mode: "auto".into(),
        mappings: vec![TableMapping {
            source_schema: "CDC_test".into(),
            source_table: table.clone(),
            sink_schema: "CDC_test".into(),
            sink_table: table.clone(),
            columns: std::iter::once("id".to_owned())
                .chain(
                    carrier_fields
                        .iter()
                        .map(|(column, _)| (*column).to_owned()),
                )
                .collect(),
            conversion_options: conversion_options.clone(),
        }],
        confirmations: vec![],
    };
    let task = store.create_task(admin, task_input()).unwrap();
    eprintln!("WEB_CARRIER_PHASE created");
    assert_eq!(task.plan_status, "valid");
    for (type_id, plan) in &selected_plans {
        assert!(
            task.plans
                .iter()
                .any(|saved| saved.plan_digest == plan.plan_digest),
            "{type_id} plan must be persisted"
        );
    }
    let start = store.start_task(admin, task.id.clone());
    assert!(
        start.is_ok(),
        "start gate: {:?}; plan reason: {:?}",
        start.as_ref().err(),
        store.task(&task.id).unwrap().plan_invalid_reason
    );
    eprintln!("WEB_CARRIER_PHASE started");
    wait_for(&store, &task.id, |task| task.status == "running");
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table}(id,payload,enum_value,set_value,bit_value)
             VALUES(1,'{{\"message\":\"carrier\"}}','alpha','a,b',b'10100101')"
        ))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 1);
    let payload: String = pg_runtime
        .block_on(
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT payload FROM \"CDC_test\".\"{table}\" WHERE id=1"
            )))
            .fetch_one(&mut target),
        )
        .unwrap();
    assert!(matches!(
        serde_json::from_str::<change_event::LogicalValue>(&payload).unwrap(),
        change_event::LogicalValue::Json { .. }
    ));
    for column in ["enum_value", "set_value", "bit_value"] {
        let stored: String = pg_runtime
            .block_on(
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT {column} FROM \"CDC_test\".\"{table}\" WHERE id=1"
                )))
                .fetch_one(&mut target),
            )
            .unwrap();
        let value: change_event::LogicalValue = serde_json::from_str(&stored).unwrap();
        match (column, value) {
            ("enum_value", change_event::LogicalValue::Enum { label }) => {
                assert_eq!(label, "alpha");
            }
            ("set_value", change_event::LogicalValue::Set { members }) => {
                assert_eq!(members, ["a", "b"]);
            }
            ("bit_value", change_event::LogicalValue::BitString { bit_length: 8, .. }) => {}
            (_, other) => panic!("{column} read back as the wrong value variant: {other:?}"),
        }
    }
    source
        .query_drop(format!(
            "UPDATE CDC_test.{table}
             SET payload='{{\"message\":\"carrier-updated\"}}',
                 enum_value='beta',set_value='b',bit_value=b'00000001'
             WHERE id=1"
        ))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 2);
    let updated: String = pg_runtime
        .block_on(
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT payload FROM \"CDC_test\".\"{table}\" WHERE id=1"
            )))
            .fetch_one(&mut target),
        )
        .unwrap();
    assert!(updated.contains("carrier-updated"));
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    assert_eq!(store.task(&task.id).unwrap().status, "stopped");
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table}(id,payload,enum_value,set_value,bit_value)
             VALUES(2,'{{\"message\":\"after-restart\"}}','beta','b',b'00000001')"
        ))
        .unwrap();
    drop(store);
    let reopened = Arc::new(Store::open(dir.path().join("web.sqlite"), [7; 32]).unwrap());
    reopened.start_task(admin, task.id.clone()).unwrap();
    wait_for(&reopened, &task.id, |task| task.runtime.applied_rows >= 3);
    let resumed: String = pg_runtime
        .block_on(
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT payload FROM \"CDC_test\".\"{table}\" WHERE id=2"
            )))
            .fetch_one(&mut target),
        )
        .unwrap();
    assert!(resumed.contains("after-restart"));
    source
        .query_drop(format!("DELETE FROM CDC_test.{table} WHERE id=1"))
        .unwrap();
    wait_for(&reopened, &task.id, |task| task.runtime.applied_rows >= 4);
    let deleted: Option<String> = pg_runtime
        .block_on(
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT payload FROM \"CDC_test\".\"{table}\" WHERE id=1"
            )))
            .fetch_optional(&mut target),
        )
        .unwrap();
    assert!(deleted.is_none());
    assert!(
        reopened
            .task(&task.id)
            .unwrap()
            .runtime
            .checkpoint
            .is_some()
    );
    reopened.stop_task(admin, &task.id).unwrap();
    reopened.shutdown_tasks();
    source
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    pg_runtime
        .block_on(
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".\"{table}\""
            )))
            .execute(&mut target),
        )
        .unwrap();
    for (type_id, plan) in &selected_plans {
        type_qualification_evidence::record_web_plan_evidence(
            "mysql_5_7",
            "postgresql_15",
            "web_ui.mysql57_multitype_to_pg15_text_carrier_live",
            type_id,
            plan,
            "logical_value_json_carrier",
            true,
        )
        .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 15; checks the Web field-preview API"]
async fn live_web_v04_field_preview_api_reports_recommendation_and_target_mismatch() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_v04_preview_{nonce}");
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port = std::env::var("CDC_MYSQL57_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let mut source = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    source
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY,message VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL) ENGINE=InnoDB"
        ))
        .unwrap();

    let pg_host = std::env::var("PG_CDC_HOST").unwrap();
    let pg_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pg_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let pg_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let pg_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let pg_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();
    let pg_options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut target = PgConnection::connect_with(&pg_options).await.unwrap();
    target
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\" AUTHORIZATION {pg_writer};
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_writer};
             CREATE TABLE \"CDC_test\".\"{table}\" (id integer PRIMARY KEY,message character varying(40) NOT NULL);
             GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO {pg_writer}"
        ))))
        .await
        .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("preview-source-{nonce}");
    source_input.host = mysql_host;
    source_input.port = mysql_port;
    source_input.version = "5.7".into();
    source_input.reader_username = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    source_input.reader_password = Some(mysql_reader_password);
    source_input.writer_username = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    source_input.writer_password = Some(mysql_writer_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("preview-sink-{nonce}");
    sink_input.host = pg_host;
    sink_input.port = pg_port;
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = pg_reader;
    sink_input.reader_password = Some(pg_password.clone());
    sink_input.writer_username = pg_writer.clone();
    sink_input.writer_password = Some(pg_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();

    let app = crate::router(
        store.clone(),
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;

    let response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-{nonce}"),
                        "source_id": source_instance.id.clone(),
                        "sink_id": sink_instance.id.clone(),
                        "source_database": "",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "id",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let preview = super::response_json(response).await;
    let assessment = &preview["v04_assessment"];
    assert!(assessment.is_object(), "{preview}");
    assert!(!assessment["digest"].as_str().unwrap_or_default().is_empty());
    assert_eq!(assessment["recommendation"]["native_declaration"], "bigint");
    assert_eq!(assessment["observed_native_type"], "integer");
    assert_eq!(assessment["recommendation"]["representation"], "NATIVE");
    assert_eq!(assessment["qualified"], false);
    assert!(
        assessment["block_reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty()),
        "{assessment}"
    );

    let text_response = app
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-text-{nonce}"),
                        "source_id": source_instance.id.clone(),
                        "sink_id": sink_instance.id.clone(),
                        "source_database": "",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "message",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(text_response.status(), StatusCode::OK);
    let text_preview = super::response_json(text_response).await;
    let text_assessment = &text_preview["v04_assessment"];
    assert_eq!(
        text_assessment["recommendation"]["native_declaration"],
        "character varying(40)"
    );
    assert_eq!(
        text_assessment["observed_native_type"],
        "character varying(40)"
    );

    let preflight = store.preflight_task(
        admin,
        &TaskInput {
            draft_id: Some(format!("preflight-{nonce}")),
            name: format!("preview mismatch {nonce}"),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: "CDC_test".into(),
            source_revision: 1,
            sink_revision: 1,
            start_mode: "auto".into(),
            mappings: vec![TableMapping {
                source_schema: "CDC_test".into(),
                source_table: table.clone(),
                sink_schema: "CDC_test".into(),
                sink_table: table.clone(),
                columns: vec!["id".into()],
                conversion_options: BTreeMap::new(),
            }],
            confirmations: vec![],
        },
    );

    target
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE IF EXISTS \"CDC_test\".\"{table}\""
        ))))
        .await
        .unwrap();
    source
        .query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{table}`"))
        .unwrap();
    assert_eq!(
        text_assessment["recommendation"]["representation"],
        "NATIVE"
    );
    assert_eq!(text_assessment["qualified"], true);
    let preflight_error = preflight.expect_err("task preflight must enforce the v0.4 Sink result");
    let message = preflight_error.to_string().to_ascii_lowercase();
    assert!(message.contains("v0.4"), "{message}");
    assert!(message.contains("bigint"), "{message}");
    assert!(message.contains("integer"), "{message}");
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_numeric_boolean_preview_reports_catalog_match_and_mismatch() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg15_numeric_{nonce}");
    let source_host = std::env::var("PG_CDC16_HOST").unwrap();
    let source_port = std::env::var("PG_CDC16_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD").unwrap();
    let source_admin = std::env::var("PG_CDC16_ADMIN_USER").unwrap();
    let source_reader = std::env::var("PG_CDC16_READER_USER").unwrap();
    let source_writer = std::env::var("PG_CDC16_WRITER_USER").unwrap();
    let sink_host = std::env::var("PG_CDC_HOST").unwrap();
    let sink_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let sink_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let sink_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let sink_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let sink_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&source_host)
            .port(source_port)
            .database("CDC_test")
            .username(&source_admin)
            .password(&source_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let mut sink = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database("CDC_test")
            .username(&sink_admin)
            .password(&sink_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let create = format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY,
             negative_scale numeric(2,-3),
             extended_scale numeric(80,40),
             unbounded numeric,
             flag boolean
         );"
    );
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "{create} GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
             GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "{create} GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_reader};
         GRANT SELECT ON \"CDC_test\".\"{table}\" TO {sink_reader};"
    ))))
    .await
    .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg16-numeric-preview-{nonce}");
    source_input.kind = "postgresql".into();
    source_input.version = "16".into();
    source_input.host = source_host;
    source_input.port = source_port;
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader;
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg15-numeric-preview-{nonce}");
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_password.clone());
    sink_input.writer_username = sink_writer;
    sink_input.writer_password = Some(sink_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    for (column, expected) in [
        ("negative_scale", "numeric(2,-3)"),
        ("extended_scale", "numeric(80,40)"),
        ("unbounded", "numeric"),
        ("flag", "boolean"),
    ] {
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-numeric-{nonce}-{column}"),
                            "source_id": source_instance.id,
                            "sink_id": sink_instance.id,
                            "source_database": "CDC_test",
                            "sink_database": "CDC_test",
                            "source_revision": 1,
                            "sink_revision": 1,
                            "schema": "CDC_test",
                            "table": table,
                            "column": column,
                            "parameters": {},
                            "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{column}");
        let preview = super::response_json(response).await;
        let assessment = &preview["v04_assessment"];
        assert_eq!(
            assessment["recommendation"]["native_declaration"], expected,
            "{preview}"
        );
        assert_eq!(assessment["observed_native_type"], expected, "{preview}");
        assert_eq!(
            assessment["recommendation"]["representation"], "NATIVE",
            "{preview}"
        );
        assert_eq!(assessment["qualified"], true, "{preview}");
    }

    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"CDC_test\".\"{table}\" ALTER COLUMN extended_scale TYPE numeric(80,39)"
    ))))
    .await
    .unwrap();
    let response = app
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("pg15-numeric-mismatch-{nonce}"),
                        "source_id": source_instance.id,
                        "sink_id": sink_instance.id,
                        "source_database": "CDC_test",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "extended_scale",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let preview = super::response_json(response).await;
    let assessment = &preview["v04_assessment"];
    assert_eq!(
        assessment["recommendation"]["native_declaration"], "numeric(80,40)",
        "{preview}"
    );
    assert_eq!(
        assessment["observed_native_type"], "numeric(80,39)",
        "{preview}"
    );
    assert_eq!(
        assessment["recommendation"]["representation"], "NATIVE",
        "{preview}"
    );
    assert_eq!(assessment["qualified"], false, "{preview}");
    assert!(
        assessment["block_reason"].as_str().is_some_and(
            |reason| reason.contains("numeric(80,40)") && reason.contains("numeric(80,39)")
        ),
        "{preview}"
    );
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    ))))
    .await
    .unwrap();
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        ))))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_uuid_text_binary_bit_preview_reports_catalog_boundaries() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg15_binary_{nonce}");
    let source_host = std::env::var("PG_CDC16_HOST").unwrap();
    let source_port = std::env::var("PG_CDC16_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD").unwrap();
    let source_admin = std::env::var("PG_CDC16_ADMIN_USER").unwrap();
    let source_reader = std::env::var("PG_CDC16_READER_USER").unwrap();
    let source_writer = std::env::var("PG_CDC16_WRITER_USER").unwrap();
    let sink_host = std::env::var("PG_CDC_HOST").unwrap();
    let sink_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let sink_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let sink_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let sink_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let sink_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&source_host)
            .port(source_port)
            .database("CDC_test")
            .username(&source_admin)
            .password(&source_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let mut sink = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database("CDC_test")
            .username(&sink_admin)
            .password(&sink_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let source_create = format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY, token uuid, caption varchar(12),
             bytes bytea, fixed_bits bit(10), variable_bits varbit(12)
         )"
    );
    let sink_create = format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY, token uuid, caption varchar(12),
             bytes bytea, fixed_bits text, variable_bits text
         )"
    );
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "{source_create};
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
             GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "{sink_create};
         GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_reader};
         GRANT SELECT ON \"CDC_test\".\"{table}\" TO {sink_reader};"
    ))))
    .await
    .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg16-binary-preview-{nonce}");
    source_input.kind = "postgresql".into();
    source_input.version = "16".into();
    source_input.host = source_host;
    source_input.port = source_port;
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader;
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg15-binary-preview-{nonce}");
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_password.clone());
    sink_input.writer_username = sink_writer;
    sink_input.writer_password = Some(sink_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    for (column, recommended, observed, representation) in [
        ("token", "uuid", "uuid", "NATIVE"),
        (
            "caption",
            "character varying(12)",
            "character varying(12)",
            "NATIVE",
        ),
        ("bytes", "bytea", "bytea", "NATIVE"),
        ("fixed_bits", "text", "text", "LOGICAL_CARRIER"),
        ("variable_bits", "text", "text", "LOGICAL_CARRIER"),
    ] {
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-binary-{nonce}-{column}"),
                            "source_id": source_instance.id,
                            "sink_id": sink_instance.id,
                            "source_database": "CDC_test",
                            "sink_database": "CDC_test",
                            "source_revision": 1,
                            "sink_revision": 1,
                            "schema": "CDC_test",
                            "table": table,
                            "column": column,
                            "parameters": {},
                            "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{column}");
        let preview = super::response_json(response).await;
        let assessment = &preview["v04_assessment"];
        assert_eq!(
            assessment["recommendation"]["native_declaration"], recommended,
            "{column}: {preview}"
        );
        assert_eq!(
            assessment["observed_native_type"], observed,
            "{column}: {preview}"
        );
        assert_eq!(
            assessment["recommendation"]["representation"], representation,
            "{column}: {preview}"
        );
        assert_eq!(assessment["qualified"], true, "{column}: {preview}");
    }

    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"CDC_test\".\"{table}\" ALTER COLUMN caption TYPE varchar(11)"
    ))))
    .await
    .unwrap();
    let mismatch = app
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("pg15-binary-{nonce}-mismatch"),
                        "source_id": source_instance.id,
                        "sink_id": sink_instance.id,
                        "source_database": "CDC_test",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "caption",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::OK);
    let preview = super::response_json(mismatch).await;
    let assessment = &preview["v04_assessment"];
    assert_eq!(
        assessment["recommendation"]["native_declaration"],
        "character varying(12)"
    );
    assert_eq!(assessment["observed_native_type"], "character varying(11)");
    assert_eq!(assessment["qualified"], false, "{preview}");

    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    ))))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_enum_json_xml_preview_distinguishes_native_and_carriers() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg15_documents_{nonce}");
    let enum_type = format!("web_pg15_label_{nonce}");
    let source_host = std::env::var("PG_CDC16_HOST").unwrap();
    let source_port = std::env::var("PG_CDC16_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD").unwrap();
    let source_admin = std::env::var("PG_CDC16_ADMIN_USER").unwrap();
    let source_reader = std::env::var("PG_CDC16_READER_USER").unwrap();
    let source_writer = std::env::var("PG_CDC16_WRITER_USER").unwrap();
    let sink_host = std::env::var("PG_CDC_HOST").unwrap();
    let sink_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let sink_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let sink_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let sink_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let sink_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&source_host)
            .port(source_port)
            .database("CDC_test")
            .username(&source_admin)
            .password(&source_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let mut sink = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database("CDC_test")
            .username(&sink_admin)
            .password(&sink_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
             CREATE TYPE \"CDC_test\".\"{enum_type}\" AS ENUM ('alpha','beta');
             CREATE TABLE \"CDC_test\".\"{table}\" (
                 id bigint PRIMARY KEY,
                 label \"CDC_test\".\"{enum_type}\",
                 json_text json, json_value jsonb, xml_value xml
             );
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
             GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY,
             label text, json_text text, json_value jsonb, xml_value text
         );
         GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_reader};
         GRANT SELECT ON \"CDC_test\".\"{table}\" TO {sink_reader};"
    ))))
    .await
    .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg16-documents-preview-{nonce}");
    source_input.kind = "postgresql".into();
    source_input.version = "16".into();
    source_input.host = source_host;
    source_input.port = source_port;
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader;
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg15-documents-preview-{nonce}");
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_password.clone());
    sink_input.writer_username = sink_writer;
    sink_input.writer_password = Some(sink_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    for (column, recommended, representation) in [
        ("label", "text", "LOGICAL_CARRIER"),
        ("json_text", "text", "LOGICAL_CARRIER"),
        ("json_value", "jsonb", "NATIVE"),
        ("xml_value", "text", "LOGICAL_CARRIER"),
    ] {
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-documents-{nonce}-{column}"),
                            "source_id": source_instance.id,
                            "sink_id": sink_instance.id,
                            "source_database": "CDC_test",
                            "sink_database": "CDC_test",
                            "source_revision": 1,
                            "sink_revision": 1,
                            "schema": "CDC_test",
                            "table": table,
                            "column": column,
                            "parameters": {},
                            "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{column}");
        let preview = super::response_json(response).await;
        let assessment = &preview["v04_assessment"];
        assert_eq!(
            assessment["recommendation"]["native_declaration"], recommended,
            "{column}: {preview}"
        );
        assert_eq!(
            assessment["observed_native_type"], recommended,
            "{column}: {preview}"
        );
        assert_eq!(
            assessment["recommendation"]["representation"], representation,
            "{column}: {preview}"
        );
        assert_eq!(assessment["qualified"], true, "{column}: {preview}");
    }

    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"CDC_test\".\"{table}\" ALTER COLUMN xml_value TYPE bytea USING convert_to(xml_value,'UTF8')"
    ))))
    .await
    .unwrap();
    let response = app
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("pg15-documents-{nonce}-mismatch"),
                        "source_id": source_instance.id,
                        "sink_id": sink_instance.id,
                        "source_database": "CDC_test",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "xml_value",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let preview = super::response_json(response).await;
    let assessment = &preview["v04_assessment"];
    assert_eq!(assessment["observed_native_type"], "bytea", "{preview}");
    assert_eq!(
        assessment["recommendation"]["native_declaration"], "text",
        "{preview}"
    );
    assert_eq!(assessment["qualified"], false, "{preview}");

    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\";
             DROP TYPE \"CDC_test\".\"{enum_type}\""
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    ))))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_temporal_preview_reports_native_representations() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg15_temporal_{nonce}");
    let source_host = std::env::var("PG_CDC16_HOST").unwrap();
    let source_port = std::env::var("PG_CDC16_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD").unwrap();
    let source_admin = std::env::var("PG_CDC16_ADMIN_USER").unwrap();
    let source_reader = std::env::var("PG_CDC16_READER_USER").unwrap();
    let source_writer = std::env::var("PG_CDC16_WRITER_USER").unwrap();
    let sink_host = std::env::var("PG_CDC_HOST").unwrap();
    let sink_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let sink_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let sink_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let sink_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let sink_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&source_host)
            .port(source_port)
            .database("CDC_test")
            .username(&source_admin)
            .password(&source_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let mut sink = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database("CDC_test")
            .username(&sink_admin)
            .password(&sink_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
             CREATE TABLE \"CDC_test\".\"{table}\" (
                 id bigint PRIMARY KEY,
                 date_value date,
                 time_value time(6) without time zone,
                 timetz_value time(6) with time zone,
                 timestamp_value timestamp(6) without time zone,
                 timestamptz_value timestamp(6) with time zone,
                 interval_value interval
             );
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
             GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY,
             date_value date,
             time_value time without time zone,
             timetz_value time with time zone,
             timestamp_value timestamp without time zone,
             timestamptz_value timestamp with time zone,
             interval_value interval
         );
         GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_reader};
         GRANT SELECT ON \"CDC_test\".\"{table}\" TO {sink_reader};"
    ))))
    .await
    .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg16-temporal-preview-{nonce}");
    source_input.kind = "postgresql".into();
    source_input.version = "16".into();
    source_input.host = source_host;
    source_input.port = source_port;
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader;
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg15-temporal-preview-{nonce}");
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_password.clone());
    sink_input.writer_username = sink_writer;
    sink_input.writer_password = Some(sink_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    let mut definition_fingerprints = BTreeSet::new();
    for (column, recommended, observed, representation) in [
        ("date_value", "date", "date", "NATIVE"),
        ("time_value", "time", "time without time zone", "NATIVE"),
        (
            "timetz_value",
            "time with time zone",
            "time with time zone",
            "NATIVE",
        ),
        (
            "timestamp_value",
            "timestamp",
            "timestamp without time zone",
            "NATIVE",
        ),
        (
            "timestamptz_value",
            "timestamptz",
            "timestamp with time zone",
            "NATIVE",
        ),
        ("interval_value", "interval", "interval", "NATIVE"),
    ] {
        if column == "time_value" {
            source
                .execute(sqlx::query(
                    "CREATE TEMP TABLE cdc_preview_session_local (id integer)",
                ))
                .await
                .unwrap();
        }
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-temporal-{nonce}-{column}"),
                            "source_id": source_instance.id,
                            "sink_id": sink_instance.id,
                            "source_database": "CDC_test",
                            "sink_database": "CDC_test",
                            "source_revision": 1,
                            "sink_revision": 1,
                            "schema": "CDC_test",
                            "table": table,
                            "column": column,
                            "parameters": {},
                            "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{column}");
        let preview = super::response_json(response).await;
        let assessment = &preview["v04_assessment"];
        definition_fingerprints.insert(
            assessment["recommendation"]["source_definition_fingerprint"]
                .as_str()
                .expect("preview returns a Source definition fingerprint")
                .to_owned(),
        );
        assert_eq!(
            assessment["recommendation"]["native_declaration"], recommended,
            "{column}: {preview}"
        );
        assert_eq!(assessment["observed_native_type"], observed, "{preview}");
        assert_eq!(
            assessment["recommendation"]["representation"], representation,
            "{column}: {preview}"
        );
        assert_eq!(assessment["qualified"], true, "{column}: {preview}");
    }

    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    ))))
    .await
    .unwrap();
    assert_eq!(
        definition_fingerprints.len(),
        1,
        "creating a session-local temporary table must not change the replicated table's definition fingerprint"
    );
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_spatial_network_preview_distinguishes_native_and_carrier() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg15_network_{nonce}");
    let source_host = std::env::var("PG_CDC16_HOST").unwrap();
    let source_port = std::env::var("PG_CDC16_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let source_password = std::env::var("PG_CDC16_TEST_PASSWORD").unwrap();
    let source_admin = std::env::var("PG_CDC16_ADMIN_USER").unwrap();
    let source_reader = std::env::var("PG_CDC16_READER_USER").unwrap();
    let source_writer = std::env::var("PG_CDC16_WRITER_USER").unwrap();
    let sink_host = std::env::var("PG_CDC_HOST").unwrap();
    let sink_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let sink_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let sink_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let sink_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let sink_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&source_host)
            .port(source_port)
            .database("CDC_test")
            .username(&source_admin)
            .password(&source_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    let mut sink = PgConnection::connect_with(
        &PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database("CDC_test")
            .username(&sink_admin)
            .password(&sink_password)
            .ssl_mode(PgSslMode::Prefer),
    )
    .await
    .unwrap();
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
             CREATE TABLE \"CDC_test\".\"{table}\" (
                 id bigint PRIMARY KEY,
                 cidr_value cidr,
                 inet_value inet,
                 macaddr_value macaddr,
                 macaddr8_value macaddr8,
                 point_value point
             );
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
             GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE TABLE \"CDC_test\".\"{table}\" (
             id bigint PRIMARY KEY,
             cidr_value cidr,
             inet_value inet,
             macaddr_value macaddr,
             macaddr8_value macaddr8,
             point_value bytea
         );
         GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_reader};
         GRANT SELECT ON \"CDC_test\".\"{table}\" TO {sink_reader};"
    ))))
    .await
    .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg16-spatial-preview-{nonce}");
    source_input.kind = "postgresql".into();
    source_input.version = "16".into();
    source_input.host = source_host;
    source_input.port = source_port;
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader;
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg15-spatial-preview-{nonce}");
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_password.clone());
    sink_input.writer_username = sink_writer;
    sink_input.writer_password = Some(sink_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    for (column, recommended, observed, representation) in [
        ("cidr_value", "cidr", "cidr", "NATIVE"),
        ("inet_value", "inet", "inet", "NATIVE"),
        ("macaddr_value", "macaddr", "macaddr", "NATIVE"),
        ("macaddr8_value", "macaddr8", "macaddr8", "NATIVE"),
        (
            "point_value",
            "bytea",
            "bytea",
            "SOURCE_REPRESENTATION_CARRIER",
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-spatial-{nonce}-{column}"),
                            "source_id": source_instance.id,
                            "sink_id": sink_instance.id,
                            "source_database": "CDC_test",
                            "sink_database": "CDC_test",
                            "source_revision": 1,
                            "sink_revision": 1,
                            "schema": "CDC_test",
                            "table": table,
                            "column": column,
                            "parameters": {},
                            "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{column}");
        let preview = super::response_json(response).await;
        let assessment = &preview["v04_assessment"];
        assert_eq!(
            assessment["recommendation"]["native_declaration"], recommended,
            "{column}: {preview}"
        );
        assert_eq!(assessment["observed_native_type"], observed, "{preview}");
        assert_eq!(
            assessment["recommendation"]["representation"], representation,
            "{column}: {preview}"
        );
        if representation == "NATIVE" {
            assert_eq!(
                assessment["recommendation"]["input_expression"],
                format!("CAST($1 AS {recommended})"),
                "{column}: {preview}"
            );
        } else {
            assert_eq!(
                assessment["recommendation"]["input_expression"], "$1",
                "{column}: {preview}"
            );
        }
        assert_eq!(assessment["qualified"], true, "{column}: {preview}");
    }
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE \"CDC_test\".\"{table}\" ALTER COLUMN cidr_value TYPE text"
    ))))
    .await
    .unwrap();
    let response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("pg15-network-mismatch-{nonce}"),
                        "source_id": source_instance.id,
                        "sink_id": sink_instance.id,
                        "source_database": "CDC_test",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table,
                        "column": "cidr_value",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let preview = super::response_json(response).await;
    let assessment = &preview["v04_assessment"];
    assert_eq!(assessment["recommendation"]["native_declaration"], "cidr");
    assert_eq!(assessment["observed_native_type"], "text");
    assert_eq!(assessment["qualified"], false, "{preview}");
    assert!(
        assessment["block_reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("cidr")),
        "{preview}"
    );
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\""
        ))))
        .await
        .unwrap();
    sink.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    ))))
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 16 Source and PostgreSQL 15 Sink"]
async fn live_web_postgresql15_recursive_preview_reports_carriers_and_blocks_conflicts() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("web_pg15_recursive_{nonce}");
    let types = format!("web_pg15_types_{nonce}");
    let (_dir, store) = store();
    let admin_id = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut endpoints = Vec::new();
    for (version, prefix) in [("16", "PG_CDC16"), ("15", "PG_CDC")] {
        let setting = |name| std::env::var(format!("{prefix}_{name}")).unwrap();
        let mut input = instance_input();
        input.name = format!("pg{version}-recursive-preview-{nonce}");
        input.kind = "postgresql".into();
        input.version = version.into();
        input.host = setting("HOST");
        input.port = setting("PORT").parse().unwrap();
        input.database = "CDC_test".into();
        input.databases = vec!["CDC_test".into()];
        input.reader_username = setting("READER_USER");
        input.writer_username = setting("WRITER_USER");
        let password = setting("TEST_PASSWORD");
        let options = PgConnectOptions::new()
            .host(&input.host)
            .port(input.port)
            .database(&input.database)
            .username(&setting("ADMIN_USER"))
            .password(&password)
            .ssl_mode(PgSslMode::Prefer);
        let connection = PgConnection::connect_with(&options).await.unwrap();
        input.reader_password = Some(password.clone());
        input.writer_password = Some(password);
        let instance = store.save_instance(admin_id, None, input).unwrap();
        endpoints.push((instance, connection));
    }
    let [(source, source_admin), (sink, sink_admin)] = endpoints.as_mut_slice() else {
        unreachable!()
    };
    let quote_role = |role: &str| format!("\"{}\"", role.replace('"', "\"\""));
    let source_reader = quote_role(&source.reader_username);
    let sink_reader = quote_role(&sink.reader_username);
    let sink_writer = quote_role(&sink.writer_username);
    source_admin
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA {types};
         CREATE TYPE {types}.address AS (street text, unit integer);
         CREATE DOMAIN {types}.positive AS integer CHECK (VALUE > 0);
         CREATE TYPE {types}.span AS RANGE (subtype = integer);
         CREATE TABLE \"CDC_test\".{table} (
             id bigint PRIMARY KEY, addresses {types}.address[], address {types}.address,
             score {types}.positive, span {types}.span, spans {types}.span_multirange,
             catalog_internal pg_catalog.pg_node_tree, hidden_type integer[],
             conflicting_type integer[]
         );
         GRANT USAGE ON SCHEMA {types} TO {source_reader};
         GRANT SELECT ON \"CDC_test\".{table} TO {source_reader};"
        ))))
        .await
        .unwrap();
    sink_admin
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA {types};
         CREATE DOMAIN {types}.hidden AS text;
         CREATE TABLE \"CDC_test\".{table} (
             id bigint PRIMARY KEY, addresses text, address text, score text, span text, spans text,
             catalog_internal bytea, hidden_type {types}.hidden, conflicting_type text[]
         );
         GRANT SELECT ON \"CDC_test\".{table} TO {sink_reader}, {sink_writer};"
        ))))
        .await
        .unwrap();

    let app = crate::router(
        store,
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    let mut previews = Vec::new();
    for column in [
        "addresses",
        "address",
        "score",
        "span",
        "spans",
        "catalog_internal",
        "hidden_type",
        "conflicting_type",
    ] {
        let response = app
            .clone()
            .oneshot(
                super::request("POST", "/api/compatibility/preview")
                    .header(header::ORIGIN, "http://127.0.0.1:8080")
                    .header(header::COOKIE, &cookie)
                    .header("x-csrf-token", &csrf)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "draft_id": format!("pg15-recursive-{nonce}-{column}"),
                            "source_id": source.id, "sink_id": sink.id,
                            "source_database": "CDC_test", "sink_database": "CDC_test",
                            "source_revision": 1, "sink_revision": 1,
                            "schema": "CDC_test", "table": table, "column": column,
                            "parameters": {}, "confirmations": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        previews.push((
            column,
            response.status(),
            super::response_json(response).await,
        ));
    }
    for connection in [source_admin, sink_admin] {
        connection
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".{table}; DROP SCHEMA {types} CASCADE;"
            ))))
            .await
            .unwrap();
    }

    use change_event::ConversionRepresentationClass::{
        LogicalCarrier, SourceRepresentationCarrier,
    };
    for (column, status, preview) in previews {
        assert_eq!(status, StatusCode::OK, "{column}: {preview}");
        let assessment: change_event::V04TargetAssessment =
            serde_json::from_value(preview["v04_assessment"].clone())
                .unwrap_or_else(|error| panic!("{column}: {error}; {preview}"));
        assert!(assessment.verify_digest(), "{column}");
        let (recommended, representation, input) = if column == "catalog_internal" {
            ("bytea", SourceRepresentationCarrier, "pg_catalog.byteain")
        } else {
            ("text", LogicalCarrier, "pg_catalog.textin")
        };
        let recommendation = &assessment.recommendation;
        assert_eq!(recommendation.native_declaration, recommended, "{column}");
        assert_eq!(recommendation.representation, representation, "{column}");
        assert_eq!(recommendation.input_expression, "$1", "{column}");
        assert_eq!(
            recommendation
                .required_conditions
                .get("carrier_input")
                .map(String::as_str),
            Some(input),
            "{column}"
        );
        match column {
            "hidden_type" => {
                assert!(!assessment.qualified, "{preview}");
                assert!(
                    assessment.observed_native_type.ends_with(".hidden"),
                    "{preview}"
                );
                let reason = assessment.block_reason.unwrap();
                assert!(reason.contains("grant USAGE"), "{reason}");
            }
            "conflicting_type" => {
                assert!(!assessment.qualified, "{preview}");
                assert_eq!(assessment.observed_native_type, "text[]");
                let reason = assessment.block_reason.unwrap();
                assert!(
                    reason.contains("alter the precreated target column"),
                    "{reason}"
                );
            }
            _ => {
                assert!(assessment.qualified, "{preview}");
                assert_eq!(assessment.observed_native_type, recommended, "{column}");
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 15 Source and MySQL 8.0 Sink; checks the v0.4 carrier in the Web preview API"]
async fn live_web_postgresql15_numeric_negative_scale_to_mysql80_preview_api() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("web_v04_numeric_preview_{nonce}");
    let expression_table = format!("web_v04_expr_preview_{nonce}");
    let mysql_expression_table = format!("web_v04_mysql_expr_preview_{nonce}");

    let pg_host = std::env::var("PG_CDC_HOST").unwrap();
    let pg_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pg_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let pg_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let pg_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let pg_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();
    let pg_options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut source = PgConnection::connect_with(&pg_options).await.unwrap();
    source
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
             CREATE TABLE \"CDC_test\".\"{table}\" (
                id bigint PRIMARY KEY,
                amount numeric(10,-2),
                amount_unique numeric(10,-2),
                unique_uuid uuid NOT NULL
             );
             CREATE UNIQUE INDEX \"{table}_amount_unique_uq\"
                ON \"CDC_test\".\"{table}\" (amount_unique);
             CREATE UNIQUE INDEX \"{table}_unique_uuid_uq\"
                ON \"CDC_test\".\"{table}\" (unique_uuid);
             CREATE TABLE \"CDC_test\".\"{expression_table}\" (
                id bigint PRIMARY KEY,
                label text
             );
             CREATE UNIQUE INDEX \"web_v04_expr_{nonce}\"
                ON \"CDC_test\".\"{expression_table}\" ((lower(label)));
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_reader};
             CREATE TABLE \"CDC_test\".\"{mysql_expression_table}\" (
                id bigint PRIMARY KEY,
                payload text,
                label varchar(40)
             );
             GRANT SELECT ON \"CDC_test\".\"{table}\",\"CDC_test\".\"{expression_table}\",\"CDC_test\".\"{mysql_expression_table}\" TO {pg_reader};
             GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{mysql_expression_table}\" TO {pg_writer}"
        ))))
        .await
        .unwrap();

    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port = std::env::var("CDC_MYSQL80_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let mut target = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    target
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    target
        .query_drop(format!(
            "CREATE TABLE CDC_test.`{table}` (
                id BIGINT NOT NULL PRIMARY KEY,
                amount LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
                amount_unique LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
                unique_uuid VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL UNIQUE
             ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC"
        ))
        .unwrap();
    target
        .query_drop(format!(
            "CREATE TABLE CDC_test.`{expression_table}` (
                id BIGINT NOT NULL PRIMARY KEY,
                label LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL
             ) ENGINE=InnoDB ROW_FORMAT=DYNAMIC"
        ))
        .unwrap();
    target
        .query_drop(format!(
            "CREATE TABLE CDC_test.`{mysql_expression_table}` (
                id BIGINT NOT NULL PRIMARY KEY,
                payload JSON NULL,
                label VARCHAR(40) NULL,
                UNIQUE INDEX `web_v04_mysql_expr_{nonce}` ((LOWER(label)))
             ) ENGINE=InnoDB"
        ))
        .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("preview-pg15-source-{nonce}");
    source_input.host = pg_host.clone();
    source_input.port = pg_port;
    source_input.kind = "postgresql".into();
    source_input.version = "15".into();
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = pg_reader.clone();
    source_input.reader_password = Some(pg_password.clone());
    source_input.writer_username = pg_writer.clone();
    source_input.writer_password = Some(pg_password.clone());
    let source_instance = store.save_instance(admin, None, source_input).unwrap();

    let mut sink_input = instance_input();
    sink_input.name = format!("preview-mysql80-sink-{nonce}");
    sink_input.host = mysql_host.clone();
    sink_input.port = mysql_port;
    sink_input.version = "8.0".into();
    sink_input.reader_username = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    sink_input.reader_password = Some(mysql_reader_password.clone());
    sink_input.writer_username = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    sink_input.writer_password = Some(mysql_writer_password.clone());
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();

    let app = crate::router(
        store.clone(),
        crate::WebConfig {
            origin: "http://127.0.0.1:8080".into(),
        },
    )
    .unwrap();
    let (cookie, csrf) = login_web_admin(&app).await;
    let response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-pg15-mysql80-{nonce}"),
                        "source_id": source_instance.id.clone(),
                        "sink_id": sink_instance.id.clone(),
                        "source_database": "CDC_test",
                        "sink_database": "",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table.clone(),
                        "column": "amount",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let preview = super::response_json(response).await;
    let assessment = &preview["v04_assessment"];
    assert!(assessment.is_object(), "{preview}");
    assert_eq!(assessment["qualified"], true, "{assessment}");
    assert_eq!(
        assessment["recommendation"]["native_declaration"],
        "longtext character set utf8mb4 collate utf8mb4_bin",
        "{assessment}"
    );
    assert_eq!(
        assessment["observed_native_type"], "longtext",
        "{assessment}"
    );
    assert_eq!(
        assessment["recommendation"]["representation"], "LOGICAL_CARRIER",
        "{assessment}"
    );

    let unique_response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-pg15-mysql80-unique-{nonce}"),
                        "source_id": source_instance.id.clone(),
                        "sink_id": sink_instance.id.clone(),
                        "source_database": "CDC_test",
                        "sink_database": "",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table.clone(),
                        "column": "amount_unique",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unique_response.status(), StatusCode::OK);
    let unique_preview = super::response_json(unique_response).await;
    let unique_assessment = &unique_preview["v04_assessment"];
    assert_ne!(
        unique_assessment["qualified"].as_bool(),
        Some(true),
        "{unique_preview}"
    );
    assert!(
        unique_assessment["block_reason"]
            .as_str()
            .or(unique_preview["v04_error"].as_str())
            .is_some_and(|reason| !reason.is_empty()),
        "{unique_preview}"
    );

    let singleton_unique_response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-pg15-mysql80-singleton-uuid-{nonce}"),
                        "source_id": source_instance.id.clone(),
                        "sink_id": sink_instance.id.clone(),
                        "source_database": "CDC_test",
                        "sink_database": "",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": table.clone(),
                        "column": "unique_uuid",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(singleton_unique_response.status(), StatusCode::OK);
    let singleton_unique_preview = super::response_json(singleton_unique_response).await;
    let singleton_unique_assessment = &singleton_unique_preview["v04_assessment"];
    assert_eq!(
        singleton_unique_assessment["qualified"], true,
        "{singleton_unique_preview}"
    );
    assert_eq!(
        singleton_unique_assessment["recommendation"]["native_declaration"],
        "varchar(128) character set utf8mb4 collate utf8mb4_bin",
        "{singleton_unique_preview}"
    );
    assert_eq!(
        singleton_unique_assessment["recommendation"]["representation"], "LOGICAL_CARRIER",
        "{singleton_unique_preview}"
    );

    let expression_index_response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-pg15-mysql80-expression-{nonce}"),
                        "source_id": source_instance.id,
                        "sink_id": sink_instance.id,
                        "source_database": "CDC_test",
                        "sink_database": "",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": expression_table,
                        "column": "label",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expression_index_response.status(), StatusCode::OK);
    let expression_preview = super::response_json(expression_index_response).await;
    let expression_assessment = &expression_preview["v04_assessment"];
    assert_ne!(
        expression_assessment["qualified"].as_bool(),
        Some(true),
        "{expression_preview}"
    );
    assert!(
        expression_assessment["block_reason"]
            .as_str()
            .or(expression_preview["v04_error"].as_str())
            .is_some_and(|reason| !reason.is_empty()),
        "{expression_preview}"
    );

    let mut mysql_source_input = instance_input();
    mysql_source_input.name = format!("preview-mysql80-expression-source-{nonce}");
    mysql_source_input.host = mysql_host.clone();
    mysql_source_input.port = mysql_port;
    mysql_source_input.version = "8.0".into();
    mysql_source_input.reader_username = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    mysql_source_input.reader_password = Some(mysql_reader_password.clone());
    mysql_source_input.writer_username = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    mysql_source_input.writer_password = Some(mysql_writer_password.clone());
    let mysql_source_instance = store
        .save_instance(admin, None, mysql_source_input)
        .unwrap();

    let mut pg_sink_input = instance_input();
    pg_sink_input.name = format!("preview-pg15-expression-sink-{nonce}");
    pg_sink_input.host = pg_host.clone();
    pg_sink_input.port = pg_port;
    pg_sink_input.kind = "postgresql".into();
    pg_sink_input.version = "15".into();
    pg_sink_input.database = "CDC_test".into();
    pg_sink_input.reader_username = std::env::var("PG_CDC_READER_USER").unwrap();
    pg_sink_input.reader_password = Some(std::env::var("PG_CDC_TEST_PASSWORD").unwrap());
    pg_sink_input.writer_username = std::env::var("PG_CDC_WRITER_USER").unwrap();
    pg_sink_input.writer_password = Some(std::env::var("PG_CDC_TEST_PASSWORD").unwrap());
    let pg_sink_instance = store.save_instance(admin, None, pg_sink_input).unwrap();

    let mysql_expression_response = app
        .clone()
        .oneshot(
            super::request("POST", "/api/compatibility/preview")
                .header(header::ORIGIN, "http://127.0.0.1:8080")
                .header(header::COOKIE, &cookie)
                .header("x-csrf-token", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "draft_id": format!("preview-mysql80-pg15-expression-unknown-{nonce}"),
                        "source_id": mysql_source_instance.id,
                        "sink_id": pg_sink_instance.id,
                        "source_database": "",
                        "sink_database": "CDC_test",
                        "source_revision": 1,
                        "sink_revision": 1,
                        "schema": "CDC_test",
                        "table": mysql_expression_table,
                        "column": "payload",
                        "parameters": {},
                        "confirmations": []
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let mysql_expression_status = mysql_expression_response.status();
    let mysql_expression_preview = super::response_json(mysql_expression_response).await;
    assert_eq!(
        mysql_expression_status,
        StatusCode::OK,
        "{mysql_expression_preview}"
    );
    assert!(
        mysql_expression_preview["v04_error"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty()),
        "{mysql_expression_preview}"
    );

    target
        .query_drop(format!("DROP TABLE CDC_test.`{table}`"))
        .unwrap();
    target
        .query_drop(format!("DROP TABLE CDC_test.`{expression_table}`"))
        .unwrap();
    target
        .query_drop(format!("DROP TABLE CDC_test.`{mysql_expression_table}`"))
        .unwrap();
    source
        .execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".\"{table}\",\"CDC_test\".\"{expression_table}\",\"CDC_test\".\"{mysql_expression_table}\""
        ))))
        .await
        .unwrap();
}

#[test]
fn runtime_permissions_conflicts_and_restart_state() {
    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let source = store.save_instance(admin, None, instance_input()).unwrap();
    let mut target = instance_input();
    target.name = "runtime-target".into();
    target.port = 33062;
    target.version = "8.0".into();
    let sink = store.save_instance(admin, None, target).unwrap();
    let input = |name: &str| TaskInput {
        draft_id: None,
        name: name.into(),
        source_id: source.id.clone(),
        sink_id: sink.id.clone(),
        source_database: String::new(),
        sink_database: String::new(),
        source_revision: 1,
        sink_revision: 1,
        start_mode: "auto".into(),
        mappings: vec![TableMapping {
            source_schema: "CDC_test".into(),
            source_table: "orders".into(),
            sink_schema: "CDC_test".into(),
            sink_table: "orders".into(),
            columns: vec!["id".into()],
            conversion_options: std::collections::BTreeMap::new(),
        }],
        confirmations: vec![],
    };
    let first = store.insert_task(admin, input("first")).unwrap();
    let second = store.insert_task(admin, input("second")).unwrap();
    let viewer = store
        .create_user(
            admin,
            NewUser {
                owner: "test".into(),
                username: "runtime_viewer".into(),
                password: "a-long-test-password".into(),
                role: "viewer".into(),
                note: String::new(),
            },
        )
        .unwrap();
    assert!(matches!(
        store.start_task(viewer.id, first.id.clone()),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        store.stop_task(viewer.id, &first.id),
        Err(Error::Forbidden)
    ));
    store.begin_task(admin, &first.id).unwrap();
    store
        .finish_task_with_state(&first.id, Some("blocked diagnostic"), true)
        .unwrap();
    assert_eq!(store.task(&first.id).unwrap().status, "blocked");
    // Re-activation is the recovery boundary after the saved plan is fixed.
    store.begin_task(admin, &first.id).unwrap();
    assert!(matches!(
        store.begin_task(admin, &second.id),
        Err(Error::Conflict(_))
    ));
    drop(store);
    let reopened = Store::open(dir.path().join("web.sqlite"), [7; 32]).unwrap();
    assert_eq!(reopened.task(&first.id).unwrap().status, "stopped");
}

fn mysql(port: u16) -> Conn {
    Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some("192.168.0.10"))
            .tcp_port(port)
            .user(Some("mysql_writer"))
            .pass(Some(std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap()))
            .tcp_connect_timeout(Some(Duration::from_secs(5)))
            .read_timeout(Some(Duration::from_secs(5))),
    )
    .unwrap()
}
fn wait_for(store: &Store, id: &str, predicate: impl Fn(&crate::tasks::ReplicationTask) -> bool) {
    wait_for_with_limit(store, id, predicate, Duration::from_secs(60));
}
fn wait_for_with_limit(
    store: &Store,
    id: &str,
    predicate: impl Fn(&crate::tasks::ReplicationTask) -> bool,
    timeout: Duration,
) {
    let limit = Instant::now() + timeout;
    loop {
        let task = store.task(id).unwrap();
        let task_logs = if task.status == "failed" {
            store
                .task_logs(id, 0)
                .unwrap()
                .into_iter()
                .map(|entry| entry.message)
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        assert_ne!(
            task.status, "failed",
            "task failed: {:?}; task logs: {:?}",
            task.runtime.last_error, task_logs
        );
        if predicate(&task) {
            return;
        }
        assert!(
            Instant::now() < limit,
            "timed out: state={} rows={} error={:?}; logs={:?}",
            task.status,
            task.runtime.applied_rows,
            task.runtime.last_error,
            store
                .task_logs(id, 0)
                .map(|logs| logs.into_iter().map(|log| log.message).collect::<Vec<_>>())
        );
        thread::sleep(Duration::from_millis(50));
    }
}
/// A live all-types Web partition probes the target catalog for many minutes
/// before the task starts; applying its first 90-column (or 620-column
/// self-sink) batch can exceed the one-minute default used by the small
/// fixtures above.  The task's per-transaction target probe and apply loop are
/// measured in tens of minutes for these catalog-scale fixtures.
const LIVE_WEB_APPLY_WAIT: Duration = Duration::from_secs(4 * 3600);
#[test]
#[ignore = "requires live MySQL instances; isolated tables and local SQLite"]
fn live_tasks_resume_from_sink_in_both_modes() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    for (src_port, src_version, dst_port, dst_version) in [
        (33061, "5.7", 33062, "8.0"),
        (33062, "8.0", 33063, "8.4"),
        (33063, "8.4", 33061, "5.7"),
    ] {
        for mode in ["gtid", "binlog"] {
            let (dir, store) = store();
            let admin = store.login("admin", "admin", None).unwrap().session.user.id;
            let mut source_input = instance_input();
            source_input.name = format!("source-{src_version}");
            source_input.port = src_port;
            source_input.version = src_version.into();
            source_input.reader_password = Some(reader_password.clone());
            source_input.writer_password = Some(password.clone());
            let source = store.save_instance(admin, None, source_input).unwrap();
            let mut sink_input = instance_input();
            sink_input.name = format!("sink-{dst_version}");
            sink_input.port = dst_port;
            sink_input.version = dst_version.into();
            sink_input.reader_password = Some(reader_password.clone());
            sink_input.writer_password = Some(password.clone());
            let sink = store.save_instance(admin, None, sink_input).unwrap();
            let table = format!("rt_{nonce}_{src_port}_{mode}");
            let mut src = mysql(src_port);
            let mut dst = mysql(dst_port);
            for conn in [&mut src, &mut dst] {
                conn.query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
                    .unwrap();
                conn.query_drop(format!("CREATE TABLE CDC_test.{table}(id INT UNSIGNED PRIMARY KEY,message VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL) ENGINE=InnoDB")).unwrap();
            }
            src.query_drop(format!(
                "INSERT INTO CDC_test.{table} VALUES(100,'snapshot A'),(101,'snapshot B')"
            ))
            .unwrap();
            let task = store
                .create_task(
                    admin,
                    TaskInput {
                        draft_id: None,
                        name: format!("live-{mode}"),
                        source_id: source.id,
                        sink_id: sink.id,
                        source_database: String::new(),
                        sink_database: String::new(),
                        source_revision: 1,
                        sink_revision: 1,
                        start_mode: mode.into(),
                        mappings: vec![TableMapping {
                            source_schema: "CDC_test".into(),
                            source_table: table.clone(),
                            sink_schema: "CDC_test".into(),
                            sink_table: table.clone(),
                            columns: vec!["id".into(), "message".into()],
                            conversion_options: std::collections::BTreeMap::new(),
                        }],
                        confirmations: vec![],
                    },
                )
                .unwrap();
            store.start_task(admin, task.id.clone()).unwrap();
            wait_for(&store, &task.id, |t| {
                t.status == "running"
                    && t.runtime
                        .checkpoint
                        .as_ref()
                        .is_some_and(|cp| cp.phase == "incremental")
            });
            let initial = store.task(&task.id).unwrap().runtime.checkpoint.unwrap();
            assert_eq!(initial.snapshot_rows, 2);
            assert_eq!(
                dst.query_first::<u64, _>(format!("SELECT COUNT(*) FROM CDC_test.{table}"))
                    .unwrap(),
                Some(2)
            );
            src.query_drop(format!("INSERT INTO CDC_test.{table} VALUES(1,'insert')"))
                .unwrap();
            wait_for(&store, &task.id, |t| t.runtime.applied_rows == 1);
            src.query_drop(format!(
                "UPDATE CDC_test.{table} SET message='updated' WHERE id=1"
            ))
            .unwrap();
            wait_for(&store, &task.id, |t| t.runtime.applied_rows == 2);
            let value: String = dst
                .query_first(format!("SELECT message FROM CDC_test.{table} WHERE id=1"))
                .unwrap()
                .unwrap();
            assert_eq!(value, "updated");
            src.query_drop(format!("DELETE FROM CDC_test.{table} WHERE id=1"))
                .unwrap();
            wait_for(&store, &task.id, |t| t.runtime.applied_rows == 3);
            store.stop_task(admin, &task.id).unwrap();
            store.shutdown_tasks();
            assert_eq!(store.task(&task.id).unwrap().status, "stopped");
            // Simulate an obsolete local checkpoint. The Sink must remain authoritative.
            store.db().unwrap().execute("UPDATE task_runtime SET checkpoint_json=?2,applied_rows=0,applied_transactions=0 WHERE task_id=?1",
                rusqlite::params![task.id,serde_json::to_string(&initial).unwrap()]).unwrap();
            src.query_drop(format!(
                "INSERT INTO CDC_test.{table} VALUES(2,'while stopped')"
            ))
            .unwrap();
            drop(store);
            let reopened = Arc::new(Store::open(dir.path().join("web.sqlite"), [7; 32]).unwrap());
            reopened.start_task(admin, task.id.clone()).unwrap();
            wait_for(&reopened, &task.id, |t| t.runtime.applied_rows == 4);
            let rows: Vec<(u32, String)> = dst
                .query(format!(
                    "SELECT id,message FROM CDC_test.{table} ORDER BY id"
                ))
                .unwrap();
            assert_eq!(
                rows,
                vec![
                    (2, "while stopped".into()),
                    (100, "snapshot A".into()),
                    (101, "snapshot B".into())
                ]
            );
            assert!(
                reopened
                    .task_logs(&task.id, 0)
                    .unwrap()
                    .iter()
                    .any(|l| l.message.contains("恢复同步"))
            );
            reopened.stop_task(admin, &task.id).unwrap();
            reopened.shutdown_tasks();
            // Missing authoritative progress must stop, even when a local mirror exists.
            dst.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task.id,))
                .unwrap();
            reopened.start_task(admin, task.id.clone()).unwrap();
            let limit = Instant::now() + Duration::from_secs(15);
            while reopened.task(&task.id).unwrap().status != "failed" {
                assert!(Instant::now() < limit);
                thread::sleep(Duration::from_millis(50));
            }
            assert!(
                reopened
                    .task(&task.id)
                    .unwrap()
                    .runtime
                    .last_error
                    .unwrap()
                    .contains("进度丢失")
            );
            reopened.shutdown_tasks();
            for conn in [&mut src, &mut dst] {
                conn.query_drop(format!("DROP TABLE CDC_test.{table}"))
                    .unwrap();
            }
            println!(
                "{src_version} -> {dst_version} {mode}: initial full copy, INSERT/UPDATE/DELETE, stop, restart with stale SQLite and missing checkpoint passed"
            );
        }
    }
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 15; isolated tables and local SQLite"]
fn live_web_mysql57_to_postgresql15_full_incremental_and_resume() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg_{nonce}");
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port = std::env::var("CDC_MYSQL57_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let pg_host = std::env::var("PG_CDC_HOST").unwrap();
    let pg_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pg_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let pg_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let pg_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let pg_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();

    let mut source = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    source
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE CDC_test.{table}(id INT PRIMARY KEY,message VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL) ENGINE=InnoDB"
        ))
        .unwrap();
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table} VALUES(100,'snapshot A'),(101,'snapshot B')"
        ))
        .unwrap();

    let pg_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut target = pg_runtime
        .block_on(PgConnection::connect_with(&options))
        .unwrap();
    pg_runtime
        .block_on(async {
            target
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE SCHEMA IF NOT EXISTS \"CDC_test\" AUTHORIZATION {pg_writer};
                     GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_writer};
                     CREATE SCHEMA IF NOT EXISTS cdc AUTHORIZATION {pg_writer};
                     GRANT USAGE,CREATE ON SCHEMA cdc TO {pg_writer};
                     GRANT CREATE ON DATABASE \"CDC_test\" TO {pg_writer};
                     CREATE TABLE \"CDC_test\".\"{table}\"(id integer PRIMARY KEY,message character varying(40) NOT NULL);
                     GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO {pg_writer}"
                ))))
                .await
        })
        .unwrap();
    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = "web-pg-source".into();
    source_input.host = mysql_host;
    source_input.port = mysql_port;
    source_input.version = "5.7".into();
    source_input.reader_password = Some(mysql_reader_password);
    source_input.writer_password = Some(mysql_writer_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = "web-pg-target".into();
    sink_input.host = pg_host;
    sink_input.port = pg_port;
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = pg_reader;
    sink_input.reader_password = Some(pg_password.clone());
    sink_input.writer_username = pg_writer;
    sink_input.writer_password = Some(pg_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let task = store
        .create_task(
            admin,
            TaskInput {
                draft_id: None,
                name: "MySQL 5.7 to PostgreSQL 15".into(),
                source_id: source_instance.id,
                sink_id: sink_instance.id,
                source_database: String::new(),
                sink_database: "CDC_test".into(),
                source_revision: 1,
                sink_revision: 1,
                start_mode: "auto".into(),
                mappings: vec![TableMapping {
                    source_schema: "CDC_test".into(),
                    source_table: table.clone(),
                    sink_schema: "CDC_test".into(),
                    sink_table: table.clone(),
                    columns: vec!["id".into(), "message".into()],
                    conversion_options: std::collections::BTreeMap::new(),
                }],
                confirmations: vec![],
            },
        )
        .unwrap();
    store.start_task(admin, task.id.clone()).unwrap();
    wait_for(&store, &task.id, |task| {
        task.status == "running"
            && task
                .runtime
                .checkpoint
                .as_ref()
                .is_some_and(|cp| cp.phase == "incremental" && cp.snapshot_rows == 2)
    });
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table} VALUES(1,'incremental')"
        ))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows == 1);
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table} VALUES(2,'after restart')"
        ))
        .unwrap();
    store.start_task(admin, task.id.clone()).unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows == 2);
    let rows = pg_runtime
        .block_on(
            sqlx::query_as::<_, (i32, String)>(sqlx::AssertSqlSafe(format!(
                "SELECT id,message FROM \"CDC_test\".\"{table}\" ORDER BY id"
            )))
            .fetch_all(&mut target),
        )
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, "incremental".into()),
            (2, "after restart".into()),
            (100, "snapshot A".into()),
            (101, "snapshot B".into())
        ]
    );
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    pg_runtime
        .block_on(target.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DELETE FROM cdc.log_info WHERE task_id='{}'; DROP TABLE \"CDC_test\".\"{table}\"",
            task.id
        )))))
        .unwrap();
    source
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    drop(store);
    drop(dir);
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 15; isolated table and local SQLite"]
fn live_postgresql15_target_schema_change_invalidates_saved_plan() {
    use crate::Error;

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("cap_inv_{nonce}");
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port = std::env::var("CDC_MYSQL57_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let mut source = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(mysql_writer.clone()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    source
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE CDC_test.{table}(id INT PRIMARY KEY,message VARCHAR(40) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL) ENGINE=InnoDB"
        ))
        .unwrap();
    source
        .query_drop(format!("INSERT INTO CDC_test.{table} VALUES(1,'planned')"))
        .unwrap();

    let pg_host = std::env::var("PG_CDC_HOST").unwrap();
    let pg_port = std::env::var("PG_CDC_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let pg_password = std::env::var("PG_CDC_TEST_PASSWORD").unwrap();
    let pg_admin = std::env::var("PG_CDC_ADMIN_USER").unwrap();
    let pg_reader = std::env::var("PG_CDC_READER_USER").unwrap();
    let pg_writer = std::env::var("PG_CDC_WRITER_USER").unwrap();
    let pg_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pg_options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut target = pg_runtime
        .block_on(PgConnection::connect_with(&pg_options))
        .unwrap();
    pg_runtime
        .block_on(async {
            target
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE SCHEMA IF NOT EXISTS \"CDC_test\" AUTHORIZATION \"{}\";
                     GRANT USAGE ON SCHEMA \"CDC_test\" TO \"{}\";
                     CREATE TABLE \"CDC_test\".\"{table}\"(id integer PRIMARY KEY,message character varying(40) NOT NULL);
                     GRANT SELECT ON \"CDC_test\".\"{table}\" TO \"{}\";
                     GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
                    pg_writer.replace('"', "\"\""),
                    pg_reader.replace('"', "\"\""),
                    pg_reader.replace('"', "\"\""),
                    pg_writer.replace('"', "\"\"")
                ))))
                .await
        })
        .unwrap();

    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = "invalidation-mysql-source".into();
    source_input.host = mysql_host;
    source_input.port = mysql_port;
    source_input.version = "5.7".into();
    source_input.reader_username = mysql_reader;
    source_input.reader_password = Some(mysql_reader_password);
    source_input.writer_username = mysql_writer;
    source_input.writer_password = Some(mysql_writer_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();

    let mut sink_input = instance_input();
    sink_input.name = "invalidation-postgresql-target".into();
    sink_input.host = pg_host;
    sink_input.port = pg_port;
    sink_input.kind = "postgresql".into();
    sink_input.version = "15".into();
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = pg_reader;
    sink_input.reader_password = Some(pg_password.clone());
    sink_input.writer_username = pg_writer.clone();
    sink_input.writer_password = Some(pg_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();

    let task = store
        .create_task(
            admin,
            TaskInput {
                draft_id: None,
                name: "live-target-plan-invalidation".into(),
                source_id: source_instance.id,
                sink_id: sink_instance.id,
                source_database: String::new(),
                sink_database: "CDC_test".into(),
                source_revision: 1,
                sink_revision: 1,
                start_mode: "auto".into(),
                mappings: vec![TableMapping {
                    source_schema: "CDC_test".into(),
                    source_table: table.clone(),
                    sink_schema: "CDC_test".into(),
                    sink_table: table.clone(),
                    columns: vec!["id".into(), "message".into()],
                    conversion_options: std::collections::BTreeMap::new(),
                }],
                confirmations: vec![],
            },
        )
        .unwrap();
    let initial_plan_is_valid = task.plan_status == "valid";
    let initial_plan_count = task.plans.len();

    pg_runtime
        .block_on(async {
            target
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE \"CDC_test\".\"{table}\" DROP COLUMN message"
                ))))
                .await
        })
        .unwrap();

    let requalification_rejected = store
        .requalify_task(admin, &task.id, "stale-preview", vec![])
        .is_err();
    let status_after_requalification = store.task(&task.id).unwrap().plan_status;
    let start_result = store.start_task(admin, task.id.clone());
    let status_after_start = store.task(&task.id).unwrap().plan_status;
    store.shutdown_tasks();

    pg_runtime
        .block_on(async {
            target
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "DROP TABLE \"CDC_test\".\"{table}\""
                ))))
                .await
        })
        .unwrap();
    source
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    drop(store);
    drop(dir);

    assert!(initial_plan_is_valid, "initial task plan must be valid");
    assert!(
        initial_plan_count > 0,
        "initial task plan must contain tables"
    );
    assert!(
        requalification_rejected,
        "schema change must make task requalification fail"
    );
    assert_eq!(status_after_requalification, "stale");
    assert!(matches!(start_result, Err(Error::Conflict(_))));
    assert_eq!(status_after_start, "stale");
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 8.0; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql15_enum_to_mysql80_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(15, "8.0");
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 15; creates isolated 48-field source and target tables"]
fn live_web_mysql57_all_native_types_to_postgresql15() {
    live_web_mysql_all_native_types_to_postgresql("5.7", 15);
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 16; creates isolated 37-type source and target tables"]
fn live_web_mysql57_all_native_types_to_postgresql16() {
    live_web_mysql_all_native_types_to_postgresql("5.7", 16);
}

#[test]
#[ignore = "requires live MySQL 5.7 and PostgreSQL 17; creates isolated 37-type source and target tables"]
fn live_web_mysql57_all_native_types_to_postgresql17() {
    live_web_mysql_all_native_types_to_postgresql("5.7", 17);
}

#[test]
#[ignore = "requires live MySQL 8.0 and PostgreSQL 15; creates isolated 48-field source and target tables"]
fn live_web_mysql80_all_native_types_to_postgresql15() {
    live_web_mysql_all_native_types_to_postgresql("8.0", 15);
}

#[test]
#[ignore = "requires live MySQL 8.0 and PostgreSQL 16; creates isolated 37-type source and target tables"]
fn live_web_mysql80_all_native_types_to_postgresql16() {
    live_web_mysql_all_native_types_to_postgresql("8.0", 16);
}

#[test]
#[ignore = "requires live MySQL 8.0 and PostgreSQL 17; creates isolated 37-type source and target tables"]
fn live_web_mysql80_all_native_types_to_postgresql17() {
    live_web_mysql_all_native_types_to_postgresql("8.0", 17);
}

#[test]
#[ignore = "requires live MySQL 8.4 and PostgreSQL 15; creates isolated 48-field source and target tables"]
fn live_web_mysql84_all_native_types_to_postgresql15() {
    live_web_mysql_all_native_types_to_postgresql("8.4", 15);
}

#[test]
#[ignore = "requires live MySQL 8.4 and PostgreSQL 16; creates isolated 37-type source and target tables"]
fn live_web_mysql84_all_native_types_to_postgresql16() {
    live_web_mysql_all_native_types_to_postgresql("8.4", 16);
}

#[test]
#[ignore = "requires live MySQL 8.4 and PostgreSQL 17; creates isolated 37-type source and target tables"]
fn live_web_mysql84_all_native_types_to_postgresql17() {
    live_web_mysql_all_native_types_to_postgresql("8.4", 17);
}

const MYSQL_NATIVE_FIELDS: &[(&str, &str, &str, &str)] = &[
    ("tinyint_value", "TINYINT", "mysql.tinyint", "-12"),
    ("smallint_value", "SMALLINT", "mysql.smallint", "-1234"),
    ("mediumint_value", "MEDIUMINT", "mysql.mediumint", "-12345"),
    ("integer_value", "INT", "mysql.integer", "-123456"),
    ("bigint_value", "BIGINT", "mysql.bigint", "-123456789"),
    (
        "decimal_value",
        "DECIMAL(30,6)",
        "mysql.decimal",
        "12345.125000",
    ),
    ("float_value", "FLOAT", "mysql.float", "1.25"),
    ("double_value", "DOUBLE", "mysql.double", "1.125"),
    ("bit_value", "BIT(8)", "mysql.bit", "b'10100101'"),
    ("date_value", "DATE", "mysql.date", "'2024-02-29'"),
    ("time_value", "TIME(6)", "mysql.time", "'12:30:15.123456'"),
    (
        "datetime_value",
        "DATETIME(6)",
        "mysql.datetime",
        "'2024-02-29 12:30:15.123456'",
    ),
    (
        "timestamp_value",
        "TIMESTAMP(6) NULL",
        "mysql.timestamp",
        "'2024-02-29 12:30:15.123456'",
    ),
    ("year_value", "YEAR", "mysql.year", "2024"),
    ("char_value", "CHAR(16)", "mysql.char", "'fixed'"),
    (
        "varchar_value",
        "VARCHAR(32)",
        "mysql.varchar",
        "'variable'",
    ),
    ("binary_value", "BINARY(4)", "mysql.binary", "X'01020304'"),
    (
        "varbinary_value",
        "VARBINARY(8)",
        "mysql.varbinary",
        "X'00FF'",
    ),
    ("tinytext_value", "TINYTEXT", "mysql.tinytext", "'tiny'"),
    ("text_value", "TEXT", "mysql.text", "'text'"),
    (
        "mediumtext_value",
        "MEDIUMTEXT",
        "mysql.mediumtext",
        "'medium'",
    ),
    ("longtext_value", "LONGTEXT", "mysql.longtext", "'long'"),
    ("tinyblob_value", "TINYBLOB", "mysql.tinyblob", "X'01'"),
    ("blob_value", "BLOB", "mysql.blob", "X'0203'"),
    (
        "mediumblob_value",
        "MEDIUMBLOB",
        "mysql.mediumblob",
        "X'040506'",
    ),
    ("longblob_value", "LONGBLOB", "mysql.longblob", "X'070809'"),
    ("enum_value", "ENUM('alpha','beta')", "mysql.enum", "'beta'"),
    ("set_value", "SET('a','b','c')", "mysql.set", "'a,c'"),
    (
        "json_value",
        "JSON",
        "mysql.json",
        "JSON_OBJECT('kind','web')",
    ),
    (
        "geometry_value",
        "GEOMETRY",
        "mysql.geometry",
        "ST_GeomFromText('POINT(1 2)')",
    ),
    (
        "point_value",
        "POINT",
        "mysql.point",
        "ST_GeomFromText('POINT(1 2)')",
    ),
    (
        "linestring_value",
        "LINESTRING",
        "mysql.linestring",
        "ST_GeomFromText('LINESTRING(0 0,1 1)')",
    ),
    (
        "polygon_value",
        "POLYGON",
        "mysql.polygon",
        "ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')",
    ),
    (
        "multipoint_value",
        "MULTIPOINT",
        "mysql.multipoint",
        "ST_GeomFromText('MULTIPOINT((1 1),(2 2))')",
    ),
    (
        "multilinestring_value",
        "MULTILINESTRING",
        "mysql.multilinestring",
        "ST_GeomFromText('MULTILINESTRING((0 0,1 1),(2 2,3 3))')",
    ),
    (
        "multipolygon_value",
        "MULTIPOLYGON",
        "mysql.multipolygon",
        "ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))')",
    ),
    (
        "geometrycollection_value",
        "GEOMETRYCOLLECTION",
        "mysql.geometrycollection",
        "ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))')",
    ),
];

const MYSQL_PG15_BOUNDARY_FIELDS: &[(&str, &str, &str, &str)] = &[
    (
        "tinyint_unsigned_max",
        "TINYINT UNSIGNED",
        "mysql.tinyint",
        "255",
    ),
    (
        "smallint_unsigned_max",
        "SMALLINT UNSIGNED",
        "mysql.smallint",
        "65535",
    ),
    (
        "mediumint_unsigned_max",
        "MEDIUMINT UNSIGNED",
        "mysql.mediumint",
        "16777215",
    ),
    (
        "integer_unsigned_max",
        "INT UNSIGNED",
        "mysql.integer",
        "4294967295",
    ),
    (
        "bigint_unsigned_max",
        "BIGINT UNSIGNED",
        "mysql.bigint",
        "18446744073709551615",
    ),
    (
        "decimal_precision_and_scale_limit",
        "DECIMAL(65,30)",
        "mysql.decimal",
        "99999999999999999999999999999999999.999999999999999999999999999999",
    ),
    ("bit_minimum_width", "BIT(1)", "mysql.bit", "b'1'"),
    (
        "bit_maximum_width",
        "BIT(64)",
        "mysql.bit",
        "0xFFFFFFFFFFFFFFFF",
    ),
    (
        "utf8mb4_collation_boundary",
        "VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
        "mysql.varchar",
        "'é中🙂'",
    ),
    (
        "timestamp_session_time_zone",
        "TIMESTAMP",
        "mysql.timestamp",
        "'2024-01-02 03:04:05'",
    ),
    (
        "timestamp_minimum_instant",
        "TIMESTAMP(6)",
        "mysql.timestamp",
        "'1970-01-01 05:30:01.000000'",
    ),
    (
        "timestamp_maximum_instant",
        "TIMESTAMP(6)",
        "mysql.timestamp",
        "'2038-01-19 08:44:07.999999'",
    ),
    (
        "geometry_nonzero_srid",
        "POINT",
        "mysql.point",
        "ST_GeomFromText('POINT(1 2)',3857)",
    ),
];

fn pg15_parameter_axes_for_column(source_connector_id: &str, column: &str) -> Vec<String> {
    let axes: &[&str] = if source_connector_id.starts_with("mysql_") {
        match column {
            "tinyint_unsigned_max"
            | "smallint_unsigned_max"
            | "mediumint_unsigned_max"
            | "integer_unsigned_max"
            | "bigint_unsigned_max" => &["signedness"],
            "decimal_precision_and_scale_limit" => {
                &["precision", "scale", "version_precision_limit"]
            }
            "bit_minimum_width" | "bit_maximum_width" => &["bit_length_1_to_64", "padding"],
            "utf8mb4_collation_boundary" => &["length", "charset", "collation"],
            "timestamp_session_time_zone" => &["fractional_precision_0_to_6", "session_time_zone"],
            "timestamp_minimum_instant" | "timestamp_maximum_instant" => &[
                "fractional_precision_0_to_6",
                "session_time_zone",
                "version_range",
            ],
            "geometry_nonzero_srid" => &["srid"],
            _ => &[],
        }
    } else {
        match column {
            "numeric_minimum_precision" | "numeric_max_precision" => &["precision"],
            "numeric_scale_exceeds_precision" => {
                &["positive_scale", "scale_greater_than_precision"]
            }
            "numeric_minimum_scale" => &["negative_scale"],
            "numeric_maximum_scale" => &["positive_scale", "scale_greater_than_precision"],
            "varchar_character_limit"
            | "varchar_minimum_declared_length"
            | "varchar_maximum_declared_length" => &["character_length"],
            "bit_single_bit_with_padding" => &["bit_length", "padding"],
            "bit_exact_width" => &["bit_length"],
            "varbit_value_at_declared_limit" => &["maximum_bit_length"],
            "time_minimum_fractional_precision" | "time_max_fractional_precision" => {
                &["fractional_precision", "time_zone_absent"]
            }
            "timetz_negative_offset_minimum_fractional_precision"
            | "timetz_offset_max_fractional_precision" => {
                &["fractional_precision", "time_zone_offset"]
            }
            "timestamp_max_fractional_precision"
            | "timestamptz_offset_max_fractional_precision" => &["fractional_precision"],
            "interval_day_to_second_minimum_precision"
            | "interval_day_to_second_maximum_precision" => &["field_mask", "fractional_precision"],
            "interval_year_to_month_mask" => &["field_mask", "months_days_microseconds"],
            _ => &[],
        }
    };
    axes.iter().map(|axis| (*axis).to_owned()).collect()
}

fn capture_mysql_v04_insert(
    mysql_version: &str,
    host: &str,
    port: u16,
    reader_user: &str,
    reader_password: &str,
    file: &str,
    position: u64,
    table: &str,
) -> change_event::V04Transaction {
    macro_rules! capture {
        ($adapter:ident) => {{
            let mut config = $adapter::BinlogConfig::new(
                host.to_owned(),
                port,
                reader_user.to_owned(),
                reader_password.to_owned(),
            );
            config.start_mode = $adapter::BinlogStartMode::Position;
            config.start = Some($adapter::BinlogPosition {
                file: file.to_owned(),
                position,
            });
            config.non_blocking = true;
            config.max_events = Some(20_000);
            config.tables = vec![("CDC_test".into(), table.to_owned())];
            let mut capture = $adapter::binlog(config).unwrap();
            let batch = change_event::V04SourceAdapter::next_v04_transaction(&mut capture)
                .unwrap()
                .expect("public MySQL v0.4 source emits the inserted transaction");
            let transaction = batch.transaction().transaction();
            assert_eq!(transaction.changes.len(), 1);
            let change = &transaction.changes[0];
            assert_eq!(change.operation, change_event::Operation::Insert);
            assert!(change.after.is_some(), "INSERT event has an after image");
            batch
        }};
    }

    match mysql_version {
        "5.7" => capture!(mysql_5_7),
        "8.0" => capture!(mysql_8_0),
        "8.4" => capture!(mysql_8_4),
        _ => panic!("unsupported test MySQL version {mysql_version}"),
    }
}

#[test]
#[ignore = "requires separate source and target MySQL 5.7 instances for full Web task qualification"]
fn live_web_mysql57_same_version_all_types() {
    live_web_mysql_same_version_all_types("5.7");
}

#[test]
#[ignore = "requires separate source and target MySQL 8.0 instances for full Web task qualification"]
fn live_web_mysql80_same_version_all_types() {
    live_web_mysql_same_version_all_types("8.0");
}

#[test]
#[ignore = "requires separate source and target MySQL 8.4 instances for full Web task qualification"]
fn live_web_mysql84_same_version_all_types() {
    live_web_mysql_same_version_all_types("8.4");
}

fn live_web_mysql_same_version_all_types(version: &str) {
    live_web_mysql_all_native_types_to_mysql_carriers(version, version);
}
fn live_target_text_length(column_type: &str) -> String {
    column_type
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(length, _)| length.trim().to_owned())
        .filter(|length| !length.is_empty())
        .unwrap_or_else(|| "unbounded".into())
}

fn live_target_precision(column_type: &str) -> String {
    let native = column_type.trim().to_ascii_lowercase();
    native
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')').map(|(precision, _)| precision))
        .and_then(|precision| precision.trim().parse::<u8>().ok())
        .map(|precision| precision.to_string())
        .unwrap_or_else(|| {
            if native.starts_with("time")
                || native.starts_with("timestamp")
                || native.starts_with("interval")
            {
                "6".into()
            } else {
                "0".into()
            }
        })
}

fn live_web_mysql_all_native_types_to_postgresql(mysql_version: &str, pg_major: u16) {
    live_web_mysql_all_native_types_to_postgresql_with_mode(mysql_version, pg_major, false);
}

fn live_web_mysql_all_native_types_to_postgresql_with_mode(
    mysql_version: &str,
    pg_major: u16,
    preview_only: bool,
) {
    let fixture_fields = if pg_major == 15 && !preview_only {
        [MYSQL_NATIVE_FIELDS, MYSQL_PG15_BOUNDARY_FIELDS].concat()
    } else {
        MYSQL_NATIVE_FIELDS.to_vec()
    };
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_mysql_types_{nonce}");
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port_key = match mysql_version {
        "5.7" => "CDC_MYSQL57_PORT",
        "8.0" => "CDC_MYSQL80_PORT",
        "8.4" => "CDC_MYSQL84_PORT",
        _ => panic!("unsupported test MySQL version"),
    };
    let mysql_port = std::env::var(mysql_port_key)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let pg_prefix = if pg_major == 15 {
        "PG_CDC".to_owned()
    } else {
        format!("PG_CDC{pg_major}")
    };
    let pg_env = |suffix: &str| std::env::var(format!("{pg_prefix}_{suffix}")).unwrap();
    let pg_host = pg_env("HOST");
    let pg_port = pg_env("PORT").parse::<u16>().unwrap();
    let pg_password = pg_env("TEST_PASSWORD");
    let pg_admin = pg_env("ADMIN_USER");
    let pg_reader = pg_env("READER_USER");
    let pg_writer = pg_env("WRITER_USER");
    let _mysql_fixture = MysqlFixtureTables {
        endpoints: vec![(mysql_host.clone(), mysql_port)],
        user: std::env::var("CDC_MYSQL_WRITER_USER").unwrap(),
        password: mysql_writer_password.clone(),
        table: table.clone(),
    };
    let mut source = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    source
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    let mysql_columns = fixture_fields
        .iter()
        .map(|(name, kind, _, _)| format!("{name} {kind} NULL"))
        .collect::<Vec<_>>()
        .join(",");
    source.query_drop(format!("CREATE TABLE CDC_test.{table}(id BIGINT PRIMARY KEY,{mysql_columns}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4")).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut target = runtime
        .block_on(PgConnection::connect_with(&options))
        .unwrap();
    let postgis_installed: bool = if pg_major == 15 {
        runtime
            .block_on(
                sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')",
                )
                .fetch_one(&mut target),
            )
            .unwrap()
    } else {
        true
    };
    if !postgis_installed {
        runtime
            .block_on(target.execute(sqlx::query("CREATE EXTENSION postgis")))
            .unwrap();
    }
    runtime
        .block_on(target.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
         CREATE SCHEMA IF NOT EXISTS cdc;
         GRANT USAGE,CREATE ON SCHEMA cdc TO {pg_writer};
         GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_writer}"
        )))))
        .unwrap();
    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("mysql-{mysql_version}-all-types-{nonce}");
    source_input.host = mysql_host;
    source_input.port = mysql_port;
    source_input.version = mysql_version.into();
    source_input.reader_password = Some(mysql_reader_password);
    source_input.writer_password = Some(mysql_writer_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg-{pg_major}-all-types-{nonce}");
    sink_input.host = pg_host;
    sink_input.port = pg_port;
    sink_input.kind = "postgresql".into();
    sink_input.version = pg_major.to_string();
    sink_input.database = "CDC_test".into();
    sink_input.reader_username = pg_reader;
    sink_input.reader_password = Some(pg_password.clone());
    sink_input.writer_username = pg_writer.clone();
    sink_input.writer_password = Some(pg_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let mut source_catalog = store
        .catalog_connection(
            admin,
            &source_instance.id,
            crate::catalog::EndpointRole::Source,
        )
        .unwrap();
    let source_table = source_catalog.table("CDC_test", &table).unwrap().unwrap();
    let source_connector = store
        .connector(&source_instance.id, crate::catalog::EndpointRole::Source)
        .unwrap();
    let sink_connector = store
        .connector(&sink_instance.id, crate::catalog::EndpointRole::Sink)
        .unwrap();
    let source_definition = crate::tasks::catalog_v04_preview_definition(
        source_connector,
        &source_catalog.server_uuid,
        source_catalog.source_identity.as_ref(),
        "",
        &source_table,
        &source_catalog.metadata,
        source_catalog.source_type_catalog.as_ref(),
    )
    .unwrap();
    let recommended_types = fixture_fields
        .iter()
        .map(|(name, _, _, _)| {
            let recommendation = sink_connector
                .recommend_v04_type(&source_definition, name)
                .unwrap();
            ((*name).to_owned(), recommendation.native_declaration)
        })
        .collect::<BTreeMap<_, _>>();
    if pg_major == 15 && !preview_only {
        for (column, expected) in [
            ("tinyint_unsigned_max", "smallint"),
            ("smallint_unsigned_max", "integer"),
            ("mediumint_unsigned_max", "integer"),
            ("integer_unsigned_max", "bigint"),
            ("bigint_unsigned_max", "numeric(20,0)"),
            ("decimal_precision_and_scale_limit", "numeric(65,30)"),
            ("bit_minimum_width", "text"),
            ("bit_maximum_width", "text"),
            ("utf8mb4_collation_boundary", "character varying(32)"),
            ("timestamp_session_time_zone", "timestamptz(0)"),
            ("timestamp_minimum_instant", "timestamptz"),
            ("timestamp_maximum_instant", "timestamptz"),
            ("geometry_nonzero_srid", "geometry"),
        ] {
            assert_eq!(
                recommended_types[column], expected,
                "MySQL {mysql_version} to PostgreSQL 15 boundary recommendation for {column}"
            );
        }
    }
    let pg_columns = fixture_fields
        .iter()
        .map(|(name, _, _, _)| format!("{name} {}", recommended_types[*name]))
        .collect::<Vec<_>>()
        .join(",");
    runtime
        .block_on(target.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE \"CDC_test\".{table}(id bigint PRIMARY KEY,{pg_columns});
             GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".{table} TO {pg_writer}"
        )))))
        .unwrap();
    if preview_only {
        let route = V04WebPreviewRoute {
            admin_id: admin,
            source_connector_id: format!("mysql_{}", mysql_version.replace('.', "_")),
            sink_connector_id: format!("postgresql_{pg_major}"),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: "CDC_test".into(),
            table: table.clone(),
        };
        let expected = v04_web_preview_expectations(
            &store,
            &route,
            &source_table,
            &source_definition,
            sink_connector,
            None,
        );
        let preview_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let preview_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            preview_runtime.block_on(assert_v04_web_preview_fields(
                &store, &route, &expected, true,
            ));
        }));
        if pg_major == 15 && preview_result.is_ok() {
            runtime
                .block_on(target.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE \"CDC_test\".{table} ALTER COLUMN point_value TYPE text USING ST_AsText(point_value)"
                )))))
                .unwrap();
            let app = crate::router(
                store.clone(),
                crate::WebConfig {
                    origin: "http://127.0.0.1:8080".into(),
                },
            )
            .unwrap();
            preview_runtime.block_on(async {
                let (cookie, csrf) = login_web_admin(&app).await;
                let response = app
                    .oneshot(
                        super::request("POST", "/api/compatibility/preview")
                            .header(header::ORIGIN, "http://127.0.0.1:8080")
                            .header(header::COOKIE, cookie)
                            .header("x-csrf-token", csrf)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                serde_json::json!({
                                    "draft_id": format!("pg15-spatial-block-{nonce}"),
                                    "source_id": route.source_id,
                                    "sink_id": route.sink_id,
                                    "source_database": route.source_database,
                                    "sink_database": route.sink_database,
                                    "source_revision": 1,
                                    "sink_revision": 1,
                                    "schema": "CDC_test",
                                    "table": table,
                                    "column": "point_value",
                                    "parameters": {},
                                    "confirmations": []
                                })
                                .to_string(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let preview = super::response_json(response).await;
                let assessment = &preview["v04_assessment"];
                assert_eq!(
                    assessment["recommendation"]["native_declaration"],
                    "geometry"
                );
                assert_eq!(assessment["observed_native_type"], "text");
                assert_eq!(assessment["qualified"], false, "{preview}");
                assert!(
                    assessment["block_reason"]
                        .as_str()
                        .is_some_and(|reason| reason.contains("PostGIS geometry")),
                    "{preview}"
                );
            });
        }
        runtime
            .block_on(target.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".{table}"
            )))))
            .unwrap();
        if !postgis_installed {
            runtime
                .block_on(target.execute(sqlx::query("DROP EXTENSION postgis")))
                .unwrap();
        }
        if let Err(panic) = preview_result {
            std::panic::resume_unwind(panic);
        }
        return;
    }
    drop(source_catalog);
    let source_identity = store
        .catalog_connection(
            admin,
            &source_instance.id,
            crate::catalog::EndpointRole::Source,
        )
        .unwrap();
    let sink_identity = store
        .catalog_connection(admin, &sink_instance.id, crate::catalog::EndpointRole::Sink)
        .unwrap();
    assert_ne!(
        source_identity.server_uuid, sink_identity.server_uuid,
        "route qualification requires independent source and target servers"
    );
    drop(sink_identity);
    drop(source_identity);
    let draft_id = format!(
        "mysql-{}-pg-{pg_major}-all-types-{nonce}",
        mysql_version.replace('.', "-")
    );
    let preview_input =
        |column: &str, parameters: BTreeMap<String, String>, confirmations| FieldPreviewInput {
            draft_id: draft_id.clone(),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: "CDC_test".into(),
            source_revision: 1,
            sink_revision: 1,
            schema: "CDC_test".into(),
            table: table.clone(),
            column: column.into(),
            parameters,
            confirmations,
        };
    let mut conversion_options = BTreeMap::new();
    let mut confirmations = Vec::new();
    let mut confirmed_plans = Vec::new();
    for (column, _, type_id, _) in &fixture_fields {
        let discovered = store
            .preview_field(admin, preview_input(column, BTreeMap::new(), vec![]))
            .unwrap();
        let direct = discovered
            .result
            .clone()
            .filter(|result| result.plan.is_some());
        let (parameters, pending, explicit_carrier) = match direct {
            Some(direct) => (BTreeMap::new(), direct, false),
            None => {
                let candidate = discovered
                    .available_candidates
                    .iter()
                    .find(|candidate| {
                        candidate
                            .target
                            .parameters
                            .get("conversion_kind")
                            .map(String::as_str)
                            == Some("logical_value_json")
                    })
                    .or_else(|| discovered.available_candidates.first())
                    .unwrap_or_else(|| {
                        panic!(
                            "Web lacks a target representation for {type_id}: {}",
                            serde_json::to_string_pretty(&discovered).unwrap()
                        )
                    });
                let mut parameters = BTreeMap::from([
                    ("__rule_id".into(), candidate.rule.id.clone()),
                    ("__rule_version".into(), candidate.rule.version.clone()),
                ]);
                let selected_rule = discovered
                    .candidates
                    .iter()
                    .find(|options| options.rule.id == candidate.rule.id)
                    .unwrap_or_else(|| panic!("Web omitted options for {type_id}"));
                for option in selected_rule
                    .options
                    .iter()
                    .filter(|option| option.required && option.default.is_none())
                {
                    let value = candidate
                        .target
                        .parameters
                        .get(&option.name)
                        .cloned()
                        .or_else(|| option.default.clone())
                        .unwrap_or_else(|| match option.name.as_str() {
                            "target_charset" => "UTF8".to_owned(),
                            "target_length" => {
                                live_target_text_length(&discovered.target.column_type)
                            }
                            "target_length_unit" => "characters".to_owned(),
                            "target_collation" => discovered
                                .target
                                .collation
                                .clone()
                                .unwrap_or_else(|| "none".into()),
                            "target_precision" => {
                                live_target_precision(&discovered.target.column_type)
                            }
                            "temporal_strategy" if *type_id == "mysql.time" => {
                                "preserve_duration".into()
                            }
                            name => panic!(
                                "live route {type_id} has no qualified value for required option {name}"
                            ),
                        });
                    parameters.insert(option.name.clone(), value);
                }
                let explicit_carrier = candidate
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("logical_value_json");
                let pending = store
                    .preview_field(admin, preview_input(column, parameters.clone(), vec![]))
                    .unwrap()
                    .result
                    .unwrap();
                (parameters, pending, explicit_carrier)
            }
        };
        let pending_plan = pending
            .plan
            .clone()
            .unwrap_or_else(|| panic!("Web could not plan {type_id}: {pending:?}"));
        let field_confirmations =
            if pending.status == change_event::CompatibilityStatus::NeedsConfirmation {
                let confirmation = change_event::RiskConfirmation {
                    source_field_lineage: pending_plan.source_field.lineage_id.clone(),
                    target_field_lineage: pending_plan.target_field.lineage_id.clone(),
                    rule: pending_plan.rule.clone(),
                    plan_digest: pending_plan.plan_digest.clone(),
                    actor: "admin".into(),
                    confirmed_at: "2026-09-30T00:00:00Z".into(),
                    reason: Some(if explicit_carrier {
                        "tagged value carrier replaces native target behavior".into()
                    } else {
                        "accept direct target conversion semantics".into()
                    }),
                };
                confirmations.push(confirmation.clone());
                vec![confirmation]
            } else {
                assert_eq!(
                    pending.status,
                    change_event::CompatibilityStatus::Compatible,
                    "{type_id}: {}",
                    pending.explanation
                );
                vec![]
            };
        let confirmed = store
            .preview_field(
                admin,
                preview_input(column, parameters.clone(), field_confirmations),
            )
            .unwrap()
            .result
            .unwrap();
        assert_eq!(
            confirmed.status,
            change_event::CompatibilityStatus::Compatible,
            "{type_id}: {}",
            confirmed.explanation
        );
        if !parameters.is_empty() {
            conversion_options.insert((*column).to_owned(), parameters);
        }
        confirmed_plans.push((*column, *type_id, confirmed.plan.unwrap()));
    }
    let task = store
        .create_task(
            admin,
            TaskInput {
                draft_id: Some(draft_id),
                name: format!(
                    "live MySQL {mysql_version} all types to PostgreSQL {pg_major} {nonce}"
                ),
                source_id: source_instance.id,
                sink_id: sink_instance.id,
                source_database: String::new(),
                sink_database: "CDC_test".into(),
                source_revision: 1,
                sink_revision: 1,
                start_mode: "auto".into(),
                mappings: vec![TableMapping {
                    source_schema: "CDC_test".into(),
                    source_table: table.clone(),
                    sink_schema: "CDC_test".into(),
                    sink_table: table.clone(),
                    columns: std::iter::once("id".to_owned())
                        .chain(
                            fixture_fields
                                .iter()
                                .map(|(name, _, _, _)| (*name).to_owned()),
                        )
                        .collect(),
                    conversion_options,
                }],
                confirmations,
            },
        )
        .unwrap();
    assert_eq!(task.plan_status, "valid");
    assert!(confirmed_plans.iter().all(|(_, _, plan)| {
        task.plans
            .iter()
            .any(|saved| saved.plan_digest == plan.plan_digest)
    }));
    store.start_task(admin, task.id.clone()).unwrap();
    wait_for(&store, &task.id, |task| task.status == "running");
    let names = fixture_fields
        .iter()
        .map(|(name, _, _, _)| *name)
        .collect::<Vec<_>>()
        .join(",");
    let values = fixture_fields
        .iter()
        .map(|(_, _, _, value)| *value)
        .collect::<Vec<_>>()
        .join(",");
    if pg_major == 15 {
        source.query_drop("SET NAMES utf8mb4").unwrap();
        if fixture_fields
            .iter()
            .any(|(column, _, _, _)| *column == "timestamp_session_time_zone")
        {
            source.query_drop("SET time_zone = '+05:30'").unwrap();
        }
    }
    let status_sql = if mysql_version == "8.4" {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let mut status_reader = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(std::env::var("CDC_MYSQL_HOST").unwrap()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_READER_USER").unwrap()))
            .pass(Some(std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap())),
    )
    .unwrap();
    let (capture_file, capture_position, _, _, _): (String, u64, String, String, String) =
        status_reader
            .query_first(status_sql)
            .unwrap()
            .expect("MySQL exposes the current binlog position");
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table}(id,{names}) VALUES(1,{values})"
        ))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 1);
    let insert = capture_mysql_v04_insert(
        mysql_version,
        &std::env::var("CDC_MYSQL_HOST").unwrap(),
        mysql_port,
        &std::env::var("CDC_MYSQL_READER_USER").unwrap(),
        &std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap(),
        &capture_file,
        capture_position,
        &table,
    );
    let expected_after = insert.transaction().transaction().changes[0]
        .after
        .as_ref()
        .unwrap();
    let mut storage_modes = BTreeMap::new();
    for (column, type_id, plan) in &confirmed_plans {
        if pg_major == 15
            && plan
                .target
                .parameters
                .get("conversion_kind")
                .is_some_and(|kind| kind == "spatial")
        {
            let (target_wkt, target_srid): (String, i32) = runtime
                .block_on(
                    sqlx::query_as(sqlx::AssertSqlSafe(format!(
                        "SELECT ST_AsText({column}), ST_SRID({column}) FROM \"CDC_test\".{table} WHERE id=1"
                    )))
                    .fetch_one(&mut target),
                )
                .unwrap();
            let (source_wkt, source_srid): (String, u32) = source
                .query_first(format!(
                    "SELECT ST_AsText({column}), ST_SRID({column}) FROM CDC_test.{table} WHERE id=1"
                ))
                .unwrap()
                .unwrap_or_else(|| panic!("{type_id} source spatial value is missing"));
            assert_eq!(target_wkt, source_wkt, "{type_id} geometry changed");
            assert_eq!(
                i64::from(target_srid),
                i64::from(source_srid),
                "{type_id} SRID changed"
            );
            if *column == "geometry_nonzero_srid" {
                assert_eq!(source_srid, 3857, "{type_id} fixture must use nonzero SRID");
            }
            if *column == "point_value" {
                assert_eq!(target_wkt, "POINT(1 2)");
                assert_eq!(target_srid, 0);
            }
            storage_modes.insert(*column, "native_target_column");
            continue;
        }
        let binary_value = matches!(
            *type_id,
            "mysql.binary"
                | "mysql.varbinary"
                | "mysql.tinyblob"
                | "mysql.blob"
                | "mysql.mediumblob"
                | "mysql.longblob"
        );
        let target_value_expression = if binary_value {
            format!("encode({column}, 'hex')")
        } else {
            format!("{column}::text")
        };
        let stored: String = runtime
            .block_on(
                sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT {target_value_expression} FROM \"CDC_test\".{table} WHERE id=1"
                )))
                .fetch_one(&mut target),
            )
            .unwrap_or_else(|error| panic!("{type_id} target readback failed: {error}"));
        if *type_id == "mysql.timestamp" {
            let source_epoch_micros: String = source
                .query_first(format!(
                    "SELECT CAST(UNIX_TIMESTAMP({column}) * 1000000 AS UNSIGNED) FROM CDC_test.{table} WHERE id=1"
                ))
                .unwrap()
                .unwrap_or_else(|| panic!("{type_id} source timestamp is missing"));
            match *column {
                "timestamp_minimum_instant" => assert_eq!(source_epoch_micros, "1000000"),
                "timestamp_maximum_instant" => {
                    assert_eq!(source_epoch_micros, "2147483647999999");
                }
                _ => {}
            }
            let target_epoch_micros: String = runtime
                .block_on(
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT (EXTRACT(EPOCH FROM {column}) * 1000000)::numeric(20,0)::text FROM \"CDC_test\".{table} WHERE id=1"
                    )))
                    .fetch_one(&mut target),
                )
                .unwrap_or_else(|error| panic!("{type_id} target timestamp readback failed: {error}"));
            assert_eq!(
                target_epoch_micros, source_epoch_micros,
                "{type_id} instant changed across session time zones"
            );
            storage_modes.insert(*column, "native_target_column");
            continue;
        }
        if *type_id == "mysql.json" {
            if let Ok(logical) = serde_json::from_str::<change_event::LogicalValue>(&stored) {
                let expected = expected_after
                    .iter()
                    .find(|datum| datum.name == *column)
                    .unwrap_or_else(|| panic!("source event lacks {column}"));
                match &expected.datum {
                    change_event::Datum::Value(expected) => assert_eq!(
                        logical, *expected,
                        "{type_id} logical JSON carrier differs from the source ChangeEvent"
                    ),
                    other => panic!("{type_id} source event has unexpected datum: {other:?}"),
                }
                storage_modes.insert(*column, "logical_value_json_carrier");
            } else {
                let target_json: serde_json::Value = serde_json::from_str(&stored)
                    .unwrap_or_else(|error| panic!("{type_id} target JSON is invalid: {error}"));
                let source_json: String = source
                    .query_first(format!(
                        "SELECT CAST({column} AS CHAR) FROM CDC_test.{table} WHERE id=1"
                    ))
                    .unwrap()
                    .unwrap_or_else(|| panic!("{type_id} source value is missing"));
                let source_json: serde_json::Value = serde_json::from_str(&source_json)
                    .unwrap_or_else(|error| panic!("{type_id} source JSON is invalid: {error}"));
                assert_eq!(target_json, source_json, "{type_id} JSON value changed");
                storage_modes.insert(*column, "native_target_column");
            }
        } else if let Ok(logical) = serde_json::from_str::<change_event::LogicalValue>(&stored) {
            let expected = expected_after
                .iter()
                .find(|datum| datum.name == *column)
                .unwrap_or_else(|| panic!("source event lacks {column}"));
            match &expected.datum {
                change_event::Datum::Value(expected) => assert_eq!(
                    logical, *expected,
                    "{type_id} logical carrier differs from the public source ChangeEvent"
                ),
                other => panic!("{type_id} source event has unexpected datum: {other:?}"),
            }
            storage_modes.insert(*column, "logical_value_json_carrier");
        } else {
            let source_expression = if binary_value {
                format!("HEX({column})")
            } else {
                format!("CAST({column} AS CHAR)")
            };
            let source_text: String = source
                .query_first(format!(
                    "SELECT {source_expression} FROM CDC_test.{table} WHERE id=1"
                ))
                .unwrap()
                .unwrap_or_else(|| panic!("{type_id} source value is missing"));
            if binary_value {
                assert!(
                    stored.eq_ignore_ascii_case(&source_text),
                    "{type_id} binary target value changed"
                );
            } else {
                assert_eq!(stored, source_text, "{type_id} direct target value changed");
            }
            storage_modes.insert(*column, "native_target_column");
        }
    }
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    assert!(store.task(&task.id).unwrap().runtime.checkpoint.is_some());
    if pg_major == 15 {
        let [mapping] = task.mappings.as_slice() else {
            panic!("expected one MySQL fixture table mapping");
        };
        let mut target_catalog = store
            .catalog_connection_for_database(
                admin,
                &task.sink_id,
                crate::catalog::EndpointRole::Sink,
                Some(&task.sink_database),
            )
            .unwrap();
        let target_probes = target_catalog
            .probe_targets(&mapping.sink_schema, &mapping.sink_table, &mapping.columns)
            .expect("probe PG15 fixture columns");
        let plan = assert_pg15_offline_insert_plan(&store, admin, &task, &insert, &target_probes);
        let verified_fields = fixture_fields
            .iter()
            .map(|(column, _, type_id, _)| ((0, *column), *type_id))
            .collect();
        let fixture_declarations = fixture_fields
            .iter()
            .map(|(column, declaration, _, _)| (*column, *declaration))
            .collect();
        record_pg15_insert_evidence(
            &runtime,
            &mut target,
            &task.id,
            &plan,
            &insert,
            &verified_fields,
            &recommended_types,
            &fixture_declarations,
        );
    }
    source
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    runtime
        .block_on(
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".{table}"
            )))
            .execute(&mut target),
        )
        .unwrap();
    if !postgis_installed {
        runtime
            .block_on(target.execute(sqlx::query("DROP EXTENSION postgis")))
            .unwrap();
    }
    drop(dir);
    let source_connector_id = format!("mysql_{}", mysql_version.replace('.', "_"));
    let sink_connector_id = format!("postgresql_{pg_major}");
    let suite_id =
        format!("web_ui.{source_connector_id}_all_native_types_to_{sink_connector_id}_live");
    for (column, type_id, plan) in confirmed_plans.iter().take(MYSQL_NATIVE_FIELDS.len()) {
        type_qualification_evidence::record_web_plan_evidence(
            &source_connector_id,
            &sink_connector_id,
            &suite_id,
            type_id,
            plan,
            storage_modes
                .get(column)
                .unwrap_or_else(|| panic!("{type_id} target readback storage mode is missing")),
            true,
        )
        .unwrap();
    }
    record_live_sink_evidence_from_web_readback(
        &source_connector_id,
        &sink_connector_id,
        &suite_id,
        MYSQL_NATIVE_FIELDS.iter().map(|(column, _, type_id, _)| {
            ((*type_id).to_owned(), storage_modes[column].to_owned())
        }),
    );
    assert_web_sink_evidence_is_live_only(&suite_id);
}

fn record_live_sink_evidence_from_web_readback(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    verified_types: impl IntoIterator<Item = (String, String)>,
) {
    type_qualification_evidence::record_sink_live_type_evidence(
        source_connector_id,
        sink_connector_id,
        &format!("{suite_id}.sink_readback"),
        verified_types
            .into_iter()
            .map(|(type_id, target_storage_mode)| {
                let outcome = match target_storage_mode.as_str() {
                    "native_target_column" | "logical_value_json_carrier" => "VALUE_PRESERVED",
                    "source_representation_blob_carrier" => "SOURCE_REPRESENTATION_PRESERVED",
                    other => panic!("unsupported Web readback storage mode: {other}"),
                };
                (type_id, outcome.to_owned(), target_storage_mode)
            }),
    )
    .expect("record sink evidence after live Web readback");
}

fn assert_web_sink_evidence_is_live_only(suite_id: &str) {
    let Some(directory) = std::env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return;
    };
    let expected_suite_id = format!("{suite_id}.sink_readback");
    let reports = std::fs::read_dir(directory)
        .expect("read Web sink evidence directory")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "json")
        })
        .filter_map(|entry| std::fs::read(entry.path()).ok())
        .filter_map(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .filter(|report| report["suite_id"] == expected_suite_id)
        .collect::<Vec<_>>();
    assert!(
        !reports.is_empty(),
        "live Web route must write sink readback evidence for {expected_suite_id}"
    );
    for report in reports {
        assert_eq!(
            report["protocol_format"],
            change_event::FORMAT,
            "the current Web worker writes legacy v0.3 events and must not claim v0.4 sink evidence"
        );
        let axes = report["evidence"]
            .as_array()
            .expect("sink evidence report contains records")
            .iter()
            .filter_map(|record| record["axis"].as_str())
            .collect::<BTreeSet<_>>();
        assert!(axes.contains("sink.live"));
        assert!(
            !axes.contains("sink.offline"),
            "a live Web route must not imply offline sink qualification"
        );
        assert!(
            report["assertions"]
                .as_array()
                .is_some_and(|assertions| assertions.iter().all(|assertion| {
                    assertion
                        .as_str()
                        .is_some_and(|assertion| !assertion.contains("risk-required plans"))
                })),
            "automatic v0.4 Web conversion must not claim risk confirmation"
        );
    }
}

#[test]
#[ignore = "requires live MySQL 5.7 and 8.0; creates isolated 37-type tables"]
fn live_web_mysql57_all_native_types_to_mysql80_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("5.7", "8.0");
}

#[test]
#[ignore = "requires live MySQL 5.7 and 8.4; creates isolated 37-type tables"]
fn live_web_mysql57_all_native_types_to_mysql84_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("5.7", "8.4");
}

#[test]
#[ignore = "requires live MySQL 8.0 and 5.7; creates isolated 37-type tables"]
fn live_web_mysql80_all_native_types_to_mysql57_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("8.0", "5.7");
}

#[test]
#[ignore = "requires live MySQL 8.0 and 8.4; creates isolated 37-type tables"]
fn live_web_mysql80_all_native_types_to_mysql84_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("8.0", "8.4");
}

#[test]
#[ignore = "requires live MySQL 8.4 and 5.7; creates isolated 37-type tables"]
fn live_web_mysql84_all_native_types_to_mysql57_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("8.4", "5.7");
}

#[test]
#[ignore = "requires live MySQL 8.4 and 8.0; creates isolated 37-type tables"]
fn live_web_mysql84_all_native_types_to_mysql80_carriers() {
    live_web_mysql_all_native_types_to_mysql_carriers("8.4", "8.0");
}

fn live_web_mysql_all_native_types_to_mysql_carriers(source_version: &str, sink_version: &str) {
    live_web_mysql_all_native_types_to_mysql_with_mode(source_version, sink_version, false);
}

fn live_web_mysql_all_native_types_to_mysql_with_mode(
    source_version: &str,
    sink_version: &str,
    preview_only: bool,
) {
    let port = |version: &str| {
        let key = match version {
            "5.7" => "CDC_MYSQL57_PORT",
            "8.0" => "CDC_MYSQL80_PORT",
            "8.4" => "CDC_MYSQL84_PORT",
            _ => panic!("unsupported test MySQL version"),
        };
        std::env::var(key).unwrap().parse::<u16>().unwrap()
    };
    let source_port = port(source_version);
    let sink_port = if source_version == sink_version {
        let key = match sink_version {
            "5.7" => "CDC_MYSQL57_SINK_PORT",
            "8.0" => "CDC_MYSQL80_SINK_PORT",
            "8.4" => "CDC_MYSQL84_SINK_PORT",
            _ => panic!("unsupported test MySQL version"),
        };
        std::env::var(key)
            .unwrap_or_else(|_| panic!("set {key} to a separate same-version MySQL target"))
            .parse::<u16>()
            .unwrap()
    } else {
        port(sink_version)
    };
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_mysql_types_{nonce}");
    let host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let sink_host_key = match source_version {
        "5.7" => "CDC_MYSQL57_SINK_HOST",
        "8.0" => "CDC_MYSQL80_SINK_HOST",
        "8.4" => "CDC_MYSQL84_SINK_HOST",
        _ => panic!("unsupported test MySQL version"),
    };
    let sink_host = if source_version == sink_version {
        std::env::var(sink_host_key).unwrap_or_else(|_| {
            panic!("set {sink_host_key} to the separate same-version MySQL target")
        })
    } else {
        host.clone()
    };
    let reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let reader_user = std::env::var("CDC_MYSQL_READER_USER").unwrap();
    let writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let writer_user = std::env::var("CDC_MYSQL_WRITER_USER").unwrap();
    let _mysql_fixture = MysqlFixtureTables {
        endpoints: vec![(host.clone(), source_port), (sink_host.clone(), sink_port)],
        user: writer_user.clone(),
        password: writer_password.clone(),
        table: table.clone(),
    };
    let connect = |version: &str, endpoint_host: &str, endpoint_port: u16| {
        for attempt in 1..=10 {
            match Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(endpoint_host.to_owned()))
                    .tcp_port(endpoint_port)
                    .user(Some(writer_user.clone()))
                    .pass(Some(writer_password.clone())),
            ) {
                Ok(connection) => return connection,
                Err(_) if attempt < 10 => thread::sleep(Duration::from_secs(3)),
                Err(_) => panic!("unable to connect to configured MySQL {version} test instance"),
            }
        }
        unreachable!("connection loop returns or panics")
    };
    let mut source = connect(source_version, &host, source_port);
    let mut target = connect(sink_version, &sink_host, sink_port);
    let source_columns = MYSQL_NATIVE_FIELDS
        .iter()
        .map(|(name, kind, _, _)| format!("{name} {kind} NULL"))
        .collect::<Vec<_>>()
        .join(",");
    source
        .query_drop(format!("CREATE TABLE CDC_test.{table}(id BIGINT PRIMARY KEY,{source_columns}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"))
        .unwrap();
    let (dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("mysql-{source_version}-source-types-{nonce}");
    source_input.host = host.clone();
    source_input.port = source_port;
    source_input.version = source_version.into();
    source_input.reader_password = Some(reader_password.clone());
    source_input.writer_password = Some(writer_password.clone());
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("mysql-{sink_version}-sink-types-{nonce}");
    sink_input.host = sink_host;
    sink_input.port = sink_port;
    sink_input.version = sink_version.into();
    sink_input.reader_password = Some(reader_password.clone());
    sink_input.writer_password = Some(writer_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let mut source_catalog = store
        .catalog_connection(
            admin,
            &source_instance.id,
            crate::catalog::EndpointRole::Source,
        )
        .unwrap();
    let source_table = source_catalog.table("CDC_test", &table).unwrap().unwrap();
    let source_connector = store
        .connector(&source_instance.id, crate::catalog::EndpointRole::Source)
        .unwrap();
    let sink_connector = store
        .connector(&sink_instance.id, crate::catalog::EndpointRole::Sink)
        .unwrap();
    let source_definition = crate::tasks::catalog_v04_preview_definition(
        source_connector,
        &source_catalog.server_uuid,
        source_catalog.source_identity.as_ref(),
        "",
        &source_table,
        &source_catalog.metadata,
        source_catalog.source_type_catalog.as_ref(),
    )
    .unwrap();
    let target_columns = MYSQL_NATIVE_FIELDS
        .iter()
        .map(|(name, _, _, _)| {
            let recommendation = sink_connector
                .recommend_v04_type(&source_definition, name)
                .unwrap();
            format!("{name} {} NULL", recommendation.native_declaration)
        })
        .collect::<Vec<_>>()
        .join(",");
    target
        .query_drop(format!("CREATE TABLE CDC_test.{table}(id BIGINT PRIMARY KEY,{target_columns}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"))
        .unwrap();
    if preview_only {
        let route = V04WebPreviewRoute {
            admin_id: admin,
            source_connector_id: format!("mysql_{}", source_version.replace('.', "_")),
            sink_connector_id: format!("mysql_{}", sink_version.replace('.', "_")),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: String::new(),
            table: table.clone(),
        };
        let expected = v04_web_preview_expectations(
            &store,
            &route,
            &source_table,
            &source_definition,
            sink_connector,
            None,
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let preview_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(assert_v04_web_preview_fields(
                &store, &route, &expected, true,
            ));
        }));
        target
            .query_drop(format!("DROP TABLE CDC_test.{table}"))
            .unwrap();
        if let Err(panic) = preview_result {
            std::panic::resume_unwind(panic);
        }
        return;
    }
    drop(source_catalog);
    let source_identity = store
        .catalog_connection(
            admin,
            &source_instance.id,
            crate::catalog::EndpointRole::Source,
        )
        .unwrap();
    let sink_identity = store
        .catalog_connection(admin, &sink_instance.id, crate::catalog::EndpointRole::Sink)
        .unwrap();
    assert_ne!(
        source_identity.server_uuid, sink_identity.server_uuid,
        "same-version qualification requires independent MySQL servers"
    );
    drop(sink_identity);
    drop(source_identity);
    let draft_id = format!(
        "mysql-{}-to-{}-types-{nonce}",
        source_version.replace('.', "-"),
        sink_version.replace('.', "-")
    );
    let preview_input =
        |column: &str, parameters: BTreeMap<String, String>, confirmations| FieldPreviewInput {
            draft_id: draft_id.clone(),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: String::new(),
            sink_database: String::new(),
            source_revision: 1,
            sink_revision: 1,
            schema: "CDC_test".into(),
            table: table.clone(),
            column: column.into(),
            parameters,
            confirmations,
        };
    let mut conversion_options = BTreeMap::new();
    let mut confirmations = Vec::new();
    let mut confirmed_plans = Vec::new();
    for (column, _, type_id, _) in MYSQL_NATIVE_FIELDS {
        let discovered = store
            .preview_field(admin, preview_input(column, BTreeMap::new(), vec![]))
            .unwrap();
        let candidate = discovered.available_candidates.iter().find(|candidate| {
            candidate
                .target
                .parameters
                .get("conversion_kind")
                .map(String::as_str)
                == Some("logical_value_json")
        });
        let Some(candidate) = candidate else {
            let native = discovered.result.unwrap_or_else(|| {
                panic!("Web has neither a carrier nor a native plan for {type_id}")
            });
            assert_eq!(
                native.status,
                change_event::CompatibilityStatus::Compatible,
                "{type_id}: {}",
                native.explanation
            );
            confirmed_plans.push((*type_id, native.plan.unwrap(), "native_target_column"));
            continue;
        };
        let parameters = BTreeMap::from([
            ("__rule_id".into(), candidate.rule.id.clone()),
            ("__rule_version".into(), candidate.rule.version.clone()),
        ]);
        let pending = store
            .preview_field(admin, preview_input(column, parameters.clone(), vec![]))
            .unwrap()
            .result
            .unwrap();
        let pending_plan = pending
            .plan
            .clone()
            .unwrap_or_else(|| panic!("Web could not plan {type_id}: {pending:?}"));
        let field_confirmations =
            if pending.status == change_event::CompatibilityStatus::NeedsConfirmation {
                let confirmation = change_event::RiskConfirmation {
                    source_field_lineage: pending_plan.source_field.lineage_id.clone(),
                    target_field_lineage: pending_plan.target_field.lineage_id.clone(),
                    rule: pending_plan.rule.clone(),
                    plan_digest: pending_plan.plan_digest.clone(),
                    actor: "admin".into(),
                    confirmed_at: "2026-09-30T00:00:00Z".into(),
                    reason: Some("JSON carrier replaces native target behavior".into()),
                };
                confirmations.push(confirmation.clone());
                vec![confirmation]
            } else {
                assert_eq!(
                    pending.status,
                    change_event::CompatibilityStatus::Compatible
                );
                vec![]
            };
        let confirmed = store
            .preview_field(
                admin,
                preview_input(column, parameters.clone(), field_confirmations),
            )
            .unwrap()
            .result
            .unwrap();
        assert_eq!(
            confirmed.status,
            change_event::CompatibilityStatus::Compatible,
            "{type_id}: {}",
            confirmed.explanation
        );
        conversion_options.insert((*column).to_owned(), parameters);
        confirmed_plans.push((
            *type_id,
            confirmed.plan.unwrap(),
            "logical_value_json_carrier",
        ));
    }
    let task = store
        .create_task(
            admin,
            TaskInput {
                draft_id: Some(draft_id),
                name: format!("live MySQL {source_version} to {sink_version} all types {nonce}"),
                source_id: source_instance.id,
                sink_id: sink_instance.id,
                source_database: String::new(),
                sink_database: String::new(),
                source_revision: 1,
                sink_revision: 1,
                start_mode: "auto".into(),
                mappings: vec![TableMapping {
                    source_schema: "CDC_test".into(),
                    source_table: table.clone(),
                    sink_schema: "CDC_test".into(),
                    sink_table: table.clone(),
                    columns: std::iter::once("id".to_owned())
                        .chain(
                            MYSQL_NATIVE_FIELDS
                                .iter()
                                .map(|(name, _, _, _)| (*name).to_owned()),
                        )
                        .collect(),
                    conversion_options,
                }],
                confirmations,
            },
        )
        .unwrap();
    assert_eq!(task.plan_status, "valid");
    assert!(confirmed_plans.iter().all(|(_, plan, _)| {
        task.plans
            .iter()
            .any(|saved| saved.plan_digest == plan.plan_digest)
    }));
    store.start_task(admin, task.id.clone()).unwrap();
    wait_for(&store, &task.id, |task| task.status == "running");
    let names = MYSQL_NATIVE_FIELDS
        .iter()
        .map(|(name, _, _, _)| *name)
        .collect::<Vec<_>>()
        .join(",");
    let values = MYSQL_NATIVE_FIELDS
        .iter()
        .map(|(_, _, _, value)| *value)
        .collect::<Vec<_>>()
        .join(",");
    let status_sql = if source_version == "8.4" {
        "SHOW BINARY LOG STATUS"
    } else {
        "SHOW MASTER STATUS"
    };
    let mut status_reader = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(host.clone()))
            .tcp_port(source_port)
            .user(Some(reader_user.clone()))
            .pass(Some(reader_password.clone())),
    )
    .unwrap();
    let (capture_file, capture_position, _, _, _): (String, u64, String, String, String) =
        status_reader
            .query_first(status_sql)
            .unwrap()
            .expect("MySQL exposes the current binlog position");
    source
        .query_drop(format!(
            "INSERT INTO CDC_test.{table}(id,{names}) VALUES(1,{values})"
        ))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 1);
    let insert = capture_mysql_v04_insert(
        source_version,
        &host,
        source_port,
        &reader_user,
        &reader_password,
        &capture_file,
        capture_position,
        &table,
    );
    let expected_after = insert.transaction().transaction().changes[0]
        .after
        .as_ref()
        .expect("captured INSERT has an after image");
    let mut storage_modes = BTreeMap::new();
    let mut readback_failures = Vec::new();
    for (column, _, type_id, _) in MYSQL_NATIVE_FIELDS {
        let column = *column;
        let type_id = *type_id;
        let readback = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let byte_string = matches!(
                type_id,
                "mysql.binary"
                    | "mysql.varbinary"
                    | "mysql.tinyblob"
                    | "mysql.blob"
                    | "mysql.mediumblob"
                    | "mysql.longblob"
            );
            // The Web task executes the versioned v0.4 representation recommended
            // for the pre-created target column. Some v0.4 text recommendations
            // are NATIVE while their declaration is longtext, so a compatible Web
            // carrier candidate alone does not determine the stored representation.
            // Classify the actual readback before comparing it.
            let readback_expression = if byte_string {
                format!("HEX({column})")
            } else {
                format!("CAST({column} AS CHAR)")
            };
            let source_expression = readback_expression.clone();
            let stored: String = target
                .query_first(format!(
                    "SELECT {readback_expression} FROM CDC_test.{table} WHERE id=1"
                ))
                .unwrap()
                .unwrap_or_else(|| panic!("{type_id} target value is missing"));
            let logical = if byte_string {
                None
            } else {
                serde_json::from_str::<change_event::LogicalValue>(&stored).ok()
            };
            let mode = if let Some(logical) = logical {
                let expected = expected_after
                    .iter()
                    .find(|datum| datum.name == column)
                    .unwrap_or_else(|| panic!("source event lacks {column}"));
                match &expected.datum {
                    change_event::Datum::Value(expected) => assert_eq!(
                        logical, *expected,
                        "{type_id} logical carrier differs from the source ChangeEvent"
                    ),
                    other => panic!("{type_id} source event has unexpected datum: {other:?}"),
                }
                "logical_value_json_carrier"
            } else {
                if type_id == "mysql.json" {
                    let target_json: serde_json::Value = serde_json::from_str(&stored)
                        .unwrap_or_else(|error| {
                            panic!("{type_id} native JSON is invalid: {error}")
                        });
                    let source_json: String = source
                        .query_first(format!(
                            "SELECT {source_expression} FROM CDC_test.{table} WHERE id=1"
                        ))
                        .unwrap()
                        .unwrap_or_else(|| panic!("{type_id} source value is missing"));
                    let source_json: serde_json::Value = serde_json::from_str(&source_json)
                        .unwrap_or_else(|error| {
                            panic!("{type_id} source JSON is invalid: {error}")
                        });
                    assert_eq!(target_json, source_json, "{type_id} JSON value changed");
                } else {
                    let source_text: String = source
                        .query_first(format!(
                            "SELECT {source_expression} FROM CDC_test.{table} WHERE id=1"
                        ))
                        .unwrap()
                        .unwrap_or_else(|| panic!("{type_id} source value is missing"));
                    if byte_string {
                        assert!(
                            stored.eq_ignore_ascii_case(&source_text),
                            "{type_id} binary target value changed"
                        );
                    } else {
                        assert_eq!(stored, source_text, "{type_id} direct target value changed");
                    }
                }
                "native_target_column"
            };
            mode
        }));
        let mode = match readback {
            Ok(mode) => mode,
            Err(_) => {
                readback_failures.push(format!("{column} ({type_id})"));
                continue;
            }
        };
        storage_modes.insert(column, mode);
    }
    assert!(
        readback_failures.is_empty(),
        "MySQL target readback failed for: {}",
        readback_failures.join(", ")
    );
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    assert!(store.task(&task.id).unwrap().runtime.checkpoint.is_some());
    source
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    target
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    drop(dir);
    let source_connector_id = format!("mysql_{}", source_version.replace('.', "_"));
    let sink_connector_id = format!("mysql_{}", sink_version.replace('.', "_"));
    let suite_id = format!(
        "web_ui.{source_connector_id}_all_native_types_to_{sink_connector_id}_carrier_live"
    );
    for ((column, _, type_id, _), (_, plan, _)) in
        MYSQL_NATIVE_FIELDS.iter().zip(confirmed_plans.iter())
    {
        type_qualification_evidence::record_web_plan_evidence(
            &source_connector_id,
            &sink_connector_id,
            &suite_id,
            type_id,
            plan,
            storage_modes[column],
            true,
        )
        .unwrap();
    }
    record_live_sink_evidence_from_web_readback(
        &source_connector_id,
        &sink_connector_id,
        &suite_id,
        MYSQL_NATIVE_FIELDS.iter().map(|(column, _, type_id, _)| {
            ((*type_id).to_owned(), storage_modes[column].to_owned())
        }),
    );
    assert_web_sink_evidence_is_live_only(&suite_id);
}

macro_rules! live_v04_mysql_preview {
    ($name:ident, $source:literal, mysql $sink:literal) => {
        #[test]
        #[ignore = "requires live source and sink databases"]
        fn $name() {
            live_web_mysql_all_native_types_to_mysql_with_mode($source, $sink, true);
        }
    };
    ($name:ident, $source:literal, postgresql $sink:literal) => {
        #[test]
        #[ignore = "requires live source and sink databases"]
        fn $name() {
            live_web_mysql_all_native_types_to_postgresql_with_mode($source, $sink, true);
        }
    };
}

live_v04_mysql_preview!(live_v04_web_preview_mysql57_to_mysql80_all_native_fields, "5.7", mysql "8.0");
live_v04_mysql_preview!(live_v04_web_preview_mysql57_to_mysql84_all_native_fields, "5.7", mysql "8.4");
live_v04_mysql_preview!(live_v04_web_preview_mysql80_to_mysql57_all_native_fields, "8.0", mysql "5.7");
live_v04_mysql_preview!(live_v04_web_preview_mysql80_to_mysql84_all_native_fields, "8.0", mysql "8.4");
live_v04_mysql_preview!(live_v04_web_preview_mysql84_to_mysql57_all_native_fields, "8.4", mysql "5.7");
live_v04_mysql_preview!(live_v04_web_preview_mysql84_to_mysql80_all_native_fields, "8.4", mysql "8.0");
live_v04_mysql_preview!(live_v04_web_preview_mysql57_to_postgresql15_all_native_fields, "5.7", postgresql 15);
live_v04_mysql_preview!(live_v04_web_preview_mysql57_to_postgresql16_all_native_fields, "5.7", postgresql 16);
live_v04_mysql_preview!(live_v04_web_preview_mysql57_to_postgresql17_all_native_fields, "5.7", postgresql 17);
live_v04_mysql_preview!(live_v04_web_preview_mysql80_to_postgresql15_all_native_fields, "8.0", postgresql 15);
live_v04_mysql_preview!(live_v04_web_preview_mysql80_to_postgresql16_all_native_fields, "8.0", postgresql 16);
live_v04_mysql_preview!(live_v04_web_preview_mysql80_to_postgresql17_all_native_fields, "8.0", postgresql 17);
live_v04_mysql_preview!(live_v04_web_preview_mysql84_to_postgresql15_all_native_fields, "8.4", postgresql 15);
live_v04_mysql_preview!(live_v04_web_preview_mysql84_to_postgresql16_all_native_fields, "8.4", postgresql 16);
live_v04_mysql_preview!(live_v04_web_preview_mysql84_to_postgresql17_all_native_fields, "8.4", postgresql 17);

#[test]
#[ignore = "requires live PostgreSQL 15; creates an isolated target database"]
fn live_v04_web_preview_postgresql15_to_postgresql15_all_builtin_fields() {
    live_web_postgresql_all_builtin_types_with_mode(15, LiveTypeSink::Postgresql(15), true);
}

#[test]
#[ignore = "requires live PostgreSQL 15 and 16"]
fn live_v04_web_preview_postgresql15_to_postgresql16_all_builtin_fields() {
    live_web_postgresql_all_builtin_types_with_mode(15, LiveTypeSink::Postgresql(16), true);
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 8.0"]
fn live_v04_web_preview_postgresql16_to_mysql80_all_builtin_fields() {
    live_web_postgresql_all_builtin_types_with_mode(16, LiveTypeSink::Mysql("8.0"), true);
}

#[test]
#[ignore = "requires live PostgreSQL 16 and PostgreSQL 15"]
fn live_v04_web_preview_postgresql16_to_postgresql15_all_builtin_fields() {
    live_web_postgresql_all_builtin_types_with_mode(16, LiveTypeSink::Postgresql(15), true);
}

#[test]
#[ignore = "requires live PostgreSQL 17 and PostgreSQL 15"]
fn live_v04_web_preview_postgresql17_to_postgresql15_all_builtin_fields() {
    live_web_postgresql_all_builtin_types_with_mode(17, LiveTypeSink::Postgresql(15), true);
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 8.0; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql16_enum_to_mysql80_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(16, "8.0");
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 8.0; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql17_enum_to_mysql80_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(17, "8.0");
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 5.7; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql15_enum_to_mysql57_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(15, "5.7");
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 5.7; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql16_enum_to_mysql57_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(16, "5.7");
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 5.7; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql17_enum_to_mysql57_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(17, "5.7");
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 8.4; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql15_enum_to_mysql84_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(15, "8.4");
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 8.4; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql16_enum_to_mysql84_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(16, "8.4");
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 8.4; creates isolated type, table, publication membership, and local SQLite"]
fn live_web_postgresql17_enum_to_mysql84_carrier() {
    live_web_postgresql_enum_to_mysql_default_conversion(17, "8.4");
}

fn live_web_postgresql_enum_to_mysql_default_conversion(major: u16, mysql_version: &str) {
    use sha2::{Digest, Sha256};

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let table = format!("web_pg_enum_{nonce}");
    let type_name = format!("web_mood_{nonce}");
    let prefix = if major == 15 {
        "PG_CDC".to_owned()
    } else {
        format!("PG_CDC{major}")
    };
    let pg_env = |suffix: &str| std::env::var(format!("{prefix}_{suffix}")).unwrap();
    let publication_name = format!("cdc_pg{major}_demo");
    let pg_host = pg_env("HOST");
    let pg_port = pg_env("PORT").parse::<u16>().unwrap();
    let pg_password = pg_env("TEST_PASSWORD");
    let pg_admin = pg_env("ADMIN_USER");
    let pg_reader = pg_env("READER_USER");
    let pg_writer = pg_env("WRITER_USER");
    let mysql_host = std::env::var("CDC_MYSQL_HOST").unwrap();
    let mysql_port_key = match mysql_version {
        "5.7" => "CDC_MYSQL57_PORT",
        "8.0" => "CDC_MYSQL80_PORT",
        "8.4" => "CDC_MYSQL84_PORT",
        _ => panic!("unsupported test MySQL version"),
    };
    let mysql_port = std::env::var(mysql_port_key)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mysql_reader_password = std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap();
    let mysql_writer_password = std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = PgConnectOptions::new()
        .host(&pg_host)
        .port(pg_port)
        .database("CDC_test")
        .username(&pg_admin)
        .password(&pg_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut pg = runtime
        .block_on(PgConnection::connect_with(&options))
        .unwrap();
    runtime.block_on(async {
        pg.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
             CREATE TYPE \"CDC_test\".{type_name} AS ENUM ('calm','ready');
             CREATE TABLE \"CDC_test\".{table}(id bigint PRIMARY KEY, mood \"CDC_test\".{type_name} NOT NULL);
             GRANT USAGE ON SCHEMA \"CDC_test\" TO {pg_reader};
             GRANT USAGE ON TYPE \"CDC_test\".{type_name} TO {pg_reader};
             GRANT SELECT ON \"CDC_test\".{table} TO {pg_reader}"
        )))).await
    }).unwrap();
    let publication: Option<bool> = runtime
        .block_on(
            sqlx::query_scalar("SELECT puballtables FROM pg_publication WHERE pubname=$1")
                .bind(&publication_name)
                .fetch_optional(&mut pg),
        )
        .unwrap();
    let created_publication = publication.is_none();
    if created_publication {
        runtime
            .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE PUBLICATION {publication_name} FOR TABLE \"CDC_test\".{table}"
            )))))
            .unwrap();
    } else if publication == Some(false) {
        let already_in_publication: bool = runtime.block_on(
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname=$1 AND schemaname='CDC_test' AND tablename=$2)"
            ).bind(&publication_name).bind(&table).fetch_one(&mut pg),
        ).unwrap();
        if !already_in_publication {
            runtime
                .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ALTER PUBLICATION {publication_name} ADD TABLE \"CDC_test\".{table}"
                )))))
                .unwrap();
        }
    }
    let mut mysql = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(mysql_host.clone()))
            .tcp_port(mysql_port)
            .user(Some(std::env::var("CDC_MYSQL_WRITER_USER").unwrap()))
            .pass(Some(mysql_writer_password.clone())),
    )
    .unwrap();
    mysql
        .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
        .unwrap();
    mysql
        .query_drop(format!(
            "CREATE TABLE CDC_test.{table}(id BIGINT PRIMARY KEY, mood JSON NULL) ENGINE=InnoDB"
        ))
        .unwrap();

    let (_dir, store) = store();
    let admin = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg-enum-source-{nonce}");
    source_input.host = pg_host;
    source_input.port = pg_port;
    source_input.kind = "postgresql".into();
    source_input.version = major.to_string();
    source_input.database = "CDC_test".into();
    source_input.reader_username = pg_reader;
    source_input.reader_password = Some(pg_password.clone());
    source_input.writer_username = pg_writer;
    source_input.writer_password = Some(pg_password);
    let source_instance = store.save_instance(admin, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("pg-enum-target-{mysql_version}-{nonce}");
    sink_input.host = mysql_host;
    sink_input.port = mysql_port;
    sink_input.version = mysql_version.into();
    sink_input.reader_password = Some(mysql_reader_password);
    sink_input.writer_password = Some(mysql_writer_password);
    let sink_instance = store.save_instance(admin, None, sink_input).unwrap();
    let draft_id = format!("pg-enum-{nonce}");
    let preview_input = |parameters: BTreeMap<String, String>, confirmations| FieldPreviewInput {
        draft_id: draft_id.clone(),
        source_id: source_instance.id.clone(),
        sink_id: sink_instance.id.clone(),
        source_database: "CDC_test".into(),
        sink_database: String::new(),
        source_revision: 1,
        sink_revision: 1,
        schema: "CDC_test".into(),
        table: table.clone(),
        column: "mood".into(),
        parameters,
        confirmations,
    };
    let discovered = store
        .preview_field(admin, preview_input(BTreeMap::new(), vec![]))
        .unwrap();
    let candidate = discovered
        .available_candidates
        .iter()
        .find(|candidate| {
            candidate
                .target
                .parameters
                .get("conversion_kind")
                .map(String::as_str)
                == Some("logical_value_json")
        })
        .unwrap_or_else(|| {
            panic!(
                "Web must offer a tagged value carrier for a PostgreSQL enum: {}",
                serde_json::to_string_pretty(&discovered).unwrap()
            )
        });
    let parameters = BTreeMap::from([
        ("__rule_id".into(), candidate.rule.id.clone()),
        ("__rule_version".into(), candidate.rule.version.clone()),
    ]);
    let planned = store
        .preview_field(admin, preview_input(parameters.clone(), vec![]))
        .unwrap()
        .result
        .unwrap();
    assert_eq!(
        planned.status,
        change_event::CompatibilityStatus::Compatible
    );
    let plan = planned.plan.unwrap();
    let task_input = || TaskInput {
        draft_id: Some(draft_id.clone()),
        name: format!("live PostgreSQL {major} enum to MySQL {mysql_version} carrier {nonce}"),
        source_id: source_instance.id.clone(),
        sink_id: sink_instance.id.clone(),
        source_database: "CDC_test".into(),
        sink_database: String::new(),
        source_revision: 1,
        sink_revision: 1,
        start_mode: "auto".into(),
        mappings: vec![TableMapping {
            source_schema: "CDC_test".into(),
            source_table: table.clone(),
            sink_schema: "CDC_test".into(),
            sink_table: table.clone(),
            columns: vec!["id".into(), "mood".into()],
            conversion_options: BTreeMap::from([("mood".into(), parameters.clone())]),
        }],
        confirmations: vec![],
    };
    let task = store.create_task(admin, task_input()).unwrap();
    assert_eq!(task.plan_status, "valid");
    assert!(
        task.plans
            .iter()
            .any(|saved| saved.plan_digest == plan.plan_digest)
    );
    store.start_task(admin, task.id.clone()).unwrap();
    wait_for(&store, &task.id, |task| task.status == "running");
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"CDC_test\".{table}(id,mood) VALUES(1,'calm')"
        )))))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 1);
    let stored: Option<String> = mysql
        .query_first(format!("SELECT mood FROM CDC_test.{table} WHERE id=1"))
        .unwrap();
    let value: change_event::LogicalValue =
        serde_json::from_str(stored.as_deref().unwrap()).unwrap();
    assert!(matches!(value, change_event::LogicalValue::Enum { label } if label == "calm"));
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO \"CDC_test\".{table}(id,mood) VALUES(2,'ready')"
        )))))
        .unwrap();
    let restart = store.start_task(admin, task.id.clone());
    assert!(
        restart.is_ok(),
        "PostgreSQL source restart: {:?}; saved-plan reason: {:?}",
        restart.err(),
        store.task(&task.id).unwrap().plan_invalid_reason
    );
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 2);
    let resumed: Option<String> = mysql
        .query_first(format!("SELECT mood FROM CDC_test.{table} WHERE id=2"))
        .unwrap();
    let value: change_event::LogicalValue =
        serde_json::from_str(resumed.as_deref().unwrap()).unwrap();
    assert!(matches!(value, change_event::LogicalValue::Enum { label } if label == "ready"));
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"CDC_test\".{table} SET mood='ready' WHERE id=1"
        )))))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 2);
    let updated: Option<String> = mysql
        .query_first(format!("SELECT mood FROM CDC_test.{table} WHERE id=1"))
        .unwrap();
    let value: change_event::LogicalValue =
        serde_json::from_str(updated.as_deref().unwrap()).unwrap();
    assert!(matches!(value, change_event::LogicalValue::Enum { label } if label == "ready"));
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM \"CDC_test\".{table} WHERE id=2"
        )))))
        .unwrap();
    wait_for(&store, &task.id, |task| task.runtime.applied_rows >= 4);
    let deleted: Option<String> = mysql
        .query_first(format!("SELECT mood FROM CDC_test.{table} WHERE id=2"))
        .unwrap();
    assert!(deleted.is_none());
    assert!(store.task(&task.id).unwrap().runtime.checkpoint.is_some());
    store.stop_task(admin, &task.id).unwrap();
    store.shutdown_tasks();

    let slot_hash = format!("{:x}", Sha256::digest(task.id.as_bytes()));
    let slot_name = format!("cdc_web_{}", &slot_hash[..16]);
    runtime
        .block_on(
            sqlx::query("SELECT pg_drop_replication_slot($1)")
                .bind(slot_name)
                .execute(&mut pg),
        )
        .unwrap();
    mysql
        .exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task.id,))
        .unwrap();
    mysql
        .query_drop(format!("DROP TABLE CDC_test.{table}"))
        .unwrap();
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE \"CDC_test\".{table}"
        )))))
        .unwrap();
    runtime
        .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TYPE \"CDC_test\".{type_name}"
        )))))
        .unwrap();
    if created_publication {
        runtime
            .block_on(pg.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP PUBLICATION {publication_name}"
            )))))
            .unwrap();
    }
    let mysql_connector_id = format!("mysql_{}", mysql_version.replace('.', "_"));
    type_qualification_evidence::record_web_plan_evidence(
        &format!("postgresql_{major}"),
        &mysql_connector_id,
        &format!("web_ui.pg{major}_enum_to_{mysql_connector_id}_json_carrier_live"),
        "dynamic:postgresql.enums",
        &plan,
        "logical_value_json_carrier",
        true,
    )
    .unwrap();
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 5.7; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql15_all_builtin_types_to_mysql57_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Mysql("5.7"));
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 8.0; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql15_all_builtin_types_to_mysql80_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Mysql("8.0"));
}

#[test]
#[ignore = "requires live PostgreSQL 15 and MySQL 8.4; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql15_all_builtin_types_to_mysql84_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Mysql("8.4"));
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 5.7; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql16_all_builtin_types_to_mysql57_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Mysql("5.7"));
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 8.0; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql16_all_builtin_types_to_mysql80_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Mysql("8.0"));
}

#[test]
#[ignore = "requires live PostgreSQL 16 and MySQL 8.4; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql16_all_builtin_types_to_mysql84_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Mysql("8.4"));
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 5.7; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql17_all_builtin_types_to_mysql57_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Mysql("5.7"));
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 8.0; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql17_all_builtin_types_to_mysql80_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Mysql("8.0"));
}

#[test]
#[ignore = "requires live PostgreSQL 17 and MySQL 8.4; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql17_all_builtin_types_to_mysql84_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Mysql("8.4"));
}

#[test]
#[ignore = "requires live PostgreSQL 15 and PostgreSQL 16; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql15_all_builtin_types_to_postgresql16_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Postgresql(16));
}

#[test]
#[ignore = "requires live PostgreSQL 15 and PostgreSQL 17; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql15_all_builtin_types_to_postgresql17_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Postgresql(17));
}

#[test]
#[ignore = "requires live PostgreSQL 16 and PostgreSQL 15; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql16_all_builtin_types_to_postgresql15_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Postgresql(15));
}

#[test]
#[ignore = "requires live PostgreSQL 16 and PostgreSQL 17; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql16_all_builtin_types_to_postgresql17_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Postgresql(17));
}

#[test]
#[ignore = "requires live PostgreSQL 17 and PostgreSQL 15; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql17_all_builtin_types_to_postgresql15_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Postgresql(15));
}

#[test]
#[ignore = "requires live PostgreSQL 17 and PostgreSQL 16; creates isolated all-builtins Web route fixtures"]
fn live_web_postgresql17_all_builtin_types_to_postgresql16_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Postgresql(16));
}

#[test]
#[ignore = "requires live PostgreSQL 15; creates an isolated target database and exercises every built-in type through Web preview, task save, start gate, and readback"]
fn live_web_postgresql15_all_builtin_types_to_postgresql15_carriers() {
    live_web_postgresql_all_builtin_types(15, LiveTypeSink::Postgresql(15));
}

#[test]
#[ignore = "requires live PostgreSQL 15; verifies PostgreSQL 15 Sink parameter boundaries through preview, offline planning, apply, and readback"]
fn live_web_postgresql15_sink_parameter_boundaries() {
    let mut created_postgis_for_fixture = false;
    let selected_fields = pg15_sink_parameter_boundary_fields(15)
        .into_iter()
        .map(|field| field.name)
        .collect::<BTreeSet<_>>();
    assert!(
        live_web_postgresql_all_types_partition_with_selected_fields(
            15,
            LiveTypeSink::Postgresql(15),
            false,
            None,
            false,
            24,
            false,
            Duration::ZERO,
            &mut created_postgis_for_fixture,
            Some(&selected_fields),
        )
    );
}

#[test]
#[ignore = "requires live PostgreSQL 15; narrows the all-types Web runtime assessment to one field"]
fn live_web_postgresql15_first_builtin_type_runtime_assessment() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        15,
        LiveTypeSink::Postgresql(15),
        false,
        Some((0, 1)),
        false,
        24,
        false,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires live PostgreSQL 15; isolates native boolean Web preview and readback"]
fn live_web_postgresql15_boolean_type_runtime_assessment() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        15,
        LiveTypeSink::Postgresql(15),
        false,
        Some((2, 1)),
        false,
        24,
        true,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires live PostgreSQL 15; checks Source reconnect after applying a 28-field Web route with 24-field rows"]
fn live_web_postgresql15_28_field_runtime_assessment_after_source_reconnect() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        15,
        LiveTypeSink::Postgresql(15),
        false,
        Some((2, 28)),
        false,
        24,
        true,
        Duration::from_secs(65),
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires live PostgreSQL 15; compares an escaped enum Web definition with captured v0.4 input"]
fn live_web_postgresql15_dynamic_enum_runtime_assessment() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        15,
        LiveTypeSink::Postgresql(15),
        false,
        Some((152, 1)),
        false,
        24,
        false,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires live PostgreSQL 16; compares an escaped enum Web definition with captured v0.4 input"]
fn live_web_postgresql16_dynamic_enum_runtime_assessment() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        16,
        LiveTypeSink::Postgresql(16),
        false,
        Some((152, 1)),
        false,
        24,
        false,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires live PostgreSQL 16; creates an isolated target database and exercises every built-in type through Web preview, task save, start gate, and readback"]
fn live_web_postgresql16_all_builtin_types_to_postgresql16_carriers() {
    live_web_postgresql_all_builtin_types(16, LiveTypeSink::Postgresql(16));
}

#[test]
#[ignore = "requires live PostgreSQL 17; creates an isolated target database and exercises every built-in type through Web preview, task save, start gate, and readback"]
fn live_web_postgresql17_all_builtin_types_to_postgresql17_carriers() {
    live_web_postgresql_all_builtin_types(17, LiveTypeSink::Postgresql(17));
}

#[test]
#[ignore = "requires live PostgreSQL 17; compares an escaped enum Web definition with captured v0.4 input"]
fn live_web_postgresql17_dynamic_enum_runtime_assessment() {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        17,
        LiveTypeSink::Postgresql(17),
        false,
        Some((152, 1)),
        false,
        24,
        false,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

#[test]
#[ignore = "requires configured PostgreSQL 15/16/17 and all six sink versions; exercises dynamic types through Web tasks"]
fn live_web_postgresql15_dynamic_types_to_all_sinks() {
    live_web_postgresql_dynamic_types(15);
}

#[test]
#[ignore = "requires configured PostgreSQL 15/16/17 and all six sink versions; exercises dynamic types through Web tasks"]
fn live_web_postgresql16_dynamic_types_to_all_sinks() {
    live_web_postgresql_dynamic_types(16);
}

#[test]
#[ignore = "requires configured PostgreSQL 15/16/17 and all six sink versions; exercises dynamic types through Web tasks"]
fn live_web_postgresql17_dynamic_types_to_all_sinks() {
    live_web_postgresql_dynamic_types(17);
}

#[test]
#[ignore = "requires live PostgreSQL 15; uses a temporary target database on the same server"]
fn live_web_postgresql15_dynamic_types_to_postgresql15() {
    cleanup_live_postgresql_dynamic_type_schema(15);
    live_web_postgresql_all_types(15, LiveTypeSink::Postgresql(15), true);
    cleanup_live_postgresql_dynamic_type_schema(15);
}

#[derive(Clone, Copy)]
enum LiveTypeSink {
    Mysql(&'static str),
    Postgresql(u16),
}

#[derive(Clone)]
struct LivePostgresqlField {
    name: String,
    declaration: String,
    expression: String,
    type_ids: Vec<String>,
}

fn pg15_sink_parameter_boundary_fields(source_major: u16) -> Vec<LivePostgresqlField> {
    const CASES: &[(&str, &str, &str)] = &[
        (
            "numeric_minimum_precision",
            "numeric(1,0)",
            "'-9'::numeric(1,0)",
        ),
        (
            "numeric_scale_exceeds_precision",
            "numeric(3,5)",
            "'0.00123'::numeric(3,5)",
        ),
        (
            "numeric_max_precision",
            "numeric(1000,6)",
            "'1.234567'::numeric(1000,6)",
        ),
        (
            "numeric_minimum_scale",
            "numeric(1000,-1000)",
            "'5e999'::numeric(1000,-1000)",
        ),
        (
            "numeric_maximum_scale",
            "numeric(3,1000)",
            "'1e-1000'::numeric(3,1000)",
        ),
        (
            "varchar_character_limit",
            "character varying(8)",
            "'é中abcdef'::character varying(8)",
        ),
        (
            "varchar_minimum_declared_length",
            "character varying(1)",
            "'中'::character varying(1)",
        ),
        (
            "varchar_maximum_declared_length",
            "character varying(10485760)",
            "'boundary'::character varying(10485760)",
        ),
        ("bit_single_bit_with_padding", "bit(1)", "B'1'::bit(1)"),
        ("bit_exact_width", "bit(8)", "B'10101101'::bit(8)"),
        (
            "varbit_value_at_declared_limit",
            "bit varying(64)",
            "repeat('1',64)::bit varying(64)",
        ),
        (
            "time_minimum_fractional_precision",
            "time(0) without time zone",
            "'00:00:00'::time(0)",
        ),
        (
            "timetz_negative_offset_minimum_fractional_precision",
            "time(0) with time zone",
            "'00:00:00-03:30'::timetz(0)",
        ),
        (
            "time_max_fractional_precision",
            "time(6) without time zone",
            "'23:59:59.999999'::time(6)",
        ),
        (
            "timetz_offset_max_fractional_precision",
            "time(6) with time zone",
            "'23:59:59.999999+05:30'::timetz",
        ),
        (
            "timestamp_max_fractional_precision",
            "timestamp(6) without time zone",
            "'2000-01-02 03:04:05.999999'::timestamp(6)",
        ),
        (
            "timestamptz_offset_max_fractional_precision",
            "timestamp(6) with time zone",
            "'2000-01-02 03:04:05.999999+05:30'::timestamptz",
        ),
        (
            "interval_day_to_second_minimum_precision",
            "interval day to second(0)",
            "'1 day 23:59:59'::interval day to second(0)",
        ),
        (
            "interval_day_to_second_maximum_precision",
            "interval day to second(6)",
            "'1 day 23:59:59.999999'::interval day to second(6)",
        ),
        (
            "interval_year_to_month_mask",
            "interval year to month",
            "'4 years 11 months'::interval year to month",
        ),
    ];
    let source_connector_id = format!("postgresql_{source_major}");
    CASES
        .iter()
        .map(|(name, declaration, expression)| LivePostgresqlField {
            name: (*name).into(),
            declaration: (*declaration).into(),
            expression: (*expression).into(),
            type_ids: type_qualification_evidence::source_native_type_ids(
                &source_connector_id,
                [(*declaration).to_owned()],
            ),
        })
        .collect()
}

fn assert_pg15_sink_parameter_boundary_recommendations(
    source_major: u16,
    fields: &[LivePostgresqlField],
    recommended_types: &BTreeMap<String, String>,
) {
    const EXPECTED: &[(&str, &str)] = &[
        ("numeric_minimum_precision", "numeric(1,0)"),
        ("numeric_scale_exceeds_precision", "numeric(3,5)"),
        ("numeric_max_precision", "numeric(1000,6)"),
        ("numeric_minimum_scale", "numeric(1000,-1000)"),
        ("numeric_maximum_scale", "numeric(3,1000)"),
        ("varchar_character_limit", "character varying(8)"),
        ("varchar_minimum_declared_length", "character varying(1)"),
        (
            "varchar_maximum_declared_length",
            "character varying(10485760)",
        ),
        ("bit_single_bit_with_padding", "text"),
        ("bit_exact_width", "text"),
        ("varbit_value_at_declared_limit", "text"),
        ("time_minimum_fractional_precision", "time(0)"),
        (
            "timetz_negative_offset_minimum_fractional_precision",
            "time(0) with time zone",
        ),
        ("time_max_fractional_precision", "time"),
        (
            "timetz_offset_max_fractional_precision",
            "time with time zone",
        ),
        ("timestamp_max_fractional_precision", "timestamp"),
        ("timestamptz_offset_max_fractional_precision", "timestamptz"),
        ("interval_day_to_second_minimum_precision", "interval"),
        ("interval_day_to_second_maximum_precision", "interval"),
        ("interval_year_to_month_mask", "interval"),
    ];
    for (field_name, expected_type) in EXPECTED {
        if fields.iter().any(|field| field.name == *field_name) {
            let expected_type = if expected_type == &"interval" && source_major >= 17 {
                "text"
            } else {
                expected_type
            };
            assert_eq!(
                recommended_types.get(*field_name).map(String::as_str),
                Some(expected_type),
                "PostgreSQL {source_major} to PostgreSQL 15 recommendation must retain the qualified parameter boundary for {field_name}"
            );
        }
    }
}

fn live_postgresql_type_dependency_oids(
    catalog: &postgresql_15::SourceTypeCatalog,
    root_oid: u32,
) -> Vec<u32> {
    let mut pending = vec![root_oid];
    let mut discovered = BTreeMap::<u32, ()>::new();
    while let Some(oid) = pending.pop() {
        if discovered.insert(oid, ()).is_some() {
            continue;
        }
        let definition = catalog
            .types
            .iter()
            .find(|definition| definition.oid == oid)
            .unwrap_or_else(|| panic!("source type dependency OID {oid} is missing from catalog"));
        match &definition.kind {
            postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. } => {
                pending.push(*base_oid)
            }
            postgresql_15::SourceTypeDefinitionKind::Composite { fields } => {
                pending.extend(fields.iter().map(|field| field.type_oid));
            }
            postgresql_15::SourceTypeDefinitionKind::Array { element_oid, .. } => {
                pending.push(*element_oid)
            }
            postgresql_15::SourceTypeDefinitionKind::Range { subtype_oid } => {
                pending.push(*subtype_oid)
            }
            postgresql_15::SourceTypeDefinitionKind::MultiRange { range_oid } => {
                pending.push(*range_oid)
            }
            postgresql_15::SourceTypeDefinitionKind::Pseudo
            | postgresql_15::SourceTypeDefinitionKind::Builtin { .. }
            | postgresql_15::SourceTypeDefinitionKind::Enum { .. }
            | postgresql_15::SourceTypeDefinitionKind::Extension { .. } => {}
        }
    }
    discovered.into_keys().collect()
}

#[derive(Debug, Default)]
struct LivePostgresqlValueTypeCoverage {
    values: BTreeSet<u32>,
    null_only: BTreeSet<u32>,
}

fn live_postgresql_value_type_coverage(
    catalog: &postgresql_15::SourceTypeCatalog,
    root_oid: u32,
    datum: &change_event::Datum,
) -> LivePostgresqlValueTypeCoverage {
    fn record(
        catalog: &postgresql_15::SourceTypeCatalog,
        coverage: &mut LivePostgresqlValueTypeCoverage,
        oid: u32,
        has_value: bool,
    ) {
        let Some(definition) = catalog
            .types
            .iter()
            .find(|definition| definition.oid == oid)
        else {
            return;
        };
        if matches!(
            definition.kind,
            postgresql_15::SourceTypeDefinitionKind::Pseudo
        ) {
            return;
        }
        if has_value {
            coverage.null_only.remove(&oid);
            coverage.values.insert(oid);
        } else if !coverage.values.contains(&oid) {
            coverage.null_only.insert(oid);
        }
    }

    fn visit(
        catalog: &postgresql_15::SourceTypeCatalog,
        oid: u32,
        value: &change_event::LogicalValue,
        coverage: &mut LivePostgresqlValueTypeCoverage,
    ) {
        let Some(definition) = catalog
            .types
            .iter()
            .find(|definition| definition.oid == oid)
        else {
            return;
        };
        if matches!(
            definition.kind,
            postgresql_15::SourceTypeDefinitionKind::Pseudo
        ) {
            return;
        }
        if matches!(value, change_event::LogicalValue::Null) {
            record(catalog, coverage, oid, false);
            if let postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. } =
                &definition.kind
            {
                visit(catalog, *base_oid, value, coverage);
            }
            return;
        }
        record(catalog, coverage, oid, true);
        match (&definition.kind, value) {
            (
                postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. },
                change_event::LogicalValue::Domain { value },
            ) => visit(catalog, *base_oid, value, coverage),
            (postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. }, value) => {
                visit(catalog, *base_oid, value, coverage)
            }
            (
                postgresql_15::SourceTypeDefinitionKind::Composite {
                    fields: type_fields,
                },
                change_event::LogicalValue::Struct { fields: values },
            ) => {
                for type_field in type_fields {
                    if let Some(value_field) = values
                        .iter()
                        .find(|value_field| value_field.name == type_field.name)
                    {
                        visit(catalog, type_field.type_oid, &value_field.value, coverage);
                    }
                }
            }
            (
                postgresql_15::SourceTypeDefinitionKind::Array { element_oid, .. },
                change_event::LogicalValue::Array { elements }
                | change_event::LogicalValue::ArrayWithMetadata { elements, .. },
            ) => {
                for element in elements {
                    visit(catalog, *element_oid, element, coverage);
                }
            }
            (
                postgresql_15::SourceTypeDefinitionKind::Range { subtype_oid },
                change_event::LogicalValue::Range { lower, upper, .. },
            ) => {
                if let Some(lower) = lower {
                    visit(catalog, *subtype_oid, lower, coverage);
                }
                if let Some(upper) = upper {
                    visit(catalog, *subtype_oid, upper, coverage);
                }
            }
            (
                postgresql_15::SourceTypeDefinitionKind::MultiRange { range_oid },
                change_event::LogicalValue::MultiRange { ranges },
            ) => {
                for range in ranges {
                    visit(catalog, *range_oid, range, coverage);
                }
            }
            _ => {}
        }
    }

    let mut coverage = LivePostgresqlValueTypeCoverage::default();
    match datum {
        change_event::Datum::Null => {
            let mut oid = root_oid;
            let mut visited = BTreeSet::new();
            while visited.insert(oid) {
                let Some(definition) = catalog.types.iter().find(|item| item.oid == oid) else {
                    break;
                };
                if matches!(
                    definition.kind,
                    postgresql_15::SourceTypeDefinitionKind::Pseudo
                ) {
                    break;
                }
                record(catalog, &mut coverage, oid, false);
                let postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. } =
                    &definition.kind
                else {
                    break;
                };
                oid = *base_oid;
            }
        }
        change_event::Datum::Value(value) => visit(catalog, root_oid, value, &mut coverage),
        // An envelope preserves one opaque value of its declared type. It
        // does not expose which recursive members were present in that value.
        change_event::Datum::SourceRepresentationEnvelope(_) => {
            record(catalog, &mut coverage, root_oid, true)
        }
        change_event::Datum::Unavailable | change_event::Datum::Unchanged => {}
    }
    coverage
}

fn live_postgresql_catalog_type_id(definition: &postgresql_15::SourceTypeDefinition) -> String {
    format!(
        "dynamic:postgresql.instance.{}.{}:{}",
        definition.schema, definition.name, definition.definition_digest
    )
}

#[test]
fn postgresql_recursive_value_type_coverage_tracks_nested_values_and_nulls() {
    use change_event::{Datum, LogicalValue, StructuredField};
    use postgresql_15::{SourceTypeCatalog, SourceTypeDefinition, SourceTypeField};

    let catalog = SourceTypeCatalog::new([
        SourceTypeDefinition::builtin(23, "pg_catalog", "int4"),
        SourceTypeDefinition::domain(
            80_001,
            "fixture",
            "positive_int",
            23,
            std::iter::empty::<String>(),
            false,
            None,
        ),
        SourceTypeDefinition::enum_type(80_002, "fixture", "mood", ["calm", "ready"]),
        SourceTypeDefinition::composite(
            80_003,
            "fixture",
            "person",
            [
                SourceTypeField {
                    name: "score".into(),
                    type_oid: 80_001,
                    nullable: true,
                },
                SourceTypeField {
                    name: "mood".into(),
                    type_oid: 80_002,
                    nullable: true,
                },
            ],
        ),
        SourceTypeDefinition::array(80_004, "fixture", "mood_array", 80_002),
    ]);

    let composite = Datum::Value(LogicalValue::Struct {
        fields: vec![
            StructuredField {
                name: "score".into(),
                value: LogicalValue::Domain {
                    value: Box::new(LogicalValue::Integer {
                        signed: true,
                        bits: 32,
                        value: "7".into(),
                    }),
                },
            },
            StructuredField {
                name: "mood".into(),
                value: LogicalValue::Null,
            },
        ],
    });
    let coverage = live_postgresql_value_type_coverage(&catalog, 80_003, &composite);
    assert_eq!(coverage.values, BTreeSet::from([23, 80_001, 80_003]));
    assert_eq!(coverage.null_only, BTreeSet::from([80_002]));

    let array = Datum::Value(LogicalValue::Array {
        elements: vec![LogicalValue::Null],
    });
    let coverage = live_postgresql_value_type_coverage(&catalog, 80_004, &array);
    assert_eq!(coverage.values, BTreeSet::from([80_004]));
    assert_eq!(coverage.null_only, BTreeSet::from([80_002]));

    let domain_null = live_postgresql_value_type_coverage(&catalog, 80_001, &Datum::Null);
    assert_eq!(domain_null.values, BTreeSet::new());
    assert_eq!(domain_null.null_only, BTreeSet::from([23, 80_001]));
}

fn live_postgresql_non_storable_reason(
    catalog: &postgresql_15::SourceTypeCatalog,
    root_oid: u32,
) -> Option<String> {
    fn visit(
        catalog: &postgresql_15::SourceTypeCatalog,
        oid: u32,
        visiting: &mut BTreeSet<u32>,
    ) -> Option<String> {
        if !visiting.insert(oid) {
            return None;
        }
        let Some(definition) = catalog
            .types
            .iter()
            .find(|definition| definition.oid == oid)
        else {
            visiting.remove(&oid);
            return Some(format!("references missing PostgreSQL type OID {oid}"));
        };
        let reason = match &definition.kind {
            postgresql_15::SourceTypeDefinitionKind::Pseudo => Some(format!(
                "depends on non-storable PostgreSQL pseudotype {}.{}",
                definition.schema, definition.name
            )),
            postgresql_15::SourceTypeDefinitionKind::Domain { base_oid, .. } => {
                visit(catalog, *base_oid, visiting).map(|reason| {
                    format!("domain {}.{} {reason}", definition.schema, definition.name)
                })
            }
            postgresql_15::SourceTypeDefinitionKind::Composite { fields } => {
                fields.iter().find_map(|field| {
                    visit(catalog, field.type_oid, visiting).map(|reason| {
                        format!(
                            "composite {}.{} field {} {reason}",
                            definition.schema, definition.name, field.name
                        )
                    })
                })
            }
            postgresql_15::SourceTypeDefinitionKind::Array { element_oid, .. } => {
                let element_is_pseudo = catalog.types.iter().any(|element| {
                    element.oid == *element_oid
                        && matches!(
                            element.kind,
                            postgresql_15::SourceTypeDefinitionKind::Pseudo
                        )
                });
                if element_is_pseudo {
                    Some(format!(
                        "array {}.{} has a non-storable pseudo-type element",
                        definition.schema, definition.name
                    ))
                } else {
                    visit(catalog, *element_oid, visiting)
                        .filter(|reason| reason.contains("non-storable PostgreSQL pseudotype"))
                        .map(|reason| {
                            format!(
                                "array {}.{} element {reason}",
                                definition.schema, definition.name
                            )
                        })
                }
            }
            postgresql_15::SourceTypeDefinitionKind::Range { subtype_oid } => {
                visit(catalog, *subtype_oid, visiting).map(|reason| {
                    format!("range {}.{} {reason}", definition.schema, definition.name)
                })
            }
            postgresql_15::SourceTypeDefinitionKind::MultiRange { range_oid } => {
                visit(catalog, *range_oid, visiting).map(|reason| {
                    format!(
                        "multirange {}.{} {reason}",
                        definition.schema, definition.name
                    )
                })
            }
            postgresql_15::SourceTypeDefinitionKind::Builtin { .. }
                if definition.schema == "pg_catalog"
                    && matches!(
                        definition.name.as_str(),
                        "pg_brin_bloom_summary" | "pg_brin_minmax_multi_summary"
                    ) =>
            {
                Some(format!(
                    "PostgreSQL internal BRIN summary {}.{} has no input/receive routine for row DML",
                    definition.schema, definition.name
                ))
            }
            postgresql_15::SourceTypeDefinitionKind::Builtin { .. }
            | postgresql_15::SourceTypeDefinitionKind::Enum { .. }
            | postgresql_15::SourceTypeDefinitionKind::Extension { .. } => None,
        };
        visiting.remove(&oid);
        reason
    }

    visit(catalog, root_oid, &mut BTreeSet::new())
}

#[test]
fn live_postgresql_non_storable_classifier_follows_pseudo_dependencies_through_arrays() {
    use postgresql_15::{
        SourceTypeCatalog, SourceTypeDefinition, SourceTypeDefinitionKind, SourceTypeField,
    };

    let catalog = SourceTypeCatalog::new([
        SourceTypeDefinition {
            oid: 1,
            schema: "pg_catalog".into(),
            name: "anyarray".into(),
            kind: SourceTypeDefinitionKind::Pseudo,
            collation: None,
            definition_digest: "pseudo".into(),
        },
        SourceTypeDefinition {
            oid: 2,
            schema: "pg_catalog".into(),
            name: "pg_statistic".into(),
            kind: SourceTypeDefinitionKind::Composite {
                fields: vec![SourceTypeField {
                    name: "stavalues1".into(),
                    type_oid: 1,
                    nullable: true,
                }],
            },
            collation: None,
            definition_digest: "composite".into(),
        },
        SourceTypeDefinition {
            oid: 3,
            schema: "pg_catalog".into(),
            name: "_pg_statistic".into(),
            kind: SourceTypeDefinitionKind::Array {
                element_oid: 2,
                delimiter: ',',
            },
            collation: None,
            definition_digest: "array".into(),
        },
        SourceTypeDefinition {
            oid: 4,
            schema: "pg_catalog".into(),
            name: "int4".into(),
            kind: SourceTypeDefinitionKind::Builtin {
                native_type: "integer".into(),
            },
            collation: None,
            definition_digest: "integer".into(),
        },
        SourceTypeDefinition {
            oid: 5,
            schema: "pg_catalog".into(),
            name: "_int4".into(),
            kind: SourceTypeDefinitionKind::Array {
                element_oid: 4,
                delimiter: ',',
            },
            collation: None,
            definition_digest: "integer-array".into(),
        },
    ]);

    let reason = live_postgresql_non_storable_reason(&catalog, 3)
        .expect("array of a pseudo-dependent composite cannot be a user table column");
    assert!(reason.contains("pg_statistic"));
    assert!(reason.contains("anyarray"));
    assert!(
        live_postgresql_non_storable_reason(&catalog, 5).is_none(),
        "arrays of ordinary storable types remain eligible"
    );
}

fn live_postgresql_catalog_class_id(
    definition: &postgresql_15::SourceTypeDefinition,
) -> &'static str {
    match &definition.kind {
        postgresql_15::SourceTypeDefinitionKind::Array { .. } => "postgresql.arrays",
        postgresql_15::SourceTypeDefinitionKind::Enum { .. } => "postgresql.enums",
        postgresql_15::SourceTypeDefinitionKind::Domain { .. } => "postgresql.domains",
        postgresql_15::SourceTypeDefinitionKind::Composite { .. } => "postgresql.composites",
        postgresql_15::SourceTypeDefinitionKind::Range { .. }
        | postgresql_15::SourceTypeDefinitionKind::MultiRange { .. } => "postgresql.ranges",
        postgresql_15::SourceTypeDefinitionKind::Extension { .. } => {
            "postgresql.extensions_and_custom_base_types"
        }
        postgresql_15::SourceTypeDefinitionKind::Builtin { .. }
            if definition.schema == "pg_catalog" =>
        {
            "postgresql.other_defined_catalog_types"
        }
        postgresql_15::SourceTypeDefinitionKind::Builtin { .. } => {
            "postgresql.user_defined_base_types"
        }
        postgresql_15::SourceTypeDefinitionKind::Pseudo => {
            panic!("pseudotypes cannot appear as stored type dependencies")
        }
    }
}

fn live_postgresql_catalog_declaration(
    catalog: &postgresql_15::SourceTypeCatalog,
    oid: u32,
) -> String {
    let definition = catalog
        .types
        .iter()
        .find(|definition| definition.oid == oid)
        .unwrap_or_else(|| panic!("source type OID {oid} is missing from catalog"));
    match &definition.kind {
        postgresql_15::SourceTypeDefinitionKind::Array { element_oid, .. } => {
            format!(
                "{}[]",
                live_postgresql_catalog_declaration(catalog, *element_oid)
            )
        }
        postgresql_15::SourceTypeDefinitionKind::Builtin { native_type }
            if definition.schema == "pg_catalog" =>
        {
            native_type.clone()
        }
        _ => format!(
            "\"{}\".\"{}\"",
            definition.schema.replace('"', "\"\""),
            definition.name.replace('"', "\"\"")
        ),
    }
}

fn live_postgresql_quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn live_postgresql_constraint_literals(expression: &str) -> Vec<String> {
    let characters = expression.chars().collect::<Vec<_>>();
    let mut literals = Vec::new();
    let mut index = 0;
    while index < characters.len() {
        if characters[index] != '\'' {
            index += 1;
            continue;
        }
        index += 1;
        let mut literal = String::new();
        while index < characters.len() {
            match characters[index] {
                '\'' if characters.get(index + 1) == Some(&'\'') => {
                    literal.push('\'');
                    index += 2;
                }
                '\'' => {
                    index += 1;
                    break;
                }
                character => {
                    literal.push(character);
                    index += 1;
                }
            }
        }
        if !literal.is_empty() {
            literals.push(literal);
        }
    }
    literals
}

fn live_postgresql_catalog_value_candidates(
    catalog: &postgresql_15::SourceTypeCatalog,
    oid: u32,
    builtin_values: &BTreeMap<i64, String>,
    visiting: &mut BTreeSet<u32>,
) -> Vec<String> {
    if !visiting.insert(oid) {
        return Vec::new();
    }
    let Some(definition) = catalog
        .types
        .iter()
        .find(|definition| definition.oid == oid)
    else {
        visiting.remove(&oid);
        return Vec::new();
    };
    let declaration = live_postgresql_catalog_declaration(catalog, oid);
    let mut candidates = match &definition.kind {
        postgresql_15::SourceTypeDefinitionKind::Builtin { .. } => builtin_values
            .get(&i64::from(oid))
            .cloned()
            .into_iter()
            .collect(),
        postgresql_15::SourceTypeDefinitionKind::Enum { labels } => labels
            .iter()
            .map(|label| format!("{}::{declaration}", live_postgresql_quote_literal(label)))
            .collect(),
        postgresql_15::SourceTypeDefinitionKind::Domain {
            base_oid,
            constraints,
            ..
        } => {
            let mut values = live_postgresql_catalog_value_candidates(
                catalog,
                *base_oid,
                builtin_values,
                visiting,
            )
            .into_iter()
            .map(|value| format!("({value})::{declaration}"))
            .collect::<Vec<_>>();
            for literal in constraints
                .iter()
                .flat_map(|constraint| live_postgresql_constraint_literals(constraint))
                .chain(
                    [
                        "1",
                        "0",
                        "-1",
                        "true",
                        "false",
                        "YES",
                        "NO",
                        "yes",
                        "no",
                        "sample",
                        "x",
                        "",
                        "2000-01-01",
                        "2000-01-01 00:00:00",
                        "{}",
                        "empty",
                    ]
                    .into_iter()
                    .map(str::to_owned),
                )
            {
                values.push(format!(
                    "{}::{declaration}",
                    live_postgresql_quote_literal(&literal)
                ));
            }
            values
        }
        _ => Vec::new(),
    };
    visiting.remove(&oid);
    let mut seen = BTreeSet::new();
    candidates.retain(|candidate| seen.insert(candidate.clone()));
    candidates
}

fn live_postgresql_type_ids(source_major: u16, field: &LivePostgresqlField) -> Vec<String> {
    let mut type_ids = type_qualification_evidence::source_native_type_ids(
        &format!("postgresql_{source_major}"),
        [field.declaration.clone()],
    );
    type_ids.extend(field.type_ids.iter().cloned());
    type_ids.sort();
    type_ids.dedup();
    assert!(
        !type_ids.is_empty(),
        "no native inventory id for PostgreSQL declaration {}",
        field.declaration
    );
    type_ids
}

fn postgresql_live_storage_mode(conversion_kind: Option<&str>) -> Result<&'static str, &str> {
    match conversion_kind {
        None => Ok("native_target_column"),
        Some("source_representation") => Ok("source_representation_blob_carrier"),
        Some("logical_value_json" | "recursive") => Ok("logical_value_json_carrier"),
        Some(
            "native_cast" | "binary" | "bit_string" | "spatial" | "enum" | "text" | "json"
            | "temporal",
        ) => Ok("native_target_column"),
        Some(unknown) => Err(unknown),
    }
}

#[test]
fn live_postgresql_type_ids_keep_static_and_catalog_bound_identities() {
    let exact_id = format!(
        "dynamic:postgresql.instance.pg_catalog.int8:{}",
        "a".repeat(64)
    );
    let field = LivePostgresqlField {
        name: "value".into(),
        declaration: "bigint".into(),
        expression: "1".into(),
        type_ids: vec![exact_id.clone()],
    };

    let type_ids = live_postgresql_type_ids(15, &field);

    assert!(type_ids.contains(&exact_id));
    assert!(type_ids.contains(&"postgresql.bigint".to_owned()));
}

#[test]
fn postgresql_live_storage_mode_distinguishes_native_and_both_carriers() {
    assert_eq!(
        postgresql_live_storage_mode(None),
        Ok("native_target_column")
    );
    assert_eq!(
        postgresql_live_storage_mode(Some("source_representation")),
        Ok("source_representation_blob_carrier")
    );
    assert_eq!(
        postgresql_live_storage_mode(Some("logical_value_json")),
        Ok("logical_value_json_carrier")
    );
    assert_eq!(
        postgresql_live_storage_mode(Some("recursive")),
        Ok("logical_value_json_carrier")
    );
    for conversion_kind in [
        "native_cast",
        "binary",
        "bit_string",
        "spatial",
        "enum",
        "text",
        "json",
        "temporal",
    ] {
        assert_eq!(
            postgresql_live_storage_mode(Some(conversion_kind)),
            Ok("native_target_column"),
            "known native conversion kind {conversion_kind} must keep the native storage class"
        );
    }
    assert_eq!(
        postgresql_live_storage_mode(Some("future_carrier")),
        Err("future_carrier")
    );
}

#[test]
fn live_postgresql_domain_fixture_candidates_decode_constraint_literals() {
    assert_eq!(
        live_postgresql_constraint_literals(
            "CHECK (((VALUE)::text = ANY (ARRAY['YES'::character varying, 'NO'::character varying])))"
        ),
        ["YES", "NO"]
    );
    assert_eq!(
        live_postgresql_constraint_literals("CHECK (VALUE <> 'it''s valid')"),
        ["it's valid"]
    );
    assert_eq!(live_postgresql_quote_literal("it's valid"), "'it''s valid'");
}

fn live_server_build_identity(
    connector: &crate::registry::ConnectorDescriptor,
    metadata: &crate::model::Metadata,
) -> change_event::ServerBuildIdentity {
    if let crate::model::Metadata::Postgresql(metadata) = metadata
        && let Some(build) = &metadata.server_build
    {
        return build.clone();
    }
    let server_version = match metadata {
        crate::model::Metadata::Mysql { server_version, .. } => server_version,
        crate::model::Metadata::Postgresql(metadata) => &metadata.server_version,
    };
    change_event::ServerBuildIdentity::new(
        connector.identity.kind,
        connector.identity.kind,
        connector.identity.version,
        server_version.clone(),
    )
}

fn live_web_postgresql_all_builtin_types(source_major: u16, sink: LiveTypeSink) {
    live_web_postgresql_all_builtin_types_with_mode(source_major, sink, false);
}

fn live_web_postgresql_all_builtin_types_with_mode(
    source_major: u16,
    sink: LiveTypeSink,
    preview_only: bool,
) {
    let mut created_postgis_for_fixture = false;
    let fields_per_table = match (sink, preview_only) {
        // Keep the PostgreSQL apply and checkpoint waits bounded even for
        // a catalog with hundreds of columns. A single wide table makes each
        // verification query slow down sharply with the column count, so
        // partition every PostgreSQL sink version at the same width.
        (LiveTypeSink::Postgresql(_), false) => Some(90),
        // InnoDB's inline row size limits the number of columns in a fixture.
        (LiveTypeSink::Mysql(_), _) | (_, true) => Some(180),
        _ => None,
    };
    if let Some(fields_per_table) = fields_per_table {
        for partition in 0.. {
            if !live_web_postgresql_all_types_partition(
                source_major,
                sink,
                false,
                Some((partition, fields_per_table)),
                preview_only,
                24,
                false,
                Duration::ZERO,
                &mut created_postgis_for_fixture,
            ) {
                break;
            }
        }
    } else {
        assert!(live_web_postgresql_all_types_partition(
            source_major,
            sink,
            false,
            None,
            preview_only,
            24,
            false,
            Duration::ZERO,
            &mut created_postgis_for_fixture,
        ));
    }
}

fn live_web_postgresql_dynamic_types(source_major: u16) {
    cleanup_live_postgresql_dynamic_type_schema(source_major);
    for sink in [
        LiveTypeSink::Mysql("5.7"),
        LiveTypeSink::Mysql("8.0"),
        LiveTypeSink::Mysql("8.4"),
        LiveTypeSink::Postgresql(15),
        LiveTypeSink::Postgresql(16),
        LiveTypeSink::Postgresql(17),
    ] {
        live_web_postgresql_all_types(source_major, sink, true);
    }
    cleanup_live_postgresql_dynamic_type_schema(source_major);
}

fn cleanup_live_postgresql_dynamic_type_schema(source_major: u16) {
    let prefix = if source_major == 15 {
        "PG_CDC".to_owned()
    } else {
        format!("PG_CDC{source_major}")
    };
    let env_value = |suffix: &str| std::env::var(format!("{prefix}_{suffix}")).unwrap();
    let schema = format!("cdc_web_types_pg{source_major}_qualification");
    let quoted_schema = format!("\"{}\"", schema.replace('"', "\"\""));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let options = PgConnectOptions::new()
        .host(&env_value("HOST"))
        .port(env_value("PORT").parse::<u16>().unwrap())
        .database("CDC_test")
        .username(&env_value("ADMIN_USER"))
        .password(&env_value("TEST_PASSWORD"))
        .ssl_mode(PgSslMode::Prefer);
    let mut connection = runtime
        .block_on(PgConnection::connect_with(&options))
        .unwrap();
    let extensions = runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT e.extname
                   FROM pg_catalog.pg_extension e
                   JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace
                  WHERE n.nspname=$1 AND e.extname IN ('citext','hstore')",
            )
            .bind(&schema)
            .fetch_all(&mut connection),
        )
        .unwrap();
    for extension in extensions {
        let quoted_extension = format!("\"{}\"", extension.replace('"', "\"\""));
        runtime
            .block_on(connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP EXTENSION IF EXISTS {quoted_extension} CASCADE"
            )))))
            .unwrap();
    }
    runtime
        .block_on(connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS {quoted_schema} CASCADE"
        )))))
        .unwrap();
}

fn live_drop_fixture_type_extensions(
    runtime: &tokio::runtime::Runtime,
    connection: &mut PgConnection,
    schema: &str,
) {
    let extensions = runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT extension.extname
                   FROM pg_catalog.pg_extension extension
                   JOIN pg_catalog.pg_namespace namespace ON namespace.oid=extension.extnamespace
                  WHERE namespace.nspname=$1
                    AND extension.extname IN ('citext','hstore','postgis')",
            )
            .bind(schema)
            .fetch_all(&mut *connection),
        )
        .unwrap();
    for extension in extensions {
        let quoted_extension = format!("\"{}\"", extension.replace('"', "\"\""));
        runtime
            .block_on(connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP EXTENSION IF EXISTS {quoted_extension} CASCADE"
            )))))
            .unwrap();
    }
}

fn live_web_postgresql_all_types(source_major: u16, sink: LiveTypeSink, dynamic_only: bool) {
    let mut created_postgis_for_fixture = false;
    assert!(live_web_postgresql_all_types_partition(
        source_major,
        sink,
        dynamic_only,
        None,
        false,
        24,
        false,
        Duration::ZERO,
        &mut created_postgis_for_fixture,
    ));
}

async fn pg15_durable_insert_outcome(
    target: &mut PgConnection,
    task_id: &str,
    plan: &postgresql_15::SqlTransaction,
) -> serde_json::Value {
    let expected = plan.v04_outcome_summary().expect("PG15 INSERT outcome");
    let statement_count = plan.statements().count();
    assert!(statement_count > 0);
    assert_eq!(plan.parameters().count(), statement_count);
    assert!(plan.parameters().all(|parameters| !parameters.is_empty()));
    let (summary, rows, transactions): (String, i64, i64) = sqlx::query_as(
        "SELECT outcome.summary::text, checkpoint.applied_rows, checkpoint.applied_transactions
               FROM cdc.log_info AS checkpoint
               JOIN cdc.conversion_outcome AS outcome ON outcome.task_id=checkpoint.task_id
                AND outcome.source_transaction_id=checkpoint.last_transaction_id
              WHERE checkpoint.task_id=$1 AND outcome.source_transaction_id=$2",
    )
    .bind(task_id)
    .bind(plan.source_transaction_id())
    .fetch_one(target)
    .await
    .expect("PG15 checkpoint must reference the committed INSERT outcome");
    assert_eq!(rows, i64::try_from(statement_count).unwrap());
    assert_eq!(transactions, 1);
    let stored = serde_json::from_str(&summary).expect("valid PG15 INSERT outcome");
    let expected = serde_json::to_value(expected).unwrap();
    if !change_event::v04_outcome_identity_matches(&expected, &stored) {
        let mismatched_sections = expected
            .as_object()
            .unwrap()
            .iter()
            .filter_map(|(key, value)| {
                let element = serde_json::json!({(key): value});
                (!change_event::v04_outcome_identity_matches(&element, &stored)).then_some(key)
            })
            .collect::<Vec<_>>();
        panic!("PG15 checkpoint outcome differs from the audited plan in {mismatched_sections:?}");
    }
    stored
}

fn record_pg15_insert_evidence(
    runtime: &tokio::runtime::Runtime,
    target: &mut PgConnection,
    task_id: &str,
    plan: &postgresql_15::SqlTransaction,
    captured: &change_event::V04Transaction,
    verified_catalog_fields: &BTreeMap<(usize, &str), &str>,
    recommended_types: &BTreeMap<String, String>,
    fixture_declarations: &BTreeMap<&str, &str>,
) {
    let stored = runtime.block_on(pg15_durable_insert_outcome(target, task_id, plan));
    let definition = &captured.definitions()[0];
    let (source_id, suite_id) = match definition.source.kind.as_str() {
        "mysql" => {
            let version = definition
                .source
                .version
                .split('.')
                .take(2)
                .collect::<Vec<_>>();
            let source_id = format!("mysql_{}", version.join("_"));
            let suite_id = format!("web_ui.{source_id}_all_native_types_to_postgresql_15_v04");
            (source_id, suite_id)
        }
        "postgresql" => {
            let major = definition.source.version.split('.').next().unwrap();
            let source_id = format!("postgresql_{major}");
            let suite_id = format!("web_ui.{source_id}_dynamic_types_to_postgresql_15_v04");
            (source_id, suite_id)
        }
        kind => panic!("unexpected PG15 source kind {kind}"),
    };
    let transaction = captured.transaction().transaction();
    let cursor = format!(
        "{}={}",
        transaction.commit_cursor.format, transaction.commit_cursor.value
    );
    let stored_fields: Vec<change_event::ConversionFieldOutcome> =
        serde_json::from_value(stored["fields"].clone()).expect("durable PG15 fields");
    let mut evidence = Vec::new();
    for (index, change) in transaction.changes.iter().enumerate() {
        for field in change.after.iter().flatten() {
            let Some(type_id) = verified_catalog_fields.get(&(index, field.name.as_str())) else {
                continue;
            };
            let column = definition
                .columns
                .iter()
                .find(|column| column.name == field.name)
                .expect("captured column is in the source definition");
            assert!(
                type_qualification_evidence::source_type_declaration_bindings(
                    &source_id, type_id, definition,
                )
                .iter()
                .any(|binding| binding["column_name"] == column.name),
                "PG15 catalog receipt cannot bind column {} ({}) to {type_id}",
                column.name,
                column.native_type,
            );
            let field_outcome = stored_fields
                .iter()
                .find(|entry| {
                    entry.column == field.name
                        && entry
                            .statement_diagnostics
                            .iter()
                            .any(|diagnostic| diagnostic.statement_index == index)
                })
                .expect("durable PG15 result for the captured statement and column");
            use change_event::{ConversionFieldResult, ConversionRepresentationClass};
            let target_storage_mode = match field_outcome.representation {
                ConversionRepresentationClass::Native => "NATIVE",
                ConversionRepresentationClass::LogicalCarrier => "COMMON_VALUE_CARRIER",
                ConversionRepresentationClass::SourceRepresentationCarrier => {
                    "SOURCE_REPRESENTATION_CARRIER"
                }
            };
            let is_null = matches!(field.datum, change_event::Datum::Null);
            let (outcome, external_readback_result) = match (is_null, field_outcome.result) {
                (
                    false,
                    ConversionFieldResult::NativeEquivalent
                    | ConversionFieldResult::LogicalCarrierVerified,
                ) => ("VALUE_PRESERVED", None),
                (false, ConversionFieldResult::NativeUnverified) => {
                    ("VALUE_PRESERVED", Some("NATIVE_EQUIVALENT"))
                }
                (false, ConversionFieldResult::SourceRepresentationVerified) => {
                    ("SOURCE_REPRESENTATION_PRESERVED", None)
                }
                (true, ConversionFieldResult::SqlNullVerified) => ("NULL_PRESERVED", None),
                (is_null, result) => {
                    panic!("unexpected PG15 catalog field result {result:?} for SQL NULL={is_null}")
                }
            };
            evidence.push(type_qualification_evidence::V04SinkColumnEvidence {
                type_id: (*type_id).into(),
                column: column.name.clone(),
                source_declaration: column.native_type.clone(),
                parameter_axes: pg15_parameter_axes_for_column(&source_id, &column.name),
                source_definition_fingerprint: definition.fingerprint.clone(),
                target_column_fingerprint: stored["target_column_fingerprint"]
                    .as_str()
                    .unwrap()
                    .into(),
                target_probe_digest: stored["target_probe_digest"].as_str().unwrap().into(),
                source_transaction_id: transaction.id.clone(),
                source_commit_cursor: cursor.clone(),
                sink_rule_version: stored["rule_version"].as_str().unwrap().into(),
                target_recommendation: recommended_types[&column.name].clone(),
                target_storage_mode: target_storage_mode.into(),
                target_field_outcome: serde_json::to_value(field_outcome).unwrap(),
                external_readback_result: external_readback_result.map(str::to_owned),
                outcome: outcome.into(),
            });
        }
    }
    assert_eq!(evidence.len(), verified_catalog_fields.len());
    if !evidence.is_empty() {
        type_qualification_evidence::record_v04_catalog_sink_evidence(
            &source_id,
            "postgresql_15",
            &suite_id,
            evidence,
            definition,
            fixture_declarations,
        )
        .unwrap();
    }
}

fn assert_pg15_offline_insert_plan(
    store: &Store,
    admin_id: i64,
    task: &crate::tasks::ReplicationTask,
    insert: &change_event::V04Transaction,
    target_probes: &BTreeMap<String, change_event::TargetCapabilityProbe>,
) -> postgresql_15::SqlTransaction {
    use crate::{catalog::EndpointRole, registry::V04SqlPlan};
    let [mapping] = task.mappings.as_slice() else {
        panic!("expected one PG15 qualification table mapping");
    };
    let [definition] = insert.definitions() else {
        panic!("expected one Source definition for the fixture INSERT");
    };
    let live = store
        .plan_v04_batch_for_task(admin_id, task, insert)
        .expect("PG15 captured transaction runtime assessment")
        .expect("PG15 captured transaction has a target route");
    let V04SqlPlan::Postgresql15(live) = live else {
        panic!("expected a PostgreSQL 15 SQL plan");
    };
    let saved_target = change_event::V04TargetTableProbeSet {
        binding: change_event::V04TargetNameBinding {
            source_definition_fingerprint: definition.fingerprint.clone(),
            target_database: Some(task.sink_database.clone()),
            target_schema: mapping.sink_schema.clone(),
            target_table: mapping.sink_table.clone(),
        },
        probes: mapping
            .columns
            .iter()
            .map(|column| target_probes[column].clone())
            .collect(),
    };
    let saved_target = serde_json::from_slice(&serde_json::to_vec(&saved_target).unwrap()).unwrap();
    let offline = store
        .connector(&task.sink_id, EndpointRole::Sink)
        .unwrap()
        .plan_v04_route(insert, &task.mappings, &[saved_target])
        .expect("replay captured transaction with saved PG15 target probes")
        .expect("offline transaction has a PG15 target route");
    let V04SqlPlan::Postgresql15(offline) = offline else {
        panic!("expected a PostgreSQL 15 offline SQL plan");
    };
    assert_pg15_offline_sql_and_parameters(&offline, &live);
    live
}

fn assert_pg15_offline_sql_and_parameters(
    offline: &postgresql_15::SqlTransaction,
    live: &postgresql_15::SqlTransaction,
) {
    assert!(offline.statements().eq(live.statements()));
    assert_eq!(
        serde_json::to_value(offline.v04_outcome_summary()).unwrap(),
        serde_json::to_value(live.v04_outcome_summary()).unwrap()
    );
    assert!(
        offline
            .parameters()
            .map(<[_]>::len)
            .eq(live.parameters().map(<[_]>::len))
    );
    for ((sql, offline_parameters), live_parameters) in offline
        .statements()
        .zip(offline.parameters())
        .zip(live.parameters())
    {
        assert!(!offline_parameters.is_empty());
        let positions = sql
            .match_indices('$')
            .filter_map(|(offset, _)| {
                sql[offset + 1..]
                    .split(|ch: char| !ch.is_ascii_digit())
                    .next()
            })
            .filter_map(|position| position.parse::<usize>().ok())
            .collect::<BTreeSet<_>>();
        assert_eq!(positions, (1..=offline_parameters.len()).collect());
        for (offline, live) in offline_parameters.iter().zip(live_parameters) {
            use postgresql_15::Parameter;
            let matched = match (offline, live) {
                (Parameter::Float32(left), Parameter::Float32(right)) => {
                    left.to_bits() == right.to_bits()
                }
                (Parameter::Float64(left), Parameter::Float64(right)) => {
                    left.to_bits() == right.to_bits()
                }
                (left, right) => left == right,
            };
            assert!(matched, "offline parameter differs from the live plan");
        }
    }
}

fn live_web_postgresql_all_types_partition(
    source_major: u16,
    sink: LiveTypeSink,
    dynamic_only: bool,
    field_partition: Option<(usize, usize)>,
    preview_only: bool,
    field_batch_size: usize,
    inject_source_disconnect: bool,
    recovery_idle_delay: Duration,
    created_postgis_for_fixture: &mut bool,
) -> bool {
    live_web_postgresql_all_types_partition_with_selected_fields(
        source_major,
        sink,
        dynamic_only,
        field_partition,
        preview_only,
        field_batch_size,
        inject_source_disconnect,
        recovery_idle_delay,
        created_postgis_for_fixture,
        None,
    )
}

fn live_web_postgresql_all_types_partition_with_selected_fields(
    source_major: u16,
    sink: LiveTypeSink,
    dynamic_only: bool,
    field_partition: Option<(usize, usize)>,
    preview_only: bool,
    field_batch_size: usize,
    inject_source_disconnect: bool,
    recovery_idle_delay: Duration,
    created_postgis_for_fixture: &mut bool,
    selected_field_names: Option<&BTreeSet<String>>,
) -> bool {
    let qualification_started_at = Instant::now();
    use crate::catalog::EndpointRole;
    use sha2::{Digest, Sha256};

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("web_pg{source_major}_types_{nonce}");
    let escaped_enum_fixture = field_partition == Some((152, 1));
    let type_schema = if escaped_enum_fixture {
        format!("cdc_web_types_pg{source_major}_enum_regression")
    } else if dynamic_only {
        format!("cdc_web_types_pg{source_major}_qualification")
    } else {
        // Reuse one identity across bounded table partitions. The exact type
        // definition digest is schema-bound, so nonce-scoped schemas made
        // every partition invent new catalog identities that had no matching
        // source/sink/Web receipt in the other partitions.
        format!("cdc_web_types_pg{source_major}_builtin_qualification")
    };
    let preserve_type_schema = !dynamic_only && field_partition.is_some() && !escaped_enum_fixture;
    let quoted_type_schema = format!("\"{}\"", type_schema.replace('"', "\"\""));
    let source_prefix = if source_major == 15 {
        "PG_CDC".to_owned()
    } else {
        format!("PG_CDC{source_major}")
    };
    let source_env = |suffix: &str| std::env::var(format!("{source_prefix}_{suffix}")).unwrap();
    let source_host = source_env("HOST");
    let source_port = source_env("PORT").parse::<u16>().unwrap();
    let source_password = source_env("TEST_PASSWORD");
    let source_admin = source_env("ADMIN_USER");
    let source_reader = source_env("READER_USER");
    let source_writer = source_env("WRITER_USER");
    let source_publication = format!("cdc_pg{source_major}_v04");
    let pg_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let source_options = PgConnectOptions::new()
        .host(&source_host)
        .port(source_port)
        .database("CDC_test")
        .username(&source_admin)
        .password(&source_password)
        .ssl_mode(PgSslMode::Prefer);
    let mut source_admin_connection = pg_runtime
        .block_on(PgConnection::connect_with(&source_options))
        .unwrap();
    pg_runtime
        .block_on(
            source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DO $cleanup$ DECLARE stale record; BEGIN
                   FOR stale IN SELECT c.oid::regclass AS relation
                    FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname='CDC_test'
                      AND c.relname ~ '^web_pg{source_major}_types_[0-9]+(_mcv_source)?$'
                      AND c.relkind='r'
                   LOOP EXECUTE format('DROP TABLE IF EXISTS %s CASCADE', stale.relation); END LOOP;
                 END $cleanup$"
            )))),
        )
        .unwrap();
    let stale_slots = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT slot_name FROM pg_catalog.pg_replication_slots
                 WHERE database=current_database() AND slot_name LIKE 'cdc_web_%' AND NOT active",
            )
            .fetch_all(&mut source_admin_connection),
        )
        .unwrap();
    for stale_slot in stale_slots {
        pg_runtime
            .block_on(
                sqlx::query("SELECT pg_drop_replication_slot($1)")
                    .bind(stale_slot)
                    .execute(&mut source_admin_connection),
            )
            .unwrap();
    }

    // Recover only fixture-owned schemas left by a prior interrupted run.
    // Their citext/hstore extensions are created by this fixture inside those
    // schemas, so removing them cannot affect shared or application extensions.
    let clean_shared_schema = match field_partition {
        Some((index, _)) if preserve_type_schema => index == 0,
        _ => true,
    };
    let stale_test_schema_pattern = if escaped_enum_fixture {
        format!("^cdc_web_types_pg{source_major}_enum_regression$")
    } else if clean_shared_schema {
        format!("^cdc_web_types_pg{source_major}_([0-9]+|builtin_qualification)$")
    } else {
        format!("^cdc_web_types_pg{source_major}_[0-9]+$")
    };
    let stale_test_extensions = pg_runtime
        .block_on(
            sqlx::query_as::<_, (String, String)>(
                "SELECT e.extname, n.nspname
                   FROM pg_catalog.pg_extension e
                   JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace
                  WHERE n.nspname ~ $1 AND e.extname IN ('citext','hstore')",
            )
            .bind(&stale_test_schema_pattern)
            .fetch_all(&mut source_admin_connection),
        )
        .unwrap();
    for (extension, _) in stale_test_extensions {
        let quoted_extension = format!("\"{}\"", extension.replace('"', "\"\""));
        pg_runtime
            .block_on(
                source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP EXTENSION IF EXISTS {quoted_extension} CASCADE"
                )))),
            )
            .unwrap();
    }
    let stale_test_schemas = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1",
            )
            .bind(&stale_test_schema_pattern)
            .fetch_all(&mut source_admin_connection),
        )
        .unwrap();
    for stale_schema in stale_test_schemas {
        let quoted_schema = format!("\"{}\"", stale_schema.replace('"', "\"\""));
        pg_runtime
            .block_on(
                source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP SCHEMA IF EXISTS {quoted_schema} CASCADE"
                )))),
            )
            .unwrap();
    }

    let enum_extra_label = if escaped_enum_fixture {
        r",E'slash\\label'"
    } else {
        ""
    };
    pg_runtime.block_on(async {
        source_admin_connection
            .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE SCHEMA IF NOT EXISTS {quoted_type_schema};
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_mood') THEN
                     CREATE TYPE {quoted_type_schema}.web_mood AS ENUM ('calm','ready'{enum_extra_label});
                   END IF;
                 END $qual$;
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_int4_base') THEN
                     EXECUTE 'CREATE TYPE {quoted_type_schema}.web_int4_base';
                     EXECUTE 'CREATE FUNCTION {quoted_type_schema}.web_int4_base_in(cstring) RETURNS {quoted_type_schema}.web_int4_base AS ''int4in'' LANGUAGE internal IMMUTABLE STRICT';
                     EXECUTE 'CREATE FUNCTION {quoted_type_schema}.web_int4_base_out({quoted_type_schema}.web_int4_base) RETURNS cstring AS ''int4out'' LANGUAGE internal IMMUTABLE STRICT';
                     EXECUTE 'CREATE FUNCTION {quoted_type_schema}.web_int4_base_recv(internal) RETURNS {quoted_type_schema}.web_int4_base AS ''int4recv'' LANGUAGE internal IMMUTABLE STRICT';
                     EXECUTE 'CREATE FUNCTION {quoted_type_schema}.web_int4_base_send({quoted_type_schema}.web_int4_base) RETURNS bytea AS ''int4send'' LANGUAGE internal IMMUTABLE STRICT';
                     EXECUTE 'CREATE TYPE {quoted_type_schema}.web_int4_base (INPUT = {quoted_type_schema}.web_int4_base_in, OUTPUT = {quoted_type_schema}.web_int4_base_out, RECEIVE = {quoted_type_schema}.web_int4_base_recv, SEND = {quoted_type_schema}.web_int4_base_send, INTERNALLENGTH = 4, PASSEDBYVALUE, ALIGNMENT = int4)';
                   END IF;
                 END $qual$;
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_positive') THEN
                     CREATE DOMAIN {quoted_type_schema}.web_positive AS integer CHECK (VALUE > 0);
                   END IF;
                 END $qual$;
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_address') THEN
                     CREATE TYPE {quoted_type_schema}.web_address AS (street text, unit integer, note text);
                   END IF;
                 END $qual$;
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_person') THEN
                     CREATE TYPE {quoted_type_schema}.web_person AS (name text, address {quoted_type_schema}.web_address, score {quoted_type_schema}.web_positive);
                   END IF;
                 END $qual$;
                 DO $qual$ BEGIN
                   IF NOT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid=t.typnamespace WHERE n.nspname='{type_schema}' AND t.typname='web_intspan') THEN
                     CREATE TYPE {quoted_type_schema}.web_intspan AS RANGE (SUBTYPE = integer);
                   END IF;
                 END $qual$;"
            ))))
            .await
            .unwrap();
    });
    let mcv_source_table = format!("{table}_mcv_source");
    let mcv_statistics_name = format!("{table}_mcv_stats");
    let mcv_expression = if dynamic_only {
        pg_runtime
            .block_on(async {
                source_admin_connection
                    .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
                         CREATE TABLE \"CDC_test\".\"{mcv_source_table}\" (correlation_key integer NOT NULL, bucket text NOT NULL);
                         INSERT INTO \"CDC_test\".\"{mcv_source_table}\" (correlation_key,bucket)
                           SELECT CASE WHEN sample.i % 2 = 0 THEN 1 ELSE 2 END,
                                  CASE WHEN sample.i % 2 = 0 THEN 'even' ELSE 'odd' END
                             FROM generate_series(1,1000) AS sample(i);
                         CREATE STATISTICS \"CDC_test\".\"{mcv_statistics_name}\" (mcv)
                           ON correlation_key,bucket FROM \"CDC_test\".\"{mcv_source_table}\";
                         ANALYZE \"CDC_test\".\"{mcv_source_table}\";"
                    ))))
                    .await
            })
            .unwrap();
        let has_mcv_value = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (
                       SELECT 1
                         FROM pg_catalog.pg_statistic_ext_data data
                         JOIN pg_catalog.pg_statistic_ext stats ON stats.oid=data.stxoid
                         JOIN pg_catalog.pg_namespace namespace ON namespace.oid=stats.stxnamespace
                        WHERE namespace.nspname='CDC_test'
                          AND stats.stxname=$1
                          AND data.stxdmcv IS NOT NULL
                     )",
                )
                .bind(&mcv_statistics_name)
                .fetch_one(&mut source_admin_connection),
            )
            .unwrap();
        assert!(
            has_mcv_value,
            "PostgreSQL {source_major} did not produce pg_mcv_list data for the live fixture"
        );
        Some(format!(
            "(SELECT data.stxdmcv
                FROM pg_catalog.pg_statistic_ext_data data
                JOIN pg_catalog.pg_statistic_ext stats ON stats.oid=data.stxoid
                JOIN pg_catalog.pg_namespace namespace ON namespace.oid=stats.stxnamespace
               WHERE namespace.nspname='CDC_test'
                 AND stats.stxname='{mcv_statistics_name}')"
        ))
    } else {
        None
    };
    let mut fields = BUILTINS
        .iter()
        .map(|case| LivePostgresqlField {
            name: case.name.to_owned(),
            declaration: case.declaration.to_owned(),
            expression: case.expression.to_owned(),
            type_ids: type_qualification_evidence::source_native_type_ids(
                &format!("postgresql_{source_major}"),
                [case.declaration.to_owned()],
            ),
        })
        .collect::<Vec<_>>();
    let mut builtin_element_expressions = BTreeMap::<i64, String>::new();
    // Resolve the static builtin expressions in batches instead of paying one
    // network round trip per declaration on remote test instances.
    for (chunk_start, chunk) in BUILTINS.chunks(32).enumerate() {
        let chunk_start = chunk_start * 32;
        let samples = chunk
            .iter()
            .enumerate()
            .map(|(offset, case)| {
                (
                    chunk_start + offset,
                    format!("({})::{}", case.expression, case.declaration),
                )
            })
            .collect::<Vec<_>>();
        let values = samples
            .iter()
            .map(|(index, typed_expression)| {
                format!("({index}::bigint, pg_catalog.pg_typeof({typed_expression})::oid::bigint)")
            })
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT sample.index::bigint AS index, sample.oid::bigint AS oid
               FROM (VALUES {values}) AS sample(index, oid)
              ORDER BY sample.index"
        );
        match pg_runtime
            .block_on(sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&mut source_admin_connection))
        {
            Ok(rows) => {
                for row in rows {
                    let index: i64 = row.try_get("index").unwrap();
                    let oid: i64 = row.try_get("oid").unwrap();
                    let relative = (index as usize)
                        .checked_sub(chunk_start)
                        .expect("batched builtin index belongs to the current chunk");
                    let (_, typed_expression) = &samples[relative];
                    builtin_element_expressions
                        .entry(oid)
                        .or_insert_with(|| typed_expression.clone());
                }
            }
            Err(_) => {
                // Keep the original per-expression error tolerance when a
                // batch contains an expression PostgreSQL cannot evaluate.
                for case in chunk {
                    let typed_expression = format!("({})::{}", case.expression, case.declaration);
                    let sql =
                        format!("SELECT pg_catalog.pg_typeof({typed_expression})::oid::bigint");
                    match pg_runtime.block_on(
                        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                            .fetch_one(&mut source_admin_connection),
                    ) {
                        Ok(oid) => {
                            builtin_element_expressions
                                .entry(oid)
                                .or_insert(typed_expression);
                        }
                        Err(sqlx::Error::Database(_)) => {}
                        Err(error) => {
                            panic!("could not resolve PostgreSQL fixture expression: {error}")
                        }
                    }
                }
            }
        }
    }
    let catalog_array_rows = pg_runtime
        .block_on(
            sqlx::query(
                "SELECT pg_catalog.format_type(array_type.oid, -1) AS declaration,
                        element_type.oid::bigint AS element_oid,
                        pg_catalog.format_type(element_type.oid, NULL) AS element_declaration,
                        element_type.typname AS element_name
                   FROM pg_catalog.pg_type element_type
                   JOIN pg_catalog.pg_namespace namespace ON namespace.oid=element_type.typnamespace
                   JOIN pg_catalog.pg_type array_type ON array_type.oid=element_type.typarray
                  WHERE namespace.nspname='pg_catalog'
                    AND element_type.typtype IN ('b','d','e','r','m')
                    AND element_type.typisdefined
                    AND array_type.typtype='b'
                    AND array_type.typisdefined
                    AND array_type.typelem=element_type.oid
                  ORDER BY array_type.oid",
            )
            .fetch_all(&mut source_admin_connection),
        )
        .unwrap();
    for (index, row) in catalog_array_rows.iter().enumerate() {
        let declaration: String = row.try_get("declaration").unwrap();
        let element_oid: i64 = row.try_get("element_oid").unwrap();
        let element_declaration: String = row.try_get("element_declaration").unwrap();
        let element_name: String = row.try_get("element_name").unwrap();
        let expression = if let Some(element_expression) =
            builtin_element_expressions.get(&element_oid)
        {
            format!("ARRAY[({element_expression})::{element_declaration}]::{declaration}")
        } else if element_name == "gtsvector" {
            // PostgreSQL's internal GiST text-search vector has no public
            // input function. Its array type is storable, so qualify framing
            // and NULL-element presence without inventing a value.
            format!("ARRAY[NULL]::{declaration}")
        } else {
            panic!(
                "PostgreSQL {source_major} catalog array {declaration} has no live sample for element {element_declaration} ({element_name}, OID {element_oid})"
            );
        };
        fields.push(LivePostgresqlField {
            name: format!("array_{index:03}"),
            expression,
            declaration,
            type_ids: vec!["dynamic:postgresql.arrays".into()],
        });
    }
    let dynamic_type_cases = [
        (
            "dynamic_enum",
            format!("{quoted_type_schema}.web_mood"),
            format!(
                "{}::{quoted_type_schema}.web_mood",
                if escaped_enum_fixture {
                    r"E'slash\\label'"
                } else {
                    "'ready'"
                }
            ),
            "postgresql.enums",
        ),
        (
            "dynamic_domain",
            format!("{quoted_type_schema}.web_positive"),
            format!("27::{quoted_type_schema}.web_positive"),
            "postgresql.domains",
        ),
        (
            "dynamic_user_base",
            format!("{quoted_type_schema}.web_int4_base"),
            format!("'27'::{quoted_type_schema}.web_int4_base"),
            "postgresql.user_defined_base_types",
        ),
        (
            "dynamic_composite",
            format!("{quoted_type_schema}.web_person"),
            format!(
                "ROW('Ada', ROW('Main Street', 7, NULL)::{quoted_type_schema}.web_address, 27)::{quoted_type_schema}.web_person"
            ),
            "postgresql.composites",
        ),
        (
            "dynamic_address",
            format!("{quoted_type_schema}.web_address"),
            format!("ROW('Main Street', 7, 'Unit 2')::{quoted_type_schema}.web_address"),
            "postgresql.composites",
        ),
        (
            "dynamic_composite_array",
            format!("{quoted_type_schema}.web_person[]"),
            format!(
                "ARRAY[ROW('Grace', ROW('Compiler Road', 3, 'Apt 2')::{quoted_type_schema}.web_address, 31)::{quoted_type_schema}.web_person, NULL]::{quoted_type_schema}.web_person[]"
            ),
            "postgresql.arrays",
        ),
        (
            "dynamic_range",
            format!("{quoted_type_schema}.web_intspan"),
            format!("'[1,8)'::{quoted_type_schema}.web_intspan"),
            "postgresql.ranges",
        ),
        (
            "dynamic_multirange",
            format!("{quoted_type_schema}.web_intspan_multirange"),
            format!("'{{[1,3),[5,8)}}'::{quoted_type_schema}.web_intspan_multirange"),
            "postgresql.ranges",
        ),
    ];
    for (name, declaration, expression, class) in dynamic_type_cases {
        fields.push(LivePostgresqlField {
            name: name.into(),
            declaration,
            expression,
            type_ids: vec![format!("dynamic:{class}")],
        });
    }
    if let Some(expression) = mcv_expression {
        fields.push(LivePostgresqlField {
            name: "dynamic_pg_mcv_list".into(),
            declaration: "pg_catalog.pg_mcv_list".into(),
            expression,
            type_ids: vec!["dynamic:postgresql.other_defined_catalog_types".into()],
        });
    }
    fields.push(LivePostgresqlField {
        name: "catalog_internal".into(),
        declaration: "pg_catalog.pg_node_tree".into(),
        expression: "(SELECT ev_action FROM pg_catalog.pg_rewrite ORDER BY oid LIMIT 1)".into(),
        type_ids: vec!["dynamic:postgresql.other_defined_catalog_types".into()],
    });

    let mut hstore_schema = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='hstore'",
            )
            .fetch_optional(&mut source_admin_connection),
        )
        .unwrap();
    if hstore_schema.is_none() {
        let available = pg_runtime
            .block_on(sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name='hstore')",
            ).fetch_one(&mut source_admin_connection))
            .unwrap();
        if available {
            pg_runtime
                .block_on(async {
                    source_admin_connection
                        .execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "CREATE EXTENSION hstore SCHEMA {quoted_type_schema}"
                        ))))
                        .await
                })
                .unwrap();
            hstore_schema = Some(type_schema.clone());
        }
    }
    if let Some(extension_schema) = &hstore_schema {
        let quoted_extension_schema = format!("\"{}\"", extension_schema.replace('"', "\"\""));
        fields.push(LivePostgresqlField {
            name: "dynamic_hstore".into(),
            declaration: format!("{quoted_extension_schema}.hstore"),
            expression: format!(
                "'\"author\"=>\"Ada\", \"nullable\"=>NULL'::{quoted_extension_schema}.hstore"
            ),
            type_ids: vec![
                "dynamic:postgresql.extensions_and_custom_base_types".into(),
                "dynamic:postgresql.user_defined_base_types".into(),
            ],
        });
    }
    let mut postgis_schema = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'",
            )
            .fetch_optional(&mut source_admin_connection),
        )
        .unwrap();
    if postgis_schema.is_none() {
        let available = pg_runtime
            .block_on(sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name='postgis')",
            ).fetch_one(&mut source_admin_connection))
            .unwrap();
        if available {
            pg_runtime
                .block_on(
                    sqlx::query("CREATE EXTENSION postgis").execute(&mut source_admin_connection),
                )
                .unwrap();
            *created_postgis_for_fixture = true;
            postgis_schema = pg_runtime
                .block_on(
                    sqlx::query_scalar::<_, String>(
                        "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'",
                    )
                    .fetch_optional(&mut source_admin_connection),
                )
                .unwrap();
        }
    }
    if let Some(extension_schema) = &postgis_schema {
        let quoted_extension_schema = format!("\"{}\"", extension_schema.replace('"', "\"\""));
        fields.push(LivePostgresqlField {
            name: "dynamic_postgis_geometry".into(),
            declaration: format!("{quoted_extension_schema}.geometry"),
            expression: format!(
                "{quoted_extension_schema}.st_geomfromewkt('SRID=4326;POINT(1 2)')"
            ),
            type_ids: vec!["dynamic:postgresql.extensions_and_custom_base_types".into()],
        });
        fields.push(LivePostgresqlField {
            name: "dynamic_postgis_geography".into(),
            declaration: format!("{quoted_extension_schema}.geography"),
            expression: format!("'SRID=4326;POINT(3 4)'::{quoted_extension_schema}.geography"),
            type_ids: vec!["dynamic:postgresql.extensions_and_custom_base_types".into()],
        });
    }
    let mut citext_schema = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, String>(
                "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='citext'",
            )
            .fetch_optional(&mut source_admin_connection),
        )
        .unwrap();
    if citext_schema.is_none() {
        let available = pg_runtime
            .block_on(sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name='citext')",
            ).fetch_one(&mut source_admin_connection))
            .unwrap();
        if available {
            pg_runtime
                .block_on(
                    source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                        "CREATE EXTENSION citext SCHEMA {quoted_type_schema}"
                    )))),
                )
                .unwrap();
            citext_schema = Some(type_schema.clone());
        }
    }
    if let Some(extension_schema) = &citext_schema {
        let quoted_extension_schema = format!("\"{}\"", extension_schema.replace('"', "\"\""));
        fields.push(LivePostgresqlField {
            name: "dynamic_extension_opaque".into(),
            declaration: format!("{quoted_extension_schema}.citext"),
            expression: format!("'MixedCase@Example.invalid'::{quoted_extension_schema}.citext"),
            type_ids: vec![
                "dynamic:postgresql.extensions_and_custom_base_types".into(),
                "dynamic:postgresql.user_defined_base_types".into(),
            ],
        });
    }
    let extension_schema_grants = hstore_schema
        .iter()
        .chain(postgis_schema.iter())
        .chain(citext_schema.iter())
        .map(|schema| {
            format!(
                "GRANT USAGE ON SCHEMA \"{}\" TO {source_reader};",
                schema.replace('"', "\"\"")
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    fields.push(LivePostgresqlField {
        name: "nullable_marker".into(),
        declaration: "text".into(),
        expression: "NULL".into(),
        type_ids: vec!["postgresql.text".to_owned()],
    });
    if !dynamic_only && matches!(sink, LiveTypeSink::Postgresql(15)) {
        fields.extend(pg15_sink_parameter_boundary_fields(source_major));
    }

    // PostgreSQL creates a companion array type for every storable type.
    // Exercise arrays of the custom and extension types above as separate
    // live column declarations so they receive their own catalog-bound
    // Source/Sink/Web qualification receipts.
    let mut existing_type_oids = BTreeMap::<i64, ()>::new();
    // The fixture contains hundreds of columns. Resolve their OIDs in bounded
    // batches so remote round-trip latency does not dominate setup.
    for chunk in fields.chunks(32) {
        let values = chunk
            .iter()
            .enumerate()
            .map(|(index, field)| {
                format!(
                    "({index}::bigint, pg_catalog.pg_typeof(({})::{})::oid::bigint)",
                    field.expression, field.declaration
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT sample.index::bigint AS index, sample.oid::bigint AS oid
               FROM (VALUES {values}) AS sample(index, oid)
              ORDER BY sample.index"
        );
        match pg_runtime
            .block_on(sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&mut source_admin_connection))
        {
            Ok(rows) => {
                for row in rows {
                    let oid: i64 = row.try_get("oid").unwrap();
                    existing_type_oids.insert(oid, ());
                }
            }
            Err(_) => {
                for field in chunk {
                    let sql = format!(
                        "SELECT pg_catalog.pg_typeof(({})::{})::oid::bigint",
                        field.expression, field.declaration
                    );
                    let oid = pg_runtime
                        .block_on(
                            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                                .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap_or_else(|error| {
                            panic!(
                                "could not resolve live sample for {} {}: {error}",
                                field.name, field.declaration
                            )
                        });
                    existing_type_oids.insert(oid, ());
                }
            }
        }
    }
    // Catalog-discovered composites that recursively contain only storable
    // types receive their own protocol-capture and Web receipt. Keep catalog
    // row types that depend on pseudotypes in the mapping inventory, but do
    // not try to use them as user-table columns: PostgreSQL rejects those DDLs.
    let composite_catalog = pg_runtime
        .block_on(postgresql_15::source_type_catalog(
            &mut source_admin_connection,
        ))
        .unwrap();
    let mut composite_definitions = composite_catalog
        .types
        .iter()
        .filter_map(|definition| {
            let postgresql_15::SourceTypeDefinitionKind::Composite { fields } = &definition.kind
            else {
                return None;
            };
            if live_postgresql_non_storable_reason(&composite_catalog, definition.oid).is_some() {
                return None;
            }
            Some((definition.oid, fields.clone()))
        })
        .collect::<Vec<_>>();
    composite_definitions.sort_by_key(|(oid, _)| *oid);
    for (oid, attributes) in composite_definitions {
        if existing_type_oids.contains_key(&(i64::from(oid))) {
            continue;
        }
        let declaration = live_postgresql_catalog_declaration(&composite_catalog, oid);
        let values = attributes
            .iter()
            .map(|attribute| {
                format!(
                    "NULL::{}",
                    live_postgresql_catalog_declaration(&composite_catalog, attribute.type_oid)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let expression = format!("ROW({values})::{declaration}");
        let safe_name = format!("catalog_composite_{oid}");
        fields.push(LivePostgresqlField {
            name: safe_name,
            declaration,
            expression,
            type_ids: vec!["dynamic:postgresql.composites".into()],
        });
        existing_type_oids.insert(i64::from(oid), ());
    }
    let catalog_enum_domain_types = composite_catalog
        .types
        .iter()
        .filter(|definition| {
            matches!(
                &definition.kind,
                postgresql_15::SourceTypeDefinitionKind::Enum { .. }
                    | postgresql_15::SourceTypeDefinitionKind::Domain { .. }
            )
        })
        .cloned()
        .collect::<Vec<_>>();
    for definition in catalog_enum_domain_types {
        if existing_type_oids.contains_key(&i64::from(definition.oid))
            || live_postgresql_non_storable_reason(&composite_catalog, definition.oid).is_some()
        {
            continue;
        }
        let declaration = live_postgresql_catalog_declaration(&composite_catalog, definition.oid);
        let candidates = live_postgresql_catalog_value_candidates(
            &composite_catalog,
            definition.oid,
            &builtin_element_expressions,
            &mut BTreeSet::new(),
        );
        let mut selected_expression = None;
        for candidate in candidates {
            let sql = format!("SELECT ({candidate})::text");
            if pg_runtime
                .block_on(
                    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                        .fetch_one(&mut source_admin_connection),
                )
                .is_ok()
            {
                selected_expression = Some(candidate);
                break;
            }
        }
        let expression = selected_expression.unwrap_or_else(|| {
            panic!(
                "PostgreSQL {source_major} has no non-NULL live fixture value for catalog type {}.{} (OID {}); refusing to count a dependency-only occurrence as type qualification",
                definition.schema, definition.name, definition.oid
            )
        });
        let type_id = live_postgresql_catalog_class_id(&definition);
        fields.push(LivePostgresqlField {
            name: format!("catalog_type_{}", definition.oid),
            declaration,
            expression,
            type_ids: vec![format!("dynamic:{type_id}")],
        });
        existing_type_oids.insert(i64::from(definition.oid), ());
    }
    let statistics_seed_table = format!("cdc_type_stats_{nonce}");
    let statistics_seed_name = format!("cdc_type_stats_object_{nonce}");
    pg_runtime
        .block_on(async {
            source_admin_connection
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE TEMP TABLE \"{statistics_seed_table}\" (a integer NOT NULL,b integer NOT NULL);
                     INSERT INTO \"{statistics_seed_table}\" (a,b)
                     SELECT value, value % 17 FROM pg_catalog.generate_series(1,1000) AS series(value);
                     CREATE STATISTICS \"{statistics_seed_name}\" (ndistinct,dependencies)
                     ON a,b FROM \"{statistics_seed_table}\";
                     ANALYZE \"{statistics_seed_table}\";"
                ))))
                .await
                .unwrap();
        });
    let statistics_are_ready = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, bool>(
                "SELECT n_distinct IS NOT NULL AND dependencies IS NOT NULL
                   FROM pg_catalog.pg_stats_ext
                  WHERE statistics_name=$1 AND tablename=$2",
            )
            .bind(&statistics_seed_name)
            .bind(&statistics_seed_table)
            .fetch_optional(&mut source_admin_connection),
        )
        .unwrap()
        .unwrap_or(false);
    assert!(
        statistics_are_ready,
        "PostgreSQL {source_major} did not produce both extended statistics fixture values"
    );
    for (type_name, view_column) in [
        ("pg_ndistinct", "n_distinct"),
        ("pg_dependencies", "dependencies"),
    ] {
        let Some(definition) = composite_catalog
            .types
            .iter()
            .find(|definition| definition.schema == "pg_catalog" && definition.name == type_name)
        else {
            continue;
        };
        if existing_type_oids.contains_key(&i64::from(definition.oid)) {
            continue;
        }
        let declaration = live_postgresql_catalog_declaration(&composite_catalog, definition.oid);
        let expression = format!(
            "(SELECT {view_column} FROM pg_catalog.pg_stats_ext WHERE statistics_name={} AND tablename={})",
            live_postgresql_quote_literal(&statistics_seed_name),
            live_postgresql_quote_literal(&statistics_seed_table)
        );
        fields.push(LivePostgresqlField {
            name: format!("catalog_type_{}", definition.oid),
            declaration,
            expression,
            type_ids: vec![format!(
                "dynamic:{}",
                live_postgresql_catalog_class_id(definition)
            )],
        });
        existing_type_oids.insert(i64::from(definition.oid), ());
    }
    if let Some(definition) = composite_catalog
        .types
        .iter()
        .find(|definition| definition.schema == "pg_catalog" && definition.name == "gtsvector")
        && let std::collections::btree_map::Entry::Vacant(entry) =
            existing_type_oids.entry(i64::from(definition.oid))
    {
        let binary_formats_unavailable = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, bool>(
                    "SELECT t.typreceive=0 AND t.typsend=0
                       FROM pg_catalog.pg_type t WHERE t.oid::bigint=$1",
                )
                .bind(i64::from(definition.oid))
                .fetch_one(&mut source_admin_connection),
            )
            .unwrap();
        let text_input_rejects_values = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, String>(
                    "SELECT 'qualification-probe'::pg_catalog.gtsvector::text",
                )
                .fetch_one(&mut source_admin_connection),
            )
            .is_err();
        assert!(
            binary_formats_unavailable && text_input_rejects_values,
            "PostgreSQL {source_major} gtsvector became non-NULL writable through a public SQL format; the fixture's NULL-only boundary needs review"
        );
        let declaration = live_postgresql_catalog_declaration(&composite_catalog, definition.oid);
        fields.push(LivePostgresqlField {
            name: format!("catalog_type_{}", definition.oid),
            expression: format!("NULL::{declaration}"),
            declaration,
            type_ids: vec![format!(
                "dynamic:{}",
                live_postgresql_catalog_class_id(definition)
            )],
        });
        entry.insert(());
    }
    let array_root_fields = fields
        .iter()
        .filter(|field| {
            (field.name.starts_with("dynamic_")
                || field.name.starts_with("catalog_composite_")
                || field.name.starts_with("catalog_type_")
                || field.name == "catalog_internal")
                && !field.name.ends_with("_array")
                && !field.declaration.ends_with("[]")
        })
        .collect::<Vec<_>>();
    let mut custom_array_candidates = Vec::new();
    // Resolve array companions in batches as well: the dynamic and catalog
    // roots otherwise issue one remote round trip per field on PostgreSQL.
    for (chunk_start, chunk) in array_root_fields.chunks(32).enumerate() {
        let chunk_start = chunk_start * 32;
        let values = chunk
            .iter()
            .enumerate()
            .map(|(offset, field)| {
                format!(
                    "({}::bigint, pg_catalog.pg_typeof(({})::{})::oid::bigint)",
                    chunk_start + offset,
                    field.expression,
                    field.declaration
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT sample.index::bigint AS index, t.typarray::bigint AS array_oid
               FROM (VALUES {values}) AS sample(index, oid)
               JOIN pg_catalog.pg_type t
                 ON t.oid=sample.oid AND t.typarray<>0
              ORDER BY sample.index"
        );
        let mut resolved = Vec::new();
        match pg_runtime
            .block_on(sqlx::query(sqlx::AssertSqlSafe(sql)).fetch_all(&mut source_admin_connection))
        {
            Ok(rows) => {
                for row in rows {
                    let index: i64 = row.try_get("index").unwrap();
                    let oid: i64 = row.try_get("array_oid").unwrap();
                    let relative = (index as usize)
                        .checked_sub(chunk_start)
                        .expect("batched array companion index belongs to the current chunk");
                    resolved.push((relative, oid));
                }
            }
            Err(_) => {
                // Preserve the original per-field error reporting when a batch
                // contains an expression that cannot be evaluated.
                for (offset, field) in chunk.iter().enumerate() {
                    let sql = format!(
                        "SELECT t.typarray::bigint
                           FROM pg_catalog.pg_type t
                          WHERE t.oid=pg_catalog.pg_typeof(({})::{})::oid
                            AND t.typarray <> 0",
                        field.expression, field.declaration
                    );
                    let array = pg_runtime
                        .block_on(
                            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                                .fetch_optional(&mut source_admin_connection),
                        )
                        .unwrap_or_else(|error| {
                            panic!(
                                "could not inspect array companion for {}: {error}",
                                field.name
                            )
                        });
                    if let Some(oid) = array {
                        resolved.push((offset, oid));
                    }
                }
            }
        }
        for (relative, oid) in resolved {
            let field = &chunk[relative];
            let declaration = live_postgresql_catalog_declaration(
                &composite_catalog,
                u32::try_from(oid).expect("array type OID fits u32"),
            );
            custom_array_candidates.push((
                field.name.clone(),
                field.declaration.clone(),
                field.expression.clone(),
                oid,
                declaration,
            ));
        }
    }
    let custom_array_candidates = custom_array_candidates
        .into_iter()
        .filter(|(_, _, _, oid, _)| !existing_type_oids.contains_key(oid))
        .collect::<Vec<_>>();
    for (index, (root_name, element_declaration, element_expression, oid, declaration)) in
        custom_array_candidates.into_iter().enumerate()
    {
        existing_type_oids.insert(oid, ());
        fields.push(LivePostgresqlField {
            name: if root_name.starts_with("catalog_composite_") {
                format!("{root_name}_array")
            } else {
                format!("dynamic_array_{index:03}")
            },
            declaration: declaration.clone(),
            expression: format!(
                "ARRAY[({})::{}]::{declaration}",
                element_expression, element_declaration
            ),
            type_ids: vec!["dynamic:postgresql.arrays".into()],
        });
    }

    if dynamic_only {
        fields.retain(|field| {
            field.name == "nullable_marker"
                || field.name == "catalog_internal"
                || field.name.starts_with("dynamic_")
        });
        assert!(
            fields
                .iter()
                .any(|field| field.name == "dynamic_extension_opaque"),
            "dynamic PostgreSQL fixtures must exercise an extension base type without a semantic codec"
        );
        assert!(
            fields.iter().any(|field| {
                field
                    .type_ids
                    .iter()
                    .any(|type_id| type_id == "dynamic:postgresql.enums")
            }),
            "dynamic PostgreSQL fixture must include an enum field"
        );
    }

    if field_partition.is_some() || selected_field_names.is_some() {
        let marker = fields
            .iter()
            .find(|field| field.name == "nullable_marker")
            .cloned()
            .expect("all-type qualification keeps its NULL marker in every partition");
        let selected = if let Some(selected_field_names) = selected_field_names {
            let selected = fields
                .iter()
                .filter(|field| selected_field_names.contains(&field.name))
                .cloned()
                .collect::<Vec<_>>();
            let selected_names = selected
                .iter()
                .map(|field| field.name.clone())
                .collect::<BTreeSet<_>>();
            assert_eq!(
                &selected_names, selected_field_names,
                "selected PostgreSQL parameter-boundary fields must exist in the fixture"
            );
            selected
        } else {
            let (partition_index, partition_size) =
                field_partition.expect("field partition is present without a field filter");
            fields
                .iter()
                .filter(|field| field.name != "nullable_marker")
                .skip(partition_index * partition_size)
                .take(partition_size)
                .cloned()
                .collect::<Vec<_>>()
        };
        if field_partition == Some((152, 1)) {
            assert_eq!(selected[0].name, "dynamic_enum");
        }
        if selected.is_empty() {
            if dynamic_only {
                pg_runtime
                    .block_on(
                        sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP TABLE IF EXISTS \"CDC_test\".\"{mcv_source_table}\" CASCADE"
                        )))
                        .execute(&mut source_admin_connection),
                    )
                    .unwrap();
            }
            if !dynamic_only {
                live_drop_fixture_type_extensions(
                    &pg_runtime,
                    &mut source_admin_connection,
                    &type_schema,
                );
            }
            if *created_postgis_for_fixture {
                pg_runtime
                    .block_on(
                        sqlx::query("DROP EXTENSION postgis CASCADE")
                            .execute(&mut source_admin_connection),
                    )
                    .unwrap();
                *created_postgis_for_fixture = false;
            }
            if !dynamic_only {
                pg_runtime
                    .block_on(
                        sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP SCHEMA IF EXISTS {quoted_type_schema} CASCADE"
                        )))
                        .execute(&mut source_admin_connection),
                    )
                    .unwrap();
            }
            return false;
        }
        fields = std::iter::once(marker).chain(selected).collect();
    }

    let definitions = fields
        .iter()
        .map(|field| format!("\"{}\" {}", field.name, field.declaration))
        .collect::<Vec<_>>()
        .join(",");
    pg_runtime
        .block_on(async {
            source_admin_connection
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "CREATE SCHEMA IF NOT EXISTS \"CDC_test\";
                     CREATE TABLE \"CDC_test\".\"{table}\" (\"id\" bigint PRIMARY KEY,{definitions});
                     ALTER TABLE \"CDC_test\".\"{table}\" REPLICA IDENTITY FULL;
                     GRANT USAGE ON SCHEMA \"CDC_test\" TO {source_reader};
                     GRANT USAGE ON SCHEMA {quoted_type_schema} TO {source_reader};
                     {extension_schema_grants}
                     GRANT SELECT ON \"CDC_test\".\"{table}\" TO {source_reader}"
                ))))
                .await
                .unwrap();
        });
    let source_fixture_exists = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, bool>(
                "SELECT pg_catalog.to_regclass(format('%I.%I', 'CDC_test', $1)) IS NOT NULL",
            )
            .bind(&table)
            .fetch_one(&mut source_admin_connection),
        )
        .unwrap();
    assert!(
        source_fixture_exists,
        "PostgreSQL {source_major} type qualification fixture {table} was not created"
    );
    let publication_all_tables: Option<bool> = pg_runtime
        .block_on(
            sqlx::query_scalar("SELECT puballtables FROM pg_publication WHERE pubname=$1")
                .bind(&source_publication)
                .fetch_optional(&mut source_admin_connection),
        )
        .unwrap();
    let created_publication = publication_all_tables.is_none();
    let added_publication_member = match publication_all_tables {
        None => {
            pg_runtime
                .block_on(
                    source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                        "CREATE PUBLICATION {source_publication} FOR TABLE \"CDC_test\".\"{table}\""
                    )))),
                )
                .unwrap();
            false
        }
        Some(false) => {
            let member: bool = pg_runtime
                .block_on(
                    sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname=$1 AND schemaname='CDC_test' AND tablename=$2)",
                    )
                    .bind(&source_publication)
                    .bind(&table)
                    .fetch_one(&mut source_admin_connection),
                )
                .unwrap();
            if !member {
                pg_runtime
                    .block_on(source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(
                        format!(
                            "ALTER PUBLICATION {source_publication} ADD TABLE \"CDC_test\".\"{table}\""
                        ),
                    ))))
                    .unwrap();
            }
            !member
        }
        Some(true) => false,
    };
    let source_catalog = pg_runtime
        .block_on(postgresql_15::source_type_catalog(
            &mut source_admin_connection,
        ))
        .unwrap();
    let catalog_columns = pg_runtime
        .block_on(
            sqlx::query_as::<_, (String, i64)>(
                "SELECT a.attname, a.atttypid::bigint
                   FROM pg_catalog.pg_attribute a
                   JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
                   JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                  WHERE n.nspname='CDC_test' AND c.relname=$1
                    AND a.attnum > 0 AND NOT a.attisdropped",
            )
            .bind(&table)
            .fetch_all(&mut source_admin_connection),
        )
        .unwrap()
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    let mut catalog_type_roster = Vec::new();
    let mut catalog_type_ids_by_oid = BTreeMap::<u32, String>::new();
    let mut catalog_raw_type_oids = BTreeSet::<u32>::new();
    for field in &mut fields {
        let Some(oid) = catalog_columns.get(&field.name).copied() else {
            panic!(
                "source catalog did not return fixture column {}",
                field.name
            );
        };
        let oid = u32::try_from(oid).unwrap();
        for dependency_oid in live_postgresql_type_dependency_oids(&source_catalog, oid) {
            let dependency = source_catalog
                .types
                .iter()
                .find(|definition| definition.oid == dependency_oid)
                .expect("dependency exists in the catalog snapshot");
            // Type qualification identities must use the same canonical
            // declaration for direct fields and recursive dependencies;
            // otherwise a quoted and unquoted spelling creates conflicting
            // mapping receipts for the same catalog definition.
            let native_declaration =
                live_postgresql_catalog_declaration(&source_catalog, dependency_oid);
            let mapping = postgresql_15::source_type_mapping_with_catalog_for_version(
                &source_major.to_string(),
                &native_declaration,
                &source_catalog,
            )
            .unwrap_or_else(|error| {
                panic!("source mapping missing for {native_declaration}: {error}")
            });
            let type_id = live_postgresql_catalog_type_id(dependency);
            catalog_type_ids_by_oid.insert(dependency_oid, type_id.clone());
            if matches!(mapping.logical_type, change_event::LogicalType::Raw { .. }) {
                catalog_raw_type_oids.insert(dependency_oid);
            }
            if field.name != "nullable_marker"
                && dependency_oid == oid
                && !field.type_ids.contains(&type_id)
            {
                field.type_ids.push(type_id.clone());
            }
            catalog_type_roster.push(serde_json::json!({
                    "type_id": type_id,
                    "catalog_class_id": live_postgresql_catalog_class_id(dependency),
                    "schema": dependency.schema,
                    "name": dependency.name,
                    "type_oid": dependency_oid,
                    "native_declaration": native_declaration,
                    "definition_digest": dependency.definition_digest,
                    "mapping_id": mapping.mapping_id,
                    "mapping_evidence_digest": mapping.evidence_digest.unwrap_or_default(),
                    "logical_type_digest": change_event::stable_digest(&mapping.logical_type),
                    "representation_mode": if matches!(mapping.logical_type, change_event::LogicalType::Raw { .. }) {
                        "SOURCE_REPRESENTATION"
                    } else {
                        "SEMANTIC_CODEC"
                    }
                }));
        }
    }
    let target_catalog_id = match sink {
        LiveTypeSink::Mysql("5.7") => "mysql_5_7".to_owned(),
        LiveTypeSink::Mysql("8.0") => "mysql_8_0".to_owned(),
        LiveTypeSink::Mysql("8.4") => "mysql_8_4".to_owned(),
        LiveTypeSink::Mysql(version) => panic!("unsupported MySQL test target {version}"),
        LiveTypeSink::Postgresql(major) => format!("postgresql_{major}"),
    };
    type_qualification_evidence::record_catalog_type_roster_evidence(
        &format!("postgresql_{source_major}"),
        &format!(
            "web_ui.postgresql_{source_major}_all_builtin_types_to_{target_catalog_id}_catalog_type_roster"
        ),
        catalog_type_roster,
    )
    .unwrap();
    let mut source_mappings = BTreeMap::new();
    for field in &fields {
        source_mappings.insert(
            field.name.clone(),
            postgresql_15::source_type_mapping_with_catalog_for_version(
                &source_major.to_string(),
                &field.declaration,
                &source_catalog,
            )
            .unwrap_or_else(|error| {
                panic!(
                    "PostgreSQL {source_major} fixture type {} did not map: {error}",
                    field.declaration
                )
            }),
        );
    }
    if dynamic_only {
        let mapping = &source_mappings["dynamic_extension_opaque"];
        assert!(
            matches!(mapping.logical_type, change_event::LogicalType::Raw { .. }),
            "the extension type without a dedicated codec must be captured as an explicit source representation"
        );
        assert!(
            mapping.source_representation_evidence.is_some(),
            "the source representation plan must bind the extension type definition"
        );
    }

    let isolated_same_version_postgresql_target =
        matches!(sink, LiveTypeSink::Postgresql(major) if major == source_major);
    let (
        sink_id,
        sink_connector_id,
        sink_database,
        sink_host,
        sink_port,
        sink_reader,
        sink_reader_password,
        sink_writer,
        sink_writer_password,
        sink_admin,
    ) = match sink {
        LiveTypeSink::Mysql(version) => {
            let host = std::env::var("CDC_MYSQL_HOST").unwrap();
            let port_key = match version {
                "5.7" => "CDC_MYSQL57_PORT",
                "8.0" => "CDC_MYSQL80_PORT",
                "8.4" => "CDC_MYSQL84_PORT",
                _ => panic!("unsupported MySQL test target"),
            };
            (
                format!("mysql-{version}"),
                format!("mysql_{}", version.replace('.', "_")),
                String::new(),
                host,
                std::env::var(port_key).unwrap().parse::<u16>().unwrap(),
                std::env::var("CDC_MYSQL_READER_USER").unwrap(),
                std::env::var("CDC_MYSQL_READER_PASSWORD").unwrap(),
                std::env::var("CDC_MYSQL_WRITER_USER").unwrap(),
                std::env::var("CDC_MYSQL_WRITER_PASSWORD").unwrap(),
                std::env::var("CDC_MYSQL_WRITER_USER").unwrap(),
            )
        }
        LiveTypeSink::Postgresql(major) => {
            let prefix = if major == 15 {
                "PG_CDC".to_owned()
            } else {
                format!("PG_CDC{major}")
            };
            let env_value = |suffix: &str| std::env::var(format!("{prefix}_{suffix}")).unwrap();
            let database = if isolated_same_version_postgresql_target {
                let database = format!("cdc_web_pg{major}_sink_{nonce}");
                let stale_databases = pg_runtime
                    .block_on(
                        sqlx::query_scalar::<_, String>(
                            "SELECT datname FROM pg_catalog.pg_database WHERE datname LIKE $1",
                        )
                        .bind(format!("cdc_web_pg{major}_sink_%"))
                        .fetch_all(&mut source_admin_connection),
                    )
                    .unwrap();
                for stale_database in stale_databases {
                    let quoted = format!("\"{}\"", stale_database.replace('"', "\"\""));
                    pg_runtime
                        .block_on(source_admin_connection.execute(sqlx::query(
                            sqlx::AssertSqlSafe(format!("DROP DATABASE {quoted} WITH (FORCE)")),
                        )))
                        .unwrap();
                }
                pg_runtime
                    .block_on(
                        source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "CREATE DATABASE \"{database}\""
                        )))),
                    )
                    .unwrap();
                let quoted_reader =
                    format!("\"{}\"", env_value("READER_USER").replace('"', "\"\""));
                let quoted_writer =
                    format!("\"{}\"", env_value("WRITER_USER").replace('"', "\"\""));
                pg_runtime
                    .block_on(source_admin_connection.execute(sqlx::query(
                        sqlx::AssertSqlSafe(format!(
                            "GRANT CONNECT ON DATABASE \"{database}\" TO {quoted_reader}, {quoted_writer}"
                        )),
                    )))
                    .unwrap();
                pg_runtime
                    .block_on(
                        source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "GRANT CREATE ON DATABASE \"{database}\" TO {quoted_writer}"
                        )))),
                    )
                    .unwrap();
                for role in [
                    env_value("ADMIN_USER"),
                    env_value("READER_USER"),
                    env_value("WRITER_USER"),
                ] {
                    let can_connect = pg_runtime
                        .block_on(
                            sqlx::query_scalar::<_, bool>(
                                "SELECT has_database_privilege($1, $2, 'CONNECT')",
                            )
                            .bind(&role)
                            .bind(&database)
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    assert!(
                        can_connect,
                        "PostgreSQL target role cannot connect to test database"
                    );
                }
                database
            } else {
                "CDC_test".into()
            };
            (
                format!("postgresql-{major}"),
                format!("postgresql_{major}"),
                database,
                env_value("HOST"),
                env_value("PORT").parse::<u16>().unwrap(),
                env_value("READER_USER"),
                env_value("TEST_PASSWORD"),
                env_value("WRITER_USER"),
                env_value("TEST_PASSWORD"),
                env_value("ADMIN_USER"),
            )
        }
    };
    let mut target_mysql = None;
    let mut target_postgresql = None;
    let mysql_fixture = if sink_connector_id.starts_with("mysql_") {
        let mut target = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(sink_host.clone()))
                .tcp_port(sink_port)
                .user(Some(sink_writer.clone()))
                .pass(Some(sink_writer_password.clone()))
                .tcp_connect_timeout(Some(Duration::from_secs(5))),
        )
        .unwrap();
        target
            .query_drop("CREATE DATABASE IF NOT EXISTS CDC_test")
            .unwrap();
        let stale_tables = target
            .query::<String, _>(format!(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA='CDC_test' AND TABLE_NAME LIKE 'web_pg{source_major}_types_%'"
            ))
            .unwrap();
        for stale in stale_tables {
            let prefix = format!("web_pg{source_major}_types_");
            if let Some(suffix) = stale.strip_prefix(&prefix)
                && !suffix.is_empty()
                && suffix.chars().all(|character| character.is_ascii_digit())
            {
                let stale_task_id =
                    format!("pg{source_major}-{sink_connector_id}-all-types-{suffix}");
                let checkpoint_table_exists: Option<String> = target
                    .query_first(
                        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA='CDC' AND TABLE_NAME='log_info'",
                    )
                    .unwrap();
                if checkpoint_table_exists.is_some() {
                    target
                        .exec_drop(
                            "DELETE FROM CDC.log_info WHERE task_id=?",
                            (&stale_task_id,),
                        )
                        .unwrap();
                }
                target
                    .query_drop(format!("DROP TABLE IF EXISTS CDC_test.`{stale}`"))
                    .unwrap();
            }
        }
        target_mysql = Some(target);
        Some(MysqlFixtureTables {
            endpoints: vec![(sink_host.clone(), sink_port)],
            user: sink_writer.clone(),
            password: sink_writer_password.clone(),
            table: table.clone(),
        })
    } else {
        let target_options = PgConnectOptions::new()
            .host(&sink_host)
            .port(sink_port)
            .database(&sink_database)
            .username(&sink_admin)
            .password(&sink_writer_password)
            .ssl_mode(PgSslMode::Prefer);
        let mut target = pg_runtime
            .block_on(PgConnection::connect_with(&target_options))
            .unwrap();
        let stale_tables = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, String>(
                    "SELECT c.relname
                       FROM pg_catalog.pg_class c
                       JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                      WHERE n.nspname='CDC_test'
                        AND c.relname ~ $1
                        AND c.relkind='r'",
                )
                .bind(format!("^web_pg{source_major}_types_[0-9]+$"))
                .fetch_all(&mut target),
            )
            .unwrap();
        let checkpoint_table_exists = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, bool>("SELECT to_regclass('cdc.log_info') IS NOT NULL")
                    .fetch_one(&mut target),
            )
            .unwrap();
        for stale in stale_tables {
            let prefix = format!("web_pg{source_major}_types_");
            if let Some(suffix) = stale.strip_prefix(&prefix)
                && !suffix.is_empty()
                && suffix.chars().all(|character| character.is_ascii_digit())
            {
                if checkpoint_table_exists {
                    let stale_task_id =
                        format!("pg{source_major}-{sink_connector_id}-all-types-{suffix}");
                    pg_runtime
                        .block_on(
                            sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
                                .bind(stale_task_id)
                                .execute(&mut target),
                        )
                        .unwrap();
                }
                let quoted_stale = format!("\"{}\"", stale.replace('"', "\"\""));
                pg_runtime
                    .block_on(
                        sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP TABLE IF EXISTS \"CDC_test\".{quoted_stale} CASCADE"
                        )))
                        .execute(&mut target),
                    )
                    .unwrap();
            }
        }
        target_postgresql = Some(target);
        None
    };

    let (directory, store) = store();
    let admin_id = store.login("admin", "admin", None).unwrap().session.user.id;
    let mut source_input = instance_input();
    source_input.name = format!("pg{source_major}-web-all-types-source-{nonce}");
    source_input.host = source_host.clone();
    source_input.port = source_port;
    source_input.kind = "postgresql".into();
    source_input.version = source_major.to_string();
    source_input.database = "CDC_test".into();
    source_input.databases = vec!["CDC_test".into()];
    source_input.reader_username = source_reader.clone();
    source_input.reader_password = Some(source_password.clone());
    source_input.writer_username = source_writer;
    source_input.writer_password = Some(source_password.clone());
    let source_instance = store.save_instance(admin_id, None, source_input).unwrap();
    let mut sink_input = instance_input();
    sink_input.name = format!("{sink_id}-web-all-types-target-{nonce}");
    sink_input.host = sink_host.clone();
    sink_input.port = sink_port;
    sink_input.kind = if sink_connector_id.starts_with("mysql_") {
        "mysql".into()
    } else {
        "postgresql".into()
    };
    sink_input.version = match sink {
        LiveTypeSink::Mysql(version) => version.into(),
        LiveTypeSink::Postgresql(major) => major.to_string(),
    };
    sink_input.database = sink_database.clone();
    sink_input.databases = if sink_database.is_empty() {
        Vec::new()
    } else {
        vec![sink_database.clone()]
    };
    sink_input.reader_username = sink_reader;
    sink_input.reader_password = Some(sink_reader_password);
    sink_input.writer_username = sink_writer.clone();
    sink_input.writer_password = Some(sink_writer_password);
    let sink_instance = store.save_instance(admin_id, None, sink_input).unwrap();
    let mut source_catalog_connection = store
        .catalog_connection(admin_id, &source_instance.id, EndpointRole::Source)
        .unwrap();
    let source_capture_catalog_digest = source_catalog.evidence_digest();
    let source_web_catalog_digest = source_catalog_connection
        .source_type_catalog
        .as_ref()
        .expect("PostgreSQL Web source connection retains its type catalog")
        .evidence_digest();
    if source_web_catalog_digest != source_capture_catalog_digest {
        let web_catalog = source_catalog_connection
            .source_type_catalog
            .as_ref()
            .expect("Web source catalog is available");
        let capture_by_oid = source_catalog
            .types
            .iter()
            .map(|definition| (definition.oid, definition))
            .collect::<BTreeMap<_, _>>();
        let web_by_oid = web_catalog
            .types
            .iter()
            .map(|definition| (definition.oid, definition))
            .collect::<BTreeMap<_, _>>();
        let mut differences = capture_by_oid
            .keys()
            .chain(web_by_oid.keys())
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(
                |oid| match (capture_by_oid.get(&oid), web_by_oid.get(&oid)) {
                    (Some(capture), Some(web)) if capture == web => None,
                    (Some(capture), Some(web)) => Some(format!(
                        "oid={oid} type={}.{} capture_digest={} web_digest={}",
                        capture.schema,
                        capture.name,
                        capture.definition_digest,
                        web.definition_digest
                    )),
                    (Some(capture), None) => Some(format!(
                        "oid={oid} type={}.{} missing_from_web_catalog",
                        capture.schema, capture.name
                    )),
                    (None, Some(web)) => Some(format!(
                        "oid={oid} type={}.{} missing_from_capture_catalog",
                        web.schema, web.name
                    )),
                    (None, None) => unreachable!(),
                },
            )
            .take(5)
            .collect::<Vec<_>>();
        let capture_extensions = source_catalog
            .extensions
            .iter()
            .map(|extension| (extension.name.as_str(), extension.version.as_str()))
            .collect::<BTreeSet<_>>();
        let web_extensions = web_catalog
            .extensions
            .iter()
            .map(|extension| (extension.name.as_str(), extension.version.as_str()))
            .collect::<BTreeSet<_>>();
        if capture_extensions != web_extensions {
            differences.push(format!(
                "extension set capture={capture_extensions:?} web={web_extensions:?}"
            ));
        }
        eprintln!(
            "PostgreSQL {source_major} catalog digest mismatch: capture_types={} web_types={} differences={differences:?}",
            source_catalog.types.len(),
            web_catalog.types.len()
        );
    }
    assert_eq!(
        source_web_catalog_digest, source_capture_catalog_digest,
        "independent PostgreSQL catalog reads must bind the same source type snapshot before qualification"
    );
    let source_table = source_catalog_connection
        .table("CDC_test", &table)
        .unwrap()
        .expect("isolated source table");
    let source_connector = store
        .connector(&source_instance.id, EndpointRole::Source)
        .unwrap();
    let sink_connector = store
        .connector(&sink_instance.id, EndpointRole::Sink)
        .unwrap();
    let source_definition = crate::tasks::catalog_v04_preview_definition(
        source_connector,
        &source_catalog_connection.server_uuid,
        source_catalog_connection.source_identity.as_ref(),
        "CDC_test",
        &source_table,
        &source_catalog_connection.metadata,
        source_catalog_connection.source_type_catalog.as_ref(),
    )
    .unwrap_or_else(|error| panic!("build Web v0.4 fixture definition failed: {error}"));
    if escaped_enum_fixture {
        let enum_column = source_definition
            .columns
            .iter()
            .find(|column| column.name == "dynamic_enum")
            .expect("enum fixture column");
        assert_eq!(
            enum_column.native_type, "enum('calm','ready','slash\\\\label')",
            "Web catalog must encode the enum label for the source declaration parser"
        );
        assert_eq!(
            enum_column.logical_type,
            Some(change_event::LogicalType::Enum {
                members: vec!["calm".into(), "ready".into(), "slash\\label".into()],
            }),
            "Web definition must preserve the enum label's backslash"
        );
    }
    let recommended_types = source_table
        .columns
        .iter()
        .map(|column| {
            sink_connector
                .recommend_v04_type(&source_definition, &column.name)
                .map(|recommendation| (column.name.clone(), recommendation.native_declaration))
                .unwrap_or_else(|error| {
                    panic!("Sink recommendation failed for {}: {error}", column.name)
                })
        })
        .collect::<BTreeMap<_, _>>();
    if matches!(sink, LiveTypeSink::Postgresql(15)) {
        assert_pg15_sink_parameter_boundary_recommendations(
            source_major,
            &fields,
            &recommended_types,
        );
    }
    if let Some(target) = target_mysql.as_mut() {
        let columns = source_table
            .columns
            .iter()
            .filter(|column| column.name != "id")
            .map(|column| format!("`{}` {} NULL", column.name, recommended_types[&column.name]))
            .collect::<Vec<_>>()
            .join(",");
        target
            .query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (`id` {} NOT NULL PRIMARY KEY,{columns}) ENGINE=InnoDB ROW_FORMAT=DYNAMIC",
                recommended_types["id"]
            ))
            .unwrap();
    } else if let Some(target) = target_postgresql.as_mut() {
        let columns = source_table
            .columns
            .iter()
            .filter(|column| column.name != "id")
            .map(|column| {
                format!(
                    "\"{}\" {} NULL",
                    column.name, recommended_types[&column.name]
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        pg_runtime
            .block_on(async {
                target
                    .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                        "CREATE SCHEMA IF NOT EXISTS \"CDC_test\" AUTHORIZATION {sink_writer};
                         GRANT USAGE ON SCHEMA \"CDC_test\" TO {sink_writer};
                         CREATE SCHEMA IF NOT EXISTS cdc AUTHORIZATION {sink_writer};
                         GRANT USAGE,CREATE ON SCHEMA cdc TO {sink_writer};
                         CREATE TABLE \"CDC_test\".\"{table}\" (\"id\" {} PRIMARY KEY,{columns});
                         GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO {sink_writer}",
                        recommended_types["id"]
                    ))))
                    .await
                    .unwrap();
            });
    }
    if preview_only || matches!(sink, LiveTypeSink::Postgresql(15)) {
        let route = V04WebPreviewRoute {
            admin_id,
            source_connector_id: format!("postgresql_{source_major}"),
            sink_connector_id: sink_connector_id.clone(),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: "CDC_test".into(),
            sink_database: sink_database.clone(),
            table: table.clone(),
        };
        let source_type_ids_by_column = fields
            .iter()
            .map(|field| (field.name.clone(), field.type_ids.clone()))
            .collect::<BTreeMap<_, _>>();
        let expected = v04_web_preview_expectations(
            &store,
            &route,
            &source_table,
            &source_definition,
            sink_connector,
            Some(&source_type_ids_by_column),
        );
        let preview_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let preview_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            preview_runtime.block_on(assert_v04_web_preview_fields(
                &store,
                &route,
                &expected,
                preview_only,
            ));
        }));
        if preview_only || preview_result.is_err() {
            let remove_type_schema = !preserve_type_schema || preview_result.is_err();
            if let Some(target) = target_postgresql.as_mut() {
                pg_runtime
                    .block_on(target.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TABLE \"CDC_test\".\"{table}\""
                    )))))
                    .unwrap();
            }
            if added_publication_member {
                pg_runtime
                .block_on(
                    source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                        "ALTER PUBLICATION {source_publication} DROP TABLE \"CDC_test\".\"{table}\""
                    )))),
                )
                .unwrap();
            }
            pg_runtime
                .block_on(
                    source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TABLE \"CDC_test\".\"{table}\""
                    )))),
                )
                .unwrap();
            if created_publication {
                pg_runtime
                    .block_on(
                        source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP PUBLICATION {source_publication}"
                        )))),
                    )
                    .unwrap();
            }
            if remove_type_schema {
                live_drop_fixture_type_extensions(
                    &pg_runtime,
                    &mut source_admin_connection,
                    &type_schema,
                );
                pg_runtime
                    .block_on(
                        source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP SCHEMA {quoted_type_schema} CASCADE"
                        )))),
                    )
                    .unwrap();
            }
            if remove_type_schema && *created_postgis_for_fixture {
                pg_runtime
                    .block_on(
                        sqlx::query("DROP EXTENSION postgis CASCADE")
                            .execute(&mut source_admin_connection),
                    )
                    .unwrap();
                *created_postgis_for_fixture = false;
            }
            if isolated_same_version_postgresql_target {
                drop(target_postgresql.take());
                pg_runtime
                    .block_on(
                        source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                            "DROP DATABASE \"{sink_database}\" WITH (FORCE)"
                        )))),
                    )
                    .unwrap();
            }
            if let Err(panic) = preview_result {
                std::panic::resume_unwind(panic);
            }
            return true;
        }
    }
    let mut sink_catalog_connection = store
        .catalog_connection(admin_id, &sink_instance.id, EndpointRole::Sink)
        .unwrap();
    let sink_table = sink_catalog_connection
        .table("CDC_test", &table)
        .unwrap()
        .expect("isolated target table");
    let source_build =
        live_server_build_identity(source_connector, &source_catalog_connection.metadata);
    let target_build =
        live_server_build_identity(sink_connector, &sink_catalog_connection.metadata);
    let source_environment_fingerprint = match &source_catalog_connection.metadata {
        crate::model::Metadata::Postgresql(metadata) => metadata.environment_fingerprint.as_deref(),
        crate::model::Metadata::Mysql { .. } => None,
    };
    let draft_id = format!(
        "pg{source_major}-{}-all-types-{nonce}",
        sink_connector_id.replace('.', "_")
    );
    let preview_input =
        |column: &str, parameters: BTreeMap<String, String>, confirmations| FieldPreviewInput {
            draft_id: draft_id.clone(),
            source_id: source_instance.id.clone(),
            sink_id: sink_instance.id.clone(),
            source_database: "CDC_test".into(),
            sink_database: sink_database.clone(),
            source_revision: 1,
            sink_revision: 1,
            schema: "CDC_test".into(),
            table: table.clone(),
            column: column.into(),
            parameters,
            confirmations,
        };
    if matches!(sink, LiveTypeSink::Postgresql(major) if major == source_major)
        && fields.iter().any(|field| field.name == "time_value")
    {
        pg_runtime.block_on(async {
            let app = crate::router(
                store.clone(),
                crate::WebConfig {
                    origin: "http://127.0.0.1:8080".into(),
                },
            )
            .unwrap();
            let (cookie, csrf) = login_web_admin(&app).await;
            let response = app
                .oneshot(
                    super::request("POST", "/api/compatibility/preview")
                        .header(header::ORIGIN, "http://127.0.0.1:8080")
                        .header(header::COOKIE, &cookie)
                        .header("x-csrf-token", &csrf)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            serde_json::json!({
                                "draft_id": draft_id,
                                "source_id": source_instance.id,
                                "sink_id": sink_instance.id,
                                "source_database": "CDC_test",
                                "sink_database": sink_database,
                                "source_revision": 1,
                                "sink_revision": 1,
                                "schema": "CDC_test",
                                "table": table,
                                "column": "time_value",
                                "parameters": {},
                                "confirmations": []
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let preview = super::response_json(response).await;
            assert_eq!(
                preview["v04_assessment"]["recommendation"]["native_declaration"],
                "time"
            );
            assert_eq!(
                preview["v04_assessment"]["recommendation"]["representation"],
                "NATIVE"
            );
            assert_eq!(
                preview["v04_assessment"]["observed_native_type"],
                "time without time zone"
            );
            assert_eq!(preview["v04_assessment"]["qualified"], true);
            assert_eq!(
                preview["result"]["status"], "COMPATIBLE",
                "PostgreSQL {source_major} time API preview: {preview}"
            );
            assert_eq!(
                preview["result"]["plan"]["target"]["native_type"],
                "time without time zone"
            );
        });
    }
    let web_preview = store
        .preview_field(admin_id, preview_input("id", BTreeMap::new(), vec![]))
        .unwrap()
        .result
        .unwrap_or_else(|| panic!("real Web preview failed for route {draft_id}"));
    assert_eq!(
        web_preview.status,
        change_event::CompatibilityStatus::Compatible,
        "Web preview failed for the route row locator: {}",
        web_preview.explanation
    );
    let web_preview_digest = web_preview
        .plan
        .as_ref()
        .expect("Web preview returns a conversion plan")
        .plan_digest
        .clone();
    let mut conversion_options = BTreeMap::new();
    let mut confirmations = Vec::new();
    let mut confirmed_plans = Vec::new();
    let mut storage_modes = BTreeMap::new();
    let probe_columns = source_table
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    let target_probes = sink_catalog_connection
        .probe_targets("CDC_test", &table, &probe_columns)
        .unwrap_or_else(|error| panic!("target capability batch probe failed: {error}"));
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: target probe completed in {:.1}s for {} fields",
        qualification_started_at.elapsed().as_secs_f64(),
        source_table.columns.len()
    );
    for (column_index, column) in source_table.columns.iter().enumerate() {
        if column_index % 10 == 0 {
            eprintln!(
                "PostgreSQL {source_major} → {sink_id}: planning field {}/{} after {:.1}s",
                column_index + 1,
                source_table.columns.len(),
                qualification_started_at.elapsed().as_secs_f64()
            );
        }
        let sink_column = sink_table
            .columns
            .iter()
            .find(|candidate| candidate.name == column.name)
            .unwrap_or_else(|| panic!("target fixture is missing column {}", column.name));
        let target_probe = target_probes
            .get(&column.name)
            .unwrap_or_else(|| panic!("target probe omitted column {}", column.name));
        let source_mapping = if let Some(mapping) =
            source_mappings.get(&column.name).filter(|mapping| {
                mapping
                    .native_type
                    .eq_ignore_ascii_case(&column.column_type)
            }) {
            let mut mapping = mapping.clone();
            if let Some(environment_fingerprint) = source_environment_fingerprint {
                let definition_fingerprint = mapping
                    .source_definition_fingerprint
                    .clone()
                    .unwrap_or_else(|| source_capture_catalog_digest.clone());
                mapping = mapping.with_source_evidence(
                    definition_fingerprint,
                    source_build.clone(),
                    environment_fingerprint,
                );
            }
            mapping
        } else {
            source_connector
                .source_type_mapping_with_evidence(
                    column,
                    source_catalog_connection.source_type_catalog.as_ref(),
                    Some(source_build.clone()),
                    source_environment_fingerprint,
                )
                .unwrap_or_else(|error| {
                    panic!(
                        "PostgreSQL {source_major} key field {} did not map: {error}",
                        column.name
                    )
                })
        };
        let plan = |parameters: &BTreeMap<String, String>,
                    risk_confirmations: &[change_event::RiskConfirmation]| {
            crate::registry::field_compatibility_with_precomputed_source_mapping_and_target_probe(
                source_connector,
                sink_connector,
                &source_table,
                &sink_table,
                column,
                sink_column,
                source_mapping.clone(),
                &draft_id,
                &format!("{draft_id}:r1"),
                Some(source_build.clone()),
                Some(target_build.clone()),
                parameters,
                risk_confirmations,
                Some(target_probe),
            )
        };
        if column.name == "id" {
            let exact = plan(&BTreeMap::new(), &[])
                .unwrap_or_else(|error| panic!("BIGINT key planning failed: {error}"));
            assert_eq!(
                exact.status,
                change_event::CompatibilityStatus::Compatible,
                "BIGINT key must remain directly writable: {}",
                exact.explanation
            );
            let plan = exact.plan.unwrap();
            if plan.plan_digest != web_preview_digest {
                let web_plan = web_preview
                    .plan
                    .as_ref()
                    .expect("Web preview plan remains available");
                let web_json = serde_json::to_value(web_plan).unwrap();
                let task_json = serde_json::to_value(&plan).unwrap();
                let keys = web_json
                    .as_object()
                    .expect("plan serializes as an object")
                    .keys()
                    .chain(
                        task_json
                            .as_object()
                            .expect("plan serializes as an object")
                            .keys(),
                    )
                    .cloned()
                    .collect::<BTreeSet<_>>();
                let differences = keys
                    .into_iter()
                    .filter_map(|key| {
                        let web = &web_json[&key];
                        let task = &task_json[&key];
                        (web != task).then(|| format!("{key}: web={web} task={task}"))
                    })
                    .collect::<Vec<_>>();
                eprintln!(
                    "PostgreSQL {source_major}→{sink_id} preview/task plan differences: {differences:?}"
                );
            }
            assert_eq!(
                plan.plan_digest, web_preview_digest,
                "batch qualification and the Web preview must use the same plan"
            );
            confirmed_plans.push((
                vec!["postgresql.bigint".to_owned()],
                plan,
                "native_target_column",
                false,
            ));
            storage_modes.insert(column.name.clone(), "native_target_column");
            continue;
        }
        let mapping = &source_mappings[&column.name];
        let conversion_kind =
            if matches!(mapping.logical_type, change_event::LogicalType::Raw { .. }) {
                "source_representation"
            } else if matches!(mapping.logical_type, change_event::LogicalType::Json { .. }) {
                "json"
            } else {
                "logical_value_json"
            };
        let discovered = plan(&BTreeMap::new(), &[]).unwrap_or_else(|error| {
            panic!("PostgreSQL {} planning failed: {error}", column.column_type)
        });
        // Prefer a qualified direct target mapping when one exists. Explicit
        // carriers remain the fallback for types with no native target form.
        if discovered.status == change_event::CompatibilityStatus::Compatible {
            let exact = discovered.plan.expect("compatible plan is present");
            let type_ids = live_postgresql_type_ids(
                source_major,
                fields
                    .iter()
                    .find(|field| field.name == column.name)
                    .unwrap(),
            );
            let storage_mode = postgresql_live_storage_mode(
                exact
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str),
            )
            .unwrap_or_else(|unknown| {
                panic!("unknown PostgreSQL conversion kind in direct plan: {unknown}")
            });
            storage_modes.insert(column.name.clone(), storage_mode);
            confirmed_plans.push((type_ids, exact, storage_mode, false));
            continue;
        }
        // A directly planned target can still require an explicit risk
        // acknowledgement (for example, when comparison semantics differ).
        // Exercise that same confirmation flow instead of incorrectly treating
        // every non-Compatible preview as a missing carrier.
        let (parameters, pending) = if discovered.plan.is_some() {
            (BTreeMap::new(), discovered)
        } else {
            let web_discovery = store
                .preview_field(
                    admin_id,
                    preview_input(&column.name, BTreeMap::new(), vec![]),
                )
                .unwrap_or_else(|error| {
                    panic!(
                        "Web candidate discovery failed for PostgreSQL {}: {error}",
                        column.column_type
                    )
                });
            let candidate = web_discovery.available_candidates.iter().find(|candidate| {
                candidate
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some(conversion_kind)
            });
            let Some(candidate) = candidate else {
                panic!(
                    "Web has neither a compatible native plan nor an explicit {conversion_kind} carrier for PostgreSQL {}.{}: {}",
                    column.name,
                    column.column_type,
                    serde_json::to_string_pretty(&web_discovery)
                        .unwrap_or_else(|_| discovered.explanation.clone())
                );
            };
            let selected_rule = web_discovery
                .candidates
                .iter()
                .find(|options| {
                    options.rule.id == candidate.rule.id
                        && options.rule.version == candidate.rule.version
                })
                .unwrap_or_else(|| {
                    panic!("Web omitted options for PostgreSQL {}", column.column_type)
                });
            let mut parameters = BTreeMap::from([
                ("__rule_id".into(), candidate.rule.id.clone()),
                ("__rule_version".into(), candidate.rule.version.clone()),
            ]);
            for option in selected_rule
                .options
                .iter()
                .filter(|option| option.required && option.default.is_none())
            {
                let value = candidate
                    .target
                    .parameters
                    .get(&option.name)
                    .cloned()
                    .or_else(|| option.default.clone())
                    .unwrap_or_else(|| match option.name.as_str() {
                        "target_charset" => "UTF8".to_owned(),
                        "target_length" => {
                            live_target_text_length(&web_discovery.target.column_type)
                        }
                        "target_length_unit" => "characters".to_owned(),
                        "target_collation" => web_discovery
                            .target
                            .collation
                            .clone()
                            .unwrap_or_else(|| "none".into()),
                        "json_strategy" => "normalized_text".to_owned(),
                        name => panic!(
                            "Web route has no qualified value for required option {name} on PostgreSQL {}",
                            column.column_type
                        ),
                    });
                parameters.insert(option.name.clone(), value);
            }
            let pending = plan(&parameters, &[]).unwrap_or_else(|error| {
                panic!("no plan for PostgreSQL {}: {error}", column.column_type)
            });
            (parameters, pending)
        };
        let pending_plan = pending
            .plan
            .clone()
            .unwrap_or_else(|| panic!("PostgreSQL field plan missing: {pending:?}"));
        let explicit_carrier = postgresql_live_storage_mode(
            pending_plan
                .target
                .parameters
                .get("conversion_kind")
                .map(String::as_str),
        )
        .unwrap_or_else(|unknown| {
            panic!("unknown PostgreSQL conversion kind in pending plan: {unknown}")
        }) != "native_target_column";
        let confirmation = if pending.status == change_event::CompatibilityStatus::NeedsConfirmation
        {
            Some(change_event::RiskConfirmation {
                source_field_lineage: pending_plan.source_field.lineage_id.clone(),
                target_field_lineage: pending_plan.target_field.lineage_id.clone(),
                rule: pending_plan.rule.clone(),
                plan_digest: pending_plan.plan_digest.clone(),
                actor: "admin".into(),
                confirmed_at: "2026-09-30T00:00:00Z".into(),
                reason: Some(if explicit_carrier {
                    format!(
                        "qualify PostgreSQL {} using its explicit {conversion_kind} target representation",
                        column.column_type
                    )
                } else {
                    format!(
                        "qualify PostgreSQL {} after explicitly accepting the planned conversion risk",
                        column.column_type
                    )
                }),
            })
        } else {
            assert_eq!(
                pending.status,
                change_event::CompatibilityStatus::Compatible,
                "PostgreSQL {} compatibility preview failed: {}",
                column.column_type,
                pending.explanation
            );
            None
        };
        let confirmation_verified = confirmation.is_some();
        if let Some(confirmation) = &confirmation {
            confirmations.push(confirmation.clone());
        }
        let final_result = if let Some(confirmation) = confirmation {
            plan(&parameters, &[confirmation])
                .unwrap_or_else(|error| panic!("confirmed plan failed: {error}"))
        } else {
            pending
        };
        assert_eq!(
            final_result.status,
            change_event::CompatibilityStatus::Compatible,
            "PostgreSQL {} plan is not confirmed: {}",
            column.column_type,
            final_result.explanation
        );
        let plan = final_result.plan.unwrap();
        if !parameters.is_empty() {
            conversion_options.insert(column.name.clone(), parameters);
        }
        let field = fields
            .iter()
            .find(|field| field.name == column.name)
            .expect("source field originates in the built-in fixture");
        let type_ids = live_postgresql_type_ids(source_major, field);
        let storage_mode = postgresql_live_storage_mode(
            plan.target
                .parameters
                .get("conversion_kind")
                .map(String::as_str),
        )
        .unwrap_or_else(|unknown| {
            panic!("unknown PostgreSQL conversion kind in final plan: {unknown}")
        });
        storage_modes.insert(column.name.clone(), storage_mode);
        confirmed_plans.push((type_ids, plan, storage_mode, confirmation_verified));
    }
    let columns = std::iter::once("id".to_owned())
        .chain(fields.iter().map(|field| field.name.clone()))
        .collect::<Vec<_>>();
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: planned {} fields in {:.1}s; creating task",
        source_table.columns.len(),
        qualification_started_at.elapsed().as_secs_f64()
    );
    let task = store
        .create_task(
            admin_id,
            TaskInput {
                draft_id: Some(draft_id),
                name: format!("PostgreSQL {source_major} all built-ins to {sink_id} {nonce}"),
                source_id: source_instance.id.clone(),
                sink_id: sink_instance.id.clone(),
                source_database: "CDC_test".into(),
                sink_database: sink_database.clone(),
                source_revision: 1,
                sink_revision: 1,
                start_mode: "auto".into(),
                mappings: vec![TableMapping {
                    source_schema: "CDC_test".into(),
                    source_table: table.clone(),
                    sink_schema: "CDC_test".into(),
                    sink_table: table.clone(),
                    columns,
                    conversion_options,
                }],
                confirmations,
            },
        )
        .unwrap();
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: task created in {:.1}s; starting",
        qualification_started_at.elapsed().as_secs_f64()
    );
    assert_eq!(task.plan_status, "valid");
    for (_, plan, _, _) in &confirmed_plans {
        let lineage = &plan.source_field.lineage_id;
        let saved = task
            .plans
            .iter()
            .find(|saved| &saved.source_field.lineage_id == lineage)
            .unwrap_or_else(|| panic!("no saved plan for {lineage}"));
        if saved.plan_digest != plan.plan_digest {
            let preview = serde_json::to_value(plan).unwrap();
            let stored = serde_json::to_value(saved).unwrap();
            let changed_fields = preview
                .as_object()
                .unwrap()
                .keys()
                .filter(|key| preview[*key] != stored[*key])
                .collect::<Vec<_>>();
            panic!(
                "PostgreSQL {source_major} to {sink_id}: saved plan for {lineage} differs from preview in {changed_fields:?}"
            );
        }
    }
    if isolated_same_version_postgresql_target {
        assert_eq!(task.sink_database, sink_database);
        let endpoint = store
            .endpoint_for_database(&sink_instance.id, 1, "writer", Some(&sink_database))
            .unwrap();
        assert_eq!(endpoint.database, sink_database);
        let target_config = postgresql_15::TargetConfig::new(
            endpoint.host,
            endpoint.database,
            endpoint.user,
            endpoint.password,
        )
        .with_port(endpoint.port);
        let probe_id = format!("qualprobe_{nonce}");
        let source_identity = format!("qual-source-{nonce}");
        let binding = format!("{:x}", Sha256::digest(probe_id.as_bytes()));
        let target_version = source_major.to_string();
        let checkpoint_writer = postgresql_15::CheckpointWriter::open_for_version(
            &target_config,
            &probe_id,
            &source_identity,
            &binding,
            &target_version,
        )
        .unwrap();
        drop(checkpoint_writer);
    }
    store
        .start_task(admin_id, task.id.clone())
        .unwrap_or_else(|error| {
            let reason = store
                .task(&task.id)
                .ok()
                .and_then(|task| task.plan_invalid_reason);
            panic!("PostgreSQL {source_major} → {sink_id}: cannot start task: {error}; {reason:?}")
        });
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: start requested at {:.1}s",
        qualification_started_at.elapsed().as_secs_f64()
    );
    wait_for(&store, &task.id, |task| task.status == "running");
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: task running at {:.1}s",
        qualification_started_at.elapsed().as_secs_f64()
    );
    let initial_checkpoint = store
        .task(&task.id)
        .unwrap()
        .runtime
        .checkpoint
        .expect("running Web task has recorded its initial Source position");
    let source_fixture_exists = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, bool>(
                "SELECT pg_catalog.to_regclass(format('%I.%I', 'CDC_test', $1)) IS NOT NULL",
            )
            .bind(&table)
            .fetch_one(&mut source_admin_connection),
        )
        .unwrap();
    assert!(
        source_fixture_exists,
        "starting PostgreSQL {source_major} → {sink_connector_id} removed source fixture {table}"
    );

    let audit_slot = format!("cdc_web_q{source_major}{nonce}");
    let mut audit_config = postgresql_15::Config::new(
        source_host.clone(),
        source_port,
        "CDC_test",
        &source_reader,
        &source_password,
        &source_publication,
        &audit_slot,
    );
    audit_config.create_slot = true;
    let mut audit_replication = pg_runtime
        .block_on(postgresql_15::replication_for_version(
            audit_config,
            source_major,
        ))
        .unwrap_or_else(|error| panic!("cannot open independent type evidence stream: {error}"));

    // Keep each heap tuple comfortably below PostgreSQL's 8 KiB tuple limit.
    // All batches still belong to one source transaction so the route proves
    // transaction capture/apply for the complete catalog fixture.
    assert!(field_batch_size > 0, "field batch size must be positive");
    let mut fields_by_row_id = BTreeMap::<i64, Vec<&LivePostgresqlField>>::new();
    let mut field_row_ids = BTreeMap::<String, i64>::new();
    for (batch_index, field_batch) in fields.chunks(field_batch_size).enumerate() {
        let row_id = i64::try_from(batch_index + 1).expect("fixture row id fits i64");
        for field in field_batch {
            fields_by_row_id.entry(row_id).or_default().push(field);
            field_row_ids.insert(field.name.clone(), row_id);
        }
    }
    let initial_insert_rows = u64::try_from(fields_by_row_id.len())
        .expect("fixture batch count fits applied row counter");
    let source_fixture_exists = pg_runtime
        .block_on(
            sqlx::query_scalar::<_, bool>(
                "SELECT pg_catalog.to_regclass(format('%I.%I', 'CDC_test', $1)) IS NOT NULL",
            )
            .bind(&table)
            .fetch_one(&mut source_admin_connection),
        )
        .unwrap();
    assert!(
        source_fixture_exists,
        "source fixture {table} disappeared before qualification INSERT for PostgreSQL {source_major} → {sink_connector_id}"
    );
    pg_runtime.block_on(async {
        let mut insert_transaction = source_admin_connection.begin().await.unwrap();
        for (row_id, row_fields) in &fields_by_row_id {
            let insert_columns = std::iter::once("\"id\"".to_owned())
                .chain(row_fields.iter().map(|field| format!("\"{}\"", field.name)))
                .collect::<Vec<_>>()
                .join(",");
            let insert_values = std::iter::once(row_id.to_string())
                .chain(row_fields.iter().map(|field| field.expression.clone()))
                .collect::<Vec<_>>()
                .join(",");
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO \"CDC_test\".\"{table}\" ({insert_columns}) VALUES ({insert_values})"
            )))
            .execute(&mut *insert_transaction)
            .await
            .unwrap();
        }
        insert_transaction.commit().await.unwrap();
    });
    let audit_cancel = postgresql_15::CancellationToken::new();
    let captured_transaction = pg_runtime
        .block_on(async {
            tokio::time::timeout(
                Duration::from_secs(40),
                audit_replication.next_v04_transaction(&audit_cancel),
            )
            .await
        })
        .unwrap_or_else(|error| panic!("timed out capturing qualification row: {error}"))
        .unwrap_or_else(|error| {
            panic!("source adapter failed capturing qualification row: {error}")
        });
    if matches!(sink, LiveTypeSink::Postgresql(major) if major == source_major) {
        let captured_source = &captured_transaction.definitions()[0].source;
        let saved_id = task
            .v04_assessments
            .iter()
            .find(|assessment| assessment.source_column_definition.name == "id")
            .expect("saved row locator assessment");
        assert_eq!(saved_id.source_id, captured_source.id);
        assert_eq!(saved_id.source_version, captured_source.version);
        if source_major != 15 {
            store
                .plan_v04_batch_for_task(admin_id, &task, &captured_transaction)
                .unwrap_or_else(|error| panic!("captured transaction runtime assessment: {error}"))
                .expect("captured transaction has a target route");
        }
    }
    drop(audit_replication);
    pg_runtime
        .block_on(
            sqlx::query(
                "SELECT pg_catalog.pg_drop_replication_slot(slot_name)
                   FROM pg_catalog.pg_replication_slots
                  WHERE slot_name=$1 AND NOT active",
            )
            .bind(&audit_slot)
            .execute(&mut source_admin_connection),
        )
        .unwrap();
    let source_definition = captured_transaction
        .definitions()
        .first()
        .expect("v0.4 source receipt has a table definition");
    let captured_json = change_event::json_v04(&captured_transaction).unwrap();
    let mut replay_reader = change_event::V04JsonReader::new(std::io::Cursor::new(&captured_json));
    let replayed_transaction = replay_reader
        .next_transaction()
        .unwrap()
        .expect("captured type qualification transaction replays");
    assert_eq!(
        change_event::json_v04(&replayed_transaction).unwrap(),
        captured_json
    );
    assert!(replay_reader.next_transaction().unwrap().is_none());
    let captured_changes = captured_transaction
        .transaction()
        .transaction()
        .changes
        .iter()
        .enumerate()
        .filter(|(_, change)| change.schema == "CDC_test" && change.table == table)
        .collect::<Vec<_>>();
    assert_eq!(
        captured_changes.len(),
        fields_by_row_id.len(),
        "one ChangeEvent INSERT is required for each bounded fixture row"
    );
    let mut captured_datums = BTreeMap::new();
    for (statement_index, captured_change) in captured_changes {
        assert!(matches!(
            captured_change.operation,
            change_event::Operation::Insert
        ));
        let captured_row = captured_change.after.as_ref().expect("INSERT after image");
        let row_id = captured_row
            .iter()
            .find(|column| column.name == "id")
            .unwrap_or_else(|| panic!("ChangeEvent omitted the fixture row locator"));
        let row_id = match &row_id.datum {
            change_event::Datum::Value(change_event::LogicalValue::Integer { value, .. }) => {
                value.parse::<i64>().unwrap_or_else(|error| {
                    panic!("captured fixture row id is not an integer: {error}")
                })
            }
            other => panic!("captured fixture row id has unexpected value: {other:?}"),
        };
        let row_fields = fields_by_row_id
            .get(&row_id)
            .unwrap_or_else(|| panic!("ChangeEvent returned unexpected fixture row id {row_id}"));
        for field in row_fields {
            let column = captured_row
                .iter()
                .find(|column| column.name == field.name)
                .unwrap_or_else(|| panic!("ChangeEvent omitted source column {}", field.name));
            captured_datums.insert(field.name.as_str(), (statement_index, &column.datum));
        }
    }
    assert_eq!(
        captured_datums.len(),
        fields.len(),
        "every fixture field must be selected from its designated source row"
    );
    let mut exact_source_type_ids = BTreeMap::<String, String>::new();
    let mut exact_representation_type_ids = Vec::new();
    let mut exact_null_only_type_ids = BTreeSet::new();
    for field in &fields {
        if field.name == "nullable_marker" {
            continue;
        }
        let (_, datum) = *captured_datums
            .get(field.name.as_str())
            .unwrap_or_else(|| panic!("ChangeEvent omitted source column {}", field.name));
        assert!(
            !matches!(
                datum,
                change_event::Datum::Unavailable | change_event::Datum::Unchanged
            ),
            "INSERT source field {} has no transferable value: {datum:?}",
            field.name
        );
        let root_oid = u32::try_from(catalog_columns[&field.name]).unwrap();
        let coverage = live_postgresql_value_type_coverage(&source_catalog, root_oid, datum);
        for oid in coverage.values {
            let Some(type_id) = catalog_type_ids_by_oid.get(&oid) else {
                continue;
            };
            let outcome = if catalog_raw_type_oids.contains(&oid) {
                exact_representation_type_ids.push(type_id.clone());
                "SOURCE_REPRESENTATION_PRESERVED"
            } else {
                "VALUE_PRESERVED"
            };
            exact_source_type_ids.insert(type_id.clone(), outcome.to_owned());
        }
        for oid in coverage.null_only {
            if let Some(type_id) = catalog_type_ids_by_oid.get(&oid)
                && !exact_source_type_ids.contains_key(type_id)
            {
                exact_null_only_type_ids.insert(type_id.clone());
            }
        }
    }
    exact_null_only_type_ids.retain(|type_id| !exact_source_type_ids.contains_key(type_id));
    type_qualification_evidence::record_v04_source_type_evidence(
        &format!("postgresql_{source_major}"),
        &format!("web_ui.postgresql_{source_major}_dynamic_types_to_{sink_connector_id}_live"),
        exact_source_type_ids.keys().cloned(),
        exact_representation_type_ids,
        source_definition,
    )
    .unwrap();
    type_qualification_evidence::record_v04_source_null_only_type_evidence(
        &format!("postgresql_{source_major}"),
        &format!("web_ui.postgresql_{source_major}_all_builtin_types_to_{sink_connector_id}_null_only_live"),
        exact_null_only_type_ids.iter().cloned(),
        source_definition,
    )
    .unwrap();
    wait_for_with_limit(
        &store,
        &task.id,
        |task| task.runtime.applied_rows >= initial_insert_rows,
        LIVE_WEB_APPLY_WAIT,
    );
    eprintln!(
        "PostgreSQL {source_major} → {sink_id}: initial rows applied at {:.1}s",
        qualification_started_at.elapsed().as_secs_f64()
    );
    let inject_task_source_disconnect = inject_source_disconnect
        && source_major == 15
        && matches!(sink, LiveTypeSink::Postgresql(15))
        && field_partition.is_some();
    if inject_task_source_disconnect {
        let slot_digest = format!("{:x}", Sha256::digest(task.id.as_bytes()));
        let slot = format!("cdc_web_{}", &slot_digest[..16]);
        let active_pid = pg_runtime
            .block_on(
                sqlx::query_scalar::<_, Option<i32>>(
                    "SELECT active_pid FROM pg_catalog.pg_replication_slots WHERE slot_name=$1",
                )
                .bind(&slot)
                .fetch_one(&mut source_admin_connection),
            )
            .unwrap()
            .expect("the running Web task owns an active PostgreSQL replication slot");
        assert!(
            pg_runtime
                .block_on(
                    sqlx::query_scalar::<_, bool>("SELECT pg_catalog.pg_terminate_backend($1)")
                        .bind(active_pid)
                        .fetch_one(&mut source_admin_connection),
                )
                .unwrap(),
            "test must terminate the Web task's PostgreSQL Source connection"
        );
    }
    let mut verified_dynamic_type_ids = BTreeMap::<String, (String, String)>::new();
    let mut verified_catalog_fields = BTreeMap::new();
    for field in &fields {
        if field.name == "nullable_marker" {
            continue;
        }
        let mapping = &source_mappings[&field.name];
        let is_raw = matches!(mapping.logical_type, change_event::LogicalType::Raw { .. });
        let (statement_index, expected_datum) = *captured_datums
            .get(field.name.as_str())
            .unwrap_or_else(|| panic!("ChangeEvent omitted source column {}", field.name));
        let root_oid = u32::try_from(catalog_columns[&field.name]).unwrap();
        // Casting bpchar to text removes its fixed-width padding, while the
        // ChangeEvent carries the value returned by the source column itself.
        let source_value_expression = if root_oid == 1042 {
            format!("\"{}\"", field.name)
        } else {
            format!("\"{}\"::text", field.name)
        };
        let coverage =
            live_postgresql_value_type_coverage(&source_catalog, root_oid, expected_datum);
        let has_exact_type_ids = coverage
            .values
            .iter()
            .chain(coverage.null_only.iter())
            .any(|oid| catalog_type_ids_by_oid.contains_key(oid));
        let storage_mode = storage_modes[&field.name];
        let row_id = field_row_ids[&field.name];
        match (
            &mut target_mysql,
            &mut target_postgresql,
            is_raw,
            storage_mode,
        ) {
            (Some(target), None, false, "native_target_column")
                if matches!(mapping.logical_type, change_event::LogicalType::Json { .. }) =>
            {
                let value: Option<String> = target
                    .query_first(format!(
                        "SELECT `{}` FROM CDC_test.`{table}` WHERE id={row_id}",
                        field.name
                    ))
                    .unwrap();
                let target_json: serde_json::Value = serde_json::from_str(
                    value
                        .as_deref()
                        .expect("native JSON target contains the value"),
                )
                .unwrap_or_else(|error| panic!("native JSON value is invalid: {error}"));
                let source_json: String = pg_runtime
                    .block_on(
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                            field.name
                        )))
                        .fetch_one(&mut source_admin_connection),
                    )
                    .unwrap();
                assert_eq!(
                    target_json,
                    serde_json::from_str::<serde_json::Value>(&source_json).unwrap(),
                    "native JSON changed value for PostgreSQL {}",
                    field.declaration
                );
                if let change_event::Datum::Value(expected) = expected_datum {
                    let expected_fixture_value = change_event::LogicalValue::Json {
                        value: change_event::JsonValue::Object(vec![change_event::JsonEntry {
                            key: "n".into(),
                            value: change_event::JsonValue::Decimal {
                                unscaled: "1".into(),
                                scale: 0,
                            },
                        }]),
                    };
                    assert_eq!(
                        expected, &expected_fixture_value,
                        "native JSON ChangeEvent value differs from the source fixture"
                    );
                }
            }
            (Some(target), None, false, "native_target_column") => {
                let value: Option<String> = target
                    .query_first(format!(
                        "SELECT `{}` FROM CDC_test.`{table}` WHERE id={row_id}",
                        field.name
                    ))
                    .unwrap();
                assert!(
                    value.is_some(),
                    "native value is NULL for {}",
                    field.declaration
                );
                if has_exact_type_ids {
                    let target_text: Option<String> = target
                        .query_first(format!(
                            "SELECT CAST(`{}` AS CHAR) FROM CDC_test.`{table}` WHERE id={row_id}",
                            field.name
                        ))
                        .unwrap();
                    let target_text = target_text
                        .unwrap_or_else(|| panic!("native sink value missing for {}", field.name));
                    if let Ok(target_logical) =
                        serde_json::from_str::<change_event::LogicalValue>(&target_text)
                    {
                        match expected_datum {
                            change_event::Datum::Value(expected) => assert_eq!(
                                target_logical, *expected,
                                "native dynamic type differs from captured ChangeEvent value for {} ({})",
                                field.name, field.declaration
                            ),
                            other => panic!(
                                "native dynamic type {} has unexpected captured datum: {other:?}",
                                field.declaration
                            ),
                        }
                    } else {
                        let source_text: String = pg_runtime
                            .block_on(
                                sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                    "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                                    field.name
                                )))
                                .fetch_one(&mut source_admin_connection),
                            )
                            .unwrap();
                        assert_eq!(
                            target_text, source_text,
                            "native dynamic type value changed for {} ({})",
                            field.name, field.declaration
                        );
                    }
                }
            }
            (Some(target), None, false, _) => {
                let value: Option<String> = target
                    .query_first(format!(
                        "SELECT `{}` FROM CDC_test.`{table}` WHERE id={row_id}",
                        field.name
                    ))
                    .unwrap();
                let logical: change_event::LogicalValue =
                    serde_json::from_str(value.as_deref().expect("logical carrier stores a value"))
                        .unwrap_or_else(|error| {
                            panic!(
                                "PostgreSQL {} JSON carrier cannot replay: {error}",
                                field.declaration
                            )
                        });
                match expected_datum {
                    change_event::Datum::Value(expected) => assert_eq!(
                        logical, *expected,
                        "MySQL logical carrier differs from captured ChangeEvent value for {}",
                        field.declaration
                    ),
                    other => panic!("logical carrier source datum was not a value: {other:?}"),
                }
            }
            (Some(target), None, true, _) => {
                let value: Option<Vec<u8>> = target
                    .query_first::<Option<Vec<u8>>, _>(format!(
                        "SELECT `{}` FROM CDC_test.`{table}` WHERE id={row_id}",
                        field.name
                    ))
                    .unwrap()
                    .expect("target row exists even when its source value is SQL NULL");
                if matches!(expected_datum, change_event::Datum::Null) {
                    assert!(
                        value.is_none(),
                        "SQL NULL for PostgreSQL {} must stay NULL in the target carrier",
                        field.declaration
                    );
                } else {
                    assert!(
                        value.as_ref().is_some_and(|bytes| !bytes.is_empty()),
                        "PostgreSQL {} representation carrier was not stored",
                        field.declaration
                    );
                }
                if is_raw && !matches!(expected_datum, change_event::Datum::Null) {
                    let source_text: String = pg_runtime
                        .block_on(
                            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                                field.name
                            )))
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    let stored = value.as_deref().expect("source representation is stored");
                    let envelope: change_event::SourceRepresentationEnvelope =
                        serde_json::from_slice(stored).expect("carrier stores a valid envelope");
                    if let change_event::Datum::SourceRepresentationEnvelope(expected) =
                        expected_datum
                    {
                        assert_eq!(
                            &envelope, expected,
                            "MySQL carrier changed the captured envelope"
                        );
                    } else {
                        panic!("raw source type did not produce an envelope");
                    }
                    assert_eq!(
                        envelope.raw_bytes().unwrap(),
                        source_text.as_bytes(),
                        "MySQL carrier envelope must preserve the exact pgoutput text for {}",
                        field.declaration
                    );
                }
            }
            (None, Some(target), false, "native_target_column") => {
                let value: String = pg_runtime
                    .block_on(
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                            field.name
                        )))
                        .fetch_one(&mut *target),
                    )
                    .unwrap();
                assert!(!value.is_empty(), "native text value is empty");
                let is_json =
                    matches!(mapping.logical_type, change_event::LogicalType::Json { .. });
                if is_json {
                    let source_text: String = pg_runtime
                        .block_on(
                            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                "SELECT {source_value_expression} FROM \"CDC_test\".\"{table}\" WHERE id={row_id}"
                            )))
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    let target_json: serde_json::Value = serde_json::from_str(&value)
                        .unwrap_or_else(|error| {
                            panic!(
                                "PostgreSQL {} native JSON text is invalid: {error}",
                                field.declaration
                            )
                        });
                    let source_json: serde_json::Value = serde_json::from_str(&source_text)
                        .unwrap_or_else(|error| {
                            panic!(
                                "PostgreSQL {} source JSON text is invalid: {error}",
                                field.declaration
                            )
                        });
                    assert_eq!(
                        target_json, source_json,
                        "native JSON value changed for {} ({})",
                        field.name, field.declaration
                    );
                }
                if has_exact_type_ids && !is_json {
                    let source_text: String = pg_runtime
                        .block_on(
                            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                "SELECT {source_value_expression} FROM \"CDC_test\".\"{table}\" WHERE id={row_id}"
                            )))
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    assert_eq!(
                        value, source_text,
                        "native dynamic type value changed for {} ({})",
                        field.name, field.declaration
                    );
                }
                if matches!(mapping.logical_type, change_event::LogicalType::Text { .. }) {
                    let source_text: String = pg_runtime
                        .block_on(
                            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                "SELECT {source_value_expression} FROM \"CDC_test\".\"{table}\" WHERE id={row_id}"
                            )))
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    assert_eq!(
                        value, source_text,
                        "native text value changed for {} ({})",
                        field.name, field.declaration
                    );
                }
            }
            (None, Some(target), false, _) => {
                let value: String = pg_runtime
                    .block_on(
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\" FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                            field.name
                        )))
                        .fetch_one(&mut *target),
                    )
                    .unwrap();
                let logical: change_event::LogicalValue = serde_json::from_str(&value)
                    .unwrap_or_else(|error| {
                        panic!(
                            "PostgreSQL {} text carrier cannot replay: {error}",
                            field.declaration
                        )
                    });
                match expected_datum {
                    change_event::Datum::Value(expected) => assert_eq!(
                        logical, *expected,
                        "PostgreSQL logical carrier differs from captured ChangeEvent value for {}",
                        field.declaration
                    ),
                    other => panic!("logical carrier source datum was not a value: {other:?}"),
                }
            }
            (None, Some(target), true, _) => {
                let value: Option<Vec<u8>> = pg_runtime
                    .block_on(
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT \"{}\" FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                            field.name
                        )))
                        .fetch_one(&mut *target),
                    )
                    .unwrap();
                if matches!(expected_datum, change_event::Datum::Null) {
                    assert!(
                        value.is_none(),
                        "SQL NULL for PostgreSQL {} must stay NULL in the target carrier",
                        field.declaration
                    );
                } else {
                    assert!(
                        value.as_ref().is_some_and(|bytes| !bytes.is_empty()),
                        "PostgreSQL {} representation carrier was not stored",
                        field.declaration
                    );
                }
                if is_raw && !matches!(expected_datum, change_event::Datum::Null) {
                    let source_text: String = pg_runtime
                        .block_on(
                            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                                "SELECT \"{}\"::text FROM \"CDC_test\".\"{table}\" WHERE id={row_id}",
                                field.name
                            )))
                            .fetch_one(&mut source_admin_connection),
                        )
                        .unwrap();
                    let envelope: change_event::SourceRepresentationEnvelope =
                        serde_json::from_slice(value.as_deref().unwrap())
                            .expect("carrier stores a valid envelope");
                    if let change_event::Datum::SourceRepresentationEnvelope(expected) =
                        expected_datum
                    {
                        assert_eq!(
                            &envelope, expected,
                            "PostgreSQL carrier changed the captured envelope"
                        );
                    } else {
                        panic!("raw source type did not produce an envelope");
                    }
                    assert_eq!(
                        envelope.raw_bytes().unwrap(),
                        source_text.as_bytes(),
                        "PostgreSQL carrier envelope must preserve the exact pgoutput text for {}",
                        field.declaration
                    );
                }
            }
            _ => unreachable!("exactly one live sink connection exists"),
        }
        if (coverage.values.contains(&root_oid) || coverage.null_only.contains(&root_oid))
            && let Some(type_id) = catalog_type_ids_by_oid.get(&root_oid)
        {
            verified_catalog_fields
                .insert((statement_index, field.name.as_str()), type_id.as_str());
        }
        for oid in coverage.values {
            let Some(type_id) = catalog_type_ids_by_oid.get(&oid) else {
                continue;
            };
            let evidence_storage_mode = if catalog_raw_type_oids.contains(&oid) {
                "source_representation_blob_carrier"
            } else {
                storage_mode
            };
            verified_dynamic_type_ids.insert(
                type_id.clone(),
                (
                    if catalog_raw_type_oids.contains(&oid) {
                        "SOURCE_REPRESENTATION_PRESERVED".to_owned()
                    } else {
                        "VALUE_PRESERVED".to_owned()
                    },
                    evidence_storage_mode.to_owned(),
                ),
            );
        }
        for oid in coverage.null_only {
            if let Some(type_id) = catalog_type_ids_by_oid.get(&oid)
                && !verified_dynamic_type_ids.contains_key(type_id)
            {
                let evidence_storage_mode = if catalog_raw_type_oids.contains(&oid) {
                    "source_representation_blob_carrier"
                } else {
                    storage_mode
                };
                verified_dynamic_type_ids.insert(
                    type_id.clone(),
                    (
                        "NULL_PRESERVED".to_owned(),
                        evidence_storage_mode.to_owned(),
                    ),
                );
            }
        }
    }
    assert_eq!(
        verified_dynamic_type_ids
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        exact_source_type_ids
            .keys()
            .cloned()
            .chain(exact_null_only_type_ids.iter().cloned())
            .collect::<std::collections::BTreeSet<_>>(),
        "every catalog type instance in the live fixture must have a verified sink readback"
    );
    if matches!(sink, LiveTypeSink::Postgresql(15)) {
        // The independent audit slot started later than the task's slot.
        // Use the task's initial cursor to reproduce its definition fingerprint.
        let [definition] = replayed_transaction.definitions() else {
            panic!("expected one Source definition for the fixture INSERT");
        };
        assert_eq!(initial_checkpoint.mode, "postgresql_lsn");
        assert_eq!(initial_checkpoint.applied_transactions, 0);
        assert_eq!(initial_checkpoint.source_uuid, definition.source.id);
        let mut definition = definition.clone();
        definition.effective_cursor.value = initial_checkpoint.file.clone();
        definition.effective_cursor.display = initial_checkpoint.file;
        let definition = definition.seal();
        let insert = change_event::V04Transaction::new(
            replayed_transaction.transaction().clone(),
            vec![definition.clone()],
            vec![definition.fingerprint; replayed_transaction.row_definitions().len()],
        )
        .expect("audited INSERT has the Web task's Source definition anchor");
        let plan =
            assert_pg15_offline_insert_plan(&store, admin_id, &task, &insert, &target_probes);
        record_pg15_insert_evidence(
            &pg_runtime,
            target_postgresql.as_mut().expect("PG15 target connection"),
            &task.id,
            &plan,
            &insert,
            &verified_catalog_fields,
            &recommended_types,
            &BTreeMap::new(),
        );
    }
    let mut verified_by_outcome = BTreeMap::<(String, String), Vec<String>>::new();
    for (type_id, (outcome, storage_mode)) in verified_dynamic_type_ids {
        verified_by_outcome
            .entry((outcome, storage_mode))
            .or_default()
            .push(type_id);
    }
    for ((outcome, storage_mode), type_ids) in verified_by_outcome {
        type_qualification_evidence::record_sink_type_evidence(
            &format!("postgresql_{source_major}"),
            &sink_connector_id,
            &format!(
                "web_ui.postgresql_{source_major}_dynamic_types_to_{sink_connector_id}_{outcome}"
            ),
            type_ids,
            &outcome,
            &storage_mode,
        )
        .unwrap();
    }
    let marker_row_id = field_row_ids["nullable_marker"];
    let marker_is_null = match (&mut target_mysql, &mut target_postgresql) {
        (Some(target), None) => target
            .query_first::<bool, _>(format!(
                "SELECT `nullable_marker` IS NULL FROM CDC_test.`{table}` WHERE id={marker_row_id}"
            ))
            .unwrap()
            .unwrap(),
        (None, Some(target)) => pg_runtime
            .block_on(
                sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT \"nullable_marker\" IS NULL FROM \"CDC_test\".\"{table}\" WHERE id={marker_row_id}"
                )))
                .fetch_one(&mut *target),
            )
            .unwrap(),
        _ => unreachable!("exactly one live sink connection exists"),
    };
    assert!(marker_is_null, "INSERT NULL presence was not preserved");
    if !recovery_idle_delay.is_zero() {
        thread::sleep(recovery_idle_delay);
    }
    pg_runtime
        .block_on(
            source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE \"CDC_test\".\"{table}\" SET \"nullable_marker\"='web-updated' WHERE id={marker_row_id}"
            )))),
        )
        .unwrap();
    wait_for_with_limit(
        &store,
        &task.id,
        |task| task.runtime.applied_rows > initial_insert_rows,
        LIVE_WEB_APPLY_WAIT,
    );
    if inject_task_source_disconnect {
        let reconnect_was_logged = store
            .task_logs(&task.id, 0)
            .unwrap()
            .iter()
            .any(|log| log.message.contains("Source 连接中断，从目的端已提交位点"));
        assert!(
            reconnect_was_logged,
            "the Web task must recover the terminated PostgreSQL Source connection"
        );
    }
    let marker_is_present = match (&mut target_mysql, &mut target_postgresql) {
        (Some(target), None) => target
            .query_first::<bool, _>(format!(
                "SELECT `nullable_marker` IS NOT NULL FROM CDC_test.`{table}` WHERE id={marker_row_id}"
            ))
            .unwrap()
            .unwrap(),
        (None, Some(target)) => pg_runtime
            .block_on(
                sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT \"nullable_marker\" IS NOT NULL FROM \"CDC_test\".\"{table}\" WHERE id={marker_row_id}"
                )))
                .fetch_one(&mut *target),
            )
            .unwrap(),
        _ => unreachable!("exactly one live sink connection exists"),
    };
    assert!(marker_is_present, "UPDATE value did not reach the target");
    pg_runtime
        .block_on(
            source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM \"CDC_test\".\"{table}\" WHERE id={marker_row_id}"
            )))),
        )
        .unwrap();
    wait_for_with_limit(
        &store,
        &task.id,
        |task| task.runtime.applied_rows >= initial_insert_rows + 2,
        LIVE_WEB_APPLY_WAIT,
    );
    let remaining_rows = match (&mut target_mysql, &mut target_postgresql) {
        (Some(target), None) => target
            .query_first::<i64, _>(format!(
                "SELECT COUNT(*) FROM CDC_test.`{table}` WHERE id={marker_row_id}"
            ))
            .unwrap()
            .unwrap(),
        (None, Some(target)) => pg_runtime
            .block_on(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM \"CDC_test\".\"{table}\" WHERE id={marker_row_id}"
                )))
                .fetch_one(&mut *target),
            )
            .unwrap(),
        _ => unreachable!("exactly one live sink connection exists"),
    };
    assert_eq!(remaining_rows, 0, "DELETE did not remove the target row");
    store.stop_task(admin_id, &task.id).unwrap();
    store.shutdown_tasks();

    let slot_hash = format!("{:x}", Sha256::digest(task.id.as_bytes()));
    let slot_name = format!("cdc_web_{}", &slot_hash[..16]);
    pg_runtime
        .block_on(
            sqlx::query(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND NOT active",
            )
            .bind(&slot_name)
            .execute(&mut source_admin_connection),
        )
        .unwrap();
    match (&mut target_mysql, &mut target_postgresql) {
        (Some(target), None) => {
            target
                .exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task.id,))
                .unwrap();
            target
                .query_drop(format!("DROP TABLE CDC_test.`{table}`"))
                .unwrap();
        }
        (None, Some(target)) => {
            if matches!(sink, LiveTypeSink::Postgresql(15)) {
                pg_runtime
                    .block_on(
                        sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
                            .bind(&task.id)
                            .execute(&mut *target),
                    )
                    .unwrap();
            }
            pg_runtime
                .block_on(
                    sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
                        .bind(&task.id)
                        .execute(&mut *target),
                )
                .unwrap();
            pg_runtime
                .block_on(
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TABLE \"CDC_test\".\"{table}\""
                    )))
                    .execute(&mut *target),
                )
                .unwrap();
        }
        _ => unreachable!("exactly one live sink connection exists"),
    }
    if added_publication_member {
        pg_runtime
            .block_on(
                source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ALTER PUBLICATION {source_publication} DROP TABLE \"CDC_test\".\"{table}\""
                )))),
            )
            .unwrap();
    }
    pg_runtime
        .block_on(
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TABLE \"CDC_test\".\"{table}\""
            )))
            .execute(&mut source_admin_connection),
        )
        .unwrap();
    if dynamic_only {
        pg_runtime
            .block_on(
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP TABLE \"CDC_test\".\"{mcv_source_table}\" CASCADE"
                )))
                .execute(&mut source_admin_connection),
            )
            .unwrap();
    }
    if created_publication {
        pg_runtime
            .block_on(
                source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP PUBLICATION {source_publication}"
                )))),
            )
            .unwrap();
    }
    if !dynamic_only && !preserve_type_schema {
        live_drop_fixture_type_extensions(&pg_runtime, &mut source_admin_connection, &type_schema);
        pg_runtime
            .block_on(
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP SCHEMA {quoted_type_schema} CASCADE"
                )))
                .execute(&mut source_admin_connection),
            )
            .unwrap();
    }
    if !preserve_type_schema && *created_postgis_for_fixture {
        pg_runtime
            .block_on(
                sqlx::query("DROP EXTENSION postgis CASCADE").execute(&mut source_admin_connection),
            )
            .unwrap();
        *created_postgis_for_fixture = false;
    }
    if isolated_same_version_postgresql_target {
        drop(sink_catalog_connection);
        drop(target_postgresql.take());
        pg_runtime
            .block_on(
                source_admin_connection.execute(sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE \"{sink_database}\" WITH (FORCE)"
                )))),
            )
            .unwrap();
    }
    drop(mysql_fixture);
    drop(directory);

    let suite_id = if dynamic_only {
        format!("web_ui.postgresql_{source_major}_dynamic_types_to_{sink_connector_id}_live")
    } else {
        format!(
            "web_ui.postgresql_{source_major}_all_builtin_types_to_{sink_connector_id}_carrier_live"
        )
    };
    for (type_ids, plan, storage_mode, confirmation_verified) in &confirmed_plans {
        for type_id in type_ids {
            type_qualification_evidence::record_web_plan_evidence(
                &format!("postgresql_{source_major}"),
                &sink_connector_id,
                &suite_id,
                type_id,
                plan,
                storage_mode,
                *confirmation_verified,
            )
            .unwrap();
        }
    }
    true
}
