use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ChangeTransaction, ColumnDatum, ConnectorIdentity,
    Datum, LogicalType, LogicalValue, Operation, RowChange, ServerBuildIdentity, Source,
    SourceCursor, SourceRepresentationContext, SourceRepresentationEnvelope,
    SourceRepresentationFormat, TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile,
    V04ColumnDefinition, V04TableDefinition, V04Transaction, validate,
};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use std::{
    collections::BTreeMap,
    env,
    time::{SystemTime, UNIX_EPOCH},
};

fn raw_batch(table: &str) -> V04Transaction {
    let original = xml_batch(table);
    let mut definition = original.definitions()[0].clone();
    let digest = format!("sha256:{}", "a".repeat(64));
    definition.columns[1].name = "raw_payload".into();
    definition.columns[1].native_type = "money".into();
    definition.columns[1].source_type_identity = Some("pg_catalog.money".into());
    definition.columns[1].unique_constraint_member = Some(false);
    definition.columns[1].logical_type = Some(LogicalType::Raw {
        codec_identity: "postgresql-16.money.raw.v1".into(),
        native_type: "money".into(),
        source_definition_digest: digest.clone(),
        encoding: "utf8".into(),
    });
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let row = &mut transaction.changes[0];
    let envelope = SourceRepresentationEnvelope::new(
        SourceRepresentationContext {
            connector: ConnectorIdentity::new("postgresql", "16"),
            server_build: ServerBuildIdentity::new("postgresql", "community", "16.4", "fixture"),
            source_type_identity: "pg_catalog.money".into(),
            source_type_definition_digest: digest,
            protocol: "postgresql.pgoutput.v1".into(),
            format: SourceRepresentationFormat::Text,
            type_metadata: BTreeMap::new(),
            source_cursor: row.source_cursor.clone(),
        },
        "utf8",
        b"$1.25",
    );
    let column = &mut row.after.as_mut().unwrap()[1];
    column.name = "raw_payload".into();
    column.native_type = "money".into();
    column.datum = Datum::SourceRepresentationEnvelope(envelope);
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn raw_null_batch(table: &str) -> V04Transaction {
    let batch = raw_batch(table);
    let mut definition = batch.definitions()[0].clone();
    definition.columns[1].nullable = true;
    definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].datum = Datum::Null;
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn binary_carrier_probe(version: &str, table: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        table,
        "raw_payload",
        TargetColumnMetadata::new("target-raw-definition").with_native_type("longblob"),
        [CapabilityProbeEntry::new(
            "target_type:longblob",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

#[test]
fn mysql_v04_sinks_preserve_raw_source_envelope_without_claiming_value_conversion() {
    let batch = raw_batch("sample");
    let Datum::SourceRepresentationEnvelope(expected) = &batch.transaction().transaction().changes
        [0]
    .after
    .as_ref()
    .unwrap()[1]
        .datum
    else {
        panic!("raw fixture must carry source representation")
    };
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "raw_payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "longblob");
            assert_eq!(
                recommendation.representation,
                "SOURCE_REPRESENTATION_CARRIER"
            );
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[id_probe($version), binary_carrier_probe($version, "sample")],
                )
                .unwrap();
            let mysql::Value::Bytes(bytes) = &plan.parameters().next().unwrap()[1] else {
                panic!("source envelope must be bound as binary bytes")
            };
            let recovered: SourceRepresentationEnvelope = serde_json::from_slice(bytes).unwrap();
            recovered.validate().unwrap();
            assert_eq!(&recovered, expected);
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
            );
            assert_eq!(
                plan.v04_outcome_summary().unwrap().summary_format,
                change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT
            );
            let fields = &plan.v04_outcome_summary().unwrap().fields;
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].column, "id");
            assert_eq!(
                fields[0].representation,
                change_event::ConversionRepresentationClass::Native
            );
            assert_eq!(
                fields[0].result,
                change_event::ConversionFieldResult::NativeUnverified
            );
            assert_eq!(fields[1].column, "raw_payload");
            assert_eq!(
                fields[1].representation,
                change_event::ConversionRepresentationClass::SourceRepresentationCarrier
            );
            assert_eq!(
                fields[1].result,
                change_event::ConversionFieldResult::SourceRepresentationVerified
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_source_representation_null_is_reported_as_null_not_envelope() {
    let batch = raw_null_batch("sample");
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_with_probes(
                    &batch,
                    &[id_probe($version), binary_carrier_probe($version, "sample")],
                )
                .unwrap();
            let field = plan
                .v04_outcome_summary()
                .unwrap()
                .fields
                .iter()
                .find(|field| field.column == "raw_payload")
                .unwrap();
            assert_eq!(
                field.result,
                change_event::ConversionFieldResult::SqlNullVerified
            );
            assert_eq!(field.explanation_code, "sql_null.readback_verified");
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "NATIVE_UNVERIFIED",
                "SQL NULL readback does not mean carrier bytes were written"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn generated_fields_are_not_reported_as_written_outcomes() {
    let batch = raw_batch("sample");
    let mut definition = batch.definitions()[0].clone();
    definition.columns[1].generated = true;
    definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].generated = true;
    let batch = V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    let representations = BTreeMap::from([
        ("id".to_owned(), "NATIVE"),
        ("raw_payload".to_owned(), "SOURCE_REPRESENTATION_CARRIER"),
    ]);
    let fields = change_event::v04_conversion_field_outcomes(
        &batch,
        &representations,
        "8.4.1",
        "mysql-8.4.sink-v04-native-carrier.v1",
        false,
    )
    .unwrap();
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].column, "id");
}

fn source_definition() -> V04TableDefinition {
    V04TableDefinition {
        source: Source {
            kind: "mysql".into(),
            version: "8.0.42".into(),
            id: "mysql-source-1".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: "cursor-42".into(),
            display: "binlog:42".into(),
        },
        codec_version: "mysql-8.0.source-type-mapping.v1".into(),
        server_build: "8.0.42".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![
            V04ColumnDefinition {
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
            },
            V04ColumnDefinition {
                ordinal: 1,
                value_domain: None,
                name: "amount".into(),
                native_type: "decimal(65,30)".into(),
                logical_type: Some(LogicalType::decimal(65, 30)),
                primary_key_ordinal: None,
                unique_constraint_member: Some(false),
                unique_singleton_full_value: None,
                nullable: false,
                generated: false,
                source_type_identity: None,
                collation: None,
            },
        ],
        fingerprint: String::new(),
    }
    .seal()
}

fn postgres_bool_batch() -> V04Transaction {
    let original = insert_batch();
    let mut definition = original.definitions()[0].clone();
    definition.source = Source {
        kind: "postgresql".into(),
        version: "16.4".into(),
        id: "postgresql-source-1".into(),
    };
    definition.effective_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/4".into(),
        display: "0/4".into(),
    };
    definition.codec_version = "postgresql-16.source-type-mapping.v1".into();
    definition.server_build = "16.4".into();
    definition.columns[1].name = "enabled".into();
    definition.columns[1].native_type = "bool".into();
    definition.columns[1].logical_type = Some(LogicalType::Boolean);
    definition = definition.seal();

    let mut transaction = original.transaction().transaction().clone();
    transaction.source = definition.source.clone();
    transaction.id = "postgresql-source-1:0/8".into();
    transaction.begin_cursor = definition.effective_cursor.clone();
    transaction.commit_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/8".into(),
        display: "0/8".into(),
    };
    let change = &mut transaction.changes[0];
    change.source_cursor = definition.effective_cursor.clone();
    let enabled = &mut change.after.as_mut().unwrap()[1];
    enabled.name = "enabled".into();
    enabled.native_type = "bool".into();
    enabled.datum = Datum::Value(LogicalValue::Boolean { value: true });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn boolean_probe(version: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "enabled",
        TargetColumnMetadata::new("target-boolean-definition").with_native_type("tinyint(1)"),
        [CapabilityProbeEntry::new(
            "target_type:tinyint",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

#[test]
fn mysql_v04_sinks_accept_postgresql_bool_alias_and_bind_native_boolean() {
    let batch = postgres_bool_batch();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_with_probes(&batch, &[id_probe($version), boolean_probe($version)])
                .unwrap();
            assert_eq!(
                plan.statements().collect::<Vec<_>>(),
                ["INSERT INTO `CDC_test`.`sample` (`id`, `enabled`) VALUES (?, ?);"]
            );
            assert_eq!(
                plan.parameters().next().unwrap(),
                &[mysql::Value::Int(7), mysql::Value::Int(1)]
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_plan_native_sql_null_with_verified_outcome() {
    let batch = postgres_bool_batch();
    let mut definition = batch.definitions()[0].clone();
    definition.columns[1].nullable = true;
    definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].datum = Datum::Null;
    let batch = V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let mut unindexed_locator = id_probe($version);
            unindexed_locator.column_metadata.indexes.clear();
            unindexed_locator.refresh_digest();
            let unverified = sink
                .plan_v04_with_probes(&batch, &[unindexed_locator, boolean_probe($version)])
                .expect("a native-only INSERT can proceed without a unique readback locator");
            assert_eq!(
                unverified
                    .v04_outcome_summary()
                    .unwrap()
                    .fields
                    .iter()
                    .find(|field| field.column == "enabled")
                    .unwrap()
                    .result,
                change_event::ConversionFieldResult::NativeUnverified
            );
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), boolean_probe($version)])
                .unwrap();
            let field = plan
                .v04_outcome_summary()
                .unwrap()
                .fields
                .iter()
                .find(|field| field.column == "enabled")
                .unwrap();
            assert_eq!(
                field.result,
                change_event::ConversionFieldResult::SqlNullVerified
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_recommend_reversible_carrier_for_decimal_beyond_native_range() {
    let mut source = source_definition();
    source.source.kind = "postgresql".into();
    source.source.version = "16.4".into();
    source.source.id = "postgresql-source-1".into();
    source.codec_version = "postgresql-16.numeric.v1".into();
    source.server_build = "16.4".into();
    source.columns[1].native_type = "numeric(80,40)".into();
    source.columns[1].logical_type = Some(LogicalType::decimal(80, 40));
    source = source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_column(&source, "amount")
                .expect("wide decimal needs a reversible carrier");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_preserve_unbounded_decimal_without_value_based_type_selection() {
    let mut source = source_definition();
    source.source.kind = "postgresql".into();
    source.source.version = "16.4".into();
    source.source.id = "postgresql-source-1".into();
    source.codec_version = "postgresql-16.numeric.v1".into();
    source.server_build = "16.4".into();
    source.columns[1].native_type = "numeric".into();
    source.columns[1].logical_type = Some(LogicalType::decimal_unbounded());
    source = source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_column(&source, "amount")
                .expect("unbounded decimal needs a reversible carrier");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_negative_scale_numeric() {
    let mut source = source_definition();
    source.source.kind = "postgresql".into();
    source.source.version = "16.4".into();
    source.source.id = "postgresql-source-1".into();
    source.codec_version = "postgresql-16.numeric.v1".into();
    source.server_build = "16.4".into();
    source.columns[1].native_type = "numeric(2,-3)".into();
    source.columns[1].logical_type = Some(LogicalType::decimal(2, -3));
    source = source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_column(&source, "amount")
                .expect("negative-scale numeric needs a reversible carrier");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_scale_greater_than_precision() {
    let mut source = source_definition();
    source.source.kind = "postgresql".into();
    source.source.version = "16.4".into();
    source.source.id = "postgresql-source-1".into();
    source.codec_version = "postgresql-16.numeric.v1".into();
    source.server_build = "16.4".into();
    source.columns[1].native_type = "numeric(3,5)".into();
    source.columns[1].logical_type = Some(LogicalType::decimal(3, 5));
    source = source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_column(&source, "amount")
                .expect("extended-scale numeric needs a reversible carrier");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_recommend_tagged_carrier_for_non_key_uuid() {
    let mut source = source_definition();
    source.source.kind = "postgresql".into();
    source.source.version = "16.4".into();
    source.source.id = "postgresql-source-1".into();
    source.effective_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/4".into(),
        display: "0/4".into(),
    };
    source.codec_version = "postgresql-16.uuid.v1".into();
    source.server_build = "16.4".into();
    source.columns[1].native_type = "uuid".into();
    source.columns[1].logical_type = Some(LogicalType::Uuid);
    source = source.seal();
    let mut keyed_source = source.clone();
    keyed_source.columns[1].primary_key_ordinal = Some(1);
    keyed_source.columns[1].unique_constraint_member = Some(true);
    keyed_source = keyed_source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_column(&source, "amount")
                .expect("UUID must have an exact tagged value carrier");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let keyed = $adapter::SinkAdapter::new()
                .recommend_v04_column(&keyed_source, "amount")
                .expect("a bounded UUID carrier can use a complete unique index");
            assert_eq!(
                keyed.native_type,
                "varchar(128) character set utf8mb4 collate utf8mb4_bin"
            );
            assert_eq!(keyed.representation, "COMMON_VALUE_CARRIER");
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_block_raw_carriers_when_source_uniqueness_is_true_or_unknown() {
    let source = raw_batch("sample").definitions()[0].clone();
    let mut unique_source = source.clone();
    unique_source.columns[1].unique_constraint_member = Some(true);
    unique_source = unique_source.seal();

    macro_rules! check {
        ($adapter:ident) => {{
            let sink = $adapter::SinkAdapter::new();
            assert!(
                sink.recommend_v04_column(&source, "raw_payload").is_ok(),
                "confirmed non-unique Raw columns remain eligible for a carrier"
            );
            assert!(
                sink.recommend_v04_column(&unique_source, "raw_payload")
                    .is_err(),
                "a Raw source column participating in a unique constraint cannot use a carrier"
            );

            let mut unknown_source = source.clone();
            unknown_source.columns[1].unique_constraint_member = None;
            unknown_source = unknown_source.seal();
            assert!(
                sink.recommend_v04_column(&unknown_source, "raw_payload")
                    .is_err(),
                "unknown source uniqueness must fail closed"
            );
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

#[test]
fn mysql_v04_sinks_require_a_target_unique_index_for_raw_carrier_readback() {
    let batch = raw_batch("sample");
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let carrier = binary_carrier_probe($version, "sample");
            let mut unindexed_locator = id_probe($version);
            unindexed_locator.column_metadata.indexes.clear();
            unindexed_locator.refresh_digest();
            assert!(
                sink.plan_v04_with_probes(&batch, &[unindexed_locator.clone(), carrier.clone()])
                    .is_err(),
                "a native key without a target unique index cannot locate carrier readback"
            );
            unindexed_locator.column_metadata.indexes = vec![r#"unique_columns:["id"]"#.into()];
            unindexed_locator.refresh_digest();
            assert!(
                sink.plan_v04_with_probes(&batch, &[unindexed_locator, carrier])
                    .is_ok(),
                "a target unique index over the complete source locator qualifies readback"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_plan_uuid_through_verified_text_carrier() {
    let batch = uuid_batch();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let mut carrier = text_carrier_probe($version, "sample");
            carrier.column = "uuid_value".into();
            carrier.refresh_digest();
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_with_probes(&batch, &[id_probe($version), carrier])
                .expect("UUID carrier plan should validate catalog and event evidence");
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "CARRIER_VERIFIED_NATIVE_UNVERIFIED"
            );
            let mysql::Value::Bytes(encoded) = &plan.parameters().next().unwrap()[1] else {
                panic!("UUID carrier must use bound text bytes")
            };
            let decoded: LogicalValue = serde_json::from_slice(encoded).unwrap();
            assert_eq!(
                decoded,
                LogicalValue::Uuid {
                    value: "550e8400-e29b-41d4-a716-446655440000".into(),
                }
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn probe(
    version: &str,
    column: &str,
    native_type: &str,
    precision: u32,
    scale: i32,
) -> TargetCapabilityProbe {
    let metadata = TargetColumnMetadata::new("target-column-definition")
        .with_native_type(native_type)
        .with_precision(precision)
        .with_scale(scale);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        column,
        metadata,
        [CapabilityProbeEntry::new(
            "target_type:decimal",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn insert_batch() -> V04Transaction {
    insert_batch_for_table("sample")
}

fn insert_batch_for_table(table: &str) -> V04Transaction {
    let mut definition = source_definition();
    definition.table = table.into();
    definition.effective_cursor = mysql_cursor(4);
    definition = definition.seal();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "mysql-source-1:43".into(),
        begin_cursor: definition.effective_cursor.clone(),
        commit_cursor: mysql_cursor(150),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: definition.effective_cursor.clone(),
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![
                ColumnDatum {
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
                },
                ColumnDatum {
                    ordinal: 1,
                    name: "amount".into(),
                    native_type: "decimal(65,30)".into(),
                    primary_key_ordinal: None,
                    generated: false,
                    collation: None,
                    datum: Datum::Value(LogicalValue::Decimal {
                        unscaled: "12345678901234567890123456789012345678901234567890".into(),
                        scale: 30,
                    }),
                },
            ]),
        }],
    })
    .unwrap();
    V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_cursor(position: u32) -> SourceCursor {
    let mut bytes = b"mysql-bin.000001\0".to_vec();
    bytes.extend_from_slice(&position.to_be_bytes());
    SourceCursor {
        format: "mysql.binlog.file-position.v1".into(),
        value: URL_SAFE_NO_PAD.encode(bytes),
        display: format!("mysql-bin.000001:{position}"),
    }
}

fn xml_batch(table: &str) -> V04Transaction {
    let original = insert_batch_for_table(table);
    let mut definition = original.definitions()[0].clone();
    definition.source = Source {
        kind: "postgresql".into(),
        version: "16.4".into(),
        id: "postgresql-source-1".into(),
    };
    definition.effective_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/4".into(),
        display: "0/4".into(),
    };
    definition.codec_version = "postgresql-16.source-type-mapping.v1".into();
    definition.server_build = "16.4".into();
    definition.columns[1].name = "document".into();
    definition.columns[1].native_type = "xml".into();
    definition.columns[1].logical_type = Some(LogicalType::Xml);
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    transaction.source = definition.source.clone();
    transaction.id = "postgresql-source-1:0/96".into();
    transaction.begin_cursor = definition.effective_cursor.clone();
    transaction.commit_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/96".into(),
        display: "0/96".into(),
    };
    transaction.changes[0].source_cursor = definition.effective_cursor.clone();
    let document = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    document.name = "document".into();
    document.native_type = "xml".into();
    let xml = "<root>数据库</root>";
    document.datum = Datum::Value(LogicalValue::Xml {
        bytes_base64url: URL_SAFE_NO_PAD.encode(xml.as_bytes()),
        text: Some(xml.into()),
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn uuid_batch() -> V04Transaction {
    let original = xml_batch("sample");
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "uuid_value".into();
    definition.columns[1].native_type = "uuid".into();
    definition.columns[1].logical_type = Some(LogicalType::Uuid);
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let uuid = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    uuid.name = "uuid_value".into();
    uuid.native_type = "uuid".into();
    uuid.datum = Datum::Value(LogicalValue::Uuid {
        value: "550e8400-e29b-41d4-a716-446655440000".into(),
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn uuid_primary_key_batch(operation: Operation) -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[0].primary_key_ordinal = None;
    definition.columns[0].unique_constraint_member = Some(false);
    definition.columns[1].primary_key_ordinal = Some(0);
    definition.columns[1].unique_constraint_member = Some(true);
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let row = &mut transaction.changes[0];
    let after = row.after.as_mut().unwrap();
    after[0].primary_key_ordinal = None;
    after[1].primary_key_ordinal = Some(0);
    match operation {
        Operation::Insert => {}
        Operation::Update => {
            row.operation = Operation::Update;
            row.before = row.after.clone();
            row.after.as_mut().unwrap()[1].datum = Datum::Value(LogicalValue::Uuid {
                value: "550e8400-e29b-41d4-a716-446655440001".into(),
            });
        }
        Operation::Delete => {
            row.operation = Operation::Delete;
            row.before = row.after.take();
            row.before.as_mut().unwrap()[1].datum = Datum::Value(LogicalValue::Uuid {
                value: "550e8400-e29b-41d4-a716-446655440001".into(),
            });
        }
    }
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn uuid_primary_key_batch_for_table(
    operation: Operation,
    table: &str,
    transaction_id: &str,
    begin_lsn: &str,
    commit_lsn: &str,
) -> V04Transaction {
    let original = uuid_primary_key_batch(operation);
    let mut definition = original.definitions()[0].clone();
    definition.table = table.into();
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    transaction.id = transaction_id.into();
    transaction.begin_cursor.value = begin_lsn.into();
    transaction.begin_cursor.display = begin_lsn.into();
    transaction.commit_cursor.value = commit_lsn.into();
    transaction.commit_cursor.display = commit_lsn.into();
    transaction.changes[0].table = table.into();
    transaction.changes[0].source_cursor = transaction.begin_cursor.clone();
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn uuid_primary_key_probe(version: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "uuid_value",
        TargetColumnMetadata::new("target-uuid-definition")
            .with_native_type("varchar(128)")
            .with_charset("utf8mb4")
            .with_collation("utf8mb4_bin")
            .with_indexes([r#"unique_columns:["uuid_value"]"#]),
        [CapabilityProbeEntry::new(
            "target_type:varchar",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn uuid_singleton_unique_batch(operation: Operation) -> V04Transaction {
    let original = uuid_primary_key_batch(operation);
    let mut definition = original.definitions()[0].clone();
    definition.columns[0].primary_key_ordinal = Some(0);
    definition.columns[0].unique_constraint_member = Some(true);
    definition.columns[1].primary_key_ordinal = None;
    definition.columns[1].unique_constraint_member = Some(true);
    definition.columns[1].unique_singleton_full_value = Some(true);
    definition.columns[1].nullable = false;
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let change = &mut transaction.changes[0];
    for column in change
        .before
        .iter_mut()
        .chain(change.after.iter_mut())
        .flatten()
    {
        column.primary_key_ordinal = (column.name == "id").then_some(0);
    }
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn uuid_singleton_unique_batch_for_table(
    operation: Operation,
    table: &str,
    transaction_id: &str,
    begin_lsn: &str,
    commit_lsn: &str,
) -> V04Transaction {
    let original = uuid_singleton_unique_batch(operation);
    let mut definition = original.definitions()[0].clone();
    definition.table = table.into();
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    transaction.id = transaction_id.into();
    transaction.begin_cursor.value = begin_lsn.into();
    transaction.begin_cursor.display = begin_lsn.into();
    transaction.commit_cursor.value = commit_lsn.into();
    transaction.commit_cursor.display = commit_lsn.into();
    transaction.changes[0].table = table.into();
    transaction.changes[0].source_cursor = transaction.begin_cursor.clone();
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn mysql_v04_sinks_require_source_singleton_and_target_full_unique_index_for_uuid() {
    let batch = uuid_singleton_unique_batch(Operation::Insert);
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "uuid_value")
                .expect("a proven non-null singleton UUID key can use a bounded carrier");
            assert_eq!(
                recommendation.native_type,
                "varchar(128) character set utf8mb4 collate utf8mb4_bin"
            );
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[id_probe($version), uuid_primary_key_probe($version)],
                )
                .expect("target must preserve the independent UUID uniqueness");
            assert_eq!(
                plan.v04_outcome_summary().unwrap().fields[1].result,
                change_event::ConversionFieldResult::LogicalCarrierVerified
            );
            for indexes in [
                Vec::new(),
                vec![r#"unique_columns:["id","uuid_value"]"#.into()],
            ] {
                let mut unindexed = uuid_primary_key_probe($version);
                unindexed.column_metadata.indexes = indexes;
                unindexed.refresh_digest();
                assert!(
                    sink.plan_v04_with_probes(&batch, &[id_probe($version), unindexed])
                        .is_err(),
                    "a target without the exact standalone UUID unique index changes source semantics"
                );
            }
            for singleton in [None, Some(false)] {
                let mut source = batch.definitions()[0].clone();
                source.columns[1].unique_singleton_full_value = singleton;
                source = source.seal();
                assert!(
                    sink.recommend_v04_column(&source, "uuid_value").is_err(),
                    "composite or unknown source uniqueness cannot be guessed"
                );
            }
            let mut nullable = batch.definitions()[0].clone();
            nullable.columns[1].nullable = true;
            nullable = nullable.seal();
            assert!(
                sink.recommend_v04_column(&nullable, "uuid_value").is_err(),
                "nullable UUID uniqueness needs separate NULL-semantics evidence"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_plan_uuid_primary_key_carrier_for_insert_update_delete() {
    let batches = [
        uuid_primary_key_batch(Operation::Insert),
        uuid_primary_key_batch(Operation::Update),
        uuid_primary_key_batch(Operation::Delete),
    ];
    let old = mysql::Value::Bytes(
        serde_json::to_vec(&LogicalValue::Uuid {
            value: "550e8400-e29b-41d4-a716-446655440000".into(),
        })
        .unwrap(),
    );
    let new = mysql::Value::Bytes(
        serde_json::to_vec(&LogicalValue::Uuid {
            value: "550e8400-e29b-41d4-a716-446655440001".into(),
        })
        .unwrap(),
    );
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            for (index, batch) in batches.iter().enumerate() {
                let mut id = id_probe($version);
                id.column_metadata.indexes.clear();
                id.refresh_digest();
                let plan = sink
                    .plan_v04_with_probes(batch, &[id, uuid_primary_key_probe($version)])
                    .expect("UUID key carrier must bind the same bytes for writes and locators");
                let params = plan.parameters().next().unwrap();
                match index {
                    0 => assert_eq!(params, &[mysql::Value::Int(7), old.clone()]),
                    1 => assert_eq!(params, &[mysql::Value::Int(7), new.clone(), old.clone()]),
                    _ => assert_eq!(params, &[new.clone()]),
                }
                if index > 0 {
                    assert!(
                        plan.statements()
                            .next()
                            .unwrap()
                            .contains("CAST(`uuid_value` AS BINARY) = CAST(? AS BINARY)")
                    );
                }
            }
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_uuid_key_carrier_requires_exact_column_and_full_unique_index() {
    let batch = uuid_primary_key_batch(Operation::Insert);
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "uuid_value")
                .unwrap();
            for observed in [
                TargetColumnMetadata::new("wrong-size")
                    .with_native_type("varchar(64)")
                    .with_charset("utf8mb4")
                    .with_collation("utf8mb4_bin"),
                TargetColumnMetadata::new("wrong-collation")
                    .with_native_type("varchar(128)")
                    .with_charset("utf8mb4")
                    .with_collation("utf8mb4_general_ci"),
            ] {
                let mut probe = uuid_primary_key_probe($version);
                probe.column_metadata = observed;
                probe.refresh_digest();
                assert!(sink.qualify_v04_column(&recommendation, &probe).is_err());
            }
            let mut id = id_probe($version);
            id.column_metadata.indexes.clear();
            id.refresh_digest();
            let mut uuid = uuid_primary_key_probe($version);
            uuid.column_metadata.indexes.clear();
            uuid.refresh_digest();
            let error = sink.plan_v04_with_probes(&batch, &[id, uuid]).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("full-column target unique index")
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn xml_update_batch(insert: &V04Transaction) -> V04Transaction {
    let definition = insert.definitions()[0].clone();
    let mut transaction = insert.transaction().transaction().clone();
    transaction.id = "postgresql-source-1:0/C8".into();
    transaction.begin_cursor = transaction.commit_cursor.clone();
    transaction.commit_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/C8".into(),
        display: "0/C8".into(),
    };
    let change = &mut transaction.changes[0];
    change.operation = Operation::Update;
    change.source_cursor = transaction.begin_cursor.clone();
    change.before = change.after.clone();
    let xml = "<root>更新后</root>";
    change.after.as_mut().unwrap()[1].datum = Datum::Value(LogicalValue::Xml {
        bytes_base64url: URL_SAFE_NO_PAD.encode(xml.as_bytes()),
        text: Some(xml.into()),
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn mysql_v04_delete_does_not_claim_a_carrier_was_verified() {
    let inserted = xml_batch("sample");
    let mut transaction = inserted.transaction().transaction().clone();
    transaction.id = "postgresql-source-1:0/FA".into();
    transaction.begin_cursor = transaction.commit_cursor.clone();
    transaction.commit_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/FA".into(),
        display: "0/FA".into(),
    };
    let change = &mut transaction.changes[0];
    change.operation = Operation::Delete;
    change.source_cursor = transaction.begin_cursor.clone();
    change.before = change.after.take();
    let definition = inserted.definitions()[0].clone();
    let deleted = V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_with_probes(
                    &deleted,
                    &[id_probe($version), text_carrier_probe($version, "sample")],
                )
                .unwrap();
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "NATIVE_UNVERIFIED"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn array_batch(table: &str) -> V04Transaction {
    let original = xml_batch(table);
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "array_payload".into();
    definition.columns[1].native_type = "pg_catalog.int8[]".into();
    definition.columns[1].logical_type = Some(LogicalType::ArrayWithMetadata {
        element: Box::new(LogicalType::integer(true, 64)),
        dimensions: 2,
        lower_bounds: vec![2, 0],
    });
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let column = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    column.name = "array_payload".into();
    column.native_type = "pg_catalog.int8[]".into();
    column.datum = Datum::Value(LogicalValue::ArrayWithMetadata {
        elements: vec![
            LogicalValue::Integer {
                signed: true,
                bits: 64,
                value: "11".into(),
            },
            LogicalValue::Integer {
                signed: true,
                bits: 64,
                value: "12".into(),
            },
        ],
        dimensions: 2,
        lower_bounds: vec![2, 0],
        dimension_lengths: vec![1, 2],
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn mysql_v04_sinks_retain_postgresql_array_shape_in_logical_carrier() {
    let batch = array_batch("sample");
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "array_payload")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let mut carrier = text_carrier_probe($version, "sample");
            carrier.column = "array_payload".into();
            carrier.refresh_digest();
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), carrier])
                .unwrap();
            let mysql::Value::Bytes(bytes) = &plan.parameters().next().unwrap()[1] else {
                panic!("array carrier must be bound as text bytes")
            };
            let restored: LogicalValue = serde_json::from_slice(bytes).unwrap();
            assert_eq!(
                restored,
                LogicalValue::ArrayWithMetadata {
                    elements: vec![
                        LogicalValue::Integer {
                            signed: true,
                            bits: 64,
                            value: "11".into(),
                        },
                        LogicalValue::Integer {
                            signed: true,
                            bits: 64,
                            value: "12".into(),
                        },
                    ],
                    dimensions: 2,
                    lower_bounds: vec![2, 0],
                    dimension_lengths: vec![1, 2],
                }
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn text_carrier_probe(version: &str, table: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        table,
        "document",
        TargetColumnMetadata::new("target-document-definition")
            .with_native_type("longtext")
            .with_charset("utf8mb4")
            .with_collation("utf8mb4_bin"),
        [CapabilityProbeEntry::new(
            "target_type:longtext",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_xml_as_reversible_logical_carrier() {
    let batch = xml_batch("sample");
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "document")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[id_probe($version), text_carrier_probe($version, "sample")],
                )
                .unwrap();
            let parameter = &plan.parameters().next().unwrap()[1];
            let mysql::Value::Bytes(bytes) = parameter else {
                panic!("XML carrier must be bound as text bytes")
            };
            let restored: LogicalValue = serde_json::from_slice(bytes).unwrap();
            assert_eq!(
                restored,
                LogicalValue::Xml {
                    bytes_base64url: URL_SAFE_NO_PAD.encode("<root>数据库</root>".as_bytes()),
                    text: Some("<root>数据库</root>".into()),
                }
            );
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "CARRIER_VERIFIED_NATIVE_UNVERIFIED"
            );
            let fields = &plan.v04_outcome_summary().unwrap().fields;
            assert_eq!(fields.len(), 2);
            assert_eq!(
                fields[0].result,
                change_event::ConversionFieldResult::NativeUnverified
            );
            assert_eq!(
                fields[1].representation,
                change_event::ConversionRepresentationClass::LogicalCarrier
            );
            assert_eq!(
                fields[1].result,
                change_event::ConversionFieldResult::LogicalCarrierVerified
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn offset_time_value() -> LogicalValue {
    LogicalValue::OffsetTime {
        hour: 23,
        minute: 59,
        second: 58,
        microsecond: 123456,
        offset_seconds: 20_700,
    }
}

fn offset_time_batch(table: &str) -> V04Transaction {
    let original = xml_batch(table);
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "timetz_value".into();
    definition.columns[1].native_type = "time(6) with time zone".into();
    definition.columns[1].logical_type = Some(LogicalType::offset_time(6));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let column = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    column.name = "timetz_value".into();
    column.native_type = "time(6) with time zone".into();
    column.datum = Datum::Value(offset_time_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_offset_time_as_a_reversible_carrier() {
    let batch = offset_time_batch("sample");
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "timetz_value")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let mut carrier = text_carrier_probe($version, "sample");
            carrier.column = "timetz_value".into();
            carrier.refresh_digest();
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), carrier])
                .unwrap();
            let mysql::Value::Bytes(bytes) = &plan.parameters().next().unwrap()[1] else {
                panic!("offset time carrier must be bound as text bytes")
            };
            assert_eq!(
                serde_json::from_slice::<LogicalValue>(bytes).unwrap(),
                offset_time_value()
            );
            assert_eq!(
                plan.v04_outcome_summary().unwrap().fields[1].result,
                change_event::ConversionFieldResult::LogicalCarrierVerified
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn id_probe(version: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "id",
        TargetColumnMetadata::new("target-id-definition")
            .with_native_type("bigint")
            .with_indexes([r#"unique_columns:["id"]"#]),
        [CapabilityProbeEntry::new(
            "target_type:bigint",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

#[test]
fn mysql_v04_sinks_bind_definition_and_catalog_to_exact_decimal_insert() {
    let batch = insert_batch();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let probes = [
                id_probe($version),
                probe($version, "amount", "decimal(65,30)", 65, 30),
            ];
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_with_probes(&batch, &probes)
                .unwrap();
            assert_eq!(
                plan.statements().collect::<Vec<_>>(),
                ["INSERT INTO `CDC_test`.`sample` (`id`, `amount`) VALUES (?, ?);"]
            );
            assert_eq!(
                plan.parameters().next().unwrap(),
                &[
                    mysql::Value::Int(7),
                    mysql::Value::Bytes(
                        b"12345678901234567890.123456789012345678901234567890".to_vec()
                    ),
                ]
            );
            let outcome = plan.v04_outcome_summary().unwrap();
            assert_eq!(outcome.outcome, "NATIVE_UNVERIFIED");
            assert_eq!(
                outcome.source_definition_fingerprint,
                batch.definitions()[0].fingerprint
            );
            assert!(
                $adapter::SinkAdapter::new()
                    .plan_v04_with_probes(&batch, &probes[..1])
                    .is_err()
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn every_mysql_v04_sink_recommends_exact_decimal_and_blocks_rounding_column() {
    let source = source_definition();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink.recommend_v04_column(&source, "amount").unwrap();
            assert_eq!(recommendation.native_type, "decimal(65,30)");
            assert_eq!(recommendation.representation, "NATIVE");
            sink.qualify_v04_column(
                &recommendation,
                &probe($version, "amount", "decimal(65,30)", 65, 30),
            )
            .unwrap();
            let error = sink
                .qualify_v04_column(
                    &recommendation,
                    &probe($version, "amount", "decimal(65,29)", 65, 29),
                )
                .unwrap_err();
            assert!(error.to_string().contains("decimal(65,30)"));
            assert!(error.to_string().contains("decimal(65,29)"));
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

macro_rules! live_uuid_primary_key_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_uuid_key_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT NOT NULL, uuid_value VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, PRIMARY KEY(uuid_value)) ENGINE=InnoDB"
            ))?;
            let task = format!("v04uuidkey_{tag}");
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "uuid_value")?,
                ];
                let sink = $adapter::SinkAdapter::new();
                let insert = uuid_primary_key_batch_for_table(
                    Operation::Insert, &table, "postgresql-source-1:0/96", "0/4", "0/96",
                );
                let update = uuid_primary_key_batch_for_table(
                    Operation::Update, &table, "postgresql-source-1:0/C8", "0/96", "0/C8",
                );
                let delete = uuid_primary_key_batch_for_table(
                    Operation::Delete, &table, "postgresql-source-1:0/FA", "0/C8", "0/FA",
                );
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &insert.definitions()[0].source.id,
                    &"c".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                for (batch, position) in [(&insert, 150), (&update, 200), (&delete, 250)] {
                    let plan = sink.plan_v04_with_probes(batch, &probes)?;
                    let applied = checkpoint.apply(&plan)?;
                    assert_eq!(applied.checkpoint.position, position);
                    assert!(checkpoint.apply(&plan)?.already_applied);
                    if position != 250 {
                        let key = if position == 150 {
                            "550e8400-e29b-41d4-a716-446655440000"
                        } else {
                            "550e8400-e29b-41d4-a716-446655440001"
                        };
                        let stored: String = writer
                            .query_first(format!(
                                "SELECT uuid_value FROM CDC_test.`{table}` WHERE id=7"
                            ))?
                            .ok_or("missing UUID carrier row")?;
                        let restored: LogicalValue = serde_json::from_str(&stored)?;
                        assert_eq!(restored, LogicalValue::Uuid { value: key.into() });
                    }
                    let summary: String = writer
                        .exec_first(
                            "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                            (&task, plan.source_transaction_id()),
                        )?
                        .ok_or("missing UUID carrier outcome")?;
                    let summary: serde_json::Value = serde_json::from_str(&summary)?;
                    assert_eq!(summary["summary_format"], change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT);
                    if position != 250 {
                        let uuid_field = summary["fields"]
                            .as_array()
                            .ok_or("missing UUID outcome fields")?
                            .iter()
                            .find(|field| field["column"] == "uuid_value")
                            .ok_or("missing UUID carrier field outcome")?;
                        assert_eq!(uuid_field["result"], "LOGICAL_CARRIER_VERIFIED");
                    }
                }
                let remaining: Option<String> = writer.query_first(format!(
                    "SELECT uuid_value FROM CDC_test.`{table}` WHERE id=7"
                ))?;
                assert!(remaining.is_none());
                Ok(())
            })();
            let outcome_cleanup = writer.exec_drop(
                "DELETE FROM CDC.conversion_outcome WHERE task_id=?",
                (&task,),
            );
            let checkpoint_cleanup = writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,));
            let table_cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            outcome_cleanup?;
            checkpoint_cleanup?;
            table_cleanup?;
            Ok(())
        }
    };
}

live_uuid_primary_key_carrier!(
    mysql57_v04_live_uuid_primary_key_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_uuid_primary_key_carrier!(
    mysql80_v04_live_uuid_primary_key_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_uuid_primary_key_carrier!(
    mysql84_v04_live_uuid_primary_key_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_uuid_singleton_unique_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_uuid_unique_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT NOT NULL PRIMARY KEY, uuid_value VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, UNIQUE KEY uq_uuid_value(uuid_value)) ENGINE=InnoDB"
            ))?;
            let task = format!("v04uuidunique_{tag}");
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "uuid_value")?,
                ];
                assert!(probes[1]
                    .column_metadata
                    .indexes
                    .contains(&r#"unique_columns:["uuid_value"]"#.to_owned()));
                let sink = $adapter::SinkAdapter::new();
                let insert = uuid_singleton_unique_batch_for_table(
                    Operation::Insert, &table, "postgresql-source-1:0/96", "0/4", "0/96",
                );
                let update = uuid_singleton_unique_batch_for_table(
                    Operation::Update, &table, "postgresql-source-1:0/C8", "0/96", "0/C8",
                );
                let delete = uuid_singleton_unique_batch_for_table(
                    Operation::Delete, &table, "postgresql-source-1:0/FA", "0/C8", "0/FA",
                );
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &insert.definitions()[0].source.id,
                    &"c".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                for (batch, position) in [(&insert, 150), (&update, 200), (&delete, 250)] {
                    let plan = sink.plan_v04_with_probes(batch, &probes)?;
                    let applied = checkpoint.apply(&plan)?;
                    assert_eq!(applied.checkpoint.position, position);
                    assert!(checkpoint.apply(&plan)?.already_applied);
                    let stored: Option<String> = writer.query_first(format!(
                        "SELECT uuid_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?;
                    if position == 250 {
                        assert!(stored.is_none());
                    } else {
                        let expected = if position == 150 {
                            "550e8400-e29b-41d4-a716-446655440000"
                        } else {
                            "550e8400-e29b-41d4-a716-446655440001"
                        };
                        assert_eq!(
                            serde_json::from_str::<LogicalValue>(
                                stored.as_deref().ok_or("missing UUID unique carrier row")?
                            )?,
                            LogicalValue::Uuid { value: expected.into() }
                        );
                    }
                    let summary: String = writer
                        .exec_first(
                            "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                            (&task, plan.source_transaction_id()),
                        )?
                        .ok_or("missing UUID unique outcome")?;
                    let summary: serde_json::Value = serde_json::from_str(&summary)?;
                    assert_eq!(
                        summary["summary_format"],
                        change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT
                    );
                }
                Ok(())
            })();
            let outcome_cleanup = writer.exec_drop(
                "DELETE FROM CDC.conversion_outcome WHERE task_id=?",
                (&task,),
            );
            let checkpoint_cleanup =
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,));
            let table_cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            outcome_cleanup?;
            checkpoint_cleanup?;
            table_cleanup?;
            Ok(())
        }
    };
}

live_uuid_singleton_unique_carrier!(
    mysql57_v04_live_uuid_singleton_unique_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_uuid_singleton_unique_carrier!(
    mysql80_v04_live_uuid_singleton_unique_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_uuid_singleton_unique_carrier!(
    mysql84_v04_live_uuid_singleton_unique_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_decimal_probe {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let writer_user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let writer_password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(writer_user.clone()))
                    .pass(Some(writer_password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_sink_decimal_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, amount DECIMAL(65,30) NOT NULL) ENGINE=InnoDB"
            ))?;
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let batch = insert_batch_for_table(&table);
                let definition = &batch.definitions()[0];
                let sink = $adapter::SinkAdapter::new();
                let recommended = sink.recommend_v04_column(&definition, "amount")?;
                let mut config = $adapter::TargetConfig::new(host, writer_user, writer_password);
                config.port = port;
                let observed = $adapter::probe_target(&config, "CDC_test", &table, "amount")?;
                sink.qualify_v04_column(&recommended, &observed)?;
                let id = $adapter::probe_target(&config, "CDC_test", &table, "id")?;
                let probes = [id, observed];
                let plan = sink.plan_v04_with_probes(&batch, &probes)?;
                let task = format!("v04sink_{tag}");
                let binding = "a".repeat(64);
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &definition.source.id,
                    &binding,
                )?;
                checkpoint.initialize("binlog", "mysql-bin.000001", 4, None)?;
                writer.query_drop(format!(
                    "ALTER TABLE CDC_test.`{table}` MODIFY amount DECIMAL(65,29) NOT NULL"
                ))?;
                let stale = checkpoint.apply(&plan).unwrap_err();
                assert!(
                    stale.to_string().contains("v0.4 target catalog changed since preflight"),
                    "wrong-column plan must fail on catalog drift: {stale}"
                );
                assert_eq!(checkpoint.checkpoint().unwrap().position, 4);
                let absent: Option<i64> = writer.query_first(format!(
                    "SELECT id FROM CDC_test.`{table}` WHERE id=7"
                ))?;
                assert!(absent.is_none());
                writer.query_drop(format!(
                    "ALTER TABLE CDC_test.`{table}` MODIFY amount DECIMAL(65,30) NOT NULL"
                ))?;
                let applied = checkpoint.apply(&plan)?;
                assert_eq!(applied.statements_executed, 1);
                assert_eq!(applied.checkpoint.position, 150);
                let original = batch.transaction().transaction();
                assert_eq!(
                    checkpoint.resolve_commit_unknown(original)?,
                    change_event::CommitResolution::Applied
                );
                let mut conflicting_cursor = original.clone();
                conflicting_cursor.commit_cursor = mysql_cursor(151);
                assert_eq!(
                    checkpoint.resolve_commit_unknown(&conflicting_cursor)?,
                    change_event::CommitResolution::Unprovable,
                    "the same transaction ID at another cursor is not proof of this commit"
                );
                assert!(checkpoint.apply(&plan)?.already_applied);
                let mut changed_probes = probes.clone();
                changed_probes[1].column_metadata.definition_fingerprint =
                    "different-target-definition".into();
                changed_probes[1].refresh_digest();
                let changed_plan = sink.plan_v04_with_probes(&batch, &changed_probes)?;
                assert!(
                    checkpoint.apply(&changed_plan).is_err(),
                    "same source transaction cannot replay under different target evidence"
                );
                let stored: String = writer
                    .query_first(format!(
                        "SELECT CAST(amount AS CHAR) FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing written decimal")?;
                assert_eq!(
                    stored,
                    "12345678901234567890.123456789012345678901234567890"
                );
                let summary: String = writer
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, plan.source_transaction_id()),
                    )?
                    .ok_or("missing durable v0.4 conversion outcome")?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(summary["outcome"], "NATIVE_UNVERIFIED");
                let diagnostics = summary["diagnostics"]
                    .as_array()
                    .ok_or("missing per-statement diagnostics")?;
                assert_eq!(diagnostics.len(), 1);
                assert_eq!(diagnostics[0]["status"], "NO_WARNINGS");
                assert_eq!(diagnostics[0]["warning_count"], 0);
                assert_eq!(
                    summary["source_definition_fingerprint"],
                    definition.fingerprint
                );
                let mut duplicate = batch.transaction().transaction().clone();
                duplicate.id = "mysql-source-1:44".into();
                duplicate.begin_cursor = mysql_cursor(150);
                duplicate.commit_cursor = mysql_cursor(200);
                duplicate.changes[0].source_cursor = mysql_cursor(150);
                let duplicate = V04Transaction::new(
                    validate(duplicate)?,
                    vec![definition.clone()],
                    vec![definition.fingerprint.clone()],
                )?;
                let duplicate_plan = sink.plan_v04_with_probes(&duplicate, &probes)?;
                assert!(checkpoint.apply(&duplicate_plan).is_err());
                assert_eq!(checkpoint.checkpoint().unwrap().position, 150);
                let failed_summary: Option<String> = writer.exec_first(
                    "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                    (&task, duplicate_plan.source_transaction_id()),
                )?;
                assert!(failed_summary.is_none());
                drop(checkpoint);
                writer.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
            Ok(())
        }
    };
}

live_decimal_probe!(
    mysql57_v04_live_decimal_probe,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_decimal_probe!(
    mysql80_v04_live_decimal_probe,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_decimal_probe!(
    mysql84_v04_live_decimal_probe,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_xml_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_xml_carrier_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, document LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin) ENGINE=InnoDB"
            ))?;
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let batch = xml_batch(&table);
                let definition = &batch.definitions()[0];
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "document")?,
                ];
                let sink = $adapter::SinkAdapter::new();
                let plan = sink.plan_v04_with_probes(&batch, &probes)?;
                let task = format!("v04xml_{tag}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &definition.source.id,
                    &"b".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert_eq!(applied.checkpoint.position, 150);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: String = writer
                    .query_first(format!(
                        "SELECT document FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing XML carrier")?;
                let restored: LogicalValue = serde_json::from_str(&stored)?;
                assert_eq!(
                    restored,
                    LogicalValue::Xml {
                        bytes_base64url: URL_SAFE_NO_PAD.encode("<root>数据库</root>".as_bytes()),
                        text: Some("<root>数据库</root>".into()),
                    }
                );
                let summary: String = writer
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, plan.source_transaction_id()),
                    )?
                    .ok_or("missing carrier outcome")?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(summary["outcome"], "CARRIER_VERIFIED_NATIVE_UNVERIFIED");
                let update = xml_update_batch(&batch);
                let update_plan = sink.plan_v04_with_probes(&update, &probes)?;
                let updated = checkpoint.apply(&update_plan)?;
                assert_eq!(updated.checkpoint.position, 200);
                let stored_after_update: String = writer
                    .query_first(format!(
                        "SELECT document FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing updated XML carrier")?;
                let restored_after_update: LogicalValue =
                    serde_json::from_str(&stored_after_update)?;
                assert_eq!(
                    restored_after_update,
                    LogicalValue::Xml {
                        bytes_base64url: URL_SAFE_NO_PAD.encode("<root>更新后</root>".as_bytes()),
                        text: Some("<root>更新后</root>".into()),
                    }
                );
                drop(checkpoint);
                writer.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
            Ok(())
        }
    };
}

live_xml_carrier!(
    mysql57_v04_live_xml_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_xml_carrier!(
    mysql80_v04_live_xml_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_xml_carrier!(
    mysql84_v04_live_xml_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_offset_time_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_timetz_carrier_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, timetz_value LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin) ENGINE=InnoDB"
            ))?;
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let batch = offset_time_batch(&table);
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "timetz_value")?,
                ];
                let sink = $adapter::SinkAdapter::new();
                let plan = sink.plan_v04_with_probes(&batch, &probes)?;
                let task = format!("v04timetz_{tag}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &batch.definitions()[0].source.id,
                    &"b".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert_eq!(applied.checkpoint.position, 150);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: String = writer
                    .query_first(format!(
                        "SELECT timetz_value FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing offset time carrier")?;
                assert_eq!(serde_json::from_str::<LogicalValue>(&stored)?, offset_time_value());
                let summary: String = writer
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, plan.source_transaction_id()),
                    )?
                    .ok_or("missing offset time conversion outcome")?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(summary["fields"][1]["result"], "LOGICAL_CARRIER_VERIFIED");
                drop(checkpoint);
                writer.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
            Ok(())
        }
    };
}

live_offset_time_carrier!(
    mysql57_v04_live_offset_time_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_offset_time_carrier!(
    mysql80_v04_live_offset_time_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_offset_time_carrier!(
    mysql84_v04_live_offset_time_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_array_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_array_carrier_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, array_payload LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin) ENGINE=InnoDB"
            ))?;
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let batch = array_batch(&table);
                let definition = &batch.definitions()[0];
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "array_payload")?,
                ];
                let plan = $adapter::SinkAdapter::new().plan_v04_with_probes(&batch, &probes)?;
                let task = format!("v04array_{tag}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &definition.source.id,
                    &"c".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert_eq!(applied.checkpoint.position, 150);
                let stored: String = writer
                    .query_first(format!(
                        "SELECT array_payload FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing array carrier")?;
                let restored: LogicalValue = serde_json::from_str(&stored)?;
                let LogicalValue::ArrayWithMetadata {
                    elements,
                    dimensions,
                    lower_bounds,
                    dimension_lengths,
                } = restored
                else {
                    panic!("array shape was not preserved")
                };
                assert_eq!(elements.len(), 2);
                assert_eq!(dimensions, 2);
                assert_eq!(lower_bounds, [2, 0]);
                assert_eq!(dimension_lengths, [1, 2]);
                drop(checkpoint);
                writer.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
            Ok(())
        }
    };
}

live_array_carrier!(
    mysql57_v04_live_array_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_array_carrier!(
    mysql80_v04_live_array_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_array_carrier!(
    mysql84_v04_live_array_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

macro_rules! live_raw_carrier {
    ($name:ident, $adapter:ident, $port_name:literal, $default_port:literal) => {
        #[test]
        #[ignore = "requires a configured MySQL target test instance"]
        fn $name() -> Result<(), Box<dyn std::error::Error>> {
            let port: u16 = setting($port_name, $default_port).parse()?;
            let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
            let user = setting("CDC_MYSQL_WRITER_USER", "mysql_writer");
            let password = env::var("CDC_MYSQL_WRITER_PASSWORD")?;
            let mut writer = Conn::new(
                OptsBuilder::new()
                    .ip_or_hostname(Some(host.clone()))
                    .tcp_port(port)
                    .user(Some(user.clone()))
                    .pass(Some(password.clone())),
            )?;
            let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let table = format!("v04_raw_carrier_{tag}");
            writer.query_drop(format!(
                "CREATE TABLE CDC_test.`{table}` (id BIGINT PRIMARY KEY, raw_payload LONGBLOB NOT NULL) ENGINE=InnoDB"
            ))?;
            let result = (|| -> Result<(), Box<dyn std::error::Error>> {
                let batch = raw_batch(&table);
                let definition = &batch.definitions()[0];
                let mut config = $adapter::TargetConfig::new(host, user, password);
                config.port = port;
                let probes = [
                    $adapter::probe_target(&config, "CDC_test", &table, "id")?,
                    $adapter::probe_target(&config, "CDC_test", &table, "raw_payload")?,
                ];
                let plan = $adapter::SinkAdapter::new().plan_v04_with_probes(&batch, &probes)?;
                let task = format!("v04raw_{tag}");
                let mut checkpoint = $adapter::CheckpointWriter::open(
                    &config,
                    &task,
                    &definition.source.id,
                    &"d".repeat(64),
                )?;
                checkpoint.initialize("postgresql_lsn", "0/4", 4, None)?;
                let applied = checkpoint.apply(&plan)?;
                assert_eq!(applied.checkpoint.position, 150);
                assert!(checkpoint.apply(&plan)?.already_applied);
                let stored: Vec<u8> = writer
                    .query_first(format!(
                        "SELECT raw_payload FROM CDC_test.`{table}` WHERE id=7"
                    ))?
                    .ok_or("missing raw carrier")?;
                let restored: SourceRepresentationEnvelope = serde_json::from_slice(&stored)?;
                restored.validate()?;
                let Datum::SourceRepresentationEnvelope(expected) = &batch
                    .transaction()
                    .transaction()
                    .changes[0]
                    .after
                    .as_ref()
                    .unwrap()[1]
                    .datum
                else {
                    panic!("source did not publish an envelope")
                };
                assert_eq!(&restored, expected);
                let summary: String = writer
                    .exec_first(
                        "SELECT summary FROM CDC.conversion_outcome WHERE task_id=? AND source_transaction_id=?",
                        (&task, plan.source_transaction_id()),
                    )?
                    .ok_or("missing raw carrier outcome")?;
                let summary: serde_json::Value = serde_json::from_str(&summary)?;
                assert_eq!(
                    summary["outcome"],
                    "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
                );
                drop(checkpoint);
                writer.exec_drop("DELETE FROM CDC.conversion_outcome WHERE task_id=?", (&task,))?;
                writer.exec_drop("DELETE FROM CDC.log_info WHERE task_id=?", (&task,))?;
                Ok(())
            })();
            let cleanup = writer.query_drop(format!("DROP TABLE CDC_test.`{table}`"));
            result?;
            cleanup?;
            Ok(())
        }
    };
}

live_raw_carrier!(
    mysql57_v04_live_raw_carrier,
    mysql_5_7,
    "CDC_MYSQL57_PORT",
    "33061"
);
live_raw_carrier!(
    mysql80_v04_live_raw_carrier,
    mysql_8_0,
    "CDC_MYSQL80_PORT",
    "33062"
);
live_raw_carrier!(
    mysql84_v04_live_raw_carrier,
    mysql_8_4,
    "CDC_MYSQL84_PORT",
    "33063"
);

#[test]
fn mysql_v04_sinks_preserve_text_natively_or_in_a_tagged_carrier() {
    let utf8_batch = mysql_text_batch("utf8mb4", "café", "café".as_bytes());
    let latin1_batch = mysql_text_batch("latin1", "é", &[0xe9]);
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let utf8_recommendation = sink
                .recommend_v04_column(&utf8_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(utf8_recommendation.representation, "NATIVE");
            assert_eq!(
                utf8_recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            let utf8_plan = sink
                .plan_v04_with_probes(
                    &utf8_batch,
                    &[id_probe($version), mysql_text_probe($version)],
                )
                .unwrap();
            assert_eq!(
                utf8_plan.parameters().next().unwrap()[1],
                mysql::Value::Bytes("café".as_bytes().to_vec())
            );
            let mut mismatched_text_probe = mysql_text_probe($version);
            mismatched_text_probe.column_metadata.collation = Some("utf8mb4_general_ci".into());
            mismatched_text_probe.refresh_digest();
            assert!(
                sink.plan_v04_with_probes(
                    &utf8_batch,
                    &[id_probe($version), mismatched_text_probe],
                )
                .is_err()
            );

            let latin1_recommendation = sink
                .recommend_v04_column(&latin1_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(latin1_recommendation.representation, "COMMON_VALUE_CARRIER");
            let latin1_plan = sink
                .plan_v04_with_probes(
                    &latin1_batch,
                    &[id_probe($version), mysql_text_probe($version)],
                )
                .unwrap();
            let mysql::Value::Bytes(tagged) = &latin1_plan.parameters().next().unwrap()[1] else {
                panic!("non-UTF-8 text must be stored as a tagged value")
            };
            let restored: LogicalValue = serde_json::from_slice(tagged).unwrap();
            assert_eq!(
                restored,
                LogicalValue::Text {
                    charset: "latin1".into(),
                    bytes_base64url: URL_SAFE_NO_PAD.encode([0xe9]),
                    text: Some("é".into()),
                }
            );
            assert_eq!(
                latin1_plan.v04_outcome_summary().unwrap().outcome,
                "CARRIER_VERIFIED_NATIVE_UNVERIFIED"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_preserve_binary_as_native_blob_bytes() {
    let batch = mysql_binary_batch();
    let expected = [0, 1, 127, 128, 255];
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "longblob");
            assert_eq!(recommendation.representation, "NATIVE");
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), mysql_binary_probe($version)])
                .unwrap();
            assert_eq!(
                plan.parameters().next().unwrap()[1],
                mysql::Value::Bytes(expected.to_vec())
            );
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "NATIVE_UNVERIFIED"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_preserve_finite_mysql_floats_natively_and_postgresql_floats_in_a_carrier() {
    let mysql_batch = mysql_float_batch("mysql", 32);
    let postgresql_batch = mysql_float_batch("postgresql", 64);
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let mysql_recommendation = sink
                .recommend_v04_column(&mysql_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(mysql_recommendation.native_type, "float");
            assert_eq!(mysql_recommendation.representation, "NATIVE");
            let mysql_plan = sink
                .plan_v04_with_probes(
                    &mysql_batch,
                    &[id_probe($version), mysql_float_probe($version, "float")],
                )
                .unwrap();
            assert_eq!(
                mysql_plan.parameters().next().unwrap()[1],
                mysql::Value::Float(1.5)
            );

            let pg_recommendation = sink
                .recommend_v04_column(&postgresql_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(
                pg_recommendation.representation, "COMMON_VALUE_CARRIER",
                "PostgreSQL float can contain NaN and infinities that MySQL FLOAT cannot preserve"
            );
            let pg_plan = sink
                .plan_v04_with_probes(
                    &postgresql_batch,
                    &[id_probe($version), mysql_text_probe($version)],
                )
                .unwrap();
            let mysql::Value::Bytes(tagged) = &pg_plan.parameters().next().unwrap()[1] else {
                panic!("PostgreSQL float values must use the tagged carrier on MySQL")
            };
            let restored: LogicalValue = serde_json::from_slice(tagged).unwrap();
            assert_eq!(
                restored,
                LogicalValue::Float {
                    bits: 64,
                    ieee754_hex: format!("{:016x}", 1.5_f64.to_bits()),
                }
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_json_as_a_tagged_value() {
    let batch = mysql_json_batch();
    let expected = mysql_json_value();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            assert_eq!(
                recommendation.native_type,
                "longtext character set utf8mb4 collate utf8mb4_bin"
            );
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), mysql_text_probe($version)])
                .unwrap();
            let mysql::Value::Bytes(tagged) = &plan.parameters().next().unwrap()[1] else {
                panic!("PostgreSQL JSON must be stored in the tagged value carrier")
            };
            let restored: LogicalValue = serde_json::from_slice(tagged).unwrap();
            assert_eq!(restored, expected);
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_preserve_postgresql_bit_string_order_and_padding_in_a_carrier() {
    let batch = mysql_bit_string_batch();
    let expected = mysql_bit_string_value();
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let plan = sink
                .plan_v04_with_probes(&batch, &[id_probe($version), mysql_text_probe($version)])
                .unwrap();
            let mysql::Value::Bytes(tagged) = &plan.parameters().next().unwrap()[1] else {
                panic!("bit string values must use the tagged carrier")
            };
            let restored: LogicalValue = serde_json::from_slice(tagged).unwrap();
            assert_eq!(restored, expected);
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_accept_catalog_year_four_alias_for_recommended_year() {
    let batch = mysql_temporal_batch(
        "mysql",
        LogicalType::year(),
        "year",
        LogicalValue::Year { value: 2024 },
    );
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "year");
            sink.qualify_v04_column(&recommendation, &mysql_temporal_probe($version, "year(4)"))
                .unwrap();
            assert!(
                sink.qualify_v04_column(
                    &recommendation,
                    &mysql_temporal_probe($version, "year(2)")
                )
                .is_err()
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_preserve_temporal_precision_and_cross_source_values() {
    let native_cases = vec![
        (
            LogicalType::date(),
            "date",
            LogicalValue::Date {
                year: 2024,
                month: 1,
                day: 2,
            },
            "date",
            mysql::Value::Date(2024, 1, 2, 0, 0, 0, 0),
        ),
        (
            LogicalType::LocalDatetime {
                fractional_precision: 3,
            },
            "datetime(3)",
            LogicalValue::LocalDatetime {
                year: 2024,
                month: 1,
                day: 2,
                hour: 12,
                minute: 34,
                second: 56,
                microsecond: 123_000,
            },
            "datetime(3)",
            mysql::Value::Date(2024, 1, 2, 12, 34, 56, 123_000),
        ),
        (
            LogicalType::Duration {
                fractional_precision: 6,
            },
            "time(6)",
            LogicalValue::Duration {
                negative: false,
                hours: 25,
                minutes: 2,
                seconds: 3,
                microsecond: 123_456,
            },
            "time(6)",
            mysql::Value::Time(false, 1, 1, 2, 3, 123_456),
        ),
        (
            LogicalType::year(),
            "year",
            LogicalValue::Year { value: 2024 },
            "year",
            mysql::Value::UInt(2024),
        ),
    ];
    let carrier_cases = vec![
        (
            LogicalType::date(),
            "date",
            LogicalValue::Date {
                year: 500_000,
                month: 1,
                day: 2,
            },
        ),
        (
            LogicalType::LocalTime {
                fractional_precision: 6,
            },
            "time(6) without time zone",
            LogicalValue::LocalTime {
                hour: 24,
                minute: 0,
                second: 0,
                microsecond: 0,
            },
        ),
        (
            LogicalType::LocalDatetime {
                fractional_precision: 6,
            },
            "timestamp(6) without time zone",
            LogicalValue::LocalDatetime {
                year: 2024,
                month: 1,
                day: 2,
                hour: 12,
                minute: 34,
                second: 56,
                microsecond: 123_456,
            },
        ),
        (
            LogicalType::instant(6),
            "timestamp(6) with time zone",
            LogicalValue::Instant {
                unix_seconds: "4102444800".into(),
                nanoseconds: 123_456_000,
            },
        ),
        (
            LogicalType::duration(6),
            "interval",
            LogicalValue::Duration {
                negative: false,
                hours: 900,
                minutes: 1,
                seconds: 2,
                microsecond: 123_456,
            },
        ),
        (
            LogicalType::year(),
            "integer",
            LogicalValue::Year { value: 2024 },
        ),
    ];
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            for (logical_type, source_native, value, target_type, expected_parameter) in
                &native_cases
            {
                let batch = mysql_temporal_batch(
                    "mysql",
                    logical_type.clone(),
                    source_native,
                    value.clone(),
                );
                let recommendation = sink
                    .recommend_v04_column(&batch.definitions()[0], "payload")
                    .unwrap();
                assert_eq!(&recommendation.native_type, target_type);
                assert_eq!(recommendation.representation, "NATIVE");
                let plan = sink
                    .plan_v04_with_probes(
                        &batch,
                        &[
                            id_probe($version),
                            mysql_temporal_probe($version, target_type),
                        ],
                    )
                    .unwrap();
                assert_eq!(&plan.parameters().next().unwrap()[1], expected_parameter);
            }
            for (logical_type, source_native, value) in &carrier_cases {
                let batch = mysql_temporal_batch(
                    "postgresql",
                    logical_type.clone(),
                    source_native,
                    value.clone(),
                );
                let recommendation = sink
                    .recommend_v04_column(&batch.definitions()[0], "payload")
                    .unwrap();
                assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
                let plan = sink
                    .plan_v04_with_probes(&batch, &[id_probe($version), mysql_text_probe($version)])
                    .unwrap();
                let mysql::Value::Bytes(tagged) = &plan.parameters().next().unwrap()[1] else {
                    panic!("cross-source temporal value must use a reversible carrier")
                };
                assert_eq!(
                    &serde_json::from_slice::<LogicalValue>(tagged).unwrap(),
                    value
                );
            }
            let (logical_type, source_native, value, _, _) = &native_cases[1];
            let batch =
                mysql_temporal_batch("mysql", logical_type.clone(), source_native, value.clone());
            assert!(
                sink.plan_v04_with_probes(
                    &batch,
                    &[
                        id_probe($version),
                        mysql_temporal_probe($version, "datetime(6)"),
                    ],
                )
                .is_err(),
                "fractional precision mismatch must block the route"
            );
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn mysql_v04_sinks_recommend_carriers_for_structured_and_vendor_specific_types() {
    let families = mysql_structured_carrier_types();
    macro_rules! check {
        ($adapter:ident) => {{
            let sink = $adapter::SinkAdapter::new();
            for (logical_type, native_type) in &families {
                let mut definition = source_definition();
                definition.columns[1].name = "payload".into();
                definition.columns[1].native_type = (*native_type).into();
                definition.columns[1].logical_type = Some(logical_type.clone());
                definition = definition.seal();
                let recommendation = sink
                    .recommend_v04_column(&definition, "payload")
                    .unwrap_or_else(|error| panic!("no carrier for {native_type}: {error}"));
                assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
                assert_eq!(
                    recommendation.native_type,
                    "longtext character set utf8mb4 collate utf8mb4_bin"
                );
            }
        }};
    }
    check!(mysql_5_7);
    check!(mysql_8_0);
    check!(mysql_8_4);
}

fn mysql_structured_carrier_types() -> Vec<(LogicalType, &'static str)> {
    let integer = LogicalType::integer(true, 32);
    vec![
        (
            LogicalType::Enum {
                members: vec!["red".into(), "blue".into()],
            },
            "enum('red','blue')",
        ),
        (
            LogicalType::Set {
                members: vec!["read".into(), "write".into()],
            },
            "set('read','write')",
        ),
        (LogicalType::spatial("point", Some(4326), 2), "geometry"),
        (LogicalType::invalid_temporal("datetime"), "datetime"),
        (LogicalType::network("ipv4", false), "inet"),
        (LogicalType::calendar_interval(6), "interval"),
        (LogicalType::xml(), "xml"),
        (
            LogicalType::Array {
                element: Box::new(integer.clone()),
            },
            "integer[]",
        ),
        (
            LogicalType::array_with_metadata(integer.clone(), 2, vec![2, 0]),
            "integer[]",
        ),
        (
            LogicalType::Struct {
                fields: vec![change_event::LogicalField {
                    name: "value".into(),
                    logical_type: integer.clone(),
                    nullable: false,
                }],
            },
            "record",
        ),
        (
            LogicalType::Map {
                key: Box::new(LogicalType::text("UTF8", None)),
                value: Box::new(integer.clone()),
            },
            "hstore",
        ),
        (
            LogicalType::Range {
                element: Box::new(integer.clone()),
            },
            "int4range",
        ),
        (
            LogicalType::MultiRange {
                element: Box::new(integer.clone()),
            },
            "int4multirange",
        ),
        (
            LogicalType::domain(
                "positive_int",
                integer,
                vec!["CHECK (VALUE > 0)".into()],
                false,
                None,
                format!("sha256:{}", "a".repeat(64)),
            ),
            "positive_int",
        ),
    ]
}

fn mysql_bit_string_value() -> LogicalValue {
    LogicalValue::BitString {
        bytes_base64url: URL_SAFE_NO_PAD.encode([0xb0_u8, 0]),
        bit_length: 10,
        padding: change_event::BitPadding::Zero,
        bit_order: change_event::BitOrder::MsbFirst,
    }
}

fn mysql_bit_string_batch() -> V04Transaction {
    let original = xml_batch("sample");
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "bit(10)".into();
    definition.columns[1].logical_type = Some(LogicalType::bit_string(10));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "bit(10)".into();
    payload.datum = Datum::Value(mysql_bit_string_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_json_value() -> LogicalValue {
    LogicalValue::Json {
        value: change_event::JsonValue::Object(vec![
            change_event::JsonEntry {
                key: "count".into(),
                value: change_event::JsonValue::UnsignedInteger("9007199254740993".into()),
            },
            change_event::JsonEntry {
                key: "label".into(),
                value: change_event::JsonValue::String("café".into()),
            },
        ]),
    }
}

fn mysql_json_batch() -> V04Transaction {
    let original = xml_batch("sample");
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "jsonb".into();
    definition.columns[1].logical_type = Some(LogicalType::json());
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "jsonb".into();
    payload.datum = Datum::Value(mysql_json_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_float_batch(source_kind: &str, bits: u8) -> V04Transaction {
    let original = if source_kind == "postgresql" {
        xml_batch("sample")
    } else {
        insert_batch_for_table("sample")
    };
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = if bits == 32 {
        "real"
    } else {
        "double precision"
    }
    .into();
    definition.columns[1].logical_type = Some(LogicalType::float(bits));
    definition.columns[1].value_domain =
        (source_kind == "mysql").then_some(change_event::V04ValueDomain::FiniteFloat);
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = definition.columns[1].native_type.clone();
    payload.datum = Datum::Value(LogicalValue::Float {
        bits,
        ieee754_hex: if bits == 32 {
            format!("{:08x}", 1.5_f32.to_bits())
        } else {
            format!("{:016x}", 1.5_f64.to_bits())
        },
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_float_probe(version: &str, target_type: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "payload",
        TargetColumnMetadata::new("target-payload-definition").with_native_type(target_type),
        [CapabilityProbeEntry::new(
            format!("target_type:{target_type}"),
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn mysql_binary_batch() -> V04Transaction {
    let original = insert_batch_for_table("sample");
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "varbinary(8)".into();
    definition.columns[1].logical_type = Some(LogicalType::binary(Some(8)));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "varbinary(8)".into();
    payload.datum = Datum::Value(LogicalValue::Binary {
        bytes_base64url: URL_SAFE_NO_PAD.encode([0, 1, 127, 128, 255]),
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_binary_probe(version: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "payload",
        TargetColumnMetadata::new("target-payload-definition").with_native_type("longblob"),
        [CapabilityProbeEntry::new(
            "target_type:longblob",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn mysql_text_batch(charset: &str, text: &str, bytes: &[u8]) -> V04Transaction {
    let original = insert_batch_for_table("sample");
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "varchar(32)".into();
    definition.columns[1].logical_type = Some(LogicalType::text(charset, Some(32)));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "varchar(32)".into();
    payload.datum = Datum::Value(LogicalValue::Text {
        charset: charset.into(),
        bytes_base64url: URL_SAFE_NO_PAD.encode(bytes),
        text: Some(text.into()),
    });
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_temporal_batch(
    source_kind: &str,
    logical_type: LogicalType,
    source_native_type: &str,
    value: LogicalValue,
) -> V04Transaction {
    let original = if source_kind == "postgresql" {
        xml_batch("sample")
    } else {
        insert_batch_for_table("sample")
    };
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = source_native_type.into();
    definition.columns[1].value_domain = if source_kind == "mysql" {
        match &logical_type {
            LogicalType::Date => Some(change_event::V04ValueDomain::DateYears1000To9999),
            LogicalType::LocalDatetime { .. } => {
                Some(change_event::V04ValueDomain::LocalDatetimeYears1000To9999)
            }
            LogicalType::Duration { .. } => {
                Some(change_event::V04ValueDomain::DurationWithin838Hours)
            }
            LogicalType::Year => Some(change_event::V04ValueDomain::YearZeroOr1901To2155),
            _ => None,
        }
    } else {
        None
    };
    definition.columns[1].logical_type = Some(logical_type);
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = source_native_type.into();
    payload.datum = Datum::Value(value);
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn mysql_temporal_probe(version: &str, target_type: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "payload",
        TargetColumnMetadata::new("target-payload-definition").with_native_type(target_type),
        [CapabilityProbeEntry::new(
            format!("target_type:{target_type}"),
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn mysql_text_probe(version: &str) -> TargetCapabilityProbe {
    let metadata = TargetColumnMetadata::new("target-payload-definition")
        .with_native_type("longtext")
        .with_charset("utf8mb4")
        .with_collation("utf8mb4_bin");
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "payload",
        metadata,
        [CapabilityProbeEntry::new(
            "target_type:longtext",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}
