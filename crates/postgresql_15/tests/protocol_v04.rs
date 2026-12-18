use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ChangeTransaction, ColumnDatum, ConnectorIdentity,
    Datum, LogicalType, LogicalValue, Operation, RowChange, ServerBuildIdentity, Source,
    SourceCursor, SourceRepresentationContext, SourceRepresentationEnvelope,
    SourceRepresentationFormat, TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile,
    V04ColumnDefinition, V04TableDefinition, V04Transaction, validate,
};
use postgresql_15::{Parameter, SinkAdapter};

#[test]
fn finite_interval_source_definition_uses_a_new_codec_identity() {
    assert_eq!(
        postgresql_15::MAPPING_VERSION,
        "postgresql-15.source-type-mapping.v4"
    );
    assert_eq!(
        postgresql_15::MAPPING_VERSION_16,
        "postgresql-16.source-type-mapping.v4"
    );
    assert_eq!(
        postgresql_15::MAPPING_VERSION_17,
        "postgresql-17.source-type-mapping.v3"
    );
}

fn definition() -> V04TableDefinition {
    V04TableDefinition {
        source: Source {
            kind: "mysql".into(),
            version: "5.7.44".into(),
            id: "source-1".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: "cursor-42".into(),
            display: "binlog:42".into(),
        },
        codec_version: "mysql-5.7.source-type-mapping.v1".into(),
        server_build: "5.7.44".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "id".into(),
            native_type: "bigint(20)".into(),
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
    .seal()
}

fn probe(native_type: &str, type_oid: u64) -> TargetCapabilityProbe {
    probe_column("id", native_type, type_oid)
}

fn probe_column(column: &str, native_type: &str, type_oid: u64) -> TargetCapabilityProbe {
    let indexes = if column == "id" {
        vec!["unique_columns:[\"id\"]"]
    } else {
        Vec::new()
    };
    let mut metadata = TargetColumnMetadata::new("target-column-definition")
        .with_native_type(native_type)
        .with_indexes(indexes);
    metadata.type_oid = Some(type_oid);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("postgresql", "community", "15.7", "postgres-150007"),
        "CDC_test",
        "sample",
        column,
        metadata,
        [CapabilityProbeEntry::new(
            "target_type:pg_catalog.bigint",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new(
            "pg15",
            [
                ("TimeZone", "UTC"),
                ("server_encoding", "UTF8"),
                ("client_encoding", "UTF8"),
            ],
        ),
    )
}

#[test]
fn pg15_recommends_bigint_and_accepts_catalog_proven_int8_alias() {
    let source = definition();
    let sink = SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&source, "id").unwrap();
    assert_eq!(recommendation.native_type, "bigint");
    assert_eq!(recommendation.representation, "NATIVE");
    sink.qualify_v04_column(&recommendation, &probe("int8", 20))
        .unwrap();
}

#[test]
fn pg15_recommends_native_timetz_for_offset_time_values() {
    let mut source = definition();
    source.columns[0].native_type = "time with time zone".into();
    source.columns[0].logical_type = Some(LogicalType::offset_time(6));
    let source = source.seal();
    let recommendation = SinkAdapter::new()
        .recommend_v04_column(&source, "id")
        .expect("OffsetTime should have a qualified PostgreSQL native target");

    assert_eq!(recommendation.native_type, "time with time zone");
    assert_eq!(recommendation.representation, "NATIVE");

    let mut default_precision = probe("time with time zone", 1266);
    default_precision.column_metadata.typmod = Some(-1);
    default_precision.refresh_digest();
    SinkAdapter::new()
        .qualify_v04_column(&recommendation, &default_precision)
        .expect("default timetz precision should preserve source precision 6");

    let mut explicit_precision = probe("time(6) with time zone", 1266);
    explicit_precision.column_metadata.typmod = Some(6);
    explicit_precision.refresh_digest();
    SinkAdapter::new()
        .qualify_v04_column(&recommendation, &explicit_precision)
        .expect("explicit precision 6 should preserve source precision 6");

    let mut lower_precision = probe("time(3) with time zone", 1266);
    lower_precision.column_metadata.typmod = Some(3);
    lower_precision.refresh_digest();
    assert!(
        SinkAdapter::new()
            .qualify_v04_column(&recommendation, &lower_precision)
            .is_err(),
        "lower target precision must not silently round source microseconds"
    );
}

#[test]
fn pg15_recommends_native_timestamptz_for_mysql_timestamp_values() {
    let mut source = definition();
    source.columns[0].native_type = "timestamp".into();
    source.columns[0].logical_type = Some(LogicalType::Instant {
        fractional_precision: 0,
    });
    source.columns[0].value_domain = Some(change_event::V04ValueDomain::MySqlTimestamp1970To2038);
    let source = source.seal();

    let recommendation = SinkAdapter::new()
        .recommend_v04_column(&source, "id")
        .expect("bounded MySQL TIMESTAMP values fit PostgreSQL timestamptz");

    assert_eq!(recommendation.native_type, "timestamptz(0)");
    assert_eq!(recommendation.representation, "NATIVE");
}

#[test]
fn pg15_preserves_unsigned_64_bit_integer_in_exact_numeric_column() {
    let mut source = definition();
    source.columns[0].native_type = "bigint unsigned".into();
    source.columns[0].logical_type = Some(LogicalType::integer(false, 64));
    let source = source.seal();
    let value = "18446744073709551615";
    let cursor = source.effective_cursor.clone();
    let transaction = validate(ChangeTransaction {
        source: source.source.clone(),
        id: "source-1:u64-max".into(),
        begin_cursor: cursor.clone(),
        commit_cursor: cursor.clone(),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: source.schema.clone(),
            table: source.table.clone(),
            source_cursor: cursor,
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: "id".into(),
                native_type: "bigint unsigned".into(),
                primary_key_ordinal: Some(0),
                generated: false,
                collation: None,
                datum: Datum::Value(LogicalValue::Integer {
                    signed: false,
                    bits: 64,
                    value: value.into(),
                }),
            }]),
        }],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![source.clone()],
        vec![source.fingerprint.clone()],
    )
    .unwrap();
    let sink = SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&source, "id").unwrap();
    assert_eq!(recommendation.native_type, "numeric(20,0)");
    assert_eq!(recommendation.representation, "NATIVE");
    let mut exact = probe("numeric(20,0)", 1700);
    exact.column_metadata.typmod = Some((20 << 16) + 4);
    exact.refresh_digest();
    let plan = sink.plan_v04(&batch, &exact).unwrap();
    assert!(
        matches!(plan.parameters().next().unwrap()[0], Parameter::Numeric(ref n) if n == value)
    );
    assert!(
        plan.statements()
            .next()
            .unwrap()
            .contains("CAST($1 AS numeric)")
    );

    let mut narrow = probe("numeric(19,0)", 1700);
    narrow.column_metadata.typmod = Some((19 << 16) + 4);
    narrow.refresh_digest();
    let error = sink
        .qualify_v04_column(&recommendation, &narrow)
        .unwrap_err();
    assert!(error.to_string().contains("numeric(20,0)"));
    assert!(error.to_string().contains("numeric(19,0)"));
}

#[test]
fn pg15_recommends_exact_numeric_precision_and_scale_for_decimal() {
    let mut source = definition();
    source.columns.push(V04ColumnDefinition {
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
    });
    let source = source.seal();
    let sink = SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&source, "amount").unwrap();
    assert_eq!(recommendation.native_type, "numeric(65,30)");
    assert_eq!(recommendation.representation, "NATIVE");
    let mut exact = probe_column("amount", "numeric(65,30)", 1700);
    exact.column_metadata.typmod = Some(((65_i64 << 16) | 30) + 4);
    exact.refresh_digest();
    sink.qualify_v04_column(&recommendation, &exact).unwrap();
    let mut rounded = probe_column("amount", "numeric(65,29)", 1700);
    rounded.column_metadata.typmod = Some(((65_i64 << 16) | 29) + 4);
    rounded.refresh_digest();
    let error = sink
        .qualify_v04_column(&recommendation, &rounded)
        .unwrap_err();
    assert!(error.to_string().contains("numeric(65,30)"));
    assert!(error.to_string().contains("numeric(65,29)"));
}

#[test]
fn pg15_preserves_unknown_source_representation_in_verified_bytea_carrier() {
    let mut source = definition();
    let digest = format!("sha256:{}", "a".repeat(64));
    source.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "opaque".into(),
        native_type: "opaque_type".into(),
        logical_type: Some(LogicalType::raw(
            "mysql.binlog.raw.v1",
            "opaque_type",
            &digest,
            "binary",
        )),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: true,
        generated: false,
        source_type_identity: Some("mysql.opaque_type".into()),
        collation: None,
    });
    let source = source.seal();
    let cursor = source.effective_cursor.clone();
    let envelope = SourceRepresentationEnvelope::new(
        SourceRepresentationContext {
            connector: ConnectorIdentity::new("mysql", "5.7"),
            server_build: ServerBuildIdentity::new("mysql", "community", "5.7.44", "fixture"),
            source_type_identity: "mysql.opaque_type".into(),
            source_type_definition_digest: digest,
            protocol: "mysql.binlog.v1".into(),
            format: SourceRepresentationFormat::Binary,
            type_metadata: Default::default(),
            source_cursor: cursor.clone(),
        },
        "binary",
        &[0x00, 0xff, 0x80, 0x41],
    );
    let transaction = validate(ChangeTransaction {
        source: source.source.clone(),
        id: "source-1:opaque".into(),
        begin_cursor: cursor.clone(),
        commit_cursor: cursor.clone(),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: source.schema.clone(),
            table: source.table.clone(),
            source_cursor: cursor,
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![
                ColumnDatum {
                    ordinal: 0,
                    name: "id".into(),
                    native_type: "bigint(20)".into(),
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
                    name: "opaque".into(),
                    native_type: "opaque_type".into(),
                    primary_key_ordinal: None,
                    generated: false,
                    collation: None,
                    datum: Datum::SourceRepresentationEnvelope(envelope.clone()),
                },
            ]),
        }],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![source.clone()],
        vec![source.fingerprint.clone()],
    )
    .unwrap();
    let sink = SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&source, "opaque").unwrap();
    assert_eq!(recommendation.native_type, "bytea");
    assert_eq!(
        recommendation.representation,
        "SOURCE_REPRESENTATION_CARRIER"
    );
    let plan = sink
        .plan_v04_with_probes(
            &batch,
            &[
                probe_column("id", "bigint", 20),
                probe_column("opaque", "bytea", 17),
            ],
        )
        .unwrap();
    let values = plan.parameters().next().unwrap();
    assert!(
        matches!(&values[1], Parameter::Binary(bytes) if serde_json::from_slice::<SourceRepresentationEnvelope>(bytes).unwrap() == envelope)
    );
    assert_eq!(
        plan.v04_outcome_summary().unwrap().outcome,
        "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
    );
    let wrong = sink
        .qualify_v04_column(&recommendation, &probe_column("opaque", "text", 25))
        .unwrap_err();
    assert!(wrong.to_string().contains("bytea"));
    assert!(wrong.to_string().contains("text"));
}

#[test]
fn pg15_recommends_a_recoverable_carrier_for_mysql_set() {
    let mut source = definition();
    source.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "set_value".into(),
        native_type: "set('alpha','beta')".into(),
        logical_type: Some(LogicalType::Set {
            members: vec!["alpha".into(), "beta".into()],
        }),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: true,
        generated: false,
        source_type_identity: None,
        collation: None,
    });
    let source = source.seal();
    let recommendation = SinkAdapter::new()
        .recommend_v04_column(&source, "set_value")
        .unwrap();
    assert_eq!(recommendation.native_type, "text");
    assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
}

#[test]
fn pg15_v04_writes_a_tagged_set_carrier_and_retains_a_readback_check() {
    let mut definition = definition();
    definition.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "set_value".into(),
        native_type: "set('alpha','beta')".into(),
        logical_type: Some(LogicalType::Set {
            members: vec!["alpha".into(), "beta".into()],
        }),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: true,
        generated: false,
        source_type_identity: None,
        collation: None,
    });
    let definition = definition.seal();
    let source = definition.source.clone();
    let cursor = definition.effective_cursor.clone();
    let transaction = validate(ChangeTransaction {
        source,
        id: "source-1:carrier-42".into(),
        begin_cursor: cursor.clone(),
        commit_cursor: cursor.clone(),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: cursor,
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![
                ColumnDatum {
                    ordinal: 0,
                    name: "id".into(),
                    native_type: "bigint(20)".into(),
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
                    name: "set_value".into(),
                    native_type: "set('alpha','beta')".into(),
                    primary_key_ordinal: None,
                    generated: false,
                    collation: None,
                    datum: Datum::Value(LogicalValue::Set {
                        members: vec!["alpha".into(), "beta".into()],
                    }),
                },
            ]),
        }],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    let plan = SinkAdapter::new()
        .plan_v04_with_probes(
            &batch,
            &[
                probe_column("id", "bigint", 20),
                probe_column("set_value", "text", 25),
            ],
        )
        .unwrap();
    assert!(plan.statements().next().unwrap().contains("$2"));
    let values = plan.parameters().next().unwrap();
    assert!(matches!(&values[1], Parameter::Text(text) if text.contains("\"type\":\"set\"")));
    assert_eq!(
        plan.v04_outcome_summary().unwrap().outcome,
        "CARRIER_VERIFIED_NATIVE_UNVERIFIED"
    );
    let mut foreign_probe = probe_column("set_value", "text", 25);
    foreign_probe.database = "another_database".into();
    foreign_probe.refresh_digest();
    assert!(
        SinkAdapter::new()
            .plan_v04_with_probes(&batch, &[probe_column("id", "bigint", 20), foreign_probe],)
            .is_err(),
        "probes from different target databases cannot form one plan"
    );
}

#[test]
fn pg15_blocks_wrong_precreated_column_with_required_and_actual_types() {
    let source = definition();
    let sink = SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&source, "id").unwrap();
    let error = sink
        .qualify_v04_column(&recommendation, &probe("integer", 23))
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("bigint"));
    assert!(message.contains("integer"));
}

#[test]
fn pg15_v04_plan_carries_unverified_native_outcome_without_field_values() {
    let definition = definition();
    let source = definition.source.clone();
    let cursor = definition.effective_cursor.clone();
    let row = RowChange {
        database: None,
        operation: Operation::Insert,
        schema: definition.schema.clone(),
        table: definition.table.clone(),
        source_cursor: cursor.clone(),
        source_timestamp: 1,
        schema_basis: "information_schema_at_capture".into(),
        before: None,
        after: Some(vec![ColumnDatum {
            ordinal: 0,
            name: "id".into(),
            native_type: "bigint(20)".into(),
            primary_key_ordinal: Some(0),
            generated: false,
            collation: None,
            datum: Datum::Value(LogicalValue::Integer {
                signed: true,
                bits: 64,
                value: "7".into(),
            }),
        }]),
    };
    let transaction = validate(ChangeTransaction {
        source,
        id: "source-1:42".into(),
        begin_cursor: cursor.clone(),
        commit_cursor: cursor,
        changes: vec![row],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    let plan = SinkAdapter::new()
        .plan_v04(&batch, &probe("bigint", 20))
        .unwrap();
    assert!(plan.statements().next().unwrap().contains("INSERT"));
    let summary = plan.v04_outcome_summary().unwrap();
    assert_eq!(summary.outcome, "NATIVE_UNVERIFIED");
    assert!(!serde_json::to_string(summary).unwrap().contains("\"7\""));
}

#[test]
fn pg15_v04_keyless_native_insert_with_generated_column_remains_unverified() {
    let mut definition = definition();
    definition.columns[0].name = "value".into();
    definition.columns[0].primary_key_ordinal = None;
    definition.columns[0].unique_constraint_member = Some(false);
    definition.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "computed".into(),
        native_type: "bigint(20)".into(),
        logical_type: Some(LogicalType::integer(true, 64)),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: false,
        generated: true,
        source_type_identity: None,
        collation: None,
    });
    let definition = definition.seal();
    let cursor = definition.effective_cursor.clone();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "source-1:keyless-generated".into(),
        begin_cursor: cursor.clone(),
        commit_cursor: cursor.clone(),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: cursor,
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![
                ColumnDatum {
                    ordinal: 0,
                    name: "value".into(),
                    native_type: "bigint(20)".into(),
                    primary_key_ordinal: None,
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
                    name: "computed".into(),
                    native_type: "bigint(20)".into(),
                    primary_key_ordinal: None,
                    generated: true,
                    collation: None,
                    datum: Datum::Value(LogicalValue::Integer {
                        signed: true,
                        bits: 64,
                        value: "14".into(),
                    }),
                },
            ]),
        }],
    })
    .unwrap();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    let plan = SinkAdapter::new()
        .plan_v04_with_probes(
            &batch,
            &[
                probe_column("value", "bigint", 20),
                probe_column("computed", "bigint", 20),
            ],
        )
        .unwrap();
    assert!(plan.statements().next().unwrap().contains("INSERT"));
    assert_eq!(plan.parameters().next().unwrap().len(), 1);
    assert_eq!(
        plan.v04_outcome_summary().unwrap().outcome,
        "NATIVE_UNVERIFIED"
    );
}
