use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ChangeTransaction, ColumnDatum, ConnectorIdentity,
    Datum, LogicalType, LogicalValue, Operation, RowChange, ServerBuildIdentity, Source,
    SourceCursor, SourceRepresentationContext, SourceRepresentationEnvelope,
    SourceRepresentationFormat, TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile,
    V04ColumnDefinition, V04TableDefinition, V04Transaction, validate,
};

#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

fn unsigned_64_source() -> V04TableDefinition {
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
            name: "unsigned_value".into(),
            native_type: "bigint unsigned".into(),
            logical_type: Some(LogicalType::integer(false, 64)),
            primary_key_ordinal: None,
            unique_constraint_member: Some(false),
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

fn numeric_probe(major: &str) -> TargetCapabilityProbe {
    let mut column =
        TargetColumnMetadata::new("target-column-definition").with_native_type("numeric(20,0)");
    column.type_oid = Some(1700);
    column.typmod = Some((20 << 16) + 4);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("postgresql", "community", format!("{major}.1"), "test"),
        "CDC_test",
        "sample",
        "unsigned_value",
        column,
        [CapabilityProbeEntry::new(
            "target_type:pg_catalog.numeric",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("test", [("TimeZone", "UTC")]),
    )
}

#[test]
fn postgresql_16_and_17_public_sinks_recommend_exact_unsigned_64_storage() {
    let source = unsigned_64_source();
    let pg16 = postgresql_16::SinkAdapter::new();
    let recommendation = pg16
        .recommend_v04_column(&source, "unsigned_value")
        .unwrap();
    assert_eq!(recommendation.native_type, "numeric(20,0)");
    assert_eq!(recommendation.representation, "NATIVE");
    pg16.qualify_v04_column(&recommendation, &numeric_probe("16"))
        .unwrap();

    let pg17 = postgresql_17::SinkAdapter::new();
    let recommendation = pg17
        .recommend_v04_column(&source, "unsigned_value")
        .unwrap();
    assert_eq!(recommendation.native_type, "numeric(20,0)");
    assert_eq!(recommendation.representation, "NATIVE");
    pg17.qualify_v04_column(&recommendation, &numeric_probe("17"))
        .unwrap();
}

#[test]
fn postgresql_15_generic_adapter_cannot_recommend_for_a_different_major() {
    let source = unsigned_64_source();
    for major in ["16", "17"] {
        assert!(
            postgresql_15::SinkAdapter::new_for_version(major)
                .recommend_v04_column(&source, "unsigned_value")
                .is_err(),
            "PostgreSQL {major} must use its own public SinkAdapter"
        );
    }
}

#[test]
fn postgresql_v04_unsigned_64_uses_numeric_input_for_every_value() {
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        for value in ["42", "18446744073709551615"] {
            let batch = postgresql_temporal_batch(
                LogicalType::integer(false, 64),
                "xid8",
                LogicalValue::Integer {
                    signed: false,
                    bits: 64,
                    value: value.into(),
                },
            );
            let mut payload_probe = pg_probe(major, "payload", "numeric(20,0)", 1700);
            payload_probe.column_metadata.typmod = Some((20 << 16) + 4);
            payload_probe.refresh_digest();
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[pg_probe(major, "id", "bigint", 20), payload_probe],
                )
                .unwrap();
            assert_eq!(
                &plan.parameters().next().unwrap()[1],
                &postgresql_15::Parameter::Numeric(value.into()),
                "{major} must bind the declared numeric representation independent of row value"
            );
            assert!(
                plan.statements()
                    .next()
                    .unwrap()
                    .contains("CAST($2 AS numeric)")
            );
        }
    }
}

#[test]
fn postgresql_v04_sinks_preserve_unbounded_numeric_as_unbounded_native_column() {
    let mut source = unsigned_64_source();
    source.columns[0].name = "amount".into();
    source.columns[0].native_type = "numeric".into();
    source.columns[0].logical_type = Some(LogicalType::decimal_unbounded());
    source.columns[0].primary_key_ordinal = None;
    source = source.seal();

    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let recommendation = sink
            .recommend_v04_column(&source, "amount")
            .expect("unbounded decimal has a native PostgreSQL representation");
        assert_eq!(recommendation.native_type, "numeric");
        assert_eq!(recommendation.representation, "NATIVE");
        let probe = |typmod| {
            let mut metadata = TargetColumnMetadata::new("target-numeric-definition")
                .with_native_type(if typmod == -1 {
                    "numeric"
                } else {
                    "numeric(65,0)"
                });
            metadata.type_oid = Some(1700);
            metadata.typmod = Some(typmod);
            TargetCapabilityProbe::new(
                ServerBuildIdentity::new("postgresql", "community", format!("{major}.1"), "test"),
                "CDC_test",
                "sample",
                "amount",
                metadata,
                [CapabilityProbeEntry::new(
                    "target_type:pg_catalog.numeric",
                    CapabilityProbeStatus::Qualified,
                )],
                [],
                TargetSessionProfile::new("test", [("TimeZone", "UTC")]),
            )
        };
        sink.qualify_v04_column(&recommendation, &probe(-1))
            .unwrap();
        assert!(
            sink.qualify_v04_column(&recommendation, &probe((65 << 16) + 4))
                .is_err(),
            "a bounded target must not silently limit an unbounded source"
        );
    }
}

#[test]
fn postgresql_v04_sinks_preserve_negative_and_extended_numeric_scales_natively() {
    for (native, precision, scale, typmod) in [
        ("numeric(2,-3)", 2, -3, 133_121),
        ("numeric(3,5)", 3, 5, 196_617),
    ] {
        let mut source = unsigned_64_source();
        source.source.kind = "postgresql".into();
        source.source.version = "16.4".into();
        source.columns[0].name = "amount".into();
        source.columns[0].native_type = native.into();
        source.columns[0].logical_type = Some(LogicalType::decimal(precision, scale));
        source.columns[0].primary_key_ordinal = None;
        source = source.seal();
        for major in ["15", "16", "17"] {
            let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
            let recommendation = sink
                .recommend_v04_column(&source, "amount")
                .expect("PostgreSQL numeric scale has a native representation");
            assert_eq!(recommendation.native_type, native);
            assert_eq!(recommendation.representation, "NATIVE");
            let mut metadata =
                TargetColumnMetadata::new("target-numeric-definition").with_native_type(native);
            metadata.type_oid = Some(1700);
            metadata.typmod = Some(typmod);
            let probe = TargetCapabilityProbe::new(
                ServerBuildIdentity::new("postgresql", "community", format!("{major}.1"), "test"),
                "CDC_test",
                "sample",
                "amount",
                metadata,
                [CapabilityProbeEntry::new(
                    "target_type:pg_catalog.numeric",
                    CapabilityProbeStatus::Qualified,
                )],
                [],
                TargetSessionProfile::new("test", [("TimeZone", "UTC")]),
            );
            sink.qualify_v04_column(&recommendation, &probe).unwrap();
        }
    }
}

#[test]
fn postgresql_v04_sinks_recommend_native_uuid_for_key_and_non_key_columns() {
    let mut source = unsigned_64_source();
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
    source.columns[0].name = "uuid_value".into();
    source.columns[0].native_type = "uuid".into();
    source.columns[0].logical_type = Some(LogicalType::Uuid);
    source = source.seal();
    macro_rules! check {
        ($sink:expr, $major:literal) => {{
            let recommendation = $sink
                .recommend_v04_column(&source, "uuid_value")
                .expect("PostgreSQL UUID has an exact native representation");
            assert_eq!(recommendation.native_type, "uuid");
            assert_eq!(recommendation.representation, "NATIVE");
            $sink
                .qualify_v04_column(
                    &recommendation,
                    &pg_probe($major, "uuid_value", "uuid", 2950),
                )
                .unwrap();
            let mut keyed_source = source.clone();
            keyed_source.columns[0].primary_key_ordinal = Some(0);
            keyed_source = keyed_source.seal();
            assert_eq!(
                $sink
                    .recommend_v04_column(&keyed_source, "uuid_value")
                    .unwrap()
                    .representation,
                "NATIVE",
                "a native UUID column may be used as a key"
            );
        }};
    }
    check!(postgresql_15::SinkAdapter::new(), "15");
    check!(postgresql_16::SinkAdapter::new(), "16");
    check!(postgresql_17::SinkAdapter::new(), "17");
}

#[test]
fn postgresql_v04_sinks_plan_uuid_through_native_type() {
    let batch = uuid_batch();
    macro_rules! check {
        ($sink:expr, $major:literal) => {{
            let id_probe = pg_probe($major, "id", "bigint", 20);
            let uuid_probe = pg_probe($major, "uuid_value", "uuid", 2950);
            let plan = $sink
                .plan_v04_with_probes(&batch, &[id_probe, uuid_probe])
                .expect("native UUID plan should validate catalog and event evidence");
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "NATIVE_UNVERIFIED"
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
            assert_eq!(fields[1].column, "uuid_value");
            assert_eq!(
                fields[1].representation,
                change_event::ConversionRepresentationClass::Native
            );
            assert_eq!(
                fields[1].result,
                change_event::ConversionFieldResult::NativeUnverified
            );
            let parameters = plan.parameters().next().unwrap();
            let postgresql_15::Parameter::Uuid(value) = &parameters[1] else {
                panic!("native UUID must use a bound PostgreSQL UUID parameter")
            };
            assert_eq!(value, "550e8400-e29b-41d4-a716-446655440000");
        }};
    }
    check!(postgresql_15::SinkAdapter::new(), "15");
    check!(postgresql_16::SinkAdapter::new(), "16");
    check!(postgresql_17::SinkAdapter::new(), "17");
}

#[test]
fn postgresql_v04_sinks_plan_native_sql_null_with_verified_outcome() {
    let batch = uuid_batch();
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
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let mut unindexed_locator = pg_probe(major, "id", "bigint", 20);
        unindexed_locator.column_metadata.indexes.clear();
        unindexed_locator.refresh_digest();
        let unverified = sink
            .plan_v04_with_probes(
                &batch,
                &[
                    unindexed_locator,
                    pg_probe(major, "uuid_value", "uuid", 2950),
                ],
            )
            .expect("a native-only INSERT can proceed without a unique readback locator");
        assert_eq!(
            unverified
                .v04_outcome_summary()
                .unwrap()
                .fields
                .iter()
                .find(|field| field.column == "uuid_value")
                .unwrap()
                .result,
            change_event::ConversionFieldResult::NativeUnverified
        );
        let plan = sink
            .plan_v04_with_probes(
                &batch,
                &[
                    pg_probe(major, "id", "bigint", 20),
                    pg_probe(major, "uuid_value", "uuid", 2950),
                ],
            )
            .unwrap();
        let field = plan
            .v04_outcome_summary()
            .unwrap()
            .fields
            .iter()
            .find(|field| field.column == "uuid_value")
            .unwrap();
        assert_eq!(
            field.result,
            change_event::ConversionFieldResult::SqlNullVerified
        );
    }
}

#[test]
fn postgresql_v04_sinks_bind_native_temporal_values_at_declared_precision() {
    use postgresql_15::Parameter;

    let cases = vec![
        (
            LogicalType::date(),
            "date",
            "date",
            1082,
            None,
            LogicalValue::Date {
                year: 2024,
                month: 1,
                day: 2,
            },
            Parameter::Date("2024-01-02".into()),
        ),
        (
            LogicalType::LocalTime {
                fractional_precision: 3,
            },
            "time(3)",
            "time(3)",
            1083,
            Some(3),
            LogicalValue::LocalTime {
                hour: 12,
                minute: 34,
                second: 56,
                microsecond: 123_000,
            },
            Parameter::Time("12:34:56.123000".into()),
        ),
        (
            LogicalType::local_datetime(3),
            "timestamp(3)",
            "timestamp(3)",
            1114,
            Some(3),
            LogicalValue::LocalDatetime {
                year: 2024,
                month: 1,
                day: 2,
                hour: 12,
                minute: 34,
                second: 56,
                microsecond: 123_000,
            },
            Parameter::Timestamp("2024-01-02 12:34:56.123000".into()),
        ),
        (
            LogicalType::instant(6),
            "timestamp with time zone(6)",
            "timestamptz",
            1184,
            Some(6),
            LogicalValue::Instant {
                unix_seconds: "0".into(),
                nanoseconds: 123_456_000,
            },
            Parameter::Timestamptz("1970-01-01 00:00:00.123456+00".into()),
        ),
        (
            LogicalType::duration(6),
            "time(6)",
            "interval",
            1186,
            Some(-1),
            LogicalValue::Duration {
                negative: true,
                hours: 900,
                minutes: 1,
                seconds: 2,
                microsecond: 123_456,
            },
            Parameter::Interval("-900:01:02.123456".into()),
        ),
        (
            LogicalType::calendar_interval(6),
            "interval",
            "interval",
            1186,
            Some(-1),
            LogicalValue::CalendarInterval {
                months: 27,
                days: 4,
                microseconds: 18_367_123_456,
            },
            Parameter::Interval("27 months 4 days 18367123456 microseconds".into()),
        ),
        (
            LogicalType::year(),
            "year",
            "integer",
            23,
            None,
            LogicalValue::Year { value: 0 },
            Parameter::Integer(0),
        ),
    ];
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        for (logical_type, source_native, target_native, oid, typmod, value, expected) in &cases {
            let batch =
                postgresql_temporal_batch(logical_type.clone(), source_native, value.clone());
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(&recommendation.native_type, target_native);
            assert_eq!(recommendation.representation, "NATIVE");
            let mut payload_probe = pg_probe(major, "payload", target_native, *oid);
            payload_probe.column_metadata.typmod = *typmod;
            payload_probe.refresh_digest();
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[pg_probe(major, "id", "bigint", 20), payload_probe],
                )
                .unwrap();
            assert_eq!(
                plan.v04_outcome_summary().unwrap().rule_version,
                format!(
                    "postgresql-{major}.sink-v04-tracer.v{}",
                    if major == "17" { 3 } else { 2 }
                )
            );
            assert_eq!(&plan.parameters().next().unwrap()[1], expected);
        }
    }
}

#[test]
fn postgresql_v04_interval_infinity_uses_native_only_on_postgresql_17() {
    let finite = postgresql_temporal_batch(
        LogicalType::calendar_interval(6),
        "interval",
        LogicalValue::CalendarInterval {
            months: 1,
            days: 2,
            microseconds: 3,
        },
    );
    let mut definition = finite.definitions()[0].clone();
    definition.columns[1].value_domain = None;
    definition = definition.seal();
    let infinity = LogicalValue::TemporalInfinity {
        kind: change_event::TemporalInfinityKind::CalendarInterval,
        negative: false,
    };
    let mut transaction = finite.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].datum = Datum::Value(infinity.clone());
    let batch = V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    for major in ["15", "16"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let recommendation = sink
            .recommend_v04_column(&batch.definitions()[0], "payload")
            .unwrap();
        assert_eq!(recommendation.native_type, "text");
        assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        let plan = sink
            .plan_v04_with_probes(
                &batch,
                &[
                    pg_probe(major, "id", "bigint", 20),
                    pg_probe(major, "payload", "text", 25),
                ],
            )
            .unwrap();
        let postgresql_15::Parameter::Text(tagged) = &plan.parameters().next().unwrap()[1] else {
            panic!("interval infinity requires a tagged logical carrier")
        };
        let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
        assert_eq!(restored, infinity);
    }
    let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new("17");
    let recommendation = sink
        .recommend_v04_column(&batch.definitions()[0], "payload")
        .unwrap();
    assert_eq!(recommendation.native_type, "interval");
    assert_eq!(recommendation.representation, "NATIVE");
    let mut interval_probe = pg_probe("17", "payload", "interval", 1186);
    interval_probe.column_metadata.typmod = Some(-1);
    interval_probe.refresh_digest();
    let plan = sink
        .plan_v04_with_probes(
            &batch,
            &[pg_probe("17", "id", "bigint", 20), interval_probe],
        )
        .unwrap();
    assert_eq!(
        plan.v04_outcome_summary().unwrap().rule_version,
        "postgresql-17.sink-v04-tracer.v3"
    );
    assert_eq!(
        plan.parameters().next().unwrap()[1],
        postgresql_15::Parameter::Interval("infinity".into())
    );
}

fn postgresql_temporal_batch(
    logical_type: LogicalType,
    source_native_type: &str,
    value: LogicalValue,
) -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = source_native_type.into();
    definition.columns[1].value_domain = match &logical_type {
        LogicalType::Date => {
            Some(change_event::V04ValueDomain::DateYearsMinus4713To5874897OrInfinity)
        }
        LogicalType::LocalDatetime { .. } => {
            Some(change_event::V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity)
        }
        LogicalType::Instant { .. } => {
            Some(change_event::V04ValueDomain::InstantYearsMinus4713To294276OrInfinity)
        }
        LogicalType::CalendarInterval { .. } => {
            Some(change_event::V04ValueDomain::CalendarIntervalFinite)
        }
        _ => None,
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

fn uuid_batch() -> V04Transaction {
    let mut definition = unsigned_64_source();
    definition.source.kind = "postgresql".into();
    definition.source.version = "16.4".into();
    definition.source.id = "postgresql-source-1".into();
    definition.effective_cursor = SourceCursor {
        format: "postgresql.lsn.v1".into(),
        value: "0/4".into(),
        display: "0/4".into(),
    };
    definition.codec_version = "postgresql-16.uuid.v1".into();
    definition.server_build = "16.4".into();
    definition.columns = vec![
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
            name: "uuid_value".into(),
            native_type: "uuid".into(),
            logical_type: Some(LogicalType::Uuid),
            primary_key_ordinal: None,
            unique_constraint_member: Some(false),
            unique_singleton_full_value: None,
            nullable: false,
            generated: false,
            source_type_identity: None,
            collation: None,
        },
    ];
    definition = definition.seal();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "postgresql-source-1:0/8".into(),
        begin_cursor: definition.effective_cursor.clone(),
        commit_cursor: SourceCursor {
            format: "postgresql.lsn.v1".into(),
            value: "0/8".into(),
            display: "0/8".into(),
        },
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: definition.schema.clone(),
            table: definition.table.clone(),
            source_cursor: definition.effective_cursor.clone(),
            source_timestamp: 1,
            schema_basis: "postgresql catalog at capture".into(),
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
                    name: "uuid_value".into(),
                    native_type: "uuid".into(),
                    primary_key_ordinal: None,
                    generated: false,
                    collation: None,
                    datum: Datum::Value(LogicalValue::Uuid {
                        value: "550e8400-e29b-41d4-a716-446655440000".into(),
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

fn pg_probe(major: &str, column: &str, native_type: &str, type_oid: u64) -> TargetCapabilityProbe {
    let mut metadata = TargetColumnMetadata::new(format!("target-{column}-definition"))
        .with_native_type(native_type);
    if column == "id" {
        metadata = metadata.with_indexes([r#"unique_columns:["id"]"#]);
    }
    metadata.type_oid = Some(type_oid);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("postgresql", "community", format!("{major}.1"), "test"),
        "CDC_test",
        "sample",
        column,
        metadata,
        [CapabilityProbeEntry::new(
            format!("target_type:pg_catalog.{native_type}"),
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new(
            "test",
            [
                ("TimeZone", "UTC"),
                ("server_encoding", "UTF8"),
                ("client_encoding", "UTF8"),
            ],
        ),
    )
}

#[test]
fn postgresql_v04_sinks_preserve_text_natively_or_in_a_tagged_carrier() {
    let utf8_batch = postgresql_text_batch("UTF8", "café", "café".as_bytes());
    let latin1_batch = postgresql_text_batch("latin1", "é", &[0xe9]);
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let utf8_recommendation = sink
                .recommend_v04_column(&utf8_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(utf8_recommendation.native_type, "text");
            assert_eq!(utf8_recommendation.representation, "NATIVE");
            let utf8_plan = sink
                .plan_v04_with_probes(
                    &utf8_batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "text", 25),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Text(value) = &utf8_plan.parameters().next().unwrap()[1]
            else {
                panic!("UTF-8 text must be bound as PostgreSQL text")
            };
            assert_eq!(value, "café");
            let mut mismatched_encoding_probe = pg_probe($major, "payload", "text", 25);
            mismatched_encoding_probe
                .session
                .settings
                .insert("server_encoding".into(), "LATIN1".into());
            mismatched_encoding_probe.refresh_digest();
            assert!(
                sink.plan_v04_with_probes(
                    &utf8_batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        mismatched_encoding_probe,
                    ],
                )
                .is_err()
            );

            let latin1_recommendation = sink
                .recommend_v04_column(&latin1_batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(latin1_recommendation.native_type, "text");
            assert_eq!(latin1_recommendation.representation, "COMMON_VALUE_CARRIER");
            let latin1_plan = sink
                .plan_v04_with_probes(
                    &latin1_batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "text", 25),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Text(tagged) =
                &latin1_plan.parameters().next().unwrap()[1]
            else {
                panic!("non-UTF-8 text must be stored as a tagged value")
            };
            let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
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
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

#[test]
fn postgresql_v04_sinks_preserve_binary_as_native_bytea_bytes() {
    let batch = postgresql_binary_batch();
    let expected = [0, 1, 127, 128, 255];
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "bytea");
            assert_eq!(recommendation.representation, "NATIVE");
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "bytea", 17),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Binary(bytes) = &plan.parameters().next().unwrap()[1]
            else {
                panic!("binary values must be bound as PostgreSQL bytea")
            };
            assert_eq!(bytes, &expected[..]);
            assert_eq!(
                plan.v04_outcome_summary().unwrap().outcome,
                "NATIVE_UNVERIFIED"
            );
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

#[test]
fn postgresql_v04_raw_carrier_allows_unchanged_raw_value_in_sparse_update() {
    let batch = postgresql_raw_sparse_update_batch();
    let sink = postgresql_15::SinkAdapter::new();
    let plan = sink
        .plan_v04_with_probes(
            &batch,
            &[
                pg_probe("15", "id", "bigint", 20),
                pg_probe("15", "changed", "integer", 23),
                pg_probe("15", "raw_payload", "bytea", 17),
            ],
        )
        .expect("a sparse UPDATE must leave an unchanged raw carrier untouched");

    let sql = plan.statements().next().unwrap();
    assert!(sql.starts_with("UPDATE"));
    assert!(!sql.contains("\"raw_payload\" ="));
    assert_eq!(plan.parameters().next().unwrap().len(), 3);
}

#[test]
fn postgresql_v04_sinks_block_raw_carriers_when_source_uniqueness_is_true_or_unknown() {
    let batch = postgresql_raw_sparse_update_batch();
    let mut source = batch.definitions()[0].clone();
    let raw_column = source
        .columns
        .iter_mut()
        .find(|column| column.name == "raw_payload")
        .unwrap();
    assert_eq!(raw_column.unique_constraint_member, Some(false));

    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        assert_eq!(
            sink.recommend_v04_column(&source, "raw_payload")
                .unwrap()
                .representation,
            "SOURCE_REPRESENTATION_CARRIER"
        );

        for membership in [Some(true), None] {
            let mut unsafe_source = source.clone();
            unsafe_source
                .columns
                .iter_mut()
                .find(|column| column.name == "raw_payload")
                .unwrap()
                .unique_constraint_member = membership;
            unsafe_source = unsafe_source.seal();
            assert!(
                sink.recommend_v04_column(&unsafe_source, "raw_payload")
                    .is_err(),
                "PostgreSQL {major} must not place source values with known or unknown uniqueness into a carrier"
            );
        }
    }
}

#[test]
fn postgresql_v04_sinks_require_a_target_unique_index_for_raw_carrier_readback() {
    let batch = postgresql_raw_sparse_update_batch();
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let mut unindexed_locator = pg_probe(major, "id", "bigint", 20);
        unindexed_locator.column_metadata.indexes.clear();
        unindexed_locator.refresh_digest();
        let carrier = pg_probe(major, "raw_payload", "bytea", 17);
        assert!(
            sink.plan_v04_with_probes(
                &batch,
                &[
                    unindexed_locator.clone(),
                    pg_probe(major, "changed", "integer", 23),
                    carrier.clone(),
                ],
            )
            .is_err(),
            "PostgreSQL {major} must require a unique target locator for carrier readback"
        );
        unindexed_locator.column_metadata.indexes = vec![r#"unique_columns:["id"]"#.into()];
        unindexed_locator.refresh_digest();
        assert!(
            sink.plan_v04_with_probes(
                &batch,
                &[
                    unindexed_locator,
                    pg_probe(major, "changed", "integer", 23),
                    carrier,
                ],
            )
            .is_ok(),
            "PostgreSQL {major} should accept a unique index over the complete source locator"
        );
    }
}

fn postgresql_raw_sparse_update_batch() -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "changed".into();
    definition.columns[1].native_type = "integer".into();
    definition.columns[1].logical_type = Some(LogicalType::integer(true, 32));
    let source_digest = format!("sha256:{}", "b".repeat(64));
    definition.columns.push(V04ColumnDefinition {
        ordinal: 2,
        value_domain: None,
        name: "raw_payload".into(),
        native_type: "money".into(),
        logical_type: Some(LogicalType::Raw {
            codec_identity: "postgresql-16.money.raw.v1".into(),
            native_type: "money".into(),
            source_definition_digest: source_digest.clone(),
            encoding: "utf8".into(),
        }),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: false,
        generated: false,
        source_type_identity: Some("pg_catalog.money".into()),
        collation: None,
    });
    definition = definition.seal();

    let mut transaction = original.transaction().transaction().clone();
    transaction.changes[0].operation = Operation::Update;
    transaction.changes[0].before = transaction.changes[0].after.clone();
    transaction.changes[0].after.as_mut().unwrap()[1].name = "changed".into();
    transaction.changes[0].after.as_mut().unwrap()[1].native_type = "integer".into();
    transaction.changes[0].after.as_mut().unwrap()[1].datum = Datum::Value(LogicalValue::Integer {
        signed: true,
        bits: 32,
        value: "8".into(),
    });
    let source_cursor = transaction.changes[0].source_cursor.clone();
    let envelope = SourceRepresentationEnvelope::new(
        SourceRepresentationContext {
            connector: ConnectorIdentity::new("postgresql", "16"),
            server_build: ServerBuildIdentity::new(
                "postgresql",
                "community",
                "16.4",
                "PostgreSQL 16.4",
            ),
            source_type_identity: "pg_catalog.money".into(),
            source_type_definition_digest: source_digest,
            protocol: "postgresql.pgoutput.v1".into(),
            format: SourceRepresentationFormat::Text,
            type_metadata: Default::default(),
            source_cursor,
        },
        "utf8",
        b"$1.25",
    );
    let before = transaction.changes[0].before.as_mut().unwrap();
    before[1].name = "changed".into();
    before[1].native_type = "integer".into();
    before[1].datum = Datum::Value(LogicalValue::Integer {
        signed: true,
        bits: 32,
        value: "7".into(),
    });
    before.push(ColumnDatum {
        ordinal: 2,
        name: "raw_payload".into(),
        native_type: "money".into(),
        primary_key_ordinal: None,
        generated: false,
        collation: None,
        datum: Datum::SourceRepresentationEnvelope(envelope),
    });
    transaction.changes[0]
        .after
        .as_mut()
        .unwrap()
        .push(ColumnDatum {
            ordinal: 2,
            name: "raw_payload".into(),
            native_type: "money".into(),
            primary_key_ordinal: None,
            generated: false,
            collation: None,
            datum: Datum::Unchanged,
        });

    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn postgresql_v04_sinks_preserve_float_widths_with_native_columns_and_parameters() {
    for (bits, native_type, type_oid) in [(32, "real", 700), (64, "double precision", 701)] {
        let batch = postgresql_float_batch(bits);
        macro_rules! check {
            ($major:literal, $sink:expr) => {{
                let sink = $sink;
                let recommendation = sink
                    .recommend_v04_column(&batch.definitions()[0], "payload")
                    .unwrap();
                assert_eq!(recommendation.native_type, native_type);
                assert_eq!(recommendation.representation, "NATIVE");
                let plan = sink
                    .plan_v04_with_probes(
                        &batch,
                        &[
                            pg_probe($major, "id", "bigint", 20),
                            pg_probe($major, "payload", native_type, type_oid),
                        ],
                    )
                    .unwrap();
                match (&plan.parameters().next().unwrap()[1], bits) {
                    (postgresql_15::Parameter::Float32(value), 32) => assert_eq!(*value, 1.5),
                    (postgresql_15::Parameter::Float64(value), 64) => assert_eq!(*value, 1.5),
                    other => panic!("unexpected PostgreSQL float parameter: {other:?}"),
                }
                assert_eq!(
                    plan.v04_outcome_summary().unwrap().outcome,
                    "NATIVE_UNVERIFIED"
                );
            }};
        }
        check!("15", postgresql_15::SinkAdapter::new());
        check!("16", postgresql_16::SinkAdapter::new());
        check!("17", postgresql_17::SinkAdapter::new());
    }
}

#[test]
fn postgresql_v04_sinks_preserve_json_as_a_tagged_value() {
    let batch = postgresql_unnormalized_json_batch();
    let expected = postgresql_json_value();
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "text");
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "text", 25),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Text(tagged) = &plan.parameters().next().unwrap()[1]
            else {
                panic!("PostgreSQL JSON must use the tagged text carrier")
            };
            let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
            assert_eq!(restored, expected);
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

#[test]
fn postgresql_v04_sinks_write_normalized_json_natively() {
    let batch = postgresql_json_batch();
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "jsonb");
            assert_eq!(recommendation.representation, "NATIVE");
            let public = change_event::V04RecommendationAdapter::recommend_v04_type(
                &sink,
                &batch.definitions()[0],
                "payload",
            )
            .unwrap();
            assert_eq!(public.input_expression, "CAST($1 AS jsonb)");
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "jsonb", 3802),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Json(json) = &plan.parameters().next().unwrap()[1]
            else {
                panic!("normalized JSON must bind a native jsonb parameter")
            };
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(json).unwrap(),
                serde_json::json!({"count": 9007199254740993_u64, "label": "café"})
            );
            assert!(plan.statements().next().unwrap().contains("CAST($2 AS jsonb)"));
            assert_eq!(plan.v04_outcome_summary().unwrap().outcome, "NATIVE_UNVERIFIED");
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

#[test]
fn postgresql_v04_sinks_keep_unproven_json_numbers_in_a_carrier() {
    let mut batch = postgresql_json_batch();
    let mut definition = batch.definitions()[0].clone();
    definition.columns[1].value_domain = None;
    definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].datum = Datum::Value(LogicalValue::Json {
        value: change_event::JsonValue::Object(vec![change_event::JsonEntry {
            key: "fraction".into(),
            value: change_event::JsonValue::DoubleBits("8000000000000000".into()),
        }]),
    });
    batch = V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        let recommendation = sink
            .recommend_v04_column(&batch.definitions()[0], "payload")
            .unwrap();
        assert_eq!(recommendation.native_type, "text");
        assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        let plan = sink
            .plan_v04_with_probes(
                &batch,
                &[
                    pg_probe(major, "id", "bigint", 20),
                    pg_probe(major, "payload", "text", 25),
                ],
            )
            .unwrap();
        let postgresql_15::Parameter::Text(tagged) = &plan.parameters().next().unwrap()[1] else {
            panic!("unproven JSON number must remain a tagged carrier")
        };
        let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
        assert_eq!(
            restored,
            match &batch.transaction().transaction().changes[0]
                .after
                .as_ref()
                .unwrap()[1]
                .datum
            {
                Datum::Value(value) => value.clone(),
                _ => panic!("expected JSON value"),
            }
        );
    }
}

#[test]
fn postgresql_v04_sinks_preserve_bit_string_order_and_padding_in_a_carrier() {
    let batch = postgresql_bit_string_batch();
    let expected = postgresql_bit_string_value();
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "text", 25),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Text(tagged) = &plan.parameters().next().unwrap()[1]
            else {
                panic!("bit string values must use the tagged text carrier")
            };
            let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
            assert_eq!(restored, expected);
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

#[test]
fn postgresql_v04_sinks_recommend_carriers_for_structured_and_vendor_specific_types() {
    let families = postgresql_structured_carrier_types();
    for major in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(major);
        for (logical_type, native_type) in &families {
            let mut definition = unsigned_64_source();
            definition.columns[0].name = "payload".into();
            definition.columns[0].native_type = (*native_type).into();
            definition.columns[0].logical_type = Some(logical_type.clone());
            definition.columns[0].primary_key_ordinal = None;
            definition = definition.seal();
            let recommendation = sink
                .recommend_v04_column(&definition, "payload")
                .unwrap_or_else(|error| {
                    panic!("PostgreSQL {major} has no carrier for {native_type}: {error}")
                });
            if major == "17" && matches!(logical_type, LogicalType::CalendarInterval { .. }) {
                assert_eq!(recommendation.native_type, "interval");
                assert_eq!(recommendation.representation, "NATIVE");
            } else if major == "15" && matches!(logical_type, LogicalType::Spatial { .. }) {
                assert_eq!(recommendation.native_type, "geometry");
                assert_eq!(recommendation.representation, "NATIVE");
            } else {
                assert_eq!(recommendation.native_type, "text");
                assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            }
        }
    }
}

#[test]
fn postgresql_v04_sinks_preserve_array_shape_metadata_in_a_tagged_carrier() {
    let batch = postgresql_array_batch();
    let expected = postgresql_array_value();
    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let recommendation = sink
                .recommend_v04_column(&batch.definitions()[0], "payload")
                .unwrap();
            assert_eq!(recommendation.native_type, "text");
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            let plan = sink
                .plan_v04_with_probes(
                    &batch,
                    &[
                        pg_probe($major, "id", "bigint", 20),
                        pg_probe($major, "payload", "text", 25),
                    ],
                )
                .unwrap();
            let postgresql_15::Parameter::Text(tagged) = &plan.parameters().next().unwrap()[1]
            else {
                panic!("array metadata must be stored in the tagged carrier")
            };
            let restored: LogicalValue = serde_json::from_str(tagged).unwrap();
            assert_eq!(restored, expected);
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

fn postgresql_array_value() -> LogicalValue {
    LogicalValue::ArrayWithMetadata {
        elements: vec![
            LogicalValue::Integer {
                signed: true,
                bits: 32,
                value: "11".into(),
            },
            LogicalValue::Integer {
                signed: true,
                bits: 32,
                value: "22".into(),
            },
        ],
        dimensions: 2,
        lower_bounds: vec![2, 0],
        dimension_lengths: vec![2, 1],
    }
}

fn postgresql_array_batch() -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "integer[]".into();
    definition.columns[1].logical_type = Some(LogicalType::array_with_metadata(
        LogicalType::integer(true, 32),
        2,
        vec![2, 0],
    ));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "integer[]".into();
    payload.datum = Datum::Value(postgresql_array_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn postgresql_structured_carrier_types() -> Vec<(LogicalType, &'static str)> {
    let integer = LogicalType::integer(true, 32);
    vec![
        (
            LogicalType::Enum {
                members: vec!["red".into(), "blue".into()],
            },
            "enum",
        ),
        (LogicalType::spatial("point", Some(4326), 2), "geometry"),
        (LogicalType::invalid_temporal("datetime"), "timestamp"),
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
            LogicalType::Domain {
                name: "positive_int".into(),
                base: Box::new(integer),
                constraints: vec!["CHECK (VALUE > 0)".into()],
                not_null: false,
                collation: None,
                definition_digest: format!("sha256:{}", "a".repeat(64)),
            },
            "positive_int",
        ),
        (
            LogicalType::Set {
                members: vec!["read".into(), "write".into()],
            },
            "set",
        ),
    ]
}

fn postgresql_bit_string_value() -> LogicalValue {
    LogicalValue::BitString {
        bytes_base64url: URL_SAFE_NO_PAD.encode([0xb0_u8, 0]),
        bit_length: 10,
        padding: change_event::BitPadding::Zero,
        bit_order: change_event::BitOrder::MsbFirst,
    }
}

fn postgresql_bit_string_batch() -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "bit(10)".into();
    definition.columns[1].logical_type = Some(LogicalType::bit_string(10));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "bit(10)".into();
    payload.datum = Datum::Value(postgresql_bit_string_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

#[test]
fn postgresql_v04_sinks_allow_json_carriers_on_updates_and_deletes() {
    let insert = postgresql_unnormalized_json_batch();
    let mut update_transaction = insert.transaction().transaction().clone();
    let update = &mut update_transaction.changes[0];
    update.operation = Operation::Update;
    update.before = update.after.clone();
    let update_batch = V04Transaction::new(
        validate(update_transaction).unwrap(),
        insert.definitions().to_vec(),
        insert
            .definitions()
            .iter()
            .map(|definition| definition.fingerprint.clone())
            .collect(),
    )
    .unwrap();

    let mut delete_transaction = insert.transaction().transaction().clone();
    let delete = &mut delete_transaction.changes[0];
    delete.operation = Operation::Delete;
    delete.before = delete.after.take();
    let delete_batch = V04Transaction::new(
        validate(delete_transaction).unwrap(),
        insert.definitions().to_vec(),
        insert
            .definitions()
            .iter()
            .map(|definition| definition.fingerprint.clone())
            .collect(),
    )
    .unwrap();

    macro_rules! check {
        ($major:literal, $sink:expr) => {{
            let sink = $sink;
            let probes = [
                pg_probe($major, "id", "bigint", 20),
                pg_probe($major, "payload", "text", 25),
            ];
            let update_plan = sink
                .plan_v04_with_probes(&update_batch, &probes)
                .expect("a tagged carrier must be writable during UPDATE");
            assert!(update_plan.statements().next().unwrap().contains("UPDATE"));
            let delete_plan = sink
                .plan_v04_with_probes(&delete_batch, &probes)
                .expect("a native key must allow DELETE when the table has carrier columns");
            assert!(delete_plan.statements().next().unwrap().contains("DELETE"));
        }};
    }
    check!("15", postgresql_15::SinkAdapter::new());
    check!("16", postgresql_16::SinkAdapter::new());
    check!("17", postgresql_17::SinkAdapter::new());
}

fn postgresql_json_value() -> LogicalValue {
    LogicalValue::Json {
        value: change_event::JsonValue::Object(vec![
            change_event::JsonEntry {
                key: "count".into(),
                value: change_event::JsonValue::Decimal {
                    unscaled: "9007199254740993".into(),
                    scale: 0,
                },
            },
            change_event::JsonEntry {
                key: "label".into(),
                value: change_event::JsonValue::String("café".into()),
            },
        ]),
    }
}

fn postgresql_json_batch() -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "jsonb".into();
    definition.columns[1].value_domain = Some(change_event::V04ValueDomain::JsonDecimalNumbers);
    definition.columns[1].logical_type = Some(LogicalType::json());
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "jsonb".into();
    payload.datum = Datum::Value(postgresql_json_value());
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn postgresql_unnormalized_json_batch() -> V04Transaction {
    let original = postgresql_json_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].native_type = "json".into();
    definition.columns[1].value_domain = None;
    definition.columns[1].logical_type = Some(LogicalType::Json {
        profile: change_event::JsonProfile {
            normalized: false,
            duplicate_keys: change_event::DuplicateKeyPolicy::PreserveLast,
        },
    });
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    transaction.changes[0].after.as_mut().unwrap()[1].native_type = "json".into();
    V04Transaction::new(
        validate(transaction).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap()
}

fn postgresql_float_batch(bits: u8) -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = if bits == 32 {
        "real"
    } else {
        "double precision"
    }
    .into();
    definition.columns[1].logical_type = Some(LogicalType::float(bits));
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

fn postgresql_binary_batch() -> V04Transaction {
    let original = uuid_batch();
    let mut definition = original.definitions()[0].clone();
    definition.columns[1].name = "payload".into();
    definition.columns[1].native_type = "bytea".into();
    definition.columns[1].logical_type = Some(LogicalType::binary(None));
    definition = definition.seal();
    let mut transaction = original.transaction().transaction().clone();
    let payload = &mut transaction.changes[0].after.as_mut().unwrap()[1];
    payload.name = "payload".into();
    payload.native_type = "bytea".into();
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

fn postgresql_text_batch(charset: &str, text: &str, bytes: &[u8]) -> V04Transaction {
    let original = uuid_batch();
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
