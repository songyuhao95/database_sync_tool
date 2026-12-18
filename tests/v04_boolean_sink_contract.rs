use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ConversionRepresentationClass, LogicalType,
    ServerBuildIdentity, Source, SourceCursor, TargetCapabilityProbe, TargetColumnMetadata,
    TargetSessionProfile, V04ColumnDefinition, V04RecommendationAdapter, V04TableDefinition,
    V04ValueDomain,
};

#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

fn boolean_source() -> V04TableDefinition {
    V04TableDefinition {
        source: Source {
            kind: "postgresql".into(),
            version: "16.4".into(),
            id: "postgresql-source-1".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: SourceCursor {
            format: "postgresql.wal.lsn.v1".into(),
            value: "0/2A".into(),
            display: "0/2A".into(),
        },
        codec_version: "postgresql-16.source-type-mapping.v1".into(),
        server_build: "16.4".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "enabled".into(),
            native_type: "boolean".into(),
            logical_type: Some(LogicalType::Boolean),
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

fn mysql_probe(version: &str, native_type: &str) -> TargetCapabilityProbe {
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("mysql", "oracle", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "enabled",
        TargetColumnMetadata::new("target-boolean-definition").with_native_type(native_type),
        [CapabilityProbeEntry::new(
            "target_type:tinyint",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn postgres_probe(version: &str) -> TargetCapabilityProbe {
    let mut metadata =
        TargetColumnMetadata::new("target-boolean-definition").with_native_type("boolean");
    metadata.type_oid = Some(16);
    metadata.typmod = Some(-1);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("postgresql", "community", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "enabled",
        metadata,
        [CapabilityProbeEntry::new(
            "target_type:pg_catalog.bool",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("TimeZone", "UTC")]),
    )
}

#[test]
fn postgresql_boolean_has_a_native_representation_on_all_six_sinks() {
    let source = boolean_source();
    macro_rules! mysql_sink {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink.recommend_v04_column(&source, "enabled").unwrap();
            assert_eq!(recommendation.native_type, "tinyint(1)");
            assert_eq!(recommendation.representation, "NATIVE");
            sink.qualify_v04_column(&recommendation, &mysql_probe($version, "tinyint(1)"))
                .unwrap();
            assert!(
                sink.qualify_v04_column(
                    &recommendation,
                    &mysql_probe($version, "tinyint unsigned")
                )
                .is_err(),
                "a different column definition must not qualify as the recommended boolean column"
            );
        }};
    }
    mysql_sink!(mysql_5_7, "5.7");
    mysql_sink!(mysql_8_0, "8.0");
    mysql_sink!(mysql_8_4, "8.4");

    for version in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(version);
        let recommendation = sink.recommend_v04_column(&source, "enabled").unwrap();
        assert_eq!(recommendation.native_type, "boolean");
        assert_eq!(recommendation.representation, "NATIVE");
        sink.qualify_v04_column(&recommendation, &postgres_probe(version))
            .unwrap();
    }
}

#[test]
fn all_six_sinks_publish_a_pinnable_v04_boolean_target_recommendation() {
    let source = boolean_source();
    macro_rules! check_mysql {
        ($adapter:ident, $version:literal) => {{
            let recommendation = $adapter::SinkAdapter::new()
                .recommend_v04_type(&source, "enabled")
                .unwrap();
            assert_eq!(recommendation.contract, "cdc.type-conversion.v1");
            assert_eq!(recommendation.target.kind, "mysql");
            assert_eq!(recommendation.target.version, $version);
            assert_eq!(recommendation.native_declaration, "tinyint(1)");
            assert_eq!(
                recommendation.representation,
                ConversionRepresentationClass::Native
            );
            assert_eq!(recommendation.input_expression, "?");
            assert_eq!(
                recommendation.required_conditions["sql_mode"],
                "STRICT_ALL_TABLES"
            );
            assert_eq!(
                recommendation.source_definition_fingerprint,
                source.fingerprint
            );
            assert!(recommendation.verify_digest());
            let replay: change_event::V04TargetRecommendation =
                serde_json::from_str(&serde_json::to_string(&recommendation).unwrap()).unwrap();
            assert_eq!(replay, recommendation);
        }};
    }
    check_mysql!(mysql_5_7, "5.7");
    check_mysql!(mysql_8_0, "8.0");
    check_mysql!(mysql_8_4, "8.4");

    for version in ["15", "16", "17"] {
        let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
            .recommend_v04_type(&source, "enabled")
            .unwrap();
        assert_eq!(recommendation.contract, "cdc.type-conversion.v1");
        assert_eq!(recommendation.target.kind, "postgresql");
        assert_eq!(recommendation.target.version, version);
        assert_eq!(recommendation.native_declaration, "boolean");
        assert_eq!(
            recommendation.representation,
            ConversionRepresentationClass::Native
        );
        assert_eq!(recommendation.input_expression, "$1");
        assert_eq!(recommendation.key_parameters["type_oid"], "16");
        assert_eq!(
            recommendation.source_definition_fingerprint,
            source.fingerprint
        );
        assert!(recommendation.verify_digest());
        let replay: change_event::V04TargetRecommendation =
            serde_json::from_str(&serde_json::to_string(&recommendation).unwrap()).unwrap();
        assert_eq!(replay, recommendation);
    }
}

#[test]
fn v04_boolean_assessment_reports_actual_and_required_target_columns() {
    let source = boolean_source();
    let mysql = mysql_5_7::SinkAdapter::new()
        .assess_v04_type(&source, "enabled", &mysql_probe("5.7", "tinyint unsigned"))
        .unwrap();
    assert!(!mysql.qualified);
    assert_eq!(mysql.recommendation.native_declaration, "tinyint(1)");
    assert_eq!(mysql.observed_native_type, "tinyint unsigned");
    assert_eq!(mysql.target_build.version, "5.7.1");
    assert_eq!(mysql.target_database, "CDC_test");
    assert_eq!(mysql.target_table, "sample");
    assert_eq!(
        mysql.observed_column.definition_fingerprint,
        "target-boolean-definition"
    );
    assert!(
        mysql
            .block_reason
            .as_deref()
            .unwrap()
            .contains("tinyint(1)")
    );
    assert!(mysql.verify_digest());

    let postgres = postgresql_15::SinkAdapter::new()
        .assess_v04_type(&source, "enabled", &postgres_probe("15"))
        .unwrap();
    assert!(postgres.qualified);
    assert_eq!(postgres.recommendation.native_declaration, "boolean");
    assert_eq!(postgres.observed_native_type, "boolean");
    assert_eq!(postgres.observed_column.type_oid, Some(16));
    assert_eq!(postgres.block_reason, None);
    assert!(postgres.verify_digest());
    let replay: change_event::V04TargetAssessment =
        serde_json::from_str(&serde_json::to_string(&postgres).unwrap()).unwrap();
    assert_eq!(replay, postgres);
}

#[test]
fn v04_input_expressions_match_carrier_and_offset_time_sql_paths() {
    let mut source = boolean_source();
    source.columns[0].logical_type = Some(LogicalType::json());
    source = source.seal();
    for recommendation in [
        mysql_5_7::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
        mysql_8_0::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
        mysql_8_4::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
    ] {
        assert_eq!(
            recommendation.input_expression,
            "CONVERT(CAST(? AS BINARY) USING utf8mb4)"
        );
    }

    source.columns[0].logical_type = Some(LogicalType::text("utf8", None));
    source = source.seal();
    for recommendation in [
        mysql_5_7::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
        mysql_8_0::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
        mysql_8_4::SinkAdapter::new()
            .recommend_v04_type(&source, "enabled")
            .unwrap(),
    ] {
        assert_eq!(
            recommendation.representation,
            ConversionRepresentationClass::Native
        );
        assert_eq!(
            recommendation.input_expression,
            "CONVERT(CAST(? AS BINARY) USING utf8)"
        );
    }

    source.columns[0].logical_type = Some(LogicalType::OffsetTime {
        fractional_precision: 3,
    });
    source = source.seal();
    for version in ["15", "16", "17"] {
        let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
            .recommend_v04_type(&source, "enabled")
            .unwrap();
        assert_eq!(
            recommendation.input_expression,
            "CAST($1 AS time(3) with time zone)"
        );
    }

    source.columns[0].logical_type = Some(LogicalType::Instant {
        fractional_precision: 3,
    });
    source.columns[0].value_domain = Some(V04ValueDomain::InstantYearsMinus4713To294276OrInfinity);
    source = source.seal();
    for version in ["15", "16", "17"] {
        let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
            .recommend_v04_type(&source, "enabled")
            .unwrap();
        assert_eq!(recommendation.input_expression, "CAST($1 AS timestamptz)");
    }
}

#[test]
fn mysql_recommendation_uses_proven_value_domain_instead_of_source_kind() {
    for (logical_type, domain, native_type) in [
        (
            LogicalType::Date,
            V04ValueDomain::DateYears1000To9999,
            "date",
        ),
        (
            LogicalType::LocalDatetime {
                fractional_precision: 3,
            },
            V04ValueDomain::LocalDatetimeYears1000To9999,
            "datetime(3)",
        ),
        (
            LogicalType::Duration {
                fractional_precision: 6,
            },
            V04ValueDomain::DurationWithin838Hours,
            "time(6)",
        ),
        (
            LogicalType::Year,
            V04ValueDomain::YearZeroOr1901To2155,
            "year",
        ),
        (
            LogicalType::Float { bits: 32 },
            V04ValueDomain::FiniteFloat,
            "float",
        ),
    ] {
        let mut source = boolean_source();
        source.columns[0].logical_type = Some(logical_type);
        source.columns[0].native_type = native_type.into();
        source.columns[0].value_domain = Some(domain);
        source = source.seal();
        let mut unproven = source.clone();
        unproven.columns[0].value_domain = None;
        unproven = unproven.seal();
        let mut unproven_mysql = unproven.clone();
        unproven_mysql.source.kind = "mysql".into();
        unproven_mysql = unproven_mysql.seal();
        let mut renamed_source = source.clone();
        renamed_source.source.kind = "mysql".into();
        renamed_source = renamed_source.seal();
        for (original, renamed) in [
            (
                mysql_5_7::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
                mysql_5_7::SinkAdapter::new().recommend_v04_type(&renamed_source, "enabled"),
            ),
            (
                mysql_8_0::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
                mysql_8_0::SinkAdapter::new().recommend_v04_type(&renamed_source, "enabled"),
            ),
            (
                mysql_8_4::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
                mysql_8_4::SinkAdapter::new().recommend_v04_type(&renamed_source, "enabled"),
            ),
        ] {
            let original = original.unwrap();
            let renamed = renamed.unwrap();
            assert_eq!(
                original.representation,
                ConversionRepresentationClass::Native
            );
            assert_eq!(
                renamed.representation,
                ConversionRepresentationClass::Native
            );
            assert_eq!(original.native_declaration, renamed.native_declaration);
        }
        for recommendation in [
            mysql_5_7::SinkAdapter::new().recommend_v04_type(&unproven, "enabled"),
            mysql_8_0::SinkAdapter::new().recommend_v04_type(&unproven, "enabled"),
            mysql_8_4::SinkAdapter::new().recommend_v04_type(&unproven, "enabled"),
            mysql_5_7::SinkAdapter::new().recommend_v04_type(&unproven_mysql, "enabled"),
            mysql_8_0::SinkAdapter::new().recommend_v04_type(&unproven_mysql, "enabled"),
            mysql_8_4::SinkAdapter::new().recommend_v04_type(&unproven_mysql, "enabled"),
        ] {
            assert_eq!(
                recommendation.unwrap().representation,
                ConversionRepresentationClass::LogicalCarrier,
                "unproven value domain must not be inferred from the source kind"
            );
        }
    }
}

#[test]
fn mysql_finite_float_key_prefers_native_representation() {
    let mut source = boolean_source();
    source.columns[0].logical_type = Some(LogicalType::Float { bits: 32 });
    source.columns[0].native_type = "float".into();
    source.columns[0].primary_key_ordinal = Some(0);
    source.columns[0].unique_constraint_member = Some(true);
    source.columns[0].value_domain = Some(V04ValueDomain::FiniteFloat);
    source = source.seal();
    for recommendation in [
        mysql_5_7::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
        mysql_8_0::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
        mysql_8_4::SinkAdapter::new().recommend_v04_type(&source, "enabled"),
    ] {
        assert_eq!(
            recommendation.unwrap().representation,
            ConversionRepresentationClass::Native
        );
    }
}

#[test]
fn postgresql_recommends_a_carrier_for_unproven_temporal_values() {
    for (logical_type, native_type) in [
        (LogicalType::Date, "date"),
        (
            LogicalType::LocalDatetime {
                fractional_precision: 6,
            },
            "datetime(6)",
        ),
        (
            LogicalType::Instant {
                fractional_precision: 6,
            },
            "timestamp(6)",
        ),
    ] {
        let mut source = boolean_source();
        source.source.kind = "mysql".into();
        source.columns[0].native_type = native_type.into();
        source.columns[0].logical_type = Some(logical_type);
        source = source.seal();
        for version in ["15", "16", "17"] {
            let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
                .recommend_v04_type(&source, "enabled")
                .unwrap();
            assert_eq!(
                recommendation.representation,
                ConversionRepresentationClass::LogicalCarrier
            );
            assert_eq!(recommendation.native_declaration, "text");
        }
    }
}

#[test]
fn postgresql_native_temporal_recommendations_require_a_proven_range() {
    for (logical_type, domain, native_type, recommended_type) in [
        (
            LogicalType::Date,
            V04ValueDomain::DateYearsMinus4713To5874897OrInfinity,
            "date",
            "date",
        ),
        (
            LogicalType::LocalDatetime {
                fractional_precision: 6,
            },
            V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity,
            "timestamp",
            "timestamp",
        ),
        (
            LogicalType::Instant {
                fractional_precision: 6,
            },
            V04ValueDomain::InstantYearsMinus4713To294276OrInfinity,
            "timestamptz",
            "timestamptz",
        ),
    ] {
        let mut source = boolean_source();
        source.columns[0].native_type = native_type.into();
        source.columns[0].logical_type = Some(logical_type);
        source.columns[0].value_domain = Some(domain);
        source = source.seal();
        for version in ["15", "16", "17"] {
            let recommendation = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
                .recommend_v04_type(&source, "enabled")
                .unwrap();
            assert_eq!(
                recommendation.representation,
                ConversionRepresentationClass::Native
            );
            assert_eq!(recommendation.native_declaration, recommended_type);
        }
    }
}

#[test]
fn v04_recommendation_contract_distinguishes_logical_and_source_carriers() {
    for (logical_type, source_native, class) in [
        (
            LogicalType::json(),
            "jsonb",
            ConversionRepresentationClass::LogicalCarrier,
        ),
        (
            LogicalType::raw("pgoutput.v1", "money", "sha256:fixture", "UTF-8"),
            "money",
            ConversionRepresentationClass::SourceRepresentationCarrier,
        ),
    ] {
        let mut source = boolean_source();
        source.columns[0].name = "payload".into();
        source.columns[0].native_type = source_native.into();
        source.columns[0].source_type_identity = (class
            == ConversionRepresentationClass::SourceRepresentationCarrier)
            .then(|| format!("pg_catalog.{source_native}"));
        source.columns[0].logical_type = Some(logical_type);
        source = source.seal();
        macro_rules! check {
            ($sink:expr, $declaration:expr) => {{
                let recommendation = $sink.recommend_v04_type(&source, "payload").unwrap();
                assert_eq!(recommendation.native_declaration, $declaration);
                assert_eq!(recommendation.representation, class);
                assert_eq!(
                    recommendation.required_conditions["row_locator"],
                    "full unique index"
                );
                assert!(recommendation.verify_digest());
                let mut tampered = recommendation.clone();
                tampered.native_declaration.push('x');
                assert!(!tampered.verify_digest());
            }};
        }
        let mysql_type = if class == ConversionRepresentationClass::LogicalCarrier {
            "longtext character set utf8mb4 collate utf8mb4_bin"
        } else {
            "longblob"
        };
        check!(mysql_5_7::SinkAdapter::new(), mysql_type);
        check!(mysql_8_0::SinkAdapter::new(), mysql_type);
        check!(mysql_8_4::SinkAdapter::new(), mysql_type);
        let postgresql_type = if class == ConversionRepresentationClass::LogicalCarrier {
            "text"
        } else {
            "bytea"
        };
        check!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new("15"),
            postgresql_type
        );
        check!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new("16"),
            postgresql_type
        );
        check!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new("17"),
            postgresql_type
        );
    }
}
