use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ChangeTransaction, ColumnDatum, Datum,
    LogicalType, Operation, RowChange, ServerBuildIdentity, Source, SourceCursor,
    TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile, V04ColumnDefinition,
    V04TableDefinition, V04TargetNameBinding, V04Transaction, validate,
};

#[path = "support/versioned_postgresql_sink.rs"]
mod versioned_postgresql_sink;

fn integer_source(signed: bool, bits: u8, native_type: &str) -> V04TableDefinition {
    V04TableDefinition {
        source: Source {
            kind: "mysql".into(),
            version: "5.7.44".into(),
            id: "mysql-source-1".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: "mysql-bin.000001:42".into(),
            display: "mysql-bin.000001:42".into(),
        },
        codec_version: "mysql-5.7.source-type-mapping.v1".into(),
        server_build: "5.7.44".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "value".into(),
            native_type: native_type.into(),
            logical_type: Some(LogicalType::integer(signed, bits)),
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
        "value",
        TargetColumnMetadata::new("target-integer-definition").with_native_type(native_type),
        [CapabilityProbeEntry::new(
            "target_type:integer",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
    )
}

fn postgres_probe(version: &str, native_type: &str, oid: u64) -> TargetCapabilityProbe {
    let mut metadata =
        TargetColumnMetadata::new("target-integer-definition").with_native_type(native_type);
    metadata.type_oid = Some(oid);
    metadata.typmod = Some(-1);
    TargetCapabilityProbe::new(
        ServerBuildIdentity::new("postgresql", "community", format!("{version}.1"), "fixture"),
        "CDC_test",
        "sample",
        "value",
        metadata,
        [CapabilityProbeEntry::new(
            "target_type:pg_catalog.integer",
            CapabilityProbeStatus::Qualified,
        )],
        [],
        TargetSessionProfile::new("fixture", [("TimeZone", "UTC")]),
    )
}

fn integer_batch(source: &V04TableDefinition) -> V04Transaction {
    let transaction = validate(ChangeTransaction {
        source: source.source.clone(),
        id: "mysql-source-1:43".into(),
        begin_cursor: source.effective_cursor.clone(),
        commit_cursor: SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: "mysql-bin.000001:43".into(),
            display: "mysql-bin.000001:43".into(),
        },
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: source.schema.clone(),
            table: source.table.clone(),
            source_cursor: source.effective_cursor.clone(),
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: "value".into(),
                native_type: source.columns[0].native_type.clone(),
                primary_key_ordinal: source.columns[0].primary_key_ordinal,
                generated: false,
                collation: None,
                datum: Datum::Value(change_event::LogicalValue::Integer {
                    signed: false,
                    bits: 8,
                    value: "255".into(),
                }),
            }]),
        }],
    })
    .unwrap();
    V04Transaction::new(
        transaction,
        vec![source.clone()],
        vec![source.fingerprint.clone()],
    )
    .unwrap()
}

fn multi_table_integer_batch(sources: &[V04TableDefinition]) -> V04Transaction {
    let row_sources = [&sources[0], &sources[1], &sources[0]];
    let changes = row_sources
        .iter()
        .map(|source| RowChange {
            database: source.database.clone(),
            operation: Operation::Insert,
            schema: source.schema.clone(),
            table: source.table.clone(),
            source_cursor: source.effective_cursor.clone(),
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: source.columns[0].name.clone(),
                native_type: source.columns[0].native_type.clone(),
                primary_key_ordinal: source.columns[0].primary_key_ordinal,
                generated: source.columns[0].generated,
                collation: source.columns[0].collation.clone(),
                datum: Datum::Value(change_event::LogicalValue::Integer {
                    signed: false,
                    bits: 8,
                    value: "255".into(),
                }),
            }]),
        })
        .collect();
    let transaction = validate(ChangeTransaction {
        source: sources[0].source.clone(),
        id: "mysql-source-1:44".into(),
        begin_cursor: sources[0].effective_cursor.clone(),
        commit_cursor: SourceCursor {
            format: "mysql.binlog.file-position.v1".into(),
            value: "mysql-bin.000001:44".into(),
            display: "mysql-bin.000001:44".into(),
        },
        changes,
    })
    .unwrap();
    V04Transaction::new(
        transaction,
        sources.to_vec(),
        row_sources
            .iter()
            .map(|source| source.fingerprint.clone())
            .collect(),
    )
    .unwrap()
}

fn probe_for_target(
    mut probe: TargetCapabilityProbe,
    target_database: Option<&str>,
    target_schema: &str,
    target_table: &str,
) -> TargetCapabilityProbe {
    probe.database = target_database.unwrap_or(target_schema).into();
    probe.table = target_table.into();
    probe.column_metadata.indexes = vec![r#"unique_columns:["value"]"#.into()];
    probe = probe.with_schema(target_schema);
    probe.refresh_digest();
    probe
}

fn postgres_targets(
    sources: &[V04TableDefinition],
    version: &str,
) -> Vec<change_event::V04TargetTableProbeSet> {
    sources
        .iter()
        .map(|source| {
            let binding = V04TargetNameBinding {
                source_definition_fingerprint: source.fingerprint.clone(),
                target_database: Some("CDC_target".into()),
                target_schema: "replica".into(),
                target_table: format!("target_{}", source.table),
            };
            let probe = probe_for_target(
                postgres_probe(version, "smallint", 21),
                binding.target_database.as_deref(),
                &binding.target_schema,
                &binding.target_table,
            );
            change_event::V04TargetTableProbeSet {
                binding,
                probes: vec![probe],
            }
        })
        .collect()
}

#[test]
fn unsigned_tinyint_keeps_its_full_range_on_all_six_sinks() {
    let source = integer_source(false, 8, "tinyint unsigned");
    macro_rules! mysql_sink {
        ($adapter:ident, $version:literal) => {{
            let sink = $adapter::SinkAdapter::new();
            let recommendation = sink.recommend_v04_column(&source, "value").unwrap();
            assert_eq!(recommendation.native_type, "tinyint unsigned");
            assert_eq!(recommendation.representation, "NATIVE");
            sink.qualify_v04_column(&recommendation, &mysql_probe($version, "tinyint unsigned"))
                .unwrap();
            assert!(
                sink.qualify_v04_column(&recommendation, &mysql_probe($version, "tinyint"))
                    .is_err(),
                "signed tinyint cannot hold 255"
            );
        }};
    }
    mysql_sink!(mysql_5_7, "5.7");
    mysql_sink!(mysql_8_0, "8.0");
    mysql_sink!(mysql_8_4, "8.4");

    for version in ["15", "16", "17"] {
        let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(version);
        let recommendation = sink.recommend_v04_column(&source, "value").unwrap();
        assert_eq!(recommendation.native_type, "smallint");
        assert_eq!(recommendation.representation, "NATIVE");
        sink.qualify_v04_column(&recommendation, &postgres_probe(version, "smallint", 21))
            .unwrap();
    }
}

#[test]
fn integer_widths_choose_the_smallest_exact_native_column_on_all_six_sinks() {
    let cases = [
        (true, 8, "tinyint", "smallint", 21),
        (false, 8, "tinyint unsigned", "smallint", 21),
        (true, 16, "smallint", "smallint", 21),
        (false, 16, "smallint unsigned", "integer", 23),
        (true, 24, "mediumint", "integer", 23),
        (false, 24, "mediumint unsigned", "integer", 23),
        (true, 32, "int", "integer", 23),
        (false, 32, "int unsigned", "bigint", 20),
    ];
    for (signed, bits, mysql_type, postgres_type, postgres_oid) in cases {
        let source = integer_source(signed, bits, mysql_type);
        macro_rules! mysql_sink {
            ($adapter:ident, $version:literal) => {{
                let sink = $adapter::SinkAdapter::new();
                let recommendation = sink
                    .recommend_v04_column(&source, "value")
                    .expect("integer needs a lossless native type");
                assert_eq!(recommendation.native_type, mysql_type);
                assert_eq!(recommendation.representation, "NATIVE");
                sink.qualify_v04_column(&recommendation, &mysql_probe($version, mysql_type))
                    .unwrap();
            }};
        }
        mysql_sink!(mysql_5_7, "5.7");
        mysql_sink!(mysql_8_0, "8.0");
        mysql_sink!(mysql_8_4, "8.4");

        for version in ["15", "16", "17"] {
            let sink = versioned_postgresql_sink::VersionedPostgresqlSink::new(version);
            let recommendation = sink.recommend_v04_column(&source, "value").unwrap();
            assert_eq!(recommendation.native_type, postgres_type);
            assert_eq!(recommendation.representation, "NATIVE");
            sink.qualify_v04_column(
                &recommendation,
                &postgres_probe(version, postgres_type, postgres_oid),
            )
            .unwrap();
        }
    }
}

#[test]
fn every_v04_sink_applies_the_explicit_target_name_binding() {
    let mut source = integer_source(false, 8, "tinyint unsigned");
    source.columns[0].primary_key_ordinal = Some(0);
    source.columns[0].unique_constraint_member = Some(true);
    let source = source.seal();
    let batch = integer_batch(&source);

    macro_rules! mysql_sink {
        ($adapter:ident, $version:literal) => {{
            let binding = V04TargetNameBinding {
                source_definition_fingerprint: source.fingerprint.clone(),
                target_database: None,
                target_schema: "CDC_replica".into(),
                target_table: "captured_value".into(),
            };
            let probe = probe_for_target(
                mysql_probe($version, "tinyint unsigned"),
                None,
                &binding.target_schema,
                &binding.target_table,
            );
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_for_target(&batch, &[probe.clone()], &binding)
                .expect("the Sink plans against the explicitly bound target table");
            assert!(
                plan.statements()
                    .next()
                    .unwrap()
                    .contains("`CDC_replica`.`captured_value`")
            );
            assert_eq!(
                plan.v04_outcome_summary()
                    .unwrap()
                    .source_definition_fingerprint,
                source.fingerprint
            );

            let wrong_target = V04TargetNameBinding {
                target_schema: "other_schema".into(),
                ..binding
            };
            assert!(
                $adapter::SinkAdapter::new()
                    .plan_v04_for_target(&batch, &[probe], &wrong_target)
                    .is_err(),
                "the Sink must reject catalog evidence for a different target schema"
            );
        }};
    }
    mysql_sink!(mysql_5_7, "5.7");
    mysql_sink!(mysql_8_0, "8.0");
    mysql_sink!(mysql_8_4, "8.4");

    for version in ["15", "16", "17"] {
        let binding = V04TargetNameBinding {
            source_definition_fingerprint: source.fingerprint.clone(),
            target_database: Some("CDC_target".into()),
            target_schema: "replica".into(),
            target_table: "captured_value".into(),
        };
        let probe = probe_for_target(
            postgres_probe(version, "smallint", 21),
            binding.target_database.as_deref(),
            &binding.target_schema,
            &binding.target_table,
        );
        let plan = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
            .plan_v04_for_target(&batch, &[probe.clone()], &binding)
            .unwrap_or_else(|error| panic!("PostgreSQL {version}: {error}"));
        assert!(
            plan.statements()
                .next()
                .unwrap()
                .contains("\"replica\".\"captured_value\"")
        );
        assert_eq!(
            plan.v04_outcome_summary()
                .unwrap()
                .source_definition_fingerprint,
            source.fingerprint
        );
        let wrong_database = V04TargetNameBinding {
            target_database: Some("other_database".into()),
            ..binding
        };
        assert!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
                .plan_v04_for_target(&batch, &[probe], &wrong_database)
                .is_err(),
            "the Sink must reject catalog evidence for a different target database"
        );
    }
}

#[test]
fn every_v04_sink_plans_all_tables_in_one_source_transaction_in_order() {
    let mut first = integer_source(false, 8, "tinyint unsigned");
    first.columns[0].primary_key_ordinal = Some(0);
    first.columns[0].unique_constraint_member = Some(true);
    let first = first.seal();
    let mut second = first.clone();
    second.table = "other_sample".into();
    let second = second.seal();
    let sources = [first.clone(), second.clone()];
    let batch = multi_table_integer_batch(&sources);

    macro_rules! mysql_sink {
        ($adapter:ident, $version:literal) => {{
            let mut plans = sources
                .iter()
                .map(|source| {
                    let binding = V04TargetNameBinding {
                        source_definition_fingerprint: source.fingerprint.clone(),
                        target_database: None,
                        target_schema: "CDC_replica".into(),
                        target_table: format!("target_{}", source.table),
                    };
                    let probe = probe_for_target(
                        mysql_probe($version, "tinyint unsigned"),
                        None,
                        &binding.target_schema,
                        &binding.target_table,
                    );
                    change_event::V04TargetTableProbeSet {
                        binding,
                        probes: vec![probe],
                    }
                })
                .collect::<Vec<_>>();
            plans.reverse();
            let plan = $adapter::SinkAdapter::new()
                .plan_v04_for_targets(&batch, &plans)
                .expect("the Sink plans each table while retaining the source transaction");
            let statements = plan.statements().collect::<Vec<_>>();
            assert_eq!(statements.len(), 3);
            assert!(statements[0].contains("`CDC_replica`.`target_sample`"));
            assert!(statements[1].contains("`CDC_replica`.`target_other_sample`"));
            assert!(statements[2].contains("`CDC_replica`.`target_sample`"));
            let fields = &plan.v04_outcome_summary().unwrap().fields;
            assert_eq!(fields.len(), 3);
            assert_eq!(fields[0].table, "sample");
            assert_eq!(fields[1].table, "other_sample");
            assert_eq!(fields[2].table, "sample");
            assert_eq!(
                plan.v04_outcome_summary()
                    .unwrap()
                    .source_definition_fingerprint,
                change_event::stable_digest(&vec![
                    first.fingerprint.clone(),
                    second.fingerprint.clone()
                ])
            );

            let mut mismatched_session = plans.clone();
            mismatched_session[1].probes[0].session = change_event::TargetSessionProfile::new(
                "different",
                [("sql_mode", "STRICT_ALL_TABLES")],
            );
            mismatched_session[1].probes[0].refresh_digest();
            assert!(
                $adapter::SinkAdapter::new()
                    .plan_v04_for_targets(&batch, &mismatched_session)
                    .is_err(),
                "all table probes must describe the same target session"
            );

            assert!(
                $adapter::SinkAdapter::new()
                    .plan_v04_for_targets(&batch, &plans[..1])
                    .is_err(),
                "every referenced source definition needs target probes"
            );
        }};
    }
    mysql_sink!(mysql_5_7, "5.7");
    mysql_sink!(mysql_8_0, "8.0");
    mysql_sink!(mysql_8_4, "8.4");

    for version in ["15", "16", "17"] {
        let mut plans = sources
            .iter()
            .map(|source| {
                let binding = V04TargetNameBinding {
                    source_definition_fingerprint: source.fingerprint.clone(),
                    target_database: Some("CDC_target".into()),
                    target_schema: "replica".into(),
                    target_table: format!("target_{}", source.table),
                };
                let probe = probe_for_target(
                    postgres_probe(version, "smallint", 21),
                    binding.target_database.as_deref(),
                    &binding.target_schema,
                    &binding.target_table,
                );
                change_event::V04TargetTableProbeSet {
                    binding,
                    probes: vec![probe],
                }
            })
            .collect::<Vec<_>>();
        plans.reverse();
        let plan = versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
            .plan_v04_for_targets(&batch, &plans)
            .unwrap_or_else(|error| panic!("PostgreSQL {version}: {error}"));
        let statements = plan.statements().collect::<Vec<_>>();
        assert_eq!(statements.len(), 3);
        assert!(statements[0].contains("\"replica\".\"target_sample\""));
        assert!(statements[1].contains("\"replica\".\"target_other_sample\""));
        assert!(statements[2].contains("\"replica\".\"target_sample\""));
        let fields = &plan.v04_outcome_summary().unwrap().fields;
        assert_eq!(fields.len(), 3);
        assert_eq!(fields[0].table, "sample");
        assert_eq!(fields[1].table, "other_sample");
        assert_eq!(fields[2].table, "sample");

        let mut mismatched_session = plans.clone();
        mismatched_session[1].probes[0].session =
            change_event::TargetSessionProfile::new("different", [("TimeZone", "UTC")]);
        mismatched_session[1].probes[0].refresh_digest();
        assert!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
                .plan_v04_for_targets(&batch, &mismatched_session)
                .is_err(),
            "all table probes must describe the same target session"
        );

        assert!(
            versioned_postgresql_sink::VersionedPostgresqlSink::new(version)
                .plan_v04_for_targets(&batch, &plans[..1])
                .is_err(),
            "every referenced source definition needs target probes"
        );
    }
}

#[test]
fn postgresql_16_and_17_public_sink_adapters_plan_multi_table_transactions() {
    let mut first = integer_source(false, 8, "tinyint unsigned");
    first.columns[0].primary_key_ordinal = Some(0);
    first.columns[0].unique_constraint_member = Some(true);
    let first = first.seal();
    let mut second = first.clone();
    second.table = "other_sample".into();
    let second = second.seal();
    let sources = [first, second];
    let batch = multi_table_integer_batch(&sources);

    let mut pg16_targets = postgres_targets(&sources, "16");
    pg16_targets.reverse();
    let pg16 = postgresql_16::SinkAdapter::new();
    let pg16_plan =
        change_event::V04SinkAdapter::plan_v04_for_targets(&pg16, &batch, &pg16_targets).unwrap();
    let pg16_statements = pg16_plan.statements().collect::<Vec<_>>();
    assert_eq!(pg16_statements.len(), 3);
    assert!(pg16_statements[0].contains("\"replica\".\"target_sample\""));
    assert!(pg16_statements[1].contains("\"replica\".\"target_other_sample\""));
    assert!(pg16_statements[2].contains("\"replica\".\"target_sample\""));
    assert!(
        pg16_plan
            .v04_outcome_summary()
            .unwrap()
            .rule_version
            .starts_with("postgresql-16.")
    );

    let mut pg17_targets = postgres_targets(&sources, "17");
    pg17_targets.reverse();
    let pg17 = postgresql_17::SinkAdapter::new();
    let pg17_plan =
        change_event::V04SinkAdapter::plan_v04_for_targets(&pg17, &batch, &pg17_targets).unwrap();
    let pg17_statements = pg17_plan.statements().collect::<Vec<_>>();
    assert_eq!(pg17_statements.len(), 3);
    assert!(pg17_statements[0].contains("\"replica\".\"target_sample\""));
    assert!(pg17_statements[1].contains("\"replica\".\"target_other_sample\""));
    assert!(pg17_statements[2].contains("\"replica\".\"target_sample\""));
    assert!(
        pg17_plan
            .v04_outcome_summary()
            .unwrap()
            .rule_version
            .starts_with("postgresql-17.")
    );
}
