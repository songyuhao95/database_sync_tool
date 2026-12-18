use super::super::{
    catalog::{CatalogColumn, CatalogTable},
    registry::{
        AdapterKind, ConnectorIdentity, SinkRegistry, SourceRegistry, catalog_fingerprint,
        field_compatibility_with_parameters,
        field_compatibility_with_source_evidence_and_target_probe,
    },
    tasks::TableMapping,
};
use change_event::{
    CapabilityProbeEntry, CapabilityProbeStatus, ChangeTransaction, ColumnConversionPlan,
    ColumnDatum, CompatibilityStatus, Datum, FailureClass, LengthUnit, LogicalType, LogicalValue,
    Operation, RiskConfirmation, RowChange, ServerBuildIdentity, Source, SourceCursor,
    TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile, V04ColumnDefinition,
    V04JsonReader, V04TableDefinition, V04TargetNameBinding, V04TargetTableProbeSet,
    V04Transaction, validate,
};
use flate2::read::GzDecoder;
use std::{
    collections::BTreeMap,
    io::{Cursor, Read},
};

#[path = "../../../tests/support/type_qualification_evidence.rs"]
mod type_qualification_evidence;

#[test]
fn qualified_postgis_probe_maps_schema_qualified_target_for_field_planning() {
    let source_connector = SourceRegistry.find("mysql", "5.7").unwrap();
    let sink_connector = SinkRegistry.find("postgresql", "15").unwrap();
    let source = CatalogTable {
        schema: "source_db".into(),
        name: "spatial_source".into(),
        engine: "InnoDB".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: Default::default(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: Default::default(),
        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "point_value".into(),
                column_type: "point".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let target = CatalogTable {
        schema: "public".into(),
        name: "spatial_sink".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: Default::default(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: Default::default(),
        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "point_value".into(),
                column_type: "public.geometry".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let source_build = ServerBuildIdentity::new("mysql", "oracle", "5.7.44", "mysql-5.7.44");
    let target_build =
        ServerBuildIdentity::new("postgresql", "community", "15.19", "postgres-150019");
    let mut column_metadata = TargetColumnMetadata::new(catalog_fingerprint(&target))
        .with_native_type("geometry")
        .with_extension("postgis");
    column_metadata.type_oid = Some(227_718);
    column_metadata.typmod = Some(-1);
    let probe = TargetCapabilityProbe::new(
        target_build.clone(),
        "CDC_test",
        "spatial_sink",
        "point_value",
        column_metadata,
        [CapabilityProbeEntry::qualified(
            "postgresql15.exact.spatial.geometry",
        )],
        [CapabilityProbeEntry::installed("extension:postgis")],
        TargetSessionProfile::new("postgresql-15", [("TimeZone", "UTC")]),
    )
    .with_schema("public");

    let result = field_compatibility_with_source_evidence_and_target_probe(
        source_connector,
        sink_connector,
        &source,
        &target,
        &source.columns[1],
        &target.columns[1],
        "spatial-preview",
        "spatial-preview:r1",
        Some(source_build),
        Some(target_build),
        None,
        None,
        &BTreeMap::new(),
        &[],
        Some(&probe),
    )
    .expect("the qualified PostGIS target probe supports field planning");

    assert_eq!(
        result.status,
        CompatibilityStatus::Compatible,
        "{}: {}",
        result.reason_code,
        result.explanation
    );
    assert_eq!(
        result
            .plan
            .as_ref()
            .map(|plan| plan.target.native_type.as_str()),
        Some("geometry")
    );
}

#[test]
fn web_preview_plans_postgresql_negative_scale_numeric_as_native() {
    let source_connector = SourceRegistry
        .find("postgresql", "16")
        .expect("PostgreSQL 16 source is registered");
    let sink_connector = SinkRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 sink is registered");
    let mut source = CatalogTable {
        schema: "public".into(),
        name: "numeric_source".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: Default::default(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: Default::default(),
        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "amount".into(),
                column_type: "numeric(2,-3)".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let mut sink = source.clone();
    sink.name = "numeric_sink".into();
    let result = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "numeric-preview",
        "numeric-preview:r1",
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "16.4",
            "16.4",
        )),
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.8",
            "15.8",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("Web field planning succeeds");
    assert_eq!(
        result.status,
        CompatibilityStatus::Compatible,
        "negative-scale numeric: {}",
        result.reason_code
    );
    let plan = result.plan.expect("a native numeric plan is saved");
    assert_eq!(plan.target.native_type, "numeric(2,-3)");
    assert_eq!(plan.qualification, change_event::QualificationLevel::Exact);

    source.columns[1].column_type = "numeric(80,40)".into();
    sink.columns[1].column_type = "numeric(80,40)".into();
    let extended = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "extended-preview",
        "extended-preview:r1",
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "16.4",
            "16.4",
        )),
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.8",
            "15.8",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("extended-scale numeric planning succeeds");
    assert_eq!(extended.status, CompatibilityStatus::Compatible);
    let plan = extended.plan.expect("an extended numeric plan is saved");
    assert_eq!(plan.target.native_type, "numeric(80,40)");
    assert_eq!(plan.qualification, change_event::QualificationLevel::Exact);

    sink.columns[1].column_type = "numeric(80,39)".into();
    let mismatch = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "mismatch-preview",
        "mismatch-preview:r1",
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "16.4",
            "16.4",
        )),
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.8",
            "15.8",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("a mismatched target gets a diagnostic");
    assert_eq!(mismatch.status, CompatibilityStatus::Unsupported);
}

#[test]
fn web_preview_plans_postgresql_unbounded_numeric_as_native() {
    let source_connector = SourceRegistry
        .find("postgresql", "16")
        .expect("PostgreSQL 16 source is registered");
    let sink_connector = SinkRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 sink is registered");
    let source = CatalogTable {
        schema: "public".into(),
        name: "unbounded_source".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: Default::default(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: Default::default(),
        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "amount".into(),
                column_type: "numeric".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let mut sink = source.clone();
    sink.name = "unbounded_sink".into();
    let result = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "unbounded-preview",
        "unbounded-preview:r1",
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "16.4",
            "16.4",
        )),
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.8",
            "15.8",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("Web field planning succeeds");
    assert_eq!(
        result.status,
        CompatibilityStatus::Compatible,
        "unbounded numeric: {}",
        result.reason_code
    );
    let plan = result.plan.expect("a native numeric plan is saved");
    assert_eq!(plan.target.native_type, "numeric");
    assert_eq!(plan.qualification, change_event::QualificationLevel::Exact);
}

#[test]
fn web_preview_plans_postgresql_local_time_as_native_for_each_version() {
    for version in ["15", "16", "17"] {
        let source_connector = SourceRegistry
            .find("postgresql", version)
            .expect("PostgreSQL source is registered");
        let sink_connector = SinkRegistry
            .find("postgresql", version)
            .expect("PostgreSQL sink is registered");
        let source = CatalogTable {
            schema: "public".into(),
            name: "time_source".into(),
            engine: "PostgreSQL".into(),
            primary_key: vec!["id".into()],
            unique_index_key_columns: Default::default(),
            has_unique_expression_index: false,
            unique_singleton_full_value_columns: Default::default(),
            columns: vec![
                CatalogColumn {
                    name: "id".into(),
                    column_type: "bigint".into(),
                    nullable: false,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                },
                CatalogColumn {
                    name: "time_value".into(),
                    column_type: "time(6) without time zone".into(),
                    nullable: true,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                },
            ],
        };
        let mut sink = source.clone();
        sink.name = "time_sink".into();
        sink.columns[1].column_type = "time without time zone".into();
        let result = field_compatibility_with_parameters(
            source_connector,
            sink_connector,
            &source,
            &sink,
            &source.columns[1],
            &sink.columns[1],
            "time-preview",
            "time-preview:r1",
            Some(ServerBuildIdentity::new(
                "postgresql",
                "community",
                version,
                version,
            )),
            Some(ServerBuildIdentity::new(
                "postgresql",
                "community",
                version,
                version,
            )),
            &BTreeMap::new(),
            &[],
        )
        .expect("Web field planning succeeds");
        assert_eq!(
            result.status,
            CompatibilityStatus::Compatible,
            "PostgreSQL {version}: {}",
            result.reason_code
        );
        assert!(
            result
                .plan
                .as_ref()
                .is_some_and(|plan| plan.target.native_type == "time without time zone"),
            "PostgreSQL {version} should select its native time target"
        );
    }
}

#[test]
fn web_preview_plans_postgresql_default_timestamp_precision_as_native_for_each_version() {
    for version in ["15", "16", "17"] {
        let source_connector = SourceRegistry
            .find("postgresql", version)
            .expect("PostgreSQL source is registered");
        let sink_connector = SinkRegistry
            .find("postgresql", version)
            .expect("PostgreSQL sink is registered");
        let source = CatalogTable {
            schema: "public".into(),
            name: "timestamp_source".into(),
            engine: "PostgreSQL".into(),
            primary_key: vec!["id".into()],
            unique_index_key_columns: Default::default(),
            has_unique_expression_index: false,
            unique_singleton_full_value_columns: Default::default(),
            columns: vec![
                CatalogColumn {
                    name: "id".into(),
                    column_type: "bigint".into(),
                    nullable: false,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                },
                CatalogColumn {
                    name: "timestamp_value".into(),
                    column_type: "timestamp(6) without time zone".into(),
                    nullable: true,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                },
            ],
        };
        let mut sink = source.clone();
        sink.name = "timestamp_sink".into();
        sink.columns[1].column_type = "timestamp without time zone".into();
        let result = field_compatibility_with_parameters(
            source_connector,
            sink_connector,
            &source,
            &sink,
            &source.columns[1],
            &sink.columns[1],
            "timestamp-preview",
            "timestamp-preview:r1",
            Some(ServerBuildIdentity::new(
                "postgresql",
                "community",
                version,
                version,
            )),
            Some(ServerBuildIdentity::new(
                "postgresql",
                "community",
                version,
                version,
            )),
            &BTreeMap::new(),
            &[],
        )
        .expect("Web field planning succeeds");
        assert_eq!(
            result.status,
            CompatibilityStatus::Compatible,
            "PostgreSQL {version}: {}",
            result.reason_code
        );
        assert!(
            result
                .plan
                .as_ref()
                .is_some_and(|plan| plan.target.native_type == "timestamp without time zone"),
            "PostgreSQL {version} should select its native timestamp target"
        );
    }
}

#[test]
fn web_registry_plans_all_captured_types_for_all_six_sink_versions() {
    let sources = [
        (
            "mysql_5_7",
            "mysql",
            "5.7",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/mysql_5_7_all_types_dml_v04.jsonl"
            ),
            62,
        ),
        (
            "mysql_8_0",
            "mysql",
            "8.0",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/mysql_8_0_all_types_dml_v04.jsonl"
            ),
            62,
        ),
        (
            "mysql_8_4",
            "mysql",
            "8.4",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/mysql_8_4_all_types_dml_v04.jsonl"
            ),
            62,
        ),
        (
            "postgresql_15",
            "postgresql",
            "15",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/postgresql_15_all_types_dml_v04.jsonl"
            ),
            154,
        ),
        (
            "postgresql_16",
            "postgresql",
            "16",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl"
            ),
            154,
        ),
        (
            "postgresql_17",
            "postgresql",
            "17",
            include_str!(
                "../../../tests/fixtures/v04-source-transactions/postgresql_17_all_types_dml_v04.jsonl"
            ),
            154,
        ),
    ];
    let compressed =
        include_bytes!("../../../tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz");
    let mut decoded = Vec::new();
    GzDecoder::new(&compressed[..])
        .read_to_end(&mut decoded)
        .unwrap();
    let probes: BTreeMap<String, V04TargetTableProbeSet> =
        serde_json::from_slice(&decoded).unwrap();
    assert_eq!(probes.len(), 36);

    let mut route_count = 0;
    let mut planned_transactions = 0;
    let mut routes = Vec::new();
    for (source_id, source_kind, source_version, encoded, expected_columns) in sources {
        assert!(SourceRegistry.find(source_kind, source_version).is_some());
        let mut reader = V04JsonReader::new(Cursor::new(encoded));
        let mut transactions = Vec::new();
        while let Some(batch) = reader.next_transaction().unwrap() {
            assert_eq!(batch.definitions().len(), 1);
            assert_eq!(batch.definitions()[0].columns.len(), expected_columns);
            transactions.push(batch);
        }
        assert_eq!(transactions.len(), 3, "{source_id} DML corpus");
        for sink in SinkRegistry.all() {
            let sink_id = format!(
                "{}_{}",
                sink.identity.kind,
                sink.identity.version.replace('.', "_")
            );
            let route = format!("{source_id}__{sink_id}");
            let target = probes
                .get(&route)
                .unwrap_or_else(|| panic!("missing probes for {route}"));
            assert_eq!(target.probes.len(), expected_columns, "{route}");
            let mut route_parameters = 0;
            for (index, batch) in transactions.iter().enumerate() {
                let definition = &batch.definitions()[0];
                let mut current_target = target.clone();
                current_target.binding.source_definition_fingerprint =
                    definition.fingerprint.clone();
                if index == 0 {
                    for column in &definition.columns {
                        let probe = current_target
                            .probes
                            .iter()
                            .find(|probe| probe.column == column.name)
                            .unwrap_or_else(|| panic!("{route} omits {}", column.name));
                        let recommendation =
                            sink.recommend_v04_type(definition, &column.name).unwrap();
                        let assessment = sink
                            .assess_v04_type(definition, &column.name, probe)
                            .unwrap();
                        assert_eq!(
                            assessment.recommendation, recommendation,
                            "{route} {}",
                            column.name
                        );
                        assert!(
                            assessment.qualified,
                            "{route} {}: {:?}",
                            column.name, assessment.block_reason
                        );
                    }
                }
                let plan = sink
                    .plan_v04_for_targets(batch, std::slice::from_ref(&current_target))
                    .unwrap_or_else(|error| panic!("{route} transaction {index}: {error}"));
                assert_eq!(plan.target_identity(), sink.identity, "{route}");
                assert_eq!(
                    plan.source_transaction_id(),
                    batch.transaction().transaction().id
                );
                assert_eq!(plan.statements().len(), 1, "{route} transaction {index}");
                assert!(plan.parameter_count() > 0, "{route} transaction {index}");
                assert!(plan.outcome().is_some(), "{route} transaction {index}");
                let selected_value = if source_id.starts_with("mysql") {
                    "tiny_signed"
                } else {
                    "boolean_value"
                };
                let mapping = TableMapping {
                    source_schema: definition.schema.clone(),
                    source_table: definition.table.clone(),
                    sink_schema: current_target.binding.target_schema.clone(),
                    sink_table: current_target.binding.target_table.clone(),
                    columns: vec!["id".into(), selected_value.into()],
                    conversion_options: BTreeMap::new(),
                };
                let projected_plan = sink
                    .plan_v04_route(
                        batch,
                        std::slice::from_ref(&mapping),
                        std::slice::from_ref(&current_target),
                    )
                    .unwrap_or_else(|error| {
                        panic!("{route} projected transaction {index}: {error}")
                    })
                    .expect("selected source table has one row");
                assert_eq!(
                    projected_plan.statements().len(),
                    1,
                    "{route} projected DML"
                );
                assert!(
                    projected_plan.parameter_count() > 0,
                    "{route} projected DML"
                );
                route_parameters += plan.parameter_count();
                planned_transactions += 1;
            }
            routes.push(serde_json::json!({
                "source": source_id,
                "sink": sink_id,
                "source_columns": expected_columns,
                "transactions_planned": transactions.len(),
                "parameters_bound": route_parameters,
                "status": "PASS_OFFLINE_WEB_REGISTRY_PLAN"
            }));
            route_count += 1;
        }
    }
    assert_eq!(route_count, 36);
    assert_eq!(planned_transactions, 108);
    if let Ok(root) = std::env::var("CDC_TEST_ARTIFACT_DIR") {
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            std::path::PathBuf::from(root).join("v04-web-registry-six-version-plan-matrix.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "evidence_scope": "offline v0.4 Web registry recommendation, target probe assessment, and parameterized DML plan dispatch; no Web task activation, SQL execution, or checkpoint claim",
                "routes": routes,
            })).unwrap(),
        ).unwrap();
    }
}

#[test]
fn web_registry_plans_selected_route_columns_from_source_history() {
    let source = include_str!(
        "../../../tests/fixtures/v04-source-transactions/mysql_5_7_all_types_dml_v04.jsonl"
    );
    let mut reader = V04JsonReader::new(Cursor::new(source));
    let batch = reader.next_transaction().unwrap().unwrap();
    let definition = &batch.definitions()[0];
    let compressed =
        include_bytes!("../../../tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz");
    let mut decoded = Vec::new();
    GzDecoder::new(&compressed[..])
        .read_to_end(&mut decoded)
        .unwrap();
    let probes: BTreeMap<String, V04TargetTableProbeSet> =
        serde_json::from_slice(&decoded).unwrap();
    let mapping = TableMapping {
        source_schema: definition.schema.clone(),
        source_table: definition.table.clone(),
        sink_schema: String::new(),
        sink_table: String::new(),
        columns: vec!["id".into(), "tiny_signed".into()],
        conversion_options: BTreeMap::new(),
    };
    for sink in SinkRegistry.all() {
        let sink_id = format!(
            "{}_{}",
            sink.identity.kind,
            sink.identity.version.replace('.', "_")
        );
        let mut target = probes[&format!("mysql_5_7__{sink_id}")].clone();
        target.binding.source_definition_fingerprint = definition.fingerprint.clone();
        let mapping = TableMapping {
            sink_schema: target.binding.target_schema.clone(),
            sink_table: target.binding.target_table.clone(),
            ..mapping.clone()
        };
        let plan = sink
            .plan_v04_route(
                &batch,
                std::slice::from_ref(&mapping),
                std::slice::from_ref(&target),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            plan.source_transaction_id(),
            batch.transaction().transaction().id
        );
        assert_eq!(plan.statements().len(), 1);
        if sink.identity.kind == "mysql" && sink.identity.version == "5.7" {
            let mut with_target_only_column = target.clone();
            let mut extra = target.probes[0].clone();
            extra.column = "target_only_column".into();
            with_target_only_column.probes.push(extra);
            let full_mapping = TableMapping {
                columns: Vec::new(),
                ..mapping.clone()
            };
            assert!(
                sink.plan_v04_route(
                    &batch,
                    std::slice::from_ref(&full_mapping),
                    &[with_target_only_column],
                )
                .is_ok(),
                "a target-only column is outside the source Route Projection"
            );
        }
        let mut missing_probe = target.clone();
        missing_probe
            .probes
            .retain(|probe| probe.column != "tiny_signed");
        assert!(
            sink.plan_v04_route(
                &batch,
                std::slice::from_ref(&mapping),
                std::slice::from_ref(&missing_probe),
            )
            .is_err(),
            "{sink_id} must reject a missing selected field probe"
        );
        let mut stale = target.clone();
        stale.binding.source_definition_fingerprint = "stale".into();
        assert!(
            sink.plan_v04_route(&batch, std::slice::from_ref(&mapping), &[stale])
                .is_err(),
            "{sink_id} must reject a stale definition binding"
        );
    }
    let unmapped = TableMapping {
        source_schema: "absent".into(),
        ..mapping
    };
    assert!(
        SinkRegistry
            .find("mysql", "5.7")
            .unwrap()
            .plan_v04_route(&batch, &[unmapped], &[])
            .unwrap()
            .is_none()
    );
}

#[test]
fn web_sink_registry_exposes_the_same_pinned_v04_recommendation_and_assessment() {
    let definition = V04TableDefinition {
        source: Source {
            kind: "postgresql".into(),
            version: "16.4".into(),
            id: "source-1".into(),
        },
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: SourceCursor {
            format: "postgresql.lsn.v1".into(),
            value: "0/10".into(),
            display: "0/10".into(),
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
    .seal();
    let transaction = validate(ChangeTransaction {
        source: definition.source.clone(),
        id: "source-1:42".into(),
        begin_cursor: definition.effective_cursor.clone(),
        commit_cursor: SourceCursor {
            format: "postgresql.lsn.v1".into(),
            value: "0/20".into(),
            display: "0/20".into(),
        },
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: "CDC_test".into(),
            table: "sample".into(),
            source_cursor: definition.effective_cursor.clone(),
            source_timestamp: 1,
            schema_basis: "catalog_at_capture".into(),
            before: None,
            after: Some(vec![ColumnDatum {
                ordinal: 0,
                name: "enabled".into(),
                native_type: "boolean".into(),
                primary_key_ordinal: None,
                generated: false,
                collation: None,
                datum: Datum::Value(LogicalValue::Boolean { value: true }),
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
    assert!(
        SourceRegistry
            .find("postgresql", "16")
            .unwrap()
            .recommend_v04_type(&definition, "enabled")
            .is_err()
    );
    for sink in SinkRegistry.all() {
        let recommendation = sink.recommend_v04_type(&definition, "enabled").unwrap();
        assert_eq!(recommendation.target.kind, sink.identity.kind);
        assert_eq!(recommendation.target.version, sink.identity.version);
        assert!(recommendation.verify_digest());
        let (metadata, build, session) = if sink.identity.kind == "mysql" {
            (
                TargetColumnMetadata::new("fixture-target").with_native_type("tinyint(1)"),
                ServerBuildIdentity::new(
                    "mysql",
                    "oracle",
                    format!("{}.1", sink.identity.version),
                    "fixture",
                ),
                TargetSessionProfile::new("fixture", [("sql_mode", "STRICT_ALL_TABLES")]),
            )
        } else {
            let mut metadata =
                TargetColumnMetadata::new("fixture-target").with_native_type("boolean");
            metadata.type_oid = Some(16);
            (
                metadata,
                ServerBuildIdentity::new(
                    "postgresql",
                    "community",
                    format!("{}.1", sink.identity.version),
                    "fixture",
                ),
                TargetSessionProfile::new("fixture", [("TimeZone", "UTC")]),
            )
        };
        let probe = TargetCapabilityProbe::new(
            build,
            "CDC_test",
            "sample",
            "enabled",
            metadata,
            [CapabilityProbeEntry::new(
                "target_type:boolean",
                CapabilityProbeStatus::Qualified,
            )],
            [],
            session,
        );
        let assessment = sink
            .assess_v04_type(&definition, "enabled", &probe)
            .unwrap();
        assert!(assessment.qualified, "{:?}", assessment.block_reason);
        assert_eq!(assessment.recommendation, recommendation);
        assert_eq!(assessment.target_probe_digest, probe.digest);
        assert!(assessment.verify_digest());
        let plan = sink
            .plan_v04_for_targets(
                &batch,
                &[V04TargetTableProbeSet {
                    binding: V04TargetNameBinding {
                        source_definition_fingerprint: definition.fingerprint.clone(),
                        target_database: (sink.identity.kind == "postgresql")
                            .then(|| "CDC_test".into()),
                        target_schema: "CDC_test".into(),
                        target_table: "sample".into(),
                    },
                    probes: vec![probe],
                }],
            )
            .unwrap();
        assert_eq!(plan.source_transaction_id(), "source-1:42");
        assert_eq!(plan.statements().len(), 1);
        assert_eq!(plan.parameter_count(), 1);
        assert_eq!(plan.outcome(), Some("NATIVE_UNVERIFIED"));
    }
}

#[test]
fn postgresql_v04_recommends_bounded_varchar_for_utf8_source_text() {
    let definition = V04TableDefinition {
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
            value: "cursor".into(),
            display: "cursor".into(),
        },
        codec_version: "mysql-5.7.source-type-mapping.v2".into(),
        server_build: "5.7.44".into(),
        environment_digest: "fixture-environment".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "message".into(),
            native_type: "varchar(40)".into(),
            logical_type: Some(LogicalType::Text {
                charset: "utf8mb4".into(),
                max_length: Some(40),
                length_unit: LengthUnit::Characters,
                collation: Some("utf8mb4_bin".into()),
            }),
            primary_key_ordinal: None,
            unique_constraint_member: Some(false),
            unique_singleton_full_value: None,
            nullable: false,
            generated: false,
            source_type_identity: None,
            collation: Some("utf8mb4_bin".into()),
        }],
        fingerprint: String::new(),
    }
    .seal();
    let sink = SinkRegistry.find("postgresql", "15").unwrap();

    let recommendation = sink.recommend_v04_type(&definition, "message").unwrap();

    assert_eq!(recommendation.native_declaration, "character varying(40)");
    assert_eq!(
        recommendation.key_parameters.get("type_oid").unwrap(),
        "1043"
    );
    assert_eq!(recommendation.key_parameters.get("typmod").unwrap(), "44");

    let probe = |native_type: &str, type_oid: u64, typmod: i64| {
        let mut metadata =
            TargetColumnMetadata::new("fixture-definition").with_native_type(native_type);
        metadata.type_oid = Some(type_oid);
        metadata.typmod = Some(typmod);
        TargetCapabilityProbe::new(
            ServerBuildIdentity::new("postgresql", "community", "15.5", "postgresql-test"),
            "CDC_test",
            "sample",
            "message",
            metadata,
            [CapabilityProbeEntry::new(
                format!("target_type:{native_type}"),
                CapabilityProbeStatus::Qualified,
            )],
            [],
            TargetSessionProfile::new(
                "postgresql-15",
                [("server_encoding", "UTF8"), ("client_encoding", "UTF8")],
            ),
        )
        .with_schema("CDC_test")
    };
    assert!(
        sink.assess_v04_type(&definition, "message", &probe("text", 25, -1))
            .unwrap()
            .qualified
    );
    assert!(
        !sink
            .assess_v04_type(
                &definition,
                "message",
                &probe("character varying(20)", 1043, 24)
            )
            .unwrap()
            .qualified
    );
}

#[test]
fn mysql_inventory_types_can_plan_a_user_selected_carrier_for_each_sink() {
    let matrix_results = ["5.7", "8.0", "8.4"]
        .into_iter()
        .map(|version| {
            inventory_types_can_plan_a_user_selected_carrier_for_each_sink("mysql", version)
        })
        .collect::<Result<Vec<_>, _>>();
    record_mysql_web_plan_receipts_after_all_versions(matrix_results, |receipt| {
        type_qualification_evidence::record_web_registry_plan_evidence(
            &receipt.source_connector_id,
            &receipt.source_connector_id,
            "web_ui.mysql_self_route_plan_matrix_offline",
            &receipt.type_id,
            &receipt.plan,
            receipt.target_storage_mode,
            receipt.risk_confirmation_verified,
        )
        .unwrap();
    })
    .unwrap_or_else(|error| panic!("{error}"));
}

#[test]
fn mysql_web_plan_evidence_waits_until_all_version_matrices_pass() {
    let mut emitted = Vec::new();
    let result = record_mysql_web_plan_receipts_after_all_versions(
        Err::<Vec<Vec<i32>>, _>("MySQL 8.0 plan matrix failed"),
        |receipt| emitted.push(receipt),
    );

    assert_eq!(result, Err("MySQL 8.0 plan matrix failed"));
    assert!(emitted.is_empty());
}

#[test]
fn postgresql15_inventory_types_can_plan_a_user_selected_carrier_for_each_sink() {
    inventory_types_can_plan_a_user_selected_carrier_for_each_sink("postgresql", "15")
        .expect("PostgreSQL 15 plans must cover every sink");
}

struct WebRegistryPlanReceipt {
    source_connector_id: String,
    type_id: String,
    plan: ColumnConversionPlan,
    target_storage_mode: &'static str,
    risk_confirmation_verified: bool,
}

fn record_mysql_web_plan_receipts_after_all_versions<T, E>(
    matrix_results: Result<Vec<Vec<T>>, E>,
    mut record: impl FnMut(T),
) -> Result<(), E> {
    let matrix_results = matrix_results?;
    for receipt in matrix_results.into_iter().flatten() {
        record(receipt);
    }
    Ok(())
}

fn postgresql_inventory_catalog() -> postgresql_15::SourceTypeCatalog {
    use postgresql_15::SourceTypeDefinition as Type;

    let mut types = [
        ("int2", 21),
        ("int4", 23),
        ("int8", 20),
        ("numeric", 1700),
        ("text", 25),
        ("timestamp", 1114),
        ("timestamptz", 1184),
        ("date", 1082),
        ("money", 790),
        ("point", 600),
        ("line", 628),
        ("lseg", 601),
        ("box", 603),
        ("path", 602),
        ("polygon", 604),
        ("circle", 718),
        ("tsvector", 3614),
        ("tsquery", 3615),
        ("oidvector", 30),
        ("int2vector", 22),
        ("tid", 27),
        ("pg_lsn", 3220),
        ("pg_snapshot", 5038),
        ("txid_snapshot", 2970),
        ("regproc", 24),
        ("regprocedure", 2202),
        ("regoper", 2203),
        ("regoperator", 2204),
        ("regclass", 2205),
        ("regtype", 2206),
        ("regconfig", 3734),
        ("regdictionary", 3769),
        ("regnamespace", 4089),
        ("regrole", 4096),
        ("regcollation", 4191),
        ("jsonpath", 4072),
        ("refcursor", 1790),
        ("aclitem", 1033),
    ]
    .into_iter()
    .map(|(name, oid)| Type::builtin(oid, "pg_catalog", name))
    .collect::<Vec<_>>();
    types.extend([
        Type::array(1009, "pg_catalog", "_text", 25),
        Type::range(3904, "pg_catalog", "int4range", 23),
        Type::range(3926, "pg_catalog", "int8range", 20),
        Type::range(3906, "pg_catalog", "numrange", 1700),
        Type::range(3908, "pg_catalog", "tsrange", 1114),
        Type::range(3910, "pg_catalog", "tstzrange", 1184),
        Type::range(3912, "pg_catalog", "daterange", 1082),
        Type::multi_range(4451, "pg_catalog", "int4multirange", 3904),
        Type::multi_range(4536, "pg_catalog", "int8multirange", 3926),
        Type::multi_range(4532, "pg_catalog", "nummultirange", 3906),
        Type::multi_range(4533, "pg_catalog", "tsmultirange", 3908),
        Type::multi_range(4534, "pg_catalog", "tstzmultirange", 3910),
        Type::multi_range(4535, "pg_catalog", "datemultirange", 3912),
    ]);
    postgresql_15::SourceTypeCatalog::new(types)
}

fn inventory_types_can_plan_a_user_selected_carrier_for_each_sink(
    kind: &str,
    version: &str,
) -> Result<Vec<WebRegistryPlanReceipt>, String> {
    let inventory: serde_json::Value =
        serde_json::from_str(include_str!("../../../scripts/type-inventory.json")).unwrap();
    let source_connector = SourceRegistry.find(kind, version).unwrap();
    let source_id = format!("{}_{}", kind, version.replace('.', "_"));
    let source_build = ServerBuildIdentity::new(kind, "test", version, "test-build");
    let source_catalog = (kind == "postgresql").then(postgresql_inventory_catalog);
    let results = std::thread::scope(|scope| {
        let handles = SinkRegistry
            .all()
            .map(|sink_connector| {
                let inventory = &inventory;
                let source_build = &source_build;
                let source_id = source_id.clone();
                let source_catalog = &source_catalog;
                scope.spawn(move || {
                    let sink_id = format!(
                        "{}_{}",
                        sink_connector.identity.kind,
                        sink_connector.identity.version.replace('.', "_")
                    );
                    let target_build = ServerBuildIdentity::new(
                        sink_connector.identity.kind,
                        "test",
                        sink_connector.identity.version,
                        "test-build",
                    );
                    let manifest = sink_connector.structured_manifest(target_build.clone());
                    let mut failures = Vec::new();
                    let mut qualified = 0;
                    let mut web_plans = Vec::new();
                    for entry in inventory["types"].as_array().unwrap() {
                        let profile = &inventory["native_declaration_profiles"]
                            [entry["declaration_profile"].as_str().unwrap()];
                        if !profile["connectors"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|connector| connector == &source_id)
                        {
                            continue;
                        }
                        let type_id = entry["id"].as_str().unwrap();
                        let native_type = profile["examples"][0].as_str().unwrap();
                        let textual = ["char", "text", "enum", "set"]
                            .into_iter()
                            .any(|fragment| native_type.contains(fragment));
                        let source_column = CatalogColumn {
                            name: "payload".into(),
                            column_type: native_type.into(),
                            nullable: true,
                            extra: String::new(),
                            collation: (kind == "mysql" && textual)
                                .then(|| "utf8mb4_unicode_ci".into()),
                            default_value: None,
                        };
                        let source = CatalogTable {
                            schema: "CDC_test".into(),
                            name: "type_route".into(),
                            engine: if kind == "mysql" {
                                "InnoDB"
                            } else {
                                "PostgreSQL"
                            }
                            .into(),
                            primary_key: vec!["id".into()],
                            unique_index_key_columns: std::collections::BTreeSet::new(),
                            has_unique_expression_index: false,
                            unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

                            columns: vec![source_column.clone()],
                        };
                        let source_mapping = source_connector.source_type_mapping_with_evidence(
                            &source_column,
                            source_catalog.as_ref(),
                            Some(source_build.clone()),
                            None,
                        );
                        let Ok(source_mapping) = source_mapping else {
                            failures.push(format!(
                                "{type_id}@{source_id}>{sink_id} ({native_type}): {}",
                                source_mapping.unwrap_err()
                            ));
                            continue;
                        };
                        let required_carrier = if matches!(
                            source_mapping.logical_type,
                            change_event::LogicalType::Raw { .. }
                        ) {
                            "source_representation"
                        } else {
                            "logical_value_json"
                        };
                        let mut planned = false;
                        let mut selected_plan = None;
                        let mut selected_storage_mode = None;
                        let mut risk_confirmation_verified = false;
                        for carrier in manifest.capabilities.iter().filter(|capability| {
                            capability
                                .target
                                .parameters
                                .get("conversion_kind")
                                .map(String::as_str)
                                == Some(required_carrier)
                        }) {
                            let target_native = carrier.target.native_type.clone();
                            let sink_column = CatalogColumn {
                                name: "payload".into(),
                                column_type: target_native.clone(),
                                nullable: true,
                                extra: String::new(),
                                collation: (sink_connector.identity.kind == "mysql"
                                    && target_native.contains("text"))
                                .then(|| "utf8mb4_unicode_ci".into()),
                                default_value: None,
                            };
                            let sink = CatalogTable {
                                schema: "CDC_test".into(),
                                name: "type_route".into(),
                                engine: if sink_connector.identity.kind == "mysql" {
                                    "InnoDB"
                                } else {
                                    "PostgreSQL"
                                }
                                .into(),
                                primary_key: vec!["id".into()],
                                unique_index_key_columns: std::collections::BTreeSet::new(),
                                has_unique_expression_index: false,
                                unique_singleton_full_value_columns:
                                    std::collections::BTreeSet::new(),

                                columns: vec![sink_column.clone()],
                            };
                            let probe = TargetCapabilityProbe::new(
                                target_build.clone(),
                                "CDC_test",
                                "type_route",
                                "payload",
                                TargetColumnMetadata::new(catalog_fingerprint(&sink))
                                    .with_native_type(target_native),
                                [CapabilityProbeEntry::new(
                                    &carrier.code,
                                    CapabilityProbeStatus::Qualified,
                                )],
                                [],
                                TargetSessionProfile::new(
                                    "test-session",
                                    std::iter::empty::<(String, String)>(),
                                ),
                            );
                            let selection = BTreeMap::from([
                                ("__rule_id".into(), carrier.rule.id.clone()),
                                ("__rule_version".into(), carrier.rule.version.clone()),
                            ]);
                            let plan = |confirmations: &[RiskConfirmation]| {
                                field_compatibility_with_source_evidence_and_target_probe(
                                    source_connector,
                                    sink_connector,
                                    &source,
                                    &sink,
                                    &source_column,
                                    &sink_column,
                                    "inventory-route",
                                    "inventory-route:r1",
                                    Some(source_build.clone()),
                                    Some(target_build.clone()),
                                    source_catalog.as_ref(),
                                    None,
                                    &selection,
                                    confirmations,
                                    Some(&probe),
                                )
                            };
                            let Ok(first) = plan(&[]) else { continue };
                            let Some(pending) = first.plan.as_ref() else {
                                continue;
                            };
                            let risk_confirmation_supplied =
                                first.status == CompatibilityStatus::NeedsConfirmation;
                            let final_result = if risk_confirmation_supplied {
                                let confirmation = RiskConfirmation {
                                    source_field_lineage: pending.source_field.lineage_id.clone(),
                                    target_field_lineage: pending.target_field.lineage_id.clone(),
                                    rule: pending.rule.clone(),
                                    plan_digest: pending.plan_digest.clone(),
                                    actor: "qualification".into(),
                                    confirmed_at: "2026-09-28T00:00:00Z".into(),
                                    reason: Some("carrier limitations acknowledged".into()),
                                };
                                plan(&[confirmation]).ok()
                            } else {
                                Some(first)
                            };
                            if let Some(result) = final_result {
                                if result.status == CompatibilityStatus::Compatible {
                                    if let Some(plan) =
                                        result.plan.filter(|plan| plan.verify_digest())
                                    {
                                        planned = true;
                                        selected_plan = Some(plan);
                                        selected_storage_mode = Some(match required_carrier {
                                            "source_representation" => {
                                                "source_representation_blob_carrier"
                                            }
                                            "logical_value_json" => "logical_value_json_carrier",
                                            _ => unreachable!("carrier selection was checked"),
                                        });
                                        risk_confirmation_verified = risk_confirmation_supplied;
                                        break;
                                    }
                                }
                            }
                        }
                        if planned {
                            qualified += 1;
                            if kind == "mysql" && source_id == sink_id {
                                web_plans.push(WebRegistryPlanReceipt {
                                    source_connector_id: source_id.clone(),
                                    type_id: type_id.to_owned(),
                                    plan: selected_plan.expect("a qualified plan is retained"),
                                    target_storage_mode: selected_storage_mode
                                        .expect("a qualified plan has a storage mode"),
                                    risk_confirmation_verified,
                                });
                            }
                        } else {
                            failures
                                .push(format!("{type_id}@{source_id}>{sink_id} ({native_type})"));
                        }
                    }
                    eprintln!(
                        "{sink_id}: {qualified} qualified, {} missing",
                        failures.len()
                    );
                    (qualified, failures, web_plans)
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("sink qualification thread"))
            .collect::<Vec<_>>()
    });
    let qualified = results
        .iter()
        .map(|(qualified, _, _)| qualified)
        .sum::<usize>();
    let failures = results
        .iter()
        .flat_map(|(_, failures, _)| failures.clone())
        .collect::<Vec<_>>();
    if !failures.is_empty() {
        return Err(format!(
            "{qualified} carrier paths qualified; missing: {}",
            failures.join(", ")
        ));
    }
    Ok(results
        .into_iter()
        .flat_map(|(_, _, web_plans)| web_plans)
        .collect())
}

#[test]
fn source_and_sink_registries_publish_independent_connector_catalogs() {
    let sources = SourceRegistry;
    let sinks = SinkRegistry;

    let source_ids = sources
        .all()
        .map(|connector| connector.identity)
        .collect::<Vec<_>>();
    let sink_ids = sinks
        .all()
        .map(|connector| connector.identity)
        .collect::<Vec<_>>();

    assert_eq!(
        source_ids,
        vec![
            ConnectorIdentity::new("mysql", "5.7"),
            ConnectorIdentity::new("mysql", "8.0"),
            ConnectorIdentity::new("mysql", "8.4"),
            ConnectorIdentity::new("postgresql", "15"),
            ConnectorIdentity::new("postgresql", "16"),
            ConnectorIdentity::new("postgresql", "17"),
        ]
    );
    assert_eq!(
        sink_ids,
        vec![
            ConnectorIdentity::new("mysql", "5.7"),
            ConnectorIdentity::new("mysql", "8.0"),
            ConnectorIdentity::new("mysql", "8.4"),
            ConnectorIdentity::new("postgresql", "15"),
            ConnectorIdentity::new("postgresql", "16"),
            ConnectorIdentity::new("postgresql", "17"),
        ]
    );
    assert!(sources.find("postgresql", "15").is_some());
    assert!(sources.find("postgresql", "16").is_some());
    assert!(sources.find("postgresql", "17").is_some());
    assert!(sinks.find("postgresql", "15").is_some());
    assert!(sinks.find("postgresql", "16").is_some());
    assert!(sinks.find("postgresql", "17").is_some());
    assert_eq!(
        sinks.find("postgresql", "15").unwrap().adapter,
        AdapterKind::Postgresql15
    );
    assert_eq!(
        sinks.find("postgresql", "16").unwrap().adapter,
        AdapterKind::Postgresql16
    );
    assert_eq!(
        sinks.find("postgresql", "17").unwrap().adapter,
        AdapterKind::Postgresql17
    );
}

#[test]
fn registry_lookup_rejects_unsupported_connector_without_nearest_version_fallback() {
    assert!(SourceRegistry.find("mysql", "8.1").is_none());
    assert!(SinkRegistry.find("postgresql", "14").is_none());
    assert!(SourceRegistry.find("postgresql", "8.4").is_none());
}

#[test]
fn source_and_sink_capabilities_are_role_specific() {
    let source = SourceRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 Source is registered");
    let sink = SinkRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 Sink is registered");

    assert_eq!(source.role, "source");
    assert_eq!(source.adapter, AdapterKind::Postgresql15);
    assert!(source.capabilities.supports_transactions);
    assert!(source.capabilities.supports_primary_key_rows);
    assert_eq!(sink.role, "sink");
    assert!(sink.capabilities.supports_transactions);
    assert!(sink.capabilities.supports_primary_key_rows);
    assert_ne!(source.capabilities, sink.capabilities);
}

#[test]
fn source_and_sink_registries_have_no_pair_specific_registration() {
    let sources = SourceRegistry.all().collect::<Vec<_>>();
    let sinks = SinkRegistry.all().collect::<Vec<_>>();
    assert_eq!(sources.len() * sinks.len(), 36);
    for source in sources {
        assert_eq!(source.role, "source");
        assert!(
            SourceRegistry
                .find(source.identity.kind, source.identity.version)
                .is_some()
        );
        for sink in &sinks {
            assert_eq!(sink.role, "sink");
            assert!(
                SinkRegistry
                    .find(sink.identity.kind, sink.identity.version)
                    .is_some()
            );
        }
    }
}

#[test]
fn mysql_char_collation_mismatch_uses_qualified_text_conversion() {
    let source_connector = SourceRegistry
        .find("mysql", "5.7")
        .expect("MySQL 5.7 source is registered");
    let sink_connector = SinkRegistry
        .find("mysql", "8.0")
        .expect("MySQL 8.0 sink is registered");
    let source = CatalogTable {
        schema: "CDC_test".into(),
        name: "cdc_types_numeric_string".into(),
        engine: "InnoDB".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "char_value".into(),
                column_type: "char(255)".into(),
                nullable: true,
                extra: String::new(),
                collation: Some("utf8mb4_general_ci".into()),
                default_value: None,
            },
        ],
    };
    let mut sink = source.clone();
    sink.engine = "InnoDB".into();
    sink.columns[1].collation = Some("utf8mb4_0900_ai_ci".into());

    let result = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "draft-char-collation",
        "draft-char-collation:r1",
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "5.7.44",
            "mysql-5.7.44",
        )),
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "8.0.36",
            "mysql-8.0.36",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("catalog mismatch should produce an automatic conversion plan");

    assert_eq!(result.status, CompatibilityStatus::Compatible);
    assert!(!result.requires_confirmation);
    assert_eq!(
        result.qualification,
        change_event::QualificationLevel::ExplicitConversion
    );
    let plan = result
        .plan
        .as_ref()
        .expect("qualified text plan is available");
    assert!(plan.capability_code.starts_with("mysql80.explicit.text."));
    assert_eq!(plan.target.native_type, "char(255)");
    assert_eq!(plan.target.parameters["conversion_kind"], "text");
    assert_eq!(plan.parameters["target_charset"], "utf8mb4");
    assert_eq!(plan.parameters["target_length"], "255");
    assert_eq!(plan.parameters["target_collation"], "utf8mb4_0900_ai_ci");
    assert!(plan.loss.comparison && plan.loss.ordering && plan.loss.constraints);
    assert!(result.candidates.iter().any(|candidate| {
        candidate
            .target
            .native_type
            .eq_ignore_ascii_case("char(255)")
    }));
}

#[test]
fn mysql_enum_collation_mismatch_is_auto_planned_and_keeps_label_mapping_available() {
    let source_connector = SourceRegistry
        .find("mysql", "5.7")
        .expect("MySQL 5.7 source is registered");
    let sink_connector = SinkRegistry
        .find("mysql", "8.0")
        .expect("MySQL 8.0 sink is registered");
    let source = CatalogTable {
        schema: "CDC_test".into(),
        name: "cdc_types_numeric_string".into(),
        engine: "InnoDB".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "enum_value".into(),
                column_type: "enum('alpha','beta','gamma')".into(),
                nullable: true,
                extra: String::new(),
                collation: Some("utf8mb4_general_ci".into()),
                default_value: None,
            },
        ],
    };
    let mut sink = source.clone();
    sink.columns[1].collation = Some("utf8mb4_0900_ai_ci".into());

    let result = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "draft-enum-collation",
        "draft-enum-collation:r1",
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "5.7.44",
            "mysql-5.7.44",
        )),
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "8.0.36",
            "mysql-8.0.36",
        )),
        &BTreeMap::new(),
        &[],
    )
    .expect("ENUM label mapping should ignore target collation spelling");

    assert_eq!(result.status, CompatibilityStatus::Compatible);
    let plan = result
        .plan
        .as_ref()
        .expect("ENUM label mapping remains available as a risk plan");
    assert_eq!(
        plan.risk_code.as_deref(),
        Some("common.collation_semantics_target")
    );
    assert_eq!(
        plan.target
            .parameters
            .get("value_strategy")
            .map(String::as_str),
        Some("enum_label")
    );

    let confirmation = RiskConfirmation {
        source_field_lineage: plan.source_field.lineage_id.clone(),
        target_field_lineage: plan.target_field.lineage_id.clone(),
        rule: plan.rule.clone(),
        plan_digest: plan.plan_digest.clone(),
        actor: "test".into(),
        confirmed_at: "2026-10-03T00:00:00Z".into(),
        reason: Some("accepted the target ENUM collation semantics".into()),
    };
    let confirmed = field_compatibility_with_parameters(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "draft-enum-collation",
        "draft-enum-collation:r1",
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "5.7.44",
            "mysql-5.7.44",
        )),
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "8.0.36",
            "mysql-8.0.36",
        )),
        &BTreeMap::new(),
        &[confirmation],
    )
    .expect("explicitly confirmed ENUM mapping should be accepted");
    assert_eq!(confirmed.status, CompatibilityStatus::Compatible);
    assert_eq!(
        confirmed
            .plan
            .as_ref()
            .expect("confirmed ENUM mapping keeps its plan")
            .plan_digest,
        plan.plan_digest
    );
}

#[test]
fn postgres_array_collation_difference_uses_default_plan_without_confirmation() {
    let source_connector = SourceRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 source is registered");
    let sink_connector = SinkRegistry
        .find("postgresql", "15")
        .expect("PostgreSQL 15 sink is registered");
    let source = CatalogTable {
        schema: "public".into(),
        name: "array_source".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "value".into(),
                column_type: "text[]".into(),
                nullable: true,
                extra: String::new(),
                collation: Some("C".into()),
                default_value: None,
            },
        ],
    };
    let sink = CatalogTable {
        schema: "public".into(),
        name: "array_sink".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            source.columns[0].clone(),
            CatalogColumn {
                name: "value".into(),
                column_type: "text".into(),
                nullable: true,
                extra: String::new(),
                collation: Some("POSIX".into()),
                default_value: None,
            },
        ],
    };
    let source_catalog = postgresql_inventory_catalog();
    let source_build = ServerBuildIdentity::new("postgresql", "community", "15.19", "pg15");
    let target_build = source_build.clone();
    let preview = field_compatibility_with_source_evidence_and_target_probe(
        source_connector,
        sink_connector,
        &source,
        &sink,
        &source.columns[1],
        &sink.columns[1],
        "draft-pg-array-collation",
        "draft-pg-array-collation:r1",
        Some(source_build.clone()),
        Some(target_build.clone()),
        Some(&source_catalog),
        None,
        &BTreeMap::new(),
        &[],
        None,
    )
    .expect("collation difference should use a default plan");
    assert_eq!(preview.status, CompatibilityStatus::Compatible);
    assert!(!preview.requires_confirmation);
    let plan = preview.plan.as_ref().expect("default plan is saved");
    assert_eq!(
        plan.risk_code.as_deref(),
        Some("common.collation_semantics_target")
    );
    assert_eq!(
        plan.target
            .parameters
            .get("conversion_kind")
            .map(String::as_str),
        Some("logical_value_json")
    );
    assert!(plan.loss.comparison && plan.loss.ordering && plan.loss.constraints);

    let mut key_source = source.clone();
    key_source.primary_key = vec!["value".into()];
    let mut key_sink = sink.clone();
    key_sink.primary_key = vec!["value".into()];
    let key_result = field_compatibility_with_source_evidence_and_target_probe(
        source_connector,
        sink_connector,
        &key_source,
        &key_sink,
        &key_source.columns[1],
        &key_sink.columns[1],
        "draft-pg-array-collation-key",
        "draft-pg-array-collation-key:r1",
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.19",
            "pg15",
        )),
        Some(ServerBuildIdentity::new(
            "postgresql",
            "community",
            "15.19",
            "pg15",
        )),
        Some(&source_catalog),
        None,
        &BTreeMap::new(),
        &[],
        None,
    )
    .expect("key collation mismatch is a compatibility result");
    assert_eq!(key_result.status, CompatibilityStatus::Blocked);
    assert_eq!(
        key_result.reason_code,
        "target_capability.lossy_key_conversion"
    );
    assert!(key_result.plan.is_none());
}

#[test]
fn target_probe_failure_is_reported_as_target_capability_failure() {
    let source_connector = SourceRegistry
        .find("mysql", "5.7")
        .expect("MySQL 5.7 source is registered");
    let sink_connector = SinkRegistry
        .find("mysql", "8.0")
        .expect("MySQL 8.0 sink is registered");
    let table = CatalogTable {
        schema: "CDC_test".into(),
        name: "orders".into(),
        engine: "InnoDB".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![CatalogColumn {
            name: "id".into(),
            column_type: "bigint".into(),
            nullable: false,
            extra: String::new(),
            collation: None,
            default_value: None,
        }],
    };
    let target_build = ServerBuildIdentity::new("mysql", "oracle", "8.0.36", "mysql-8.0.36");
    let probe = TargetCapabilityProbe::new(
        target_build.clone(),
        "CDC_test",
        "orders",
        "id",
        TargetColumnMetadata::new(catalog_fingerprint(&table)).with_native_type("bigint"),
        [CapabilityProbeEntry::new(
            "mysql8.target.capability",
            CapabilityProbeStatus::Missing,
        )],
        [],
        TargetSessionProfile::new("mysql8-session", std::iter::empty::<(String, String)>()),
    );
    let error = field_compatibility_with_source_evidence_and_target_probe(
        source_connector,
        sink_connector,
        &table,
        &table,
        &table.columns[0],
        &table.columns[0],
        "draft-probe-failure",
        "draft-probe-failure:r1",
        Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "5.7.44",
            "mysql-5.7.44",
        )),
        Some(target_build),
        None,
        None,
        &BTreeMap::new(),
        &[],
        Some(&probe),
    )
    .expect_err("an unqualified target probe must fail closed");

    assert_eq!(error.class(), FailureClass::TargetCapability);
    assert_eq!(error.code(), "target_capability.probe_not_qualified");
}

#[test]
fn each_sink_automatically_plans_json_conversion_without_confirmation() {
    let source_connector = SourceRegistry.find("mysql", "5.7").unwrap();
    let source = CatalogTable {
        schema: "CDC_test".into(),
        name: "carrier_test".into(),
        engine: "InnoDB".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "payload".into(),
                column_type: "json".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let source_build = ServerBuildIdentity::new("mysql", "oracle", "5.7.44", "mysql-5.7.44");
    for (kind, version, native_type) in [
        ("mysql", "5.7", "json"),
        ("mysql", "8.0", "json"),
        ("mysql", "8.4", "json"),
        ("postgresql", "15", "text"),
        ("postgresql", "16", "text"),
        ("postgresql", "17", "text"),
    ] {
        let sink_connector = SinkRegistry.find(kind, version).unwrap();
        let target_build = ServerBuildIdentity::new(kind, "test", version, "test-build");
        let mut sink = source.clone();
        sink.engine = if kind == "mysql" {
            "InnoDB"
        } else {
            "PostgreSQL"
        }
        .into();
        sink.columns[1].column_type = native_type.into();
        let manifest = sink_connector.structured_manifest(target_build.clone());
        let carrier = manifest
            .capabilities
            .iter()
            .find(|capability| {
                capability
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("logical_value_json")
            })
            .expect("every sink offers a tagged LogicalValue carrier");
        assert_eq!(carrier.target.native_type, native_type);
        let probe = TargetCapabilityProbe::new(
            target_build.clone(),
            "CDC_test",
            "carrier_test",
            "payload",
            TargetColumnMetadata::new(catalog_fingerprint(&sink)).with_native_type(native_type),
            [CapabilityProbeEntry::new(
                &carrier.code,
                CapabilityProbeStatus::Qualified,
            )],
            [],
            TargetSessionProfile::new("test-session", std::iter::empty::<(String, String)>()),
        );
        let plan = |parameters: &BTreeMap<String, String>, confirmations: &[RiskConfirmation]| {
            field_compatibility_with_source_evidence_and_target_probe(
                source_connector,
                sink_connector,
                &source,
                &sink,
                &source.columns[1],
                &sink.columns[1],
                "draft-carrier-test",
                "draft-carrier-test:r1",
                Some(source_build.clone()),
                Some(target_build.clone()),
                None,
                None,
                parameters,
                confirmations,
                Some(&probe),
            )
            .expect("qualified target probe must allow planning")
        };
        let discovery = plan(&BTreeMap::new(), &[]);
        assert_eq!(
            discovery.status,
            CompatibilityStatus::Compatible,
            "{kind} {version}: {} ({})",
            discovery.reason_code,
            discovery.explanation
        );
        assert!(
            discovery.plan.is_some(),
            "conversion is planned automatically"
        );
        assert!(!discovery.requires_confirmation);
        let selection = BTreeMap::from([
            ("__rule_id".into(), carrier.rule.id.clone()),
            ("__rule_version".into(), carrier.rule.version.clone()),
        ]);
        let unconfirmed = plan(&selection, &[]);
        assert_eq!(unconfirmed.status, CompatibilityStatus::Compatible);
        let pending = unconfirmed
            .plan
            .expect("risk preview includes the carrier plan");
        assert_eq!(
            pending
                .target
                .parameters
                .get("conversion_kind")
                .map(String::as_str),
            Some("logical_value_json")
        );
        assert_eq!(
            pending.target_probe_digest.as_deref(),
            Some(probe.digest.as_str())
        );
        let automatic = plan(&selection, &[]);
        assert_eq!(automatic.status, CompatibilityStatus::Compatible);
        assert_eq!(automatic.plan.unwrap().plan_digest, pending.plan_digest);
    }
}

#[test]
fn each_sink_automatically_plans_unmapped_source_types() {
    let source_connector = SourceRegistry.find("postgresql", "15").unwrap();
    let source = CatalogTable {
        schema: "application".into(),
        name: "carrier_test".into(),
        engine: "PostgreSQL".into(),
        primary_key: vec!["id".into()],
        unique_index_key_columns: std::collections::BTreeSet::new(),
        has_unique_expression_index: false,
        unique_singleton_full_value_columns: std::collections::BTreeSet::new(),

        columns: vec![
            CatalogColumn {
                name: "id".into(),
                column_type: "bigint".into(),
                nullable: false,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
            CatalogColumn {
                name: "payload".into(),
                column_type: "application.invoice_code".into(),
                nullable: true,
                extra: String::new(),
                collation: None,
                default_value: None,
            },
        ],
    };
    let catalog =
        postgresql_15::SourceTypeCatalog::new([postgresql_15::SourceTypeDefinition::builtin(
            90_001,
            "application",
            "invoice_code",
        )]);
    let source_build = ServerBuildIdentity::new("postgresql", "postgresql", "15.0", "test-build");
    for (kind, version, native_type) in [
        ("mysql", "5.7", "longblob"),
        ("mysql", "8.0", "longblob"),
        ("mysql", "8.4", "longblob"),
        ("postgresql", "15", "bytea"),
        ("postgresql", "16", "bytea"),
        ("postgresql", "17", "bytea"),
    ] {
        let sink_connector = SinkRegistry.find(kind, version).unwrap();
        let target_build = ServerBuildIdentity::new(kind, "test", version, "test-build");
        let mut sink = source.clone();
        sink.engine = if kind == "mysql" {
            "InnoDB"
        } else {
            "PostgreSQL"
        }
        .into();
        sink.columns[1].column_type = native_type.into();
        let manifest = sink_connector.structured_manifest(target_build.clone());
        let carrier = manifest
            .capabilities
            .iter()
            .find(|capability| {
                capability
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("source_representation")
            })
            .expect("every sink offers a source representation carrier");
        assert_eq!(carrier.target.native_type, native_type);
        let probe = TargetCapabilityProbe::new(
            target_build.clone(),
            "application",
            "carrier_test",
            "payload",
            TargetColumnMetadata::new(catalog_fingerprint(&sink)).with_native_type(native_type),
            [CapabilityProbeEntry::new(
                &carrier.code,
                CapabilityProbeStatus::Qualified,
            )],
            [],
            TargetSessionProfile::new("test-session", std::iter::empty::<(String, String)>()),
        );
        let plan = |parameters: &BTreeMap<String, String>, confirmations: &[RiskConfirmation]| {
            field_compatibility_with_source_evidence_and_target_probe(
                source_connector,
                sink_connector,
                &source,
                &sink,
                &source.columns[1],
                &sink.columns[1],
                "draft-raw-carrier-test",
                "draft-raw-carrier-test:r1",
                Some(source_build.clone()),
                Some(target_build.clone()),
                Some(&catalog),
                None,
                parameters,
                confirmations,
                Some(&probe),
            )
            .expect("qualified target probe must allow Raw planning")
        };
        let discovery = plan(&BTreeMap::new(), &[]);
        assert_eq!(
            discovery.status,
            CompatibilityStatus::Compatible,
            "{kind} {version}: {} ({})",
            discovery.reason_code,
            discovery.explanation
        );
        assert!(discovery.plan.is_some());
        assert!(!discovery.requires_confirmation);
        let selection = BTreeMap::from([
            ("__rule_id".into(), carrier.rule.id.clone()),
            ("__rule_version".into(), carrier.rule.version.clone()),
        ]);
        let unconfirmed = plan(&selection, &[]);
        assert_eq!(unconfirmed.status, CompatibilityStatus::Compatible);
        let pending = unconfirmed
            .plan
            .expect("risk preview includes the Raw carrier plan");
        assert_eq!(
            pending
                .target
                .parameters
                .get("conversion_kind")
                .map(String::as_str),
            Some("source_representation")
        );
        assert_eq!(
            discovery
                .plan
                .as_ref()
                .and_then(|plan| plan.target.parameters.get("conversion_kind"))
                .map(String::as_str),
            Some("source_representation"),
            "{kind} {version} must choose the Source Representation Envelope carrier for Raw values"
        );
        let automatic = plan(&selection, &[]);
        assert_eq!(automatic.status, CompatibilityStatus::Compatible);
        assert_eq!(automatic.plan.unwrap().plan_digest, pending.plan_digest);
    }
}
