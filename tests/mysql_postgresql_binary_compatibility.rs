use change_event::{
    ConnectorIdentity, DefinitionReference, FieldCompatibilityInput, FieldDefinition, LogicalType,
    Operation, PresenceState, RouteOptions, ServerBuildIdentity,
};

#[test]
fn mysql_57_binary_16_has_a_qualified_postgresql_15_bytea_plan() {
    let source_mapping = mysql_5_7::source_type_mapping("binary(16)", None, None)
        .expect("MySQL BINARY(16) source mapping");
    assert_eq!(
        source_mapping.logical_type,
        LogicalType::Binary {
            max_length: Some(16)
        }
    );

    let target_build =
        ServerBuildIdentity::new("postgresql", "community", "15.19", "PostgreSQL 15.19");
    let manifest = postgresql_15::compatibility_manifest(target_build.clone());
    assert!(manifest.capabilities.iter().any(|capability| {
        capability.source_logical_type == source_mapping.logical_type
            && capability.target.native_type.eq_ignore_ascii_case("bytea")
            && capability.rule.qualification == change_event::QualificationLevel::Exact
    }));
    let source_connector = ConnectorIdentity::new("mysql", "5.7");
    let sink_connector = ConnectorIdentity::new("postgresql", "15");
    let source_field = FieldDefinition {
        reference: DefinitionReference::new(
            "catalog:CDC_test.cdc_types_numeric_string.binary_value",
            "mysql57-binary16-source",
        ),
        ordinal: 1,
        name: "binary_value".into(),
        native_type: "binary(16)".into(),
        logical_type: source_mapping.logical_type.clone(),
        nullable: true,
        collation: None,
        generated: false,
        primary_key_ordinal: None,
        unique: false,
        row_locator: false,
    };
    let target_field = FieldDefinition {
        reference: DefinitionReference::new(
            "catalog:CDC_test.cdc_types_numeric_string.binary_value",
            "postgresql15-bytea-target",
        ),
        ordinal: 1,
        name: "binary_value".into(),
        native_type: "bytea".into(),
        logical_type: LogicalType::binary(None),
        nullable: true,
        collation: None,
        generated: false,
        primary_key_ordinal: None,
        unique: false,
        row_locator: false,
    };

    let result = change_event::plan_field_compatibility(FieldCompatibilityInput {
        source_field,
        target_field,
        source_type_mapping: source_mapping,
        source_connector,
        sink_connector,
        source_build: Some(ServerBuildIdentity::new(
            "mysql",
            "oracle",
            "5.7.44",
            "MySQL 5.7.44",
        )),
        target_build: Some(target_build),
        manifest: &manifest,
        operations: vec![Operation::Insert, Operation::Update, Operation::Delete],
        presences: vec![
            PresenceState::Value,
            PresenceState::Null,
            PresenceState::Unchanged,
        ],
        source_has_primary_key: true,
        options: RouteOptions {
            route_id: "mysql57-to-postgresql15-binary-regression".into(),
            configuration_revision: "fixture-v1".into(),
            ..RouteOptions::default()
        },
    })
    .expect("compatibility planning should return a result");

    assert_ne!(
        result.reason_code, "target_capability.binary_representation_missing",
        "BINARY(16) to pre-created BYTEA must have a user-selectable representation: {result:#?}"
    );
    assert!(
        result.is_selectable(),
        "BYTEA field must be selectable: {result:#?}"
    );
    let plan = result
        .plan
        .expect("selectable result carries its saved plan");
    assert!(plan.target.native_type.eq_ignore_ascii_case("bytea"));
    assert_eq!(
        plan.target
            .parameters
            .get("conversion_kind")
            .map(String::as_str),
        Some("binary")
    );
    assert_eq!(
        plan.target
            .parameters
            .get("source_length")
            .map(String::as_str),
        Some("16")
    );
    assert_eq!(
        plan.target
            .parameters
            .get("target_length")
            .map(String::as_str),
        Some("unbounded")
    );
}
