use change_event::{
    ConnectorIdentity, DefinitionReference, FieldCompatibilityInput, FieldDefinition, LogicalType,
    Operation, PresenceState, QualificationLevel, RouteOptions, ServerBuildIdentity,
};

fn plan_mysql_binary(
    source_native: &str,
    source_length: &str,
    source_fixed: &str,
    source_padding: &str,
    source_mapping: &change_event::SourceTypeMapping,
) -> change_event::CompatibilityResult {
    let result;
    macro_rules! try_sink {
        ($adapter:ident, $version:literal) => {{
            let target_build = ServerBuildIdentity::new(
                "mysql",
                "oracle",
                concat!($version, ".56"),
                "MySQL fixture",
            );
            let manifest = $adapter::compatibility_manifest(target_build.clone());
            let source_connector = ConnectorIdentity::new("mysql", $version);
            let sink_connector = ConnectorIdentity::new("mysql", $version);
            let source_field = FieldDefinition {
                reference: DefinitionReference::new(
                    "catalog:CDC_test.cdc_types.binary_value",
                    "mysql-binary-source",
                ),
                ordinal: 1,
                name: "binary_value".into(),
                native_type: source_native.into(),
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
                    "catalog:CDC_test.cdc_types.binary_value",
                    "mysql-longblob-target",
                ),
                ordinal: 1,
                name: "binary_value".into(),
                native_type: "longblob".into(),
                logical_type: LogicalType::binary(Some(4_294_967_295)),
                nullable: true,
                collation: None,
                generated: false,
                primary_key_ordinal: None,
                unique: false,
                row_locator: false,
            };
            result = Some(
                change_event::plan_field_compatibility(FieldCompatibilityInput {
                    source_field,
                    target_field,
                    source_type_mapping: source_mapping.clone(),
                    source_connector,
                    sink_connector,
                    source_build: None,
                    target_build: Some(target_build),
                    manifest: &manifest,
                    operations: vec![Operation::Insert],
                    presences: vec![PresenceState::Value, PresenceState::Null],
                    source_has_primary_key: true,
                    options: RouteOptions {
                        route_id: "mysql-binary-longblob-regression".into(),
                        configuration_revision: "fixture-v1".into(),
                        ..RouteOptions::default()
                    },
                })
                .expect("compatibility planning should return a result"),
            );
        }};
    }
    match source_mapping.connector.version.as_str() {
        "5.7" => try_sink!(mysql_5_7, "5.7"),
        "8.0" => try_sink!(mysql_8_0, "8.0"),
        "8.4" => try_sink!(mysql_8_4, "8.4"),
        other => panic!("unexpected MySQL version {other}"),
    }
    let result = result.expect("one MySQL sink family must be exercised");
    let plan = result
        .plan
        .clone()
        .unwrap_or_else(|| panic!("bounded binary must plan onto longblob: {result:#?}"));
    assert_eq!(
        result.status,
        change_event::CompatibilityStatus::Compatible,
        "{source_native}: {result:#?}"
    );
    assert!(
        result.is_selectable(),
        "the raw-byte longblob target must be selectable: {result:#?}"
    );
    assert_eq!(
        result.qualification,
        QualificationLevel::RangeChecked,
        "a bounded source width is range-checked against the longblob capacity"
    );
    assert!(plan.target.native_type.eq_ignore_ascii_case("longblob"));
    let parameter = |name: &str| {
        plan.target
            .parameters
            .get(name)
            .map(String::as_str)
            .unwrap_or_else(|| panic!("longblob binary plan lacks {name}: {plan:#?}"))
    };
    assert_eq!(parameter("conversion_kind"), "binary");
    assert_eq!(parameter("binary_encoding"), "raw_bytes");
    assert_eq!(parameter("target_capacity_bytes"), "4294967295");
    assert_eq!(parameter("source_length"), source_length);
    assert_eq!(parameter("target_length"), "4294967295");
    assert_eq!(parameter("source_fixed"), source_fixed);
    assert_eq!(parameter("target_fixed"), "false");
    assert_eq!(parameter("source_padding"), source_padding);
    assert_eq!(parameter("target_padding"), "none");
    result
}

#[test]
fn bounded_mysql_binary_has_a_qualified_longblob_plan_on_every_mysql_sink() {
    macro_rules! check {
        ($adapter:ident, $version:literal) => {{
            let mapping = $adapter::source_type_mapping("binary(4)", None, None)
                .expect("MySQL BINARY(4) source mapping");
            assert_eq!(
                mapping.logical_type,
                LogicalType::Binary {
                    max_length: Some(4)
                }
            );
            plan_mysql_binary("binary(4)", "4", "true", "zero", &mapping);
        }};
    }
    check!(mysql_5_7, "5.7");
    check!(mysql_8_0, "8.0");
    check!(mysql_8_4, "8.4");
}

#[test]
fn bounded_mysql_binary_widths_not_listed_as_exact_manifest_bounds_use_longblob() {
    macro_rules! check {
        ($adapter:ident, $native:literal, $length:literal, $fixed:literal, $padding:literal) => {{
            let mapping = $adapter::source_type_mapping($native, None, None)
                .expect("MySQL binary source mapping");
            plan_mysql_binary($native, $length, $fixed, $padding, &mapping);
        }};
    }
    check!(mysql_8_0, "binary(255)", "255", "true", "zero");
    check!(mysql_8_0, "varbinary(1000)", "1000", "false", "none");
    check!(mysql_8_0, "varbinary(65535)", "65535", "false", "none");
    check!(mysql_5_7, "varbinary(1000)", "1000", "false", "none");
    check!(mysql_8_4, "varbinary(65535)", "65535", "false", "none");
}
