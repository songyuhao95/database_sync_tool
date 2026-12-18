use change_event::{LogicalType, V04SourceAdapter};

#[path = "support/mysql_inventory.rs"]
mod mysql_inventory;

fn mysql_source_mapping(
    connector_id: &str,
    declaration: &str,
    charset: Option<&str>,
    collation: Option<&str>,
) -> Result<change_event::SourceTypeMapping, String> {
    match connector_id {
        "mysql_5_7" => mysql_5_7::source_type_mapping(declaration, charset, collation)
            .map_err(|error| error.to_string()),
        "mysql_8_0" => mysql_8_0::source_type_mapping(declaration, charset, collation),
        "mysql_8_4" => mysql_8_4::source_type_mapping(declaration, charset, collation),
        _ => Err(format!("unsupported inventory connector {connector_id}")),
    }
}

fn require_v04_source<T: V04SourceAdapter>() {}
fn require_v04_sink<T: change_event::V04SinkAdapter>() {}

#[test]
fn every_mysql_version_exposes_the_public_v04_source_boundary() {
    require_v04_source::<mysql_5_7::BinlogStream>();
    require_v04_source::<mysql_8_0::BinlogStream>();
    require_v04_source::<mysql_8_4::BinlogStream>();
}

#[test]
fn every_target_connector_exposes_the_public_v04_sink_boundary() {
    require_v04_sink::<mysql_5_7::SinkAdapter>();
    require_v04_sink::<mysql_8_0::SinkAdapter>();
    require_v04_sink::<mysql_8_4::SinkAdapter>();
    require_v04_sink::<postgresql_15::SinkAdapter>();
    require_v04_sink::<postgresql_16::SinkAdapter>();
    require_v04_sink::<postgresql_17::SinkAdapter>();
}

#[test]
fn mysql_versioned_mappings_cover_the_builtin_storable_type_families() {
    let declarations = mysql_inventory::mysql_builtin_declaration_examples();
    assert!(
        !declarations.is_empty(),
        "the canonical inventory has MySQL types"
    );
    for example in declarations {
        for (connector_id, version) in [
            ("mysql_5_7", "5.7"),
            ("mysql_8_0", "8.0"),
            ("mysql_8_4", "8.4"),
        ] {
            if !example.connectors.iter().any(|item| item == connector_id) {
                continue;
            }
            let mapped = mysql_source_mapping(connector_id, &example.declaration, None, None)
                .or_else(|first_error| {
                    mysql_source_mapping(
                        connector_id,
                        &example.declaration,
                        Some("utf8mb4"),
                        Some("utf8mb4_bin"),
                    )
                    .map_err(|second_error| format!("{first_error}; {second_error}"))
                })
                .unwrap_or_else(|error| panic!("{connector_id} {}: {error}", example.declaration));
            assert_eq!(mapped.connector.version, version, "{}", example.type_id);
            assert!(
                mapped.evidence_digest.is_some(),
                "{connector_id} {} ({})",
                example.declaration,
                example.type_id
            );
        }
    }
}

#[test]
fn float_precision_boundary_matches_server_storage_width() {
    for (declaration, mysql_57, mysql_80, mysql_84) in [
        ("float(23)", 32, 32, 32),
        ("float(24)", 32, 32, 32),
        ("float(25)", 64, 64, 64),
    ] {
        let mapping_57 = mysql_5_7::source_type_mapping(declaration, None, None)
            .unwrap_or_else(|error| panic!("MySQL 5.7 {declaration}: {error}"));
        let mapping_80 = mysql_8_0::source_type_mapping(declaration, None, None)
            .unwrap_or_else(|error| panic!("MySQL 8.0 {declaration}: {error}"));
        let mapping_84 = mysql_8_4::source_type_mapping(declaration, None, None)
            .unwrap_or_else(|error| panic!("MySQL 8.4 {declaration}: {error}"));

        assert_eq!(
            mapping_57.logical_type,
            LogicalType::float(mysql_57),
            "{declaration}"
        );
        assert_eq!(
            mapping_80.logical_type,
            LogicalType::float(mysql_80),
            "{declaration}"
        );
        assert_eq!(
            mapping_84.logical_type,
            LogicalType::float(mysql_84),
            "{declaration}"
        );
        assert_eq!(
            mapping_80.mapping_version, "mysql-8.0.source-type-mapping.v2",
            "{declaration}"
        );
        assert_eq!(
            mapping_84.mapping_version, "mysql-8.4.source-type-mapping.v2",
            "{declaration}"
        );
    }
    assert_eq!(
        mysql_5_7::source_type_mapping("float(24)", None, None)
            .expect("FLOAT(24) has a source mapping")
            .mapping_version,
        "mysql-5.7.source-type-mapping.v2"
    );
}

#[test]
fn an_unknown_mysql_declaration_is_never_guessed_as_text_or_binary() {
    assert!(mysql_5_7::source_type_mapping("mystery(4)", None, None).is_err());
    assert!(mysql_8_0::source_type_mapping("mystery(4)", None, None).is_err());
    assert!(mysql_8_4::source_type_mapping("mystery(4)", None, None).is_err());
}

#[test]
fn an_oversized_set_wire_value_is_rejected_without_panicking() {
    let logical_type =
        mysql_5_7::source_type_mapping("set('alpha')", Some("utf8mb4"), Some("utf8mb4_bin"))
            .expect("SET declaration is supported")
            .logical_type;
    let error = mysql_5_7::decode_set_bitmask(&logical_type, &[0; 9])
        .expect_err("a SET payload cannot exceed its 64-bit wire width");
    assert!(error.contains("64-bit"), "{error}");
}

#[test]
fn a_set_definition_cannot_exceed_mysql_wire_capacity() {
    let members = (0..65)
        .map(|index| format!("'member_{index}'"))
        .collect::<Vec<_>>()
        .join(",");
    let declaration = format!("set({members})");
    assert!(mysql_5_7::source_type_mapping(&declaration, Some("utf8mb4"), None).is_err());
    assert!(mysql_8_0::source_type_mapping(&declaration, Some("utf8mb4"), None).is_err());
    assert!(mysql_8_4::source_type_mapping(&declaration, Some("utf8mb4"), None).is_err());
}

#[test]
fn set_decoder_rejects_an_oversized_public_definition() {
    let logical_type = LogicalType::Set {
        members: (0..65).map(|index| format!("member_{index}")).collect(),
    };
    let error = mysql_5_7::decode_enum_set_ordinal(&logical_type, 1)
        .expect_err("a SET definition must fit its 64-bit wire representation");
    assert!(error.contains("64"), "{error}");
}
