use std::collections::{BTreeMap, BTreeSet, HashMap};

use change_event::{
    ConversionRepresentationClass, DuplicateKeyPolicy, LogicalType, V04ColumnDefinition,
    V04RecommendationAdapter, V04TableDefinition, V04ValueDomain,
};
use serde::Deserialize;

#[path = "support/mysql_inventory.rs"]
mod mysql_inventory;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ExpectedRecommendation {
    native_declaration: String,
    representation: ConversionRepresentationClass,
    key_parameters: BTreeMap<String, String>,
    input_expression_id: String,
    input_expression: String,
    required_conditions: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedSinkFamilies {
    mysql: ExpectedRecommendation,
    postgresql: ExpectedRecommendation,
    #[serde(default)]
    postgresql_by_route: BTreeMap<String, ExpectedRecommendation>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpectedSourceFamilies {
    mysql: BTreeMap<String, ExpectedSinkFamilies>,
    postgresql: BTreeMap<String, ExpectedSinkFamilies>,
    carrier_inputs_by_sink: BTreeMap<String, HashMap<ConversionRepresentationClass, String>>,
}

fn semantic_violation(
    column: &V04ColumnDefinition,
    sink_family: &str,
    actual: &ExpectedRecommendation,
) -> Option<String> {
    let (native_type, representation) = match column.logical_type.as_ref()? {
        LogicalType::Raw { .. } => (
            if sink_family == "mysql" {
                "longblob"
            } else {
                "bytea"
            },
            ConversionRepresentationClass::SourceRepresentationCarrier,
        ),
        LogicalType::OffsetTime { .. } if sink_family == "mysql" => (
            "longtext character set utf8mb4 collate utf8mb4_bin",
            ConversionRepresentationClass::LogicalCarrier,
        ),
        LogicalType::Integer {
            signed: false,
            bits: 64,
        } if sink_family == "postgresql" => {
            ("numeric(20,0)", ConversionRepresentationClass::Native)
        }
        LogicalType::Decimal { scale, .. } if *scale < 0 && sink_family == "mysql" => (
            "longtext character set utf8mb4 collate utf8mb4_bin",
            ConversionRepresentationClass::LogicalCarrier,
        ),
        LogicalType::Uuid if sink_family == "mysql" => (
            "longtext character set utf8mb4 collate utf8mb4_bin",
            ConversionRepresentationClass::LogicalCarrier,
        ),
        LogicalType::Json { profile }
            if sink_family == "postgresql"
                && profile.normalized
                && profile.duplicate_keys == DuplicateKeyPolicy::Reject
                && column.value_domain == Some(V04ValueDomain::JsonDecimalNumbers) =>
        {
            ("jsonb", ConversionRepresentationClass::Native)
        }
        LogicalType::Json { .. } if sink_family == "postgresql" => {
            ("text", ConversionRepresentationClass::LogicalCarrier)
        }
        LogicalType::Float { .. }
            if sink_family == "mysql"
                && column.value_domain != Some(V04ValueDomain::FiniteFloat) =>
        {
            (
                "longtext character set utf8mb4 collate utf8mb4_bin",
                ConversionRepresentationClass::LogicalCarrier,
            )
        }
        LogicalType::Array { .. } | LogicalType::ArrayWithMetadata { .. } => (
            if sink_family == "mysql" {
                "longtext character set utf8mb4 collate utf8mb4_bin"
            } else {
                "text"
            },
            ConversionRepresentationClass::LogicalCarrier,
        ),
        _ => return None,
    };
    (actual.native_declaration != native_type || actual.representation != representation).then(|| {
        format!(
            "{} ({}) -> {sink_family}: semantic rule requires {native_type} {representation:?}, got {} {:?}",
            column.name, column.native_type, actual.native_declaration, actual.representation
        )
    })
}

const LIVE_SOURCE_DEFINITIONS: [(&str, &str, usize); 6] = [
    (
        "mysql_5_7",
        include_str!("fixtures/v04-source-definitions/mysql_5_7.json"),
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
    ),
    (
        "mysql_8_0",
        include_str!("fixtures/v04-source-definitions/mysql_8_0.json"),
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
    ),
    (
        "mysql_8_4",
        include_str!("fixtures/v04-source-definitions/mysql_8_4.json"),
        mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
    ),
    (
        "postgresql_15",
        include_str!("fixtures/v04-source-definitions/postgresql_15.json"),
        154,
    ),
    (
        "postgresql_16",
        include_str!("fixtures/v04-source-definitions/postgresql_16.json"),
        154,
    ),
    (
        "postgresql_17",
        include_str!("fixtures/v04-source-definitions/postgresql_17.json"),
        154,
    ),
];

#[test]
fn six_live_source_definition_rosters_have_expected_six_sink_v04_recommendations() {
    let fixture: ExpectedSourceFamilies =
        serde_json::from_str(include_str!("fixtures/v04-recommendations/expected.json")).unwrap();
    let mut checked = 0;
    let mut failures = Vec::new();
    for (source_id, source_json, expected_columns) in LIVE_SOURCE_DEFINITIONS {
        let definition: V04TableDefinition = serde_json::from_str(source_json).unwrap();
        definition.verify().unwrap();
        assert_eq!(definition.columns.len(), expected_columns, "{source_id}");
        let expected_columns = if source_id.starts_with("mysql_") {
            &fixture.mysql
        } else {
            &fixture.postgresql
        };
        assert_eq!(
            definition
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<BTreeSet<_>>(),
            expected_columns
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            "{source_id} recommendation fixture must name every live column"
        );
        for column in &definition.columns {
            let name = &column.name;
            macro_rules! check_sink {
                ($sink:ident, $id:literal) => {{
                    let sink = $sink::SinkAdapter::new();
                    match sink.recommend_v04_type(&definition, name) {
                        Ok(recommendation) if recommendation.verify_digest() => {
                            let sink_family = recommendation.target.kind.as_str();
                            let mut expected = match sink_family {
                                "mysql" => expected_columns[name].mysql.clone(),
                                "postgresql" => expected_columns[name]
                                    .postgresql_by_route
                                    .get(&format!("{source_id}->{}", $id))
                                    .cloned()
                                    .unwrap_or_else(|| expected_columns[name].postgresql.clone()),
                                _ => panic!("unexpected Sink family {sink_family}"),
                            };
                            expected.input_expression_id = expected
                                .input_expression_id
                                .replace("{version}", &recommendation.target.version);
                            if let Some(input) = fixture
                                .carrier_inputs_by_sink
                                .get($id)
                                .and_then(|inputs| inputs.get(&expected.representation))
                            {
                                expected
                                    .required_conditions
                                    .insert("carrier_input".into(), input.clone());
                            }
                            let actual = ExpectedRecommendation {
                                native_declaration: recommendation.native_declaration,
                                representation: recommendation.representation,
                                key_parameters: recommendation.key_parameters,
                                input_expression_id: recommendation.input_expression_id,
                                input_expression: recommendation.input_expression,
                                required_conditions: recommendation.required_conditions,
                            };
                            if actual != expected {
                                failures.push(format!(
                                    "{source_id} {name} -> {}: expected {expected:?}, got {actual:?}",
                                    $id
                                ));
                            } else if let Some(violation) =
                                semantic_violation(column, sink_family, &actual)
                            {
                                failures.push(format!("{source_id} -> {}: {violation}", $id));
                            } else {
                                checked += 1;
                            }
                        }
                        Ok(_) => failures.push(format!(
                            "{source_id} {name} ({}) -> {}: invalid recommendation digest",
                            column.native_type, $id
                        )),
                        Err(error) => failures.push(format!(
                            "{source_id} {name} ({}) -> {}: {error}",
                            column.native_type, $id
                        )),
                    }
                }};
            }
            check_sink!(mysql_5_7, "mysql_5_7");
            check_sink!(mysql_8_0, "mysql_8_0");
            check_sink!(mysql_8_4, "mysql_8_4");
            check_sink!(postgresql_15, "postgresql_15");
            check_sink!(postgresql_16, "postgresql_16");
            check_sink!(postgresql_17, "postgresql_17");
        }
    }
    assert_eq!(
        checked + failures.len(),
        LIVE_SOURCE_DEFINITIONS
            .iter()
            .map(|(_, _, columns)| columns * 6)
            .sum::<usize>()
    );
    assert!(
        failures.is_empty(),
        "{} v0.4 recommendation gaps (first 100):\n{}",
        failures.len(),
        failures
            .into_iter()
            .take(100)
            .collect::<Vec<_>>()
            .join("\n")
    );
}
