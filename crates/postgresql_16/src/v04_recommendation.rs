//! PostgreSQL 16 Sink-owned v0.4 target recommendation.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    ChangeTransaction, Datum, LogicalValue, TargetCapabilityFailure, V04TableDefinition,
};
use postgresql_15::V04RecommendedColumn;
use std::{collections::BTreeMap, io};

const TARGET_VERSION: &str = "16";
pub const RULE_VERSION: &str = "postgresql-16.sink-v04-tracer.v2";

pub fn recommend_type(
    definition: &V04TableDefinition,
    column_name: &str,
) -> io::Result<change_event::V04TargetRecommendation> {
    use change_event::ConversionRepresentationClass as Class;
    let recommended = recommend(definition, column_name)?;
    let representation = match recommended.representation {
        "NATIVE" => Class::Native,
        "COMMON_VALUE_CARRIER" => Class::LogicalCarrier,
        "SOURCE_REPRESENTATION_CARRIER" => Class::SourceRepresentationCarrier,
        _ => return Err(capability_failure("unknown v0.4 representation class")),
    };
    let (expression_kind, input_expression) = if representation != Class::Native {
        ("carrier", "$1".to_owned())
    } else if recommended.native_type.starts_with("numeric") {
        ("numeric", "CAST($1 AS numeric)".into())
    } else {
        match recommended.native_type.as_str() {
            "date" => ("date", "CAST($1 AS date)".into()),
            "time" | "time(1)" | "time(2)" | "time(3)" | "time(4)" | "time(5)" | "time(6)" => {
                ("time", "CAST($1 AS time)".into())
            }
            "uuid" => ("uuid", "CAST($1 AS uuid)".into()),
            "jsonb" => ("jsonb", "CAST($1 AS jsonb)".into()),
            "interval" => ("interval", "CAST($1 AS interval)".into()),
            native if native.starts_with("time") && native.ends_with(" with time zone") => {
                ("timetz", format!("CAST($1 AS {native})"))
            }
            native if native.starts_with("timestamptz") => {
                ("timestamptz", "CAST($1 AS timestamptz)".into())
            }
            native if native.starts_with("timestamp") && native.ends_with(" with time zone") => {
                ("timestamptz", "CAST($1 AS timestamptz)".into())
            }
            native if native.starts_with("timestamp") => {
                ("timestamp", "CAST($1 AS timestamp)".into())
            }
            _ => ("bound", "$1".into()),
        }
    };
    let mut key_parameters =
        BTreeMap::from([("type_oid".into(), recommended.expected_type_oid.to_string())]);
    if let Some(typmod) = recommended.expected_typmod {
        key_parameters.insert("typmod".into(), typmod.to_string());
    }
    let mut required_conditions = BTreeMap::new();
    if recommended.native_type == "text" || recommended.expected_type_oid == 1043 {
        required_conditions.insert("server_encoding".into(), "UTF8".into());
        required_conditions.insert("client_encoding".into(), "UTF8".into());
    }
    if representation != Class::Native {
        required_conditions.insert("row_locator".into(), "full unique index".into());
    }
    let explanation = match representation {
        Class::Native => format!(
            "PostgreSQL {} stores this logical type in {}",
            TARGET_VERSION, recommended.native_type
        ),
        Class::LogicalCarrier => "The target stores a reversible tagged LogicalValue; native operators for the source type are unavailable".into(),
        Class::SourceRepresentationCarrier => "The target preserves the checked source representation; native semantics are unverified".into(),
    };
    Ok(change_event::V04TargetRecommendation {
        contract: String::new(),
        source_definition_fingerprint: recommended.source_definition_fingerprint,
        source_column: recommended.source_column,
        target: change_event::ConnectorIdentity::new("postgresql", TARGET_VERSION),
        native_declaration: recommended.native_type,
        key_parameters,
        representation,
        input_expression_id: format!("postgresql-{}.v04.{expression_kind}.v1", TARGET_VERSION),
        input_expression,
        required_conditions,
        explanation,
        digest: String::new(),
    }
    .seal())
}

pub fn encode_carriers(
    transaction: &mut ChangeTransaction,
    recommendations: &BTreeMap<&str, V04RecommendedColumn>,
) -> io::Result<()> {
    for change in &mut transaction.changes {
        for column in change
            .before
            .iter_mut()
            .chain(change.after.iter_mut())
            .flatten()
        {
            let Some(recommendation) = recommendations.get(column.name.as_str()) else {
                continue;
            };
            match recommendation.representation {
                "COMMON_VALUE_CARRIER" => {
                    column.native_type = "text".into();
                    column.collation = None;
                    if let Datum::Value(value) = &column.datum {
                        let tagged = serde_json::to_string(value).map_err(io::Error::other)?;
                        column.datum = Datum::Value(LogicalValue::Text {
                            charset: "UTF8".into(),
                            bytes_base64url: URL_SAFE_NO_PAD.encode(tagged.as_bytes()),
                            text: Some(tagged),
                        });
                    }
                }
                "SOURCE_REPRESENTATION_CARRIER" => {
                    column.native_type = "bytea".into();
                    column.collation = None;
                    if let Datum::SourceRepresentationEnvelope(envelope) = &column.datum {
                        let bytes = serde_json::to_vec(envelope).map_err(io::Error::other)?;
                        column.datum = Datum::Value(LogicalValue::Binary {
                            bytes_base64url: URL_SAFE_NO_PAD.encode(bytes),
                        });
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}
const POSTGRESQL_MAX_VARCHAR_LENGTH: u64 = 10_485_760;

fn capability_failure(message: impl std::fmt::Display) -> io::Error {
    io::Error::other(TargetCapabilityFailure::new(format!(
        "Target Capability Failure: {message}"
    )))
}

pub fn recommend(
    definition: &V04TableDefinition,
    column_name: &str,
) -> io::Result<V04RecommendedColumn> {
    definition.verify()?;
    let column = definition
        .columns
        .iter()
        .find(|column| column.name == column_name)
        .ok_or_else(|| capability_failure("source column is absent from v0.4 definition"))?;
    let (native_type, expected_type_oid, expected_typmod, representation) = match &column
        .logical_type
    {
        Some(change_event::LogicalType::Boolean) => ("boolean".into(), 16, None, "NATIVE"),
        Some(change_event::LogicalType::Date)
            if matches!(
                column.value_domain,
                Some(change_event::V04ValueDomain::DateYears1000To9999)
                    | Some(change_event::V04ValueDomain::DateYearsMinus4713To5874897OrInfinity)
            ) =>
        {
            ("date".into(), 1082, None, "NATIVE")
        }
        Some(change_event::LogicalType::LocalTime {
            fractional_precision,
        }) => (
            postgres_time_type(*fractional_precision),
            1083,
            Some(i64::from(*fractional_precision)),
            "NATIVE",
        ),
        Some(change_event::LogicalType::OffsetTime {
            fractional_precision,
        }) => (
            time_with_time_zone_type(*fractional_precision),
            1266,
            Some(i64::from(*fractional_precision)),
            "NATIVE",
        ),
        Some(change_event::LogicalType::LocalDatetime {
            fractional_precision,
        }) if matches!(
            column.value_domain,
            Some(change_event::V04ValueDomain::LocalDatetimeYears1000To9999)
                | Some(change_event::V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity)
        ) =>
        {
            (
                postgres_timestamp_type(*fractional_precision, false),
                1114,
                Some(i64::from(*fractional_precision)),
                "NATIVE",
            )
        }
        Some(change_event::LogicalType::Instant {
            fractional_precision,
        }) if column.value_domain
            == Some(change_event::V04ValueDomain::InstantYearsMinus4713To294276OrInfinity) =>
        {
            (
                postgres_timestamp_type(*fractional_precision, true),
                1184,
                Some(i64::from(*fractional_precision)),
                "NATIVE",
            )
        }
        Some(change_event::LogicalType::Duration { .. }) => {
            ("interval".into(), 1186, Some(-1), "NATIVE")
        }
        Some(change_event::LogicalType::CalendarInterval { .. })
            if column.value_domain
                == Some(change_event::V04ValueDomain::CalendarIntervalFinite) =>
        {
            ("interval".into(), 1186, Some(-1), "NATIVE")
        }
        Some(change_event::LogicalType::Year) => ("integer".into(), 23, None, "NATIVE"),
        Some(
            change_event::LogicalType::Date
            | change_event::LogicalType::LocalDatetime { .. }
            | change_event::LogicalType::Instant { .. },
        ) if column.is_proven_non_unique() => ("text".into(), 25, None, "COMMON_VALUE_CARRIER"),
        Some(change_event::LogicalType::Integer {
            signed: true,
            bits: 64,
        }) => ("bigint".into(), 20, None, "NATIVE"),
        Some(change_event::LogicalType::Integer {
            signed: false,
            bits: 64,
        }) => (
            "numeric(20,0)".into(),
            1700,
            Some((20_i64 << 16) + 4),
            "NATIVE",
        ),
        Some(change_event::LogicalType::Integer { bits: 8, .. }) => {
            ("smallint".into(), 21, None, "NATIVE")
        }
        Some(change_event::LogicalType::Integer {
            signed: true,
            bits: 16,
        }) => ("smallint".into(), 21, None, "NATIVE"),
        Some(
            change_event::LogicalType::Integer {
                signed: false,
                bits: 16,
            }
            | change_event::LogicalType::Integer { bits: 24, .. }
            | change_event::LogicalType::Integer {
                signed: true,
                bits: 32,
            },
        ) => ("integer".into(), 23, None, "NATIVE"),
        Some(change_event::LogicalType::Integer {
            signed: false,
            bits: 32,
        }) => ("bigint".into(), 20, None, "NATIVE"),
        Some(change_event::LogicalType::Decimal { precision, scale })
            if *precision > 0 && *precision <= 1000 && (-1000..=1000).contains(scale) =>
        {
            (
                format!("numeric({precision},{scale})"),
                1700,
                Some(((i64::from(*precision) << 16) | (i64::from(*scale) & 0x7ff)) + 4),
                "NATIVE",
            )
        }
        Some(change_event::LogicalType::DecimalUnbounded) => {
            ("numeric".into(), 1700, Some(-1), "NATIVE")
        }
        Some(change_event::LogicalType::Binary { .. }) => ("bytea".into(), 17, None, "NATIVE"),
        Some(change_event::LogicalType::Float { bits: 32 }) => ("real".into(), 700, None, "NATIVE"),
        Some(change_event::LogicalType::Float { bits: 64 }) => {
            ("double precision".into(), 701, None, "NATIVE")
        }
        Some(change_event::LogicalType::Json { profile })
            if profile.normalized
                && profile.duplicate_keys == change_event::DuplicateKeyPolicy::Reject
                && column.value_domain
                    == Some(change_event::V04ValueDomain::JsonDecimalNumbers) =>
        {
            ("jsonb".into(), 3802, None, "NATIVE")
        }
        Some(change_event::LogicalType::Json { .. }) if column.is_proven_non_unique() => {
            ("text".into(), 25, None, "COMMON_VALUE_CARRIER")
        }
        Some(
            change_event::LogicalType::BitString { .. }
            | change_event::LogicalType::VariableBitString { .. },
        ) if column.is_proven_non_unique() => ("text".into(), 25, None, "COMMON_VALUE_CARRIER"),
        Some(change_event::LogicalType::Text {
            charset,
            max_length: Some(length),
            length_unit: change_event::LengthUnit::Characters,
            ..
        }) if column.is_proven_non_unique()
            && *length > 0
            && *length <= POSTGRESQL_MAX_VARCHAR_LENGTH
            && matches!(
                charset.to_ascii_lowercase().as_str(),
                "utf8" | "utf-8" | "utf8mb4"
            ) =>
        {
            (
                format!("character varying({length})"),
                1043,
                Some((*length + 4) as i64),
                "NATIVE",
            )
        }
        Some(change_event::LogicalType::Text { charset, .. })
            if column.is_proven_non_unique()
                && matches!(
                    charset.to_ascii_lowercase().as_str(),
                    "utf8" | "utf-8" | "utf8mb4"
                ) =>
        {
            ("text".into(), 25, None, "NATIVE")
        }
        Some(change_event::LogicalType::Text { .. }) if column.is_proven_non_unique() => {
            ("text".into(), 25, None, "COMMON_VALUE_CARRIER")
        }
        Some(change_event::LogicalType::Uuid) => ("uuid".into(), 2950, None, "NATIVE"),
        Some(change_event::LogicalType::Set { .. }) if column.is_proven_non_unique() => {
            ("text".into(), 25, None, "COMMON_VALUE_CARRIER")
        }
        Some(
            change_event::LogicalType::Enum { .. }
            | change_event::LogicalType::Spatial { .. }
            | change_event::LogicalType::InvalidTemporal { .. }
            | change_event::LogicalType::Network { .. }
            | change_event::LogicalType::Xml
            | change_event::LogicalType::Array { .. }
            | change_event::LogicalType::ArrayWithMetadata { .. }
            | change_event::LogicalType::CalendarInterval { .. }
            | change_event::LogicalType::Struct { .. }
            | change_event::LogicalType::Map { .. }
            | change_event::LogicalType::Range { .. }
            | change_event::LogicalType::MultiRange { .. }
            | change_event::LogicalType::Domain { .. },
        ) if column.is_proven_non_unique() => ("text".into(), 25, None, "COMMON_VALUE_CARRIER"),
        Some(change_event::LogicalType::Raw { .. }) if column.is_proven_non_unique() => {
            ("bytea".into(), 17, None, "SOURCE_REPRESENTATION_CARRIER")
        }
        _ => {
            return Err(capability_failure(format!(
                "postgresql_{} v0.4 tracer has no qualified target representation for {}; full type roster is pending",
                TARGET_VERSION, column.native_type
            )));
        }
    };
    Ok(V04RecommendedColumn {
        source_definition_fingerprint: definition.fingerprint.clone(),
        source_column: column.name.clone(),
        native_type,
        representation,
        expected_type_oid,
        expected_typmod,
        allow_default_typmod: matches!(
            column.logical_type,
            Some(
                change_event::LogicalType::LocalTime {
                    fractional_precision: 6
                } | change_event::LogicalType::OffsetTime {
                    fractional_precision: 6
                } | change_event::LogicalType::LocalDatetime {
                    fractional_precision: 6
                } | change_event::LogicalType::Instant {
                    fractional_precision: 6
                }
            )
        ),
    })
}

fn time_with_time_zone_type(precision: u8) -> String {
    let suffix = if precision == 6 {
        String::new()
    } else {
        format!("({precision})")
    };
    format!("time{suffix} with time zone")
}

fn postgres_time_type(precision: u8) -> String {
    if precision == 6 {
        "time".into()
    } else {
        format!("time({precision})")
    }
}

fn postgres_timestamp_type(precision: u8, with_time_zone: bool) -> String {
    let base = if with_time_zone {
        "timestamptz"
    } else {
        "timestamp"
    };
    if precision == 6 {
        base.into()
    } else {
        format!("{base}({precision})")
    }
}
