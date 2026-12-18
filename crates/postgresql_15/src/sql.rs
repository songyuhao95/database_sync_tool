use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    BitOrder, CapabilityManifest, CapabilityProbeEntry, CapabilityProbeStatus,
    ColumnConversionPlan, ColumnDatum, Datum, JsonEntry, JsonValue, LocatorImpact, LogicalValue,
    Operation, QualificationLevel, RowChange, ServerBuildIdentity, SourceCursor,
    TargetCapabilityFailure, TargetCapabilityProbe, TargetColumnMetadata, TargetSessionProfile,
    V04TableDefinition, V04Transaction, ValidatedTransaction,
};
use serde::Serialize;
use sqlx::{
    Connection, PgConnection, Postgres, Row, ValueRef,
    postgres::{PgArguments, PgConnectOptions, PgSslMode},
    query::Query,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

pub const POSTGRESQL_15_VERSION: &str = "15";
const POSTGRESQL_MAX_VARCHAR_LENGTH: u64 = 10_485_760;
// PostGIS extension OIDs are assigned by each database and must be verified
// against the probed extension type rather than embedded in a recommendation.
const POSTGIS_PROBED_TYPE_OID: u64 = 0;

const SUPPORTED_LOGICAL_TYPES: &[&str] = &[
    "boolean",
    "uuid",
    "integer",
    "decimal",
    "float",
    "text",
    "binary",
    "bit_string",
    "date",
    "local_time",
    "local_datetime",
    "instant",
    "duration",
    "year",
    "json",
    "map",
    "enum",
    "set",
    "array",
    "composite",
    "domain",
    "range",
    "multirange",
    "spatial",
    "network",
    "xml",
    "custom",
    "invalid_temporal",
    "offset_time",
    "calendar_interval",
    "temporal_infinity",
];

pub const CAPABILITY_MANIFEST: CapabilityManifest = CapabilityManifest {
    connector: "postgresql_15",
    target: "postgresql-15",
    contract: change_event::FORMAT,
    supported_logical_types: SUPPORTED_LOGICAL_TYPES,
    supported_presence: &["value", "null", "unchanged", "unavailable"],
    requires_primary_key: true,
};

pub const CAPABILITY_MANIFEST_16: CapabilityManifest = CapabilityManifest {
    connector: "postgresql_16",
    target: "postgresql-16",
    contract: change_event::FORMAT,
    supported_logical_types: SUPPORTED_LOGICAL_TYPES,
    supported_presence: &["value", "null", "unchanged", "unavailable"],
    requires_primary_key: true,
};

pub const CAPABILITY_MANIFEST_17: CapabilityManifest = CapabilityManifest {
    connector: "postgresql_17",
    target: "postgresql-17",
    contract: change_event::FORMAT,
    supported_logical_types: SUPPORTED_LOGICAL_TYPES,
    supported_presence: &["value", "null", "unchanged", "unavailable"],
    requires_primary_key: true,
};

const UNSUPPORTED_CAPABILITY_MANIFEST: CapabilityManifest = CapabilityManifest {
    connector: "postgresql",
    target: "unsupported-version",
    contract: "cdc.change_event.v0.3",
    supported_logical_types: &[],
    supported_presence: &[],
    requires_primary_key: true,
};

#[derive(Debug, Clone, Copy)]
pub struct SinkAdapter {
    target_version: &'static str,
    recommendation_rule: Option<fn(&V04TableDefinition, &str) -> io::Result<V04RecommendedColumn>>,
    v04_carrier_encoder: Option<
        fn(
            &mut change_event::ChangeTransaction,
            &BTreeMap<&str, V04RecommendedColumn>,
        ) -> io::Result<()>,
    >,
    v04_rule_version: Option<&'static str>,
}

/// The target-owned, definition-based type choice for the first v0.4 path.
/// Later PostgreSQL version tickets extend the qualified type roster without
/// adding a source-target pair dispatch to ChangeEvent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V04RecommendedColumn {
    pub source_definition_fingerprint: String,
    pub source_column: String,
    pub native_type: String,
    pub representation: &'static str,
    pub expected_type_oid: u64,
    pub expected_typmod: Option<i64>,
    pub allow_default_typmod: bool,
}

fn encode_v04_carriers(
    transaction: &mut change_event::ChangeTransaction,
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

fn plan_header_failure(error: io::Error) -> TargetCapabilityFailure {
    error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<TargetCapabilityFailure>())
        .cloned()
        .unwrap_or_else(|| TargetCapabilityFailure::new(error.to_string()))
}

impl SinkAdapter {
    fn ensure_v04_rule_bound(&self) -> io::Result<()> {
        if self.target_version != POSTGRESQL_15_VERSION
            && (self.recommendation_rule.is_none()
                || self.v04_carrier_encoder.is_none()
                || self.v04_rule_version.is_none())
        {
            return Err(capability_failure(format!(
                "PostgreSQL {} v0.4 requires its versioned Sink rule",
                self.target_version
            )));
        }
        Ok(())
    }

    pub const fn new() -> Self {
        Self::new_for_version(POSTGRESQL_15_VERSION)
    }

    pub const fn new_for_version(target_version: &'static str) -> Self {
        Self {
            target_version,
            recommendation_rule: None,
            v04_carrier_encoder: None,
            v04_rule_version: None,
        }
    }

    pub const fn with_v04_rules(
        target_version: &'static str,
        rule: fn(&V04TableDefinition, &str) -> io::Result<V04RecommendedColumn>,
        carrier_encoder: fn(
            &mut change_event::ChangeTransaction,
            &BTreeMap<&str, V04RecommendedColumn>,
        ) -> io::Result<()>,
        rule_version: &'static str,
    ) -> Self {
        Self {
            target_version,
            recommendation_rule: Some(rule),
            v04_carrier_encoder: Some(carrier_encoder),
            v04_rule_version: Some(rule_version),
        }
    }

    pub const fn target_version(&self) -> &str {
        self.target_version
    }

    /// Apply this Sink version's saved value conversions before SQL rendering.
    pub fn convert_transaction_with_plans(
        &self,
        transaction: change_event::ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> Result<change_event::ChangeTransaction, TargetCapabilityFailure> {
        validate_plan_headers(plans, self.target_version).map_err(plan_header_failure)?;
        crate::value_conversion::convert_transaction_with_plans(transaction, plans)
    }

    pub fn recommend_v04_column(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> io::Result<V04RecommendedColumn> {
        self.ensure_v04_rule_bound()?;
        if let Some(rule) = self.recommendation_rule {
            return rule(definition, column_name);
        }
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
                    | Some(
                        change_event::V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity
                    )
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
                == Some(change_event::V04ValueDomain::MySqlTimestamp1970To2038)
                && column.is_proven_non_unique() =>
            {
                // MySQL TIMESTAMP may carry a zero value when the source session
                // permits it; that invalid temporal cannot be stored in a native
                // PostgreSQL timestamptz. Preserve the complete value in a text
                // carrier instead of promoting a partially qualified value domain.
                ("text".into(), 25, None, "COMMON_VALUE_CARRIER")
            }
            Some(change_event::LogicalType::Instant {
                fractional_precision,
            }) if column.value_domain.is_some_and(|domain| {
                matches!(
                    domain,
                    change_event::V04ValueDomain::InstantYearsMinus4713To294276OrInfinity
                        | change_event::V04ValueDomain::MySqlTimestamp1970To2038
                )
            }) =>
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
                if self.target_version == "17"
                    || column.value_domain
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
            Some(change_event::LogicalType::Float { bits: 32 }) => {
                ("real".into(), 700, None, "NATIVE")
            }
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
            Some(change_event::LogicalType::Spatial {
                subtype,
                dimensions: 2,
                ..
            }) if self.target_version == "15"
                && definition.source.kind == "mysql"
                && [
                    "point",
                    "linestring",
                    "polygon",
                    "multipoint",
                    "multilinestring",
                    "multipolygon",
                    "geometrycollection",
                ]
                .iter()
                .any(|known| subtype.eq_ignore_ascii_case(known)) =>
            {
                (
                    "geometry".into(),
                    POSTGIS_PROBED_TYPE_OID,
                    Some(-1),
                    "NATIVE",
                )
            }
            Some(change_event::LogicalType::Network {
                address_family,
                cidr,
            }) if address_family == "ip" && *cidr => ("cidr".into(), 650, None, "NATIVE"),
            Some(change_event::LogicalType::Network {
                address_family,
                cidr,
            }) if address_family == "ip" && !cidr => ("inet".into(), 869, None, "NATIVE"),
            Some(change_event::LogicalType::Network {
                address_family,
                cidr: false,
            }) if address_family == "macaddr" => ("macaddr".into(), 829, None, "NATIVE"),
            Some(change_event::LogicalType::Network {
                address_family,
                cidr: false,
            }) if address_family == "macaddr8" => ("macaddr8".into(), 774, None, "NATIVE"),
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
                    self.target_version, column.native_type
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

    pub fn qualify_v04_column(
        &self,
        recommendation: &V04RecommendedColumn,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<()> {
        if !probe.verify_digest()
            || probe.column != recommendation.source_column
            || probe.target_build.product != "postgresql"
            || probe.target_build.version.split('.').next() != Some(self.target_version)
        {
            return Err(capability_failure(
                "v0.4 target catalog probe is stale or incomplete",
            ));
        }
        if !probe.is_qualified() {
            let unmet = probe
                .capabilities
                .iter()
                .filter(|entry| entry.status != CapabilityProbeStatus::Qualified)
                .chain(probe.extensions.iter().filter(|entry| {
                    !matches!(
                        entry.status,
                        CapabilityProbeStatus::Installed | CapabilityProbeStatus::Qualified
                    )
                }))
                .map(|entry| format!("{} ({:?})", entry.identity, entry.status))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(capability_failure(format!(
                "target column {} lacks qualified catalog capabilities: {unmet}; install the required extension/type, grant USAGE on its schema and grant EXECUTE on its input functions",
                probe.column,
            )));
        }
        let observed_type_oid = probe.column_metadata.type_oid;
        let unbounded_text_accepts_bounded_varchar =
            recommendation.expected_type_oid == 1043 && observed_type_oid == Some(25);
        let varchar_capacity_matches =
            if recommendation.expected_type_oid == 1043 && observed_type_oid == Some(1043) {
                match (recommendation.expected_typmod, probe.column_metadata.typmod) {
                    (Some(expected), Some(actual)) => actual == -1 || actual >= expected,
                    (None, _) => true,
                    _ => false,
                }
            } else {
                false
            };
        let postgis_geometry = recommendation.expected_type_oid == POSTGIS_PROBED_TYPE_OID
            && recommendation.native_type == "geometry";
        if postgis_geometry
            && (observed_type_oid.is_none_or(|oid| oid == 0)
                || probe.column_metadata.extension.as_deref() != Some("postgis")
                || postgis_native_kind(&probe.column_metadata.native_type)
                    != Some(PostgisKind::Geometry)
                || !probe.capabilities.iter().any(|entry| {
                    entry.identity
                        == format!("postgresql{}.target.spatial.geometry", self.target_version)
                        && entry.status == CapabilityProbeStatus::Qualified
                })
                || !probe.capabilities.iter().any(|entry| {
                    entry.identity == "postgresql15.exact.spatial.geometry"
                        && entry.status == CapabilityProbeStatus::Qualified
                })
                || ![
                    "postgis.input.st_geomfromwkb.bytea_int4",
                    "postgis.input.st_geomfromewkb.bytea",
                ]
                .into_iter()
                .all(|identity| {
                    probe.capabilities.iter().any(|entry| {
                        entry.identity == identity
                            && entry.status == CapabilityProbeStatus::Qualified
                    })
                }))
        {
            return Err(capability_failure(format!(
                "target column {} requires an installed PostGIS geometry type, visible extension schema and EXECUTE on ST_GeomFromWKB(bytea,integer) and ST_GeomFromEWKB(bytea)",
                probe.column
            )));
        }
        if !postgis_geometry
            && observed_type_oid != Some(recommendation.expected_type_oid)
            && !unbounded_text_accepts_bounded_varchar
        {
            return Err(capability_failure(format!(
                "target column {} has {}, but v0.4 recommends {}; alter the precreated target column",
                probe.column, probe.column_metadata.native_type, recommendation.native_type,
            )));
        }
        let typmod_matches = match recommendation.expected_typmod {
            Some(_) if unbounded_text_accepts_bounded_varchar => true,
            Some(_) if varchar_capacity_matches => true,
            None => true,
            Some(expected) => {
                probe.column_metadata.typmod == Some(expected)
                    || (recommendation.allow_default_typmod
                        && probe.column_metadata.typmod == Some(-1))
            }
        };
        if !typmod_matches {
            return Err(capability_failure(format!(
                "target column {} has {} with typmod {:?}, but v0.4 recommends {} with typmod {:?}; alter the precreated target column",
                probe.column,
                probe.column_metadata.native_type,
                probe.column_metadata.typmod,
                recommendation.native_type,
                recommendation.expected_typmod,
            )));
        }
        if (recommendation.native_type == "text" || recommendation.expected_type_oid == 1043)
            && !["server_encoding", "client_encoding"]
                .into_iter()
                .all(|setting| {
                    probe
                        .session
                        .settings
                        .get(setting)
                        .is_some_and(|value| value.eq_ignore_ascii_case("UTF8"))
                })
        {
            return Err(capability_failure(
                "PostgreSQL text plans require verified UTF8 server and client encodings",
            ));
        }
        Ok(())
    }

    pub fn plan_v04(
        &self,
        batch: &V04Transaction,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<SqlTransaction> {
        self.plan_v04_with_probes(batch, std::slice::from_ref(probe))
    }

    pub fn plan_v04_with_probes(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
    ) -> io::Result<SqlTransaction> {
        let [definition] = batch.definitions() else {
            return Err(capability_failure(
                "v0.4 tracer requires exactly one source table",
            ));
        };
        self.plan_v04_for_target(
            batch,
            probes,
            &change_event::V04TargetNameBinding {
                source_definition_fingerprint: definition.fingerprint.clone(),
                target_database: probes.first().map(|probe| probe.database.clone()),
                target_schema: definition.schema.clone(),
                target_table: definition.table.clone(),
            },
        )
    }

    pub fn plan_v04_for_targets(
        &self,
        batch: &change_event::V04Transaction,
        targets: &[change_event::V04TargetTableProbeSet],
    ) -> io::Result<SqlTransaction> {
        let mut fingerprints = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for fingerprint in batch.row_definitions() {
            if seen.insert(fingerprint.as_str()) {
                fingerprints.push(fingerprint.clone());
            }
        }
        if fingerprints.is_empty() {
            return Err(capability_failure(
                "v0.4 source transaction has no rows to plan",
            ));
        }

        let mut target_by_definition = std::collections::BTreeMap::new();
        for target in targets {
            let fingerprint = &target.binding.source_definition_fingerprint;
            if target_by_definition
                .insert(fingerprint.as_str(), target)
                .is_some()
            {
                return Err(capability_failure(
                    "v0.4 target probe set repeats a source definition",
                ));
            }
        }
        if target_by_definition.len() != fingerprints.len()
            || fingerprints
                .iter()
                .any(|fingerprint| !target_by_definition.contains_key(fingerprint.as_str()))
        {
            return Err(capability_failure(
                "v0.4 target probe sets do not exactly cover referenced source definitions",
            ));
        }
        let Some(anchor_probe) = targets
            .iter()
            .flat_map(|target| target.probes.iter())
            .next()
        else {
            return Err(capability_failure("v0.4 target probe sets are empty"));
        };
        if targets.iter().any(|target| {
            target.binding.target_database.as_deref() != Some(anchor_probe.database.as_str())
        }) || targets
            .iter()
            .flat_map(|target| target.probes.iter())
            .any(|probe| {
                probe.database != anchor_probe.database
                    || probe.target_build != anchor_probe.target_build
                    || probe.session != anchor_probe.session
            })
        {
            return Err(capability_failure(
                "v0.4 target probe sets must describe one database, build and session",
            ));
        }
        if fingerprints.len() == 1 {
            let target = target_by_definition
                .get(fingerprints[0].as_str())
                .copied()
                .ok_or_else(|| capability_failure("v0.4 target probe set is missing"))?;
            return self.plan_v04_for_target(batch, &target.probes, &target.binding);
        }

        let mut table_plans = Vec::with_capacity(fingerprints.len());
        for fingerprint in &fingerprints {
            let row_indexes = batch
                .row_definitions()
                .iter()
                .enumerate()
                .filter_map(|(index, reference)| (reference == fingerprint).then_some(index))
                .collect::<Vec<_>>();
            let target = target_by_definition
                .get(fingerprint.as_str())
                .copied()
                .ok_or_else(|| capability_failure("v0.4 target probe set is missing"))?;
            let table_batch = batch
                .project_for_definition(fingerprint)
                .map_err(io::Error::other)?;
            let plan = self.plan_v04_for_target(&table_batch, &target.probes, &target.binding)?;
            if plan.statements.len() != row_indexes.len() {
                return Err(capability_failure(
                    "v0.4 table plan statement count differs from source rows",
                ));
            }
            table_plans.push((fingerprint.clone(), row_indexes, plan));
        }

        let first = table_plans
            .first()
            .map(|(_, _, plan)| plan)
            .ok_or_else(|| capability_failure("v0.4 table plans are empty"))?;
        let mut statement_offsets = vec![0usize; table_plans.len()];
        let plan_indexes = table_plans
            .iter()
            .enumerate()
            .map(|(index, (fingerprint, _, _))| (fingerprint.as_str(), index))
            .collect::<std::collections::BTreeMap<_, _>>();
        let mut statements = Vec::with_capacity(batch.transaction().transaction().changes.len());
        for fingerprint in batch.row_definitions() {
            let plan_index = *plan_indexes
                .get(fingerprint.as_str())
                .ok_or_else(|| capability_failure("v0.4 row plan is missing"))?;
            let plan = &table_plans[plan_index].2;
            let offset = statement_offsets[plan_index];
            statements.push(
                plan.statements
                    .get(offset)
                    .cloned()
                    .ok_or_else(|| capability_failure("v0.4 row plan statement is missing"))?,
            );
            statement_offsets[plan_index] += 1;
        }
        if table_plans
            .iter()
            .enumerate()
            .any(|(index, (_, _, plan))| statement_offsets[index] != plan.statements.len())
        {
            return Err(capability_failure(
                "v0.4 table plans contain statements outside the source transaction",
            ));
        }

        let mut tables = Vec::new();
        let mut table_set = std::collections::BTreeSet::new();
        let mut definitions = Vec::new();
        let mut column_fingerprints = Vec::new();
        let mut probe_digests = Vec::new();
        let mut fields = Vec::new();
        let mut logical_written = false;
        let mut source_written = false;
        let mut rule_version = None;
        let mut field_order = 0usize;
        for (fingerprint, row_indexes, plan) in &table_plans {
            if plan.source_uuid != first.source_uuid
                || plan.source_transaction_id != first.source_transaction_id
                || plan.commit_cursor != first.commit_cursor
                || plan.target_version != first.target_version
            {
                return Err(capability_failure(
                    "v0.4 table plans disagree on source transaction or target build",
                ));
            }
            for table in &plan.tables {
                if table_set.insert(table.clone()) {
                    tables.push(table.clone());
                }
            }
            let summary = plan
                .v04_outcome_summary
                .as_ref()
                .ok_or_else(|| capability_failure("v0.4 table outcome summary is missing"))?;
            definitions.push(fingerprint);
            column_fingerprints.push(&summary.target_column_fingerprint);
            probe_digests.push(&summary.target_probe_digest);
            if rule_version
                .as_ref()
                .is_some_and(|rule: &String| rule != &summary.rule_version)
            {
                return Err(capability_failure(
                    "v0.4 table plans use different Sink rule versions",
                ));
            }
            rule_version.get_or_insert_with(|| summary.rule_version.clone());
            logical_written |= matches!(
                summary.outcome,
                "CARRIER_VERIFIED_NATIVE_UNVERIFIED" | "MIXED_CARRIERS_VERIFIED_NATIVE_UNVERIFIED"
            );
            source_written |= matches!(
                summary.outcome,
                "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED"
                    | "MIXED_CARRIERS_VERIFIED_NATIVE_UNVERIFIED"
            );
            for mut field in summary.fields.clone() {
                let local_index = field
                    .statement_diagnostics
                    .first()
                    .map(|diagnostic| diagnostic.statement_index)
                    .ok_or_else(|| {
                        capability_failure("v0.4 field statement evidence is missing")
                    })?;
                let source_index = *row_indexes
                    .get(local_index)
                    .ok_or_else(|| capability_failure("v0.4 field statement index is invalid"))?;
                for diagnostic in &mut field.statement_diagnostics {
                    diagnostic.statement_index =
                        *row_indexes.get(diagnostic.statement_index).ok_or_else(|| {
                            capability_failure("v0.4 field statement index is invalid")
                        })?;
                }
                fields.push((source_index, field_order, field));
                field_order += 1;
            }
        }
        fields.sort_by_key(|(source_index, order, _)| (*source_index, *order));
        let rule_version = rule_version.ok_or_else(|| {
            capability_failure("v0.4 table outcome summary has no Sink rule version")
        })?;
        let mut combined = first.clone();
        combined.tables = tables;
        combined.statements = statements;
        combined.v04_outcome_summary = Some(V04OutcomeSummary {
            summary_format: change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT,
            outcome: match (logical_written, source_written) {
                (false, false) => "NATIVE_UNVERIFIED",
                (true, false) => "CARRIER_VERIFIED_NATIVE_UNVERIFIED",
                (false, true) => "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED",
                (true, true) => "MIXED_CARRIERS_VERIFIED_NATIVE_UNVERIFIED",
            },
            source_definition_fingerprint: change_event::stable_digest(&definitions),
            target_column_fingerprint: change_event::stable_digest(&column_fingerprints),
            target_probe_digest: change_event::stable_digest(&probe_digests),
            rule_version,
            fields: fields.into_iter().map(|(_, _, field)| field).collect(),
        });
        Ok(combined)
    }
    pub fn plan_v04_for_target(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
        binding: &change_event::V04TargetNameBinding,
    ) -> io::Result<SqlTransaction> {
        self.ensure_v04_rule_bound()?;
        let [definition] = batch.definitions() else {
            return Err(capability_failure(
                "v0.4 tracer requires exactly one source table",
            ));
        };
        if batch
            .row_definitions()
            .iter()
            .any(|fingerprint| fingerprint != &definition.fingerprint)
        {
            return Err(capability_failure(
                "v0.4 target probe or source definition differs",
            ));
        }
        if binding.source_definition_fingerprint != definition.fingerprint
            || binding.target_database.as_deref().is_none_or(str::is_empty)
            || binding.target_schema.trim().is_empty()
            || binding.target_table.trim().is_empty()
        {
            return Err(capability_failure(
                "v0.4 source definition, target binding or target probe coverage differs",
            ));
        }
        let probed_columns = batch
            .validate_target_probe_columns(definition, probes)
            .map_err(|error| capability_failure(error.to_string()))?;
        let anchor = &probes[0];
        if anchor.database != binding.target_database.as_deref().unwrap_or_default()
            || anchor.table != binding.target_table
            || anchor
                .schema
                .as_deref()
                .is_some_and(|schema| schema != binding.target_schema)
            || (anchor.schema.is_none() && binding.target_schema != definition.schema)
            || probes.iter().any(|probe| {
                probe.database != binding.target_database.as_deref().unwrap_or_default()
                    || probe.table != binding.target_table
                    || probe
                        .schema
                        .as_deref()
                        .is_some_and(|schema| schema != binding.target_schema)
                    || (probe.schema.is_none() && binding.target_schema != definition.schema)
                    || probe.target_build != anchor.target_build
                    || probe.session != anchor.session
            })
        {
            return Err(capability_failure(
                "v0.4 target probes must describe one database, table, build and session",
            ));
        }
        let mut recommendations = BTreeMap::new();
        let mut ordered_probes = Vec::with_capacity(probes.len());
        for column in definition
            .columns
            .iter()
            .filter(|column| probed_columns.contains(&column.name))
        {
            let probe = probes
                .iter()
                .find(|probe| probe.column == column.name && probe.table == binding.target_table)
                .ok_or_else(|| capability_failure("v0.4 target column probe is missing"))?;
            let recommendation = self.recommend_v04_column(definition, &column.name)?;
            self.qualify_v04_column(&recommendation, probe)?;
            recommendations.insert(column.name.as_str(), recommendation);
            ordered_probes.push(probe);
        }
        let has_logical_carrier = recommendations
            .values()
            .any(|recommendation| recommendation.representation == "COMMON_VALUE_CARRIER");
        let has_raw_carrier = recommendations
            .values()
            .any(|recommendation| recommendation.representation == "SOURCE_REPRESENTATION_CARRIER");
        let has_carrier = has_logical_carrier || has_raw_carrier;
        let has_native_null = batch
            .transaction()
            .transaction()
            .changes
            .iter()
            .filter(|change| change.operation != Operation::Delete)
            .flat_map(|change| change.after.iter().flatten())
            .any(|column| {
                !column.generated
                    && matches!(column.datum, Datum::Null)
                    && recommendations
                        .get(column.name.as_str())
                        .is_some_and(|recommendation| recommendation.representation == "NATIVE")
            });
        let native_null_verified = if has_carrier {
            qualify_v04_locator_index(definition, probes)?;
            true
        } else if has_native_null {
            match qualify_v04_locator_index(definition, probes) {
                Ok(()) => true,
                Err(_)
                    if batch
                        .transaction()
                        .transaction()
                        .changes
                        .iter()
                        .all(|change| change.operation == Operation::Insert) =>
                {
                    false
                }
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        let mut converted = batch.transaction().transaction().clone();
        for change in &mut converted.changes {
            change.database = binding.target_database.clone();
            change.schema = binding.target_schema.clone();
            change.table = binding.target_table.clone();
            for column in change
                .before
                .iter_mut()
                .chain(change.after.iter_mut())
                .flatten()
            {
                if let Some(recommendation) = recommendations.get(column.name.as_str()) {
                    column.native_type = recommendation.native_type.clone();
                    if matches!(
                        recommendation.representation,
                        "COMMON_VALUE_CARRIER" | "SOURCE_REPRESENTATION_CARRIER"
                    ) {
                        column.collation = None;
                    }
                }
            }
        }
        match self.v04_carrier_encoder {
            Some(encode) => encode(&mut converted, &recommendations)?,
            None => encode_v04_carriers(&mut converted, &recommendations)?,
        }
        let converted = change_event::validate(converted).map_err(io::Error::other)?;
        let mut plan = sql_for_version_with_keyless_insert(self.target_version, &converted, true)?;
        if plan.statements.len() != batch.transaction().transaction().changes.len() {
            return Err(capability_failure(
                "v0.4 statement and source change indexes differ",
            ));
        }
        if has_carrier || native_null_verified {
            for (statement, change) in plan
                .statements
                .iter_mut()
                .zip(&batch.transaction().transaction().changes)
            {
                statement.carrier_readbacks =
                    render_v04_carrier_readbacks(change, binding, &recommendations)?;
            }
        }
        let rule_version = self
            .v04_rule_version
            .unwrap_or("postgresql-15.sink-v04-tracer.v2")
            .to_owned();
        let fields = v04_field_outcomes(
            batch,
            &recommendations,
            &anchor.target_build.version,
            &rule_version,
            native_null_verified,
        )?;
        plan.v04_outcome_summary = Some(V04OutcomeSummary {
            summary_format: change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT,
            outcome: match (has_logical_carrier, has_raw_carrier) {
                (false, false) => "NATIVE_UNVERIFIED",
                (true, false) => "CARRIER_VERIFIED_NATIVE_UNVERIFIED",
                (false, true) => "SOURCE_REPRESENTATION_VERIFIED_NATIVE_UNVERIFIED",
                (true, true) => "MIXED_CARRIERS_VERIFIED_NATIVE_UNVERIFIED",
            },
            source_definition_fingerprint: definition.fingerprint.clone(),
            target_column_fingerprint: change_event::stable_digest(
                &ordered_probes
                    .iter()
                    .map(|probe| &probe.column_metadata.definition_fingerprint)
                    .collect::<Vec<_>>(),
            ),
            target_probe_digest: change_event::stable_digest(
                &ordered_probes
                    .iter()
                    .map(|probe| &probe.digest)
                    .collect::<Vec<_>>(),
            ),
            rule_version,
            fields,
        });
        Ok(plan)
    }

    pub fn sql_with_plans(
        &self,
        transaction: &ValidatedTransaction,
        plans: &[ColumnConversionPlan],
    ) -> io::Result<SqlTransaction> {
        sql_with_plans_for_version(self.target_version, transaction, plans)
    }
}

impl Default for SinkAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl change_event::V04RecommendationAdapter for SinkAdapter {
    fn recommend_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> io::Result<change_event::V04TargetRecommendation> {
        let recommended = self.recommend_v04_column(definition, column_name)?;
        let representation = match recommended.representation {
            "NATIVE" => change_event::ConversionRepresentationClass::Native,
            "COMMON_VALUE_CARRIER" => change_event::ConversionRepresentationClass::LogicalCarrier,
            "SOURCE_REPRESENTATION_CARRIER" => {
                change_event::ConversionRepresentationClass::SourceRepresentationCarrier
            }
            _ => return Err(capability_failure("unknown v0.4 representation class")),
        };
        let (expression_kind, input_expression) =
            if representation != change_event::ConversionRepresentationClass::Native {
                ("carrier", "$1".to_owned())
            } else if recommended.native_type.starts_with("numeric") {
                ("numeric", "CAST($1 AS numeric)".into())
            } else {
                match recommended.native_type.as_str() {
                    "date" => ("date", "CAST($1 AS date)".into()),
                    "time" | "time(1)" | "time(2)" | "time(3)" | "time(4)" | "time(5)"
                    | "time(6)" => ("time", "CAST($1 AS time)".into()),
                    "uuid" => ("uuid", "CAST($1 AS uuid)".into()),
                    "jsonb" => ("jsonb", "CAST($1 AS jsonb)".into()),
                    "interval" => ("interval", "CAST($1 AS interval)".into()),
                    "geometry" if recommended.expected_type_oid == POSTGIS_PROBED_TYPE_OID => {
                        ("postgis-geometry", "ST_GeomFromWKB($1, source_srid)".into())
                    }
                    "inet" | "cidr" | "macaddr" | "macaddr8" => (
                        "network",
                        format!("CAST($1 AS {})", recommended.native_type),
                    ),
                    native if native.starts_with("time") && native.ends_with(" with time zone") => {
                        ("timetz", format!("CAST($1 AS {native})"))
                    }
                    native if native.starts_with("timestamptz") => {
                        ("timestamptz", "CAST($1 AS timestamptz)".into())
                    }
                    native
                        if native.starts_with("timestamp")
                            && native.ends_with(" with time zone") =>
                    {
                        ("timestamptz", "CAST($1 AS timestamptz)".into())
                    }
                    native if native.starts_with("timestamp") => {
                        ("timestamp", "CAST($1 AS timestamp)".into())
                    }
                    _ => ("bound", "$1".into()),
                }
            };
        let mut key_parameters = if recommended.expected_type_oid == POSTGIS_PROBED_TYPE_OID {
            BTreeMap::from([("extension_type".into(), "postgis.geometry".into())])
        } else {
            BTreeMap::from([("type_oid".into(), recommended.expected_type_oid.to_string())])
        };
        if let Some(typmod) = recommended.expected_typmod {
            key_parameters.insert("typmod".into(), typmod.to_string());
        }
        let mut required_conditions = BTreeMap::new();
        if recommended.native_type == "text" || recommended.expected_type_oid == 1043 {
            required_conditions.insert("server_encoding".into(), "UTF8".into());
            required_conditions.insert("client_encoding".into(), "UTF8".into());
        }
        if representation != change_event::ConversionRepresentationClass::Native {
            required_conditions.insert("row_locator".into(), "full unique index".into());
            if self.target_version == "15" {
                let carrier_input = if representation
                    == change_event::ConversionRepresentationClass::LogicalCarrier
                {
                    "pg_catalog.textin"
                } else {
                    "pg_catalog.byteain"
                };
                required_conditions.insert("carrier_input".into(), carrier_input.into());
            }
        }
        if recommended.expected_type_oid == POSTGIS_PROBED_TYPE_OID {
            required_conditions.insert("extension".into(), "postgis".into());
            required_conditions.insert("extension_schema".into(), "visible".into());
            required_conditions.insert(
                "input_functions".into(),
                "ST_GeomFromWKB(bytea,integer),ST_GeomFromEWKB(bytea):EXECUTE".into(),
            );
        }
        let explanation = match representation {
            change_event::ConversionRepresentationClass::Native => {
                format!("PostgreSQL {} stores this logical type in {}", self.target_version, recommended.native_type)
            }
            change_event::ConversionRepresentationClass::LogicalCarrier => {
                "The target stores a reversible tagged LogicalValue; native operators for the source type are unavailable".into()
            }
            change_event::ConversionRepresentationClass::SourceRepresentationCarrier => {
                "The target preserves the checked source representation; native semantics are unverified".into()
            }
        };
        Ok(change_event::V04TargetRecommendation {
            contract: String::new(),
            source_definition_fingerprint: recommended.source_definition_fingerprint,
            source_column: recommended.source_column,
            target: change_event::ConnectorIdentity::new("postgresql", self.target_version),
            native_declaration: recommended.native_type,
            key_parameters,
            representation,
            input_expression_id: format!(
                "postgresql-{}.v04.{expression_kind}.v1",
                self.target_version
            ),
            input_expression,
            required_conditions,
            explanation,
            digest: String::new(),
        }
        .seal())
    }

    fn qualify_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<()> {
        let recommendation = self.recommend_v04_column(definition, column_name)?;
        self.qualify_v04_column(&recommendation, probe)
    }
}

fn v04_field_outcomes(
    batch: &change_event::V04Transaction,
    recommendations: &BTreeMap<&str, V04RecommendedColumn>,
    target_version: &str,
    rule: &str,
    native_null_verified: bool,
) -> io::Result<Vec<change_event::ConversionFieldOutcome>> {
    let representations = recommendations
        .iter()
        .map(|(column, recommendation)| ((*column).to_owned(), recommendation.representation))
        .collect::<BTreeMap<_, _>>();
    change_event::v04_conversion_field_outcomes(
        batch,
        &representations,
        target_version,
        rule,
        native_null_verified,
    )
    .map_err(capability_failure)
}

pub const fn capability_manifest() -> CapabilityManifest {
    CAPABILITY_MANIFEST
}

pub fn capability_manifest_for_version(target_version: &str) -> CapabilityManifest {
    match target_version {
        "15" => CAPABILITY_MANIFEST,
        "16" => CAPABILITY_MANIFEST_16,
        "17" => CAPABILITY_MANIFEST_17,
        _ => UNSUPPORTED_CAPABILITY_MANIFEST,
    }
}

impl change_event::SinkAdapter for SinkAdapter {
    type Plan = SqlTransaction;
    type Error = io::Error;

    fn capability_manifest(&self) -> CapabilityManifest {
        capability_manifest_for_version(self.target_version)
    }

    fn qualify(&self, transaction: &ValidatedTransaction) -> io::Result<()> {
        sql_for_version(self.target_version, transaction).map(|_| ())
    }

    fn plan(&self, transaction: &ValidatedTransaction) -> io::Result<SqlTransaction> {
        sql_for_version(self.target_version, transaction)
    }
}

impl change_event::V04SinkAdapter for SinkAdapter {
    fn plan_v04_with_probes(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[TargetCapabilityProbe],
    ) -> io::Result<Self::Plan> {
        SinkAdapter::plan_v04_with_probes(self, batch, probes)
    }

    fn plan_v04_for_target(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[TargetCapabilityProbe],
        binding: &change_event::V04TargetNameBinding,
    ) -> io::Result<Self::Plan> {
        SinkAdapter::plan_v04_for_target(self, batch, probes, binding)
    }

    fn plan_v04_for_targets(
        &self,
        batch: &change_event::V04Transaction,
        targets: &[change_event::V04TargetTableProbeSet],
    ) -> io::Result<Self::Plan> {
        SinkAdapter::plan_v04_for_targets(self, batch, targets)
    }
}

/// A lossless value prepared for SQLx's PostgreSQL encoder.
#[derive(Debug, Clone, PartialEq)]
pub enum Parameter {
    Integer(i64),
    Numeric(String),
    Float32(f32),
    Float64(f64),
    Boolean(bool),
    Text(String),
    Binary(Vec<u8>),
    Date(String),
    Time(String),
    TimeWithTimeZone(String),
    Timestamp(String),
    Timestamptz(String),
    Interval(String),
    Uuid(String),
    Json(String),
    Structured(String),
    CustomBinary(Vec<u8>),
    Spatial {
        bytes: Vec<u8>,
        srid: Option<i32>,
        format: change_event::SpatialFormat,
    },
}

#[derive(Debug, Clone)]
struct PreparedQuery {
    sql: String,
    parameters: Vec<Parameter>,
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedStatement {
    sql: String,
    diagnostic_sql: String,
    parameters: Vec<Parameter>,
    probe: Option<PreparedQuery>,
    verification: Option<PreparedQuery>,
    carrier_readbacks: Vec<CarrierReadbackCheck>,
}

#[derive(Debug, Clone)]
struct CarrierReadbackCheck {
    query: PreparedQuery,
    column: String,
    expected: CarrierReadbackExpected,
}

#[derive(Debug, Clone)]
enum CarrierReadbackExpected {
    SqlNull { text: bool },
    NativeSqlNull,
    LogicalValue(LogicalValue),
    SourceRepresentation(Vec<u8>),
}

#[derive(Debug, Clone)]
pub struct SqlTransaction {
    pub(crate) source_uuid: String,
    pub(crate) source_transaction_id: String,
    pub(crate) commit_cursor: SourceCursor,
    pub(crate) target_version: &'static str,
    pub(crate) tables: Vec<(String, String)>,
    pub(crate) statements: Vec<PlannedStatement>,
    pub(crate) v04_outcome_summary: Option<V04OutcomeSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct V04OutcomeSummary {
    pub summary_format: &'static str,
    pub outcome: &'static str,
    pub source_definition_fingerprint: String,
    pub target_column_fingerprint: String,
    pub target_probe_digest: String,
    pub rule_version: String,
    pub fields: Vec<change_event::ConversionFieldOutcome>,
}

impl SqlTransaction {
    pub fn v04_outcome_summary(&self) -> Option<&V04OutcomeSummary> {
        self.v04_outcome_summary.as_ref()
    }
    pub fn source_transaction_id(&self) -> &str {
        &self.source_transaction_id
    }
    pub fn source_uuid(&self) -> &str {
        &self.source_uuid
    }
    pub fn commit_cursor(&self) -> &change_event::SourceCursor {
        &self.commit_cursor
    }

    /// Parameterized statements are the execution contract.
    pub fn statements(&self) -> impl Iterator<Item = &str> {
        self.statements
            .iter()
            .map(|statement| statement.sql.as_str())
    }

    pub fn parameters(&self) -> impl Iterator<Item = &[Parameter]> {
        self.statements
            .iter()
            .map(|statement| statement.parameters.as_slice())
    }

    /// Diagnostic output may inline values for human inspection; it is never executed.
    pub fn script(&self) -> String {
        let mut output = format!(
            "-- cdc transaction={} target=postgresql-{}\nBEGIN;\n",
            sanitize_comment(&self.source_transaction_id).to_owned(),
            self.target_version,
        );
        for statement in &self.statements {
            output.push_str(&statement.diagnostic_sql);
            output.push('\n');
        }
        output.push_str("COMMIT;\n");
        output
    }
}

#[derive(Debug, Clone)]
struct RenderedDatum {
    sql: String,
    diagnostic_sql: String,
}

#[derive(Debug, Default)]
struct StatementBuilder {
    parameters: Vec<Parameter>,
}

impl StatementBuilder {
    fn datum(&mut self, column: &ColumnDatum) -> io::Result<RenderedDatum> {
        self.datum_with_plan(column, None)
    }

    fn datum_with_plan(
        &mut self,
        column: &ColumnDatum,
        plan: Option<&ColumnConversionPlan>,
    ) -> io::Result<RenderedDatum> {
        let kind = plan.and_then(|plan| {
            plan.target
                .parameters
                .get("conversion_kind")
                .map(String::as_str)
        });
        match (&column.datum, kind) {
            (Datum::Value(value), Some("native_cast")) => {
                let target_type = plan
                    .map(|plan| plan.target.native_type.as_str())
                    .unwrap_or(&column.native_type);
                let parameter = match value {
                    LogicalValue::Spatial { .. } => parameter_for(value, target_type)?,
                    _ => {
                        let text = match value {
                            LogicalValue::Array { .. }
                            | LogicalValue::ArrayWithMetadata { .. }
                            | LogicalValue::Struct { .. }
                            | LogicalValue::Range { .. }
                            | LogicalValue::MultiRange { .. }
                            | LogicalValue::Set { .. }
                            | LogicalValue::Domain { .. } => {
                                structured_text(value).or_else(|_| {
                                    crate::value_conversion::native_input_text(value)
                                        .map_err(io::Error::other)
                                })?
                            }
                            _ => crate::value_conversion::native_input_text(value)
                                .map_err(io::Error::other)?,
                        };
                        Parameter::Structured(text)
                    }
                };
                self.push_parameter(parameter, target_type, render_logical_value(value)?)
            }
            (Datum::Value(value), Some("logical_value_json")) => {
                let plan = plan.expect("conversion kind has a plan");
                let json = serde_json::to_string(value).map_err(io::Error::other)?;
                enforce_carrier_capacity(
                    plan,
                    json.len(),
                    "target_capability.logical_value_carrier_capacity_exceeded",
                    "the serialized LogicalValue exceeds the target carrier capacity",
                )?;
                self.push_parameter(
                    Parameter::Text(json),
                    &plan.target.native_type,
                    "'\"<tagged LogicalValue carrier>\"'".into(),
                )
            }
            (Datum::SourceRepresentationEnvelope(envelope), Some("native_cast")) => {
                let plan = plan.expect("conversion kind has a plan");
                let target_type = &plan.target.native_type;
                let bytes = envelope.raw_bytes().map_err(capability_failure)?;
                self.push_parameter(
                    Parameter::Structured(format!("\\x{}", hex(&bytes))),
                    target_type,
                    format!(
                        "'<source representation: {} bytes>'",
                        envelope.payload_length
                    ),
                )
            }
            (Datum::SourceRepresentationEnvelope(envelope), Some("source_representation")) => {
                let plan = plan.expect("conversion kind has a plan");
                change_event::validate_source_representation_envelope_against_plan(plan, envelope)
                    .map_err(io::Error::other)?;
                let bytes = serde_json::to_vec(envelope).map_err(io::Error::other)?;
                enforce_carrier_capacity(
                    plan,
                    bytes.len(),
                    "target_capability.source_representation_capacity_exceeded",
                    "the serialized Source Representation Envelope exceeds the target carrier capacity",
                )?;
                let diagnostic = format!(
                    "decode('', 'hex') /* Source Representation Envelope omitted: {} payload bytes, sha256={} */",
                    envelope.payload_length, envelope.payload_sha256
                );
                self.push_parameter(
                    Parameter::Binary(bytes),
                    &plan.target.native_type,
                    diagnostic,
                )
            }
            (Datum::Null, Some("logical_value_json" | "source_representation")) => {
                Ok(RenderedDatum {
                    sql: "NULL".into(),
                    diagnostic_sql: "NULL".into(),
                })
            }
            (Datum::Unchanged, Some("logical_value_json" | "source_representation")) => Err(
                capability_failure("cannot bind an unchanged carrier value as a DML parameter"),
            ),
            (Datum::Unavailable, Some("logical_value_json" | "source_representation")) => Err(
                capability_failure("cannot bind an unavailable carrier value as a DML parameter"),
            ),
            (Datum::SourceRepresentationEnvelope(_), _) => Err(capability_failure(
                "PostgreSQL Sink has no qualified carrier plan for source representation envelopes",
            )),
            (Datum::Value(value), _) => {
                let target_type = plan
                    .map(|plan| plan.target.native_type.as_str())
                    .unwrap_or(&column.native_type);
                let parameter = parameter_for(value, target_type)?;
                let diagnostic_sql = render_logical_value(value)?;
                self.push_parameter(parameter, target_type, diagnostic_sql)
            }
            (Datum::Null, _) => Ok(RenderedDatum {
                sql: "NULL".into(),
                diagnostic_sql: "NULL".into(),
            }),
            (Datum::Unchanged | Datum::Unavailable, _) => Err(capability_failure(
                "unavailable or unchanged values cannot be written in this position",
            )),
        }
    }

    fn push_parameter(
        &mut self,
        parameter: Parameter,
        target_type: &str,
        diagnostic_sql: String,
    ) -> io::Result<RenderedDatum> {
        self.parameters.push(parameter.clone());
        let index = self.parameters.len();
        Ok(RenderedDatum {
            sql: parameter_expression(index, &parameter, target_type)?,
            diagnostic_sql,
        })
    }

    fn finish(self) -> Vec<Parameter> {
        self.parameters
    }
}

struct RenderedStatement {
    sql: String,
    diagnostic_sql: String,
    parameters: Vec<Parameter>,
}

pub fn sql(validated: &ValidatedTransaction) -> io::Result<SqlTransaction> {
    sql_for_version(POSTGRESQL_15_VERSION, validated)
}

/// Apply the saved ColumnConversionPlan values before rendering the
/// parameterized PostgreSQL transaction. Plans are validated at this sink
/// boundary so retries cannot silently use a stale or differently-targeted
/// qualification result.
pub fn sql_with_plans(
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<SqlTransaction> {
    sql_with_plans_for_version(POSTGRESQL_15_VERSION, validated, plans)
}

fn sql_with_plans_for_version(
    target_version: &'static str,
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<SqlTransaction> {
    if target_version != POSTGRESQL_15_VERSION {
        return Err(capability_failure(format!(
            "PostgreSQL {target_version} saved plans require their versioned Sink converter"
        )));
    }
    sql_with_plans_for_version_using(
        target_version,
        validated,
        plans,
        crate::value_conversion::convert_transaction_with_plans,
    )
}

/// Render a transaction after the versioned Sink has supplied its own value
/// interpreter. Plan and coverage checks stay on the shared SQL seam.
pub fn sql_with_plans_for_version_using(
    target_version: &'static str,
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
    convert: fn(
        change_event::ChangeTransaction,
        &[ColumnConversionPlan],
    ) -> Result<change_event::ChangeTransaction, TargetCapabilityFailure>,
) -> io::Result<SqlTransaction> {
    validate_plan_headers(plans, target_version)?;
    validate_plan_coverage(validated, plans)?;
    let converted = convert(validated.transaction().clone(), plans).map_err(io::Error::other)?;
    let converted = change_event::validate(converted).map_err(io::Error::other)?;
    planned_sql_for_version(target_version, &converted, plans)
}

fn planned_sql_for_version(
    target_version: &'static str,
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<SqlTransaction> {
    let transaction = validated.transaction();
    let mut statements = Vec::with_capacity(transaction.changes.len());
    for change in &transaction.changes {
        ensure_supported_change_with_plans(change, plans)?;
        if change.schema.eq_ignore_ascii_case("cdc") {
            return Err(capability_failure(
                "cdc schema is reserved for replication control data",
            ));
        }
        let rendered = render_change(change, Some(plans))?;
        let probe = render_probe(change, Some(plans))?;
        let verification = render_verification(change, Some(plans))?;
        let carrier_readbacks = render_carrier_readbacks(change, plans)?;
        statements.push(PlannedStatement {
            sql: rendered.sql,
            diagnostic_sql: rendered.diagnostic_sql,
            parameters: rendered.parameters,
            probe,
            verification,
            carrier_readbacks,
        });
    }
    Ok(SqlTransaction {
        source_uuid: transaction.source.id.clone(),
        source_transaction_id: transaction.id.clone(),
        commit_cursor: transaction.commit_cursor.clone(),
        target_version,
        tables: transaction
            .changes
            .iter()
            .map(|change| (change.schema.clone(), change.table.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        statements,
        v04_outcome_summary: None,
    })
}

fn validate_plan_coverage(
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<()> {
    for change in &validated.transaction().changes {
        for image in [&change.before, &change.after].into_iter().flatten() {
            for column in image.iter().filter(|column| !column.generated) {
                let lineage = format!("catalog:{}.{}.{}", change.schema, change.table, column.name);
                if !plans
                    .iter()
                    .any(|plan| plan.source_field.lineage_id == lineage)
                {
                    return Err(io::Error::other(
                        TargetCapabilityFailure::new(format!(
                            "no ColumnConversionPlan covers {}.{}.{}",
                            change.schema, change.table, column.name
                        ))
                        .with_code("target_capability.plan_missing_for_column"),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_plan_headers(plans: &[ColumnConversionPlan], target_version: &str) -> io::Result<()> {
    if plans.is_empty() {
        return Err(io::Error::other(
            TargetCapabilityFailure::new(
                "a plan-backed PostgreSQL apply requires at least one ColumnConversionPlan",
            )
            .with_code("target_capability.plans_missing"),
        ));
    }
    let mut expected_target_build: Option<&ServerBuildIdentity> = None;
    for plan in plans {
        if !plan.verify_digest() {
            return Err(plan_failure(
                plan,
                "target_capability.plan_digest_invalid",
                "the stored ColumnConversionPlan digest is invalid",
            ));
        }
        if plan.sink_connector.kind != "postgresql" || plan.sink_connector.version != target_version
        {
            return Err(plan_failure(
                plan,
                "target_capability.sink_connector_mismatch",
                format!(
                    "the plan targets {} {}, not postgresql {}",
                    plan.sink_connector.kind, plan.sink_connector.version, target_version
                ),
            ));
        }
        let Some(target_build) = plan.target_build.as_ref() else {
            return Err(plan_failure(
                plan,
                "target_capability.target_build_missing",
                "a plan-backed PostgreSQL apply requires an exact target build identity",
            ));
        };
        if target_build.product != "postgresql" || !target_build.version.starts_with(target_version)
        {
            return Err(plan_failure(
                plan,
                "target_capability.target_build_mismatch",
                format!(
                    "the plan targets PostgreSQL build {}, not version {}",
                    target_build.version, target_version
                ),
            ));
        }
        if let Some(expected) = expected_target_build {
            if expected != target_build {
                return Err(plan_failure(
                    plan,
                    "target_capability.target_build_mismatch",
                    "all ColumnConversionPlan values must target the same exact server build",
                ));
            }
        } else {
            expected_target_build = Some(target_build);
        }
        if plan.qualification == QualificationLevel::Unsupported {
            return Err(plan_failure(
                plan,
                "target_capability.unsupported_plan",
                "an unsupported conversion plan cannot be applied",
            ));
        }
        let conversion_kind = plan
            .target
            .parameters
            .get("conversion_kind")
            .map(String::as_str);
        let expected_carrier = match conversion_kind {
            Some("logical_value_json") => Some(("text", "postgresql_text_tagged_json")),
            Some("source_representation") => Some(("bytea", "postgresql_bytea")),
            _ => None,
        };
        if let Some((native_type, storage)) = expected_carrier {
            if !plan.target.native_type.eq_ignore_ascii_case(native_type)
                || plan
                    .target
                    .parameters
                    .get("target_storage")
                    .map(String::as_str)
                    != Some(storage)
            {
                return Err(plan_failure(
                    plan,
                    "target_capability.carrier_representation_mismatch",
                    "the PostgreSQL carrier plan does not match the sink's qualified physical representation",
                ));
            }
            let capacity = plan
                .target
                .parameters
                .get("target_capacity_bytes")
                .and_then(|capacity| capacity.parse::<usize>().ok())
                .filter(|capacity| *capacity > 0)
                .ok_or_else(|| {
                    plan_failure(
                        plan,
                        "target_capability.carrier_capacity_missing",
                        "the PostgreSQL carrier plan is missing a valid positive byte capacity",
                    )
                })?;
            if capacity > 1_073_741_823 {
                return Err(plan_failure(
                    plan,
                    "target_capability.carrier_capacity_exceeds_postgresql_limit",
                    "the carrier capacity exceeds PostgreSQL's supported field size",
                ));
            }
        }
        if matches!(
            plan.target
                .parameters
                .get("conversion_kind")
                .map(String::as_str),
            Some("logical_value_json" | "source_representation")
        ) && (matches!(
            plan.locator_impact,
            LocatorImpact::Preserved | LocatorImpact::Blocked
        )) {
            return Err(plan_failure(
                plan,
                "target_capability.carrier_key_forbidden",
                "JSON and source-representation carriers cannot be used as a primary key, unique key, or Row Locator",
            ));
        }
    }
    Ok(())
}

fn plan_failure(plan: &ColumnConversionPlan, code: &str, message: impl Into<String>) -> io::Error {
    io::Error::other(
        TargetCapabilityFailure::new(message)
            .with_code(code)
            .with_route(plan.route_id.clone())
            .with_plan_digest(plan.plan_digest.clone()),
    )
}

fn enforce_carrier_capacity(
    plan: &ColumnConversionPlan,
    actual_bytes: usize,
    code: &str,
    message: &str,
) -> io::Result<()> {
    let Some(capacity) = plan
        .target
        .parameters
        .get("target_capacity_bytes")
        .and_then(|capacity| capacity.parse::<usize>().ok())
    else {
        return Err(plan_failure(
            plan,
            "target_capability.carrier_capacity_missing",
            "the carrier plan is missing a valid target capacity",
        ));
    };
    if actual_bytes > capacity {
        return Err(plan_failure(plan, code, message));
    }
    Ok(())
}

pub fn sql_for_version(
    target_version: &'static str,
    validated: &ValidatedTransaction,
) -> io::Result<SqlTransaction> {
    sql_for_version_with_keyless_insert(target_version, validated, false)
}

fn sql_for_version_with_keyless_insert(
    target_version: &'static str,
    validated: &ValidatedTransaction,
    allow_keyless_insert: bool,
) -> io::Result<SqlTransaction> {
    let transaction = validated.transaction();
    let mut statements = Vec::with_capacity(transaction.changes.len());
    for change in &transaction.changes {
        if target_version != "17"
            && change
                .before
                .iter()
                .chain(change.after.iter())
                .flatten()
                .any(|column| {
                    matches!(
                        column.datum,
                        Datum::Value(LogicalValue::TemporalInfinity {
                            kind: change_event::TemporalInfinityKind::CalendarInterval,
                            ..
                        })
                    )
                })
        {
            return Err(capability_failure(format!(
                "PostgreSQL {target_version} cannot store interval infinity natively"
            )));
        }
        ensure_supported_change_with_keyless_insert(change, allow_keyless_insert)?;
        if change.schema.eq_ignore_ascii_case("cdc") {
            return Err(capability_failure(
                "cdc schema is reserved for replication control data",
            ));
        }
        let rendered = render_change(change, None)?;
        let probe = render_probe(change, None)?;
        let verification = if allow_keyless_insert
            && change.operation == Operation::Insert
            && change.after.as_ref().is_some_and(|after| {
                after
                    .iter()
                    .all(|column| column.primary_key_ordinal.is_none())
            }) {
            // A native-only v0.4 INSERT may commit without a deterministic
            // readback locator, but its generated columns remain unverified.
            None
        } else {
            render_verification(change, None)?
        };
        statements.push(PlannedStatement {
            sql: rendered.sql,
            diagnostic_sql: rendered.diagnostic_sql,
            parameters: rendered.parameters,
            probe,
            verification,
            carrier_readbacks: Vec::new(),
        });
    }
    Ok(SqlTransaction {
        source_uuid: transaction.source.id.clone(),
        source_transaction_id: transaction.id.clone(),
        commit_cursor: transaction.commit_cursor.clone(),
        target_version,
        tables: transaction
            .changes
            .iter()
            .map(|change| (change.schema.clone(), change.table.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        statements,
        v04_outcome_summary: None,
    })
}

fn render_change(
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<RenderedStatement> {
    let table = qualified_table(&change.schema, &change.table);
    match change.operation {
        Operation::Insert => render_insert(&table, change, plans),
        Operation::Update => render_update(&table, change, plans),
        Operation::Delete => render_delete(&table, change, plans),
    }
}

fn column_plan<'a>(
    schema: &str,
    table: &str,
    column: &ColumnDatum,
    plans: Option<&'a [ColumnConversionPlan]>,
) -> Option<&'a ColumnConversionPlan> {
    let lineage = format!("catalog:{schema}.{table}.{}", column.name);
    plans?
        .iter()
        .find(|plan| plan.source_field.lineage_id == lineage)
}

fn render_insert(
    table: &str,
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<RenderedStatement> {
    let after = change
        .after
        .as_ref()
        .ok_or_else(|| capability_failure("INSERT ChangeEvent is missing its after image"))?;
    let columns = writable_columns(after);
    if columns.is_empty() {
        return Err(capability_failure("INSERT has no writable columns"));
    }
    let mut builder = StatementBuilder::default();
    let values = columns
        .iter()
        .map(|column| {
            builder.datum_with_plan(
                column,
                column_plan(&change.schema, &change.table, column, plans),
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    let parameters = builder.finish();
    Ok(RenderedStatement {
        sql: format!(
            "INSERT INTO {table} ({}) VALUES ({});",
            column_list(&columns),
            values
                .iter()
                .map(|value| value.sql.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        diagnostic_sql: format!(
            "INSERT INTO {table} ({}) VALUES ({});",
            column_list(&columns),
            values
                .iter()
                .map(|value| value.diagnostic_sql.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        parameters,
    })
}

fn render_update(
    table: &str,
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<RenderedStatement> {
    let before = change
        .before
        .as_ref()
        .ok_or_else(|| capability_failure("UPDATE ChangeEvent is missing its before image"))?;
    let after = change
        .after
        .as_ref()
        .ok_or_else(|| capability_failure("UPDATE ChangeEvent is missing its after image"))?;
    let columns = writable_columns(after);
    if columns.is_empty() {
        return Err(capability_failure(
            "UPDATE has no supplied writable columns",
        ));
    }
    let mut builder = StatementBuilder::default();
    let mut assignments = Vec::with_capacity(columns.len());
    let mut diagnostic_assignments = Vec::with_capacity(columns.len());
    for column in columns {
        let value = builder.datum_with_plan(
            column,
            column_plan(&change.schema, &change.table, column, plans),
        )?;
        assignments.push(format!(
            "{} = {}",
            quote_identifier(&column.name),
            value.sql
        ));
        diagnostic_assignments.push(format!(
            "{} = {}",
            quote_identifier(&column.name),
            value.diagnostic_sql
        ));
    }
    let (predicates, diagnostic_predicates) =
        key_predicates(&change.schema, &change.table, before, &mut builder, plans)?;
    let parameters = builder.finish();
    Ok(RenderedStatement {
        sql: format!(
            "UPDATE {table} SET {} WHERE {};",
            assignments.join(", "),
            predicates
        ),
        diagnostic_sql: format!(
            "UPDATE {table} SET {} WHERE {};",
            diagnostic_assignments.join(", "),
            diagnostic_predicates
        ),
        parameters,
    })
}

fn render_delete(
    table: &str,
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<RenderedStatement> {
    let before = change
        .before
        .as_ref()
        .ok_or_else(|| capability_failure("DELETE ChangeEvent is missing its before image"))?;
    let mut builder = StatementBuilder::default();
    let (predicates, diagnostic_predicates) =
        key_predicates(&change.schema, &change.table, before, &mut builder, plans)?;
    let parameters = builder.finish();
    Ok(RenderedStatement {
        sql: format!("DELETE FROM {table} WHERE {predicates};"),
        diagnostic_sql: format!("DELETE FROM {table} WHERE {diagnostic_predicates};"),
        parameters,
    })
}

fn render_probe(
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<Option<PreparedQuery>> {
    if matches!(change.operation, Operation::Insert) {
        return Ok(None);
    }
    let before = change
        .before
        .as_ref()
        .ok_or_else(|| capability_failure("row locator probe is missing its before image"))?;
    let mut builder = StatementBuilder::default();
    let (predicates, _) =
        key_predicates(&change.schema, &change.table, before, &mut builder, plans)?;
    Ok(Some(PreparedQuery {
        sql: format!(
            "SELECT 1 FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
            qualified_table(&change.schema, &change.table)
        ),
        parameters: builder.finish(),
    }))
}

fn key_predicates(
    schema: &str,
    table: &str,
    row: &[ColumnDatum],
    builder: &mut StatementBuilder,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<(String, String)> {
    let mut keys = row
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .collect::<Vec<_>>();
    keys.sort_by_key(|column| column.primary_key_ordinal);
    if keys.is_empty() {
        return Err(capability_failure(
            "table has no primary key; first PostgreSQL Sink version requires one",
        ));
    }
    let mut predicates = Vec::with_capacity(keys.len());
    let mut diagnostic_predicates = Vec::with_capacity(keys.len());
    for column in keys {
        let name = quote_identifier(&column.name);
        match &column.datum {
            Datum::Null => {
                predicates.push(format!("{name} IS NULL"));
                diagnostic_predicates.push(format!("{name} IS NULL"));
            }
            Datum::Unavailable | Datum::Unchanged => {
                return Err(capability_failure(
                    "cannot use an absent value as a row locator",
                ));
            }
            Datum::Value(_) => {
                let rendered =
                    builder.datum_with_plan(column, column_plan(schema, table, column, plans))?;
                predicates.push(format!("{name} = {}", rendered.sql));
                diagnostic_predicates.push(format!("{name} = {}", rendered.diagnostic_sql));
            }
            Datum::SourceRepresentationEnvelope(_) => {
                return Err(capability_failure(
                    "source representation envelopes cannot be used as a row locator",
                ));
            }
        }
    }
    Ok((
        predicates.join(" AND "),
        diagnostic_predicates.join(" AND "),
    ))
}

fn render_carrier_readbacks(
    change: &RowChange,
    plans: &[ColumnConversionPlan],
) -> io::Result<Vec<CarrierReadbackCheck>> {
    if change.operation == Operation::Delete {
        return Ok(Vec::new());
    }
    let after = change
        .after
        .as_deref()
        .ok_or_else(|| capability_failure("carrier read-back is missing its after image"))?;
    let before = change.before.as_deref().unwrap_or_default();
    let mut locator = after
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .map(|key| {
            if matches!(&key.datum, Datum::Unchanged | Datum::Unavailable) {
                before
                    .iter()
                    .find(|prior| {
                        prior.primary_key_ordinal == key.primary_key_ordinal
                            && prior.name == key.name
                    })
                    .cloned()
                    .ok_or_else(|| {
                        capability_failure(
                            "carrier read-back cannot resolve an unchanged row locator",
                        )
                    })
            } else {
                Ok(key.clone())
            }
        })
        .collect::<io::Result<Vec<_>>>()?;
    if locator.is_empty() {
        return Err(capability_failure(
            "carrier read-back requires a primary-key row locator",
        ));
    }
    locator.sort_by_key(|column| column.primary_key_ordinal);
    let mut readbacks = Vec::new();
    for column in after.iter().filter(|column| !column.generated) {
        let Some(plan) = column_plan(&change.schema, &change.table, column, Some(plans)) else {
            continue;
        };
        let kind = plan
            .target
            .parameters
            .get("conversion_kind")
            .map(String::as_str);
        let expected = match (&column.datum, kind) {
            (Datum::Value(value), Some("logical_value_json")) => {
                CarrierReadbackExpected::LogicalValue(value.clone())
            }
            (Datum::SourceRepresentationEnvelope(envelope), Some("source_representation")) => {
                change_event::validate_source_representation_envelope_against_plan(plan, envelope)
                    .map_err(io::Error::other)?;
                CarrierReadbackExpected::SourceRepresentation(
                    serde_json::to_vec(envelope).map_err(io::Error::other)?,
                )
            }
            (Datum::Null, Some("logical_value_json")) => {
                CarrierReadbackExpected::SqlNull { text: true }
            }
            (Datum::Null, Some("source_representation")) => {
                CarrierReadbackExpected::SqlNull { text: false }
            }
            (
                Datum::Unchanged | Datum::Unavailable,
                Some("logical_value_json" | "source_representation"),
            )
            | (_, None)
            | (_, Some(_)) => continue,
        };
        let mut builder = StatementBuilder::default();
        let (predicates, _) = key_predicates(
            &change.schema,
            &change.table,
            &locator,
            &mut builder,
            Some(plans),
        )?;
        let selected = if matches!(
            &expected,
            CarrierReadbackExpected::LogicalValue(_)
                | CarrierReadbackExpected::SqlNull { text: true }
        ) {
            format!("{}::text", quote_identifier(&column.name))
        } else {
            quote_identifier(&column.name)
        };
        readbacks.push(CarrierReadbackCheck {
            query: PreparedQuery {
                sql: format!(
                    "SELECT {selected} FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                    qualified_table(&change.schema, &change.table),
                ),
                parameters: builder.finish(),
            },
            column: column.name.clone(),
            expected,
        });
    }
    Ok(readbacks)
}

fn render_v04_carrier_readbacks(
    change: &RowChange,
    binding: &change_event::V04TargetNameBinding,
    recommendations: &BTreeMap<&str, V04RecommendedColumn>,
) -> io::Result<Vec<CarrierReadbackCheck>> {
    if change.operation == Operation::Delete {
        return Ok(Vec::new());
    }
    let after = change
        .after
        .as_deref()
        .ok_or_else(|| capability_failure("v0.4 carrier write is missing its after image"))?;
    let keys = after
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .cloned()
        .collect::<Vec<_>>();
    if keys.is_empty() {
        return Err(capability_failure(
            "v0.4 carrier read-back requires a native primary key",
        ));
    }
    let mut readbacks = Vec::new();
    for column in after.iter().filter(|column| !column.generated) {
        let Some(recommendation) = recommendations.get(column.name.as_str()) else {
            return Err(capability_failure(
                "v0.4 column has no target recommendation",
            ));
        };
        let expected = match (recommendation.representation, &column.datum) {
            ("COMMON_VALUE_CARRIER", Datum::Value(value)) => {
                CarrierReadbackExpected::LogicalValue(value.clone())
            }
            ("COMMON_VALUE_CARRIER", Datum::Null) => {
                CarrierReadbackExpected::SqlNull { text: true }
            }
            ("SOURCE_REPRESENTATION_CARRIER", Datum::SourceRepresentationEnvelope(envelope)) => {
                CarrierReadbackExpected::SourceRepresentation(
                    serde_json::to_vec(envelope).map_err(io::Error::other)?,
                )
            }
            ("SOURCE_REPRESENTATION_CARRIER", Datum::Null) => {
                CarrierReadbackExpected::SqlNull { text: false }
            }
            ("COMMON_VALUE_CARRIER" | "SOURCE_REPRESENTATION_CARRIER", Datum::Unchanged) => {
                continue;
            }
            ("NATIVE", Datum::Null) => CarrierReadbackExpected::NativeSqlNull,
            ("NATIVE", _) => continue,
            _ => {
                return Err(capability_failure(
                    "v0.4 carrier requires a complete matching value or NULL",
                ));
            }
        };
        let mut builder = StatementBuilder::default();
        let (predicates, _) = key_predicates(
            &binding.target_schema,
            &binding.target_table,
            &keys,
            &mut builder,
            None,
        )?;
        let selected = if matches!(
            &expected,
            CarrierReadbackExpected::LogicalValue(_)
                | CarrierReadbackExpected::SqlNull { text: true }
        ) {
            format!("{}::text", quote_identifier(&column.name))
        } else {
            quote_identifier(&column.name)
        };
        readbacks.push(CarrierReadbackCheck {
            query: PreparedQuery {
                sql: format!(
                    "SELECT {selected} FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                    qualified_table(&binding.target_schema, &binding.target_table),
                ),
                parameters: builder.finish(),
            },
            column: column.name.clone(),
            expected,
        });
    }
    Ok(readbacks)
}

fn render_verification(
    change: &RowChange,
    plans: Option<&[ColumnConversionPlan]>,
) -> io::Result<Option<PreparedQuery>> {
    if matches!(change.operation, Operation::Delete) {
        return Ok(None);
    }
    let after = change.after.as_ref().ok_or_else(|| {
        capability_failure("generated-column verification is missing its after image")
    })?;
    let generated = after
        .iter()
        .filter(|column| column.generated)
        .collect::<Vec<_>>();
    if generated.is_empty() {
        return Ok(None);
    }
    let mut builder = StatementBuilder::default();
    let (keys, _) = key_predicates(&change.schema, &change.table, after, &mut builder, plans)?;
    let mut predicates = vec![keys];
    for column in generated {
        let name = quote_identifier(&column.name);
        match &column.datum {
            Datum::Null => predicates.push(format!("{name} IS NULL")),
            Datum::Value(_) => {
                let value = builder.datum_with_plan(
                    column,
                    column_plan(&change.schema, &change.table, column, plans),
                )?;
                predicates.push(format!("{name} IS NOT DISTINCT FROM {}", value.sql));
            }
            Datum::Unavailable | Datum::Unchanged => {
                return Err(capability_failure(format!(
                    "generated column {} has no captured observation",
                    column.name
                )));
            }
            Datum::SourceRepresentationEnvelope(_) => {
                return Err(capability_failure(format!(
                    "generated column {} has no LogicalValue observation",
                    column.name
                )));
            }
        }
    }
    Ok(Some(PreparedQuery {
        sql: format!(
            "SELECT 1 FROM {} WHERE {} LIMIT 2 FOR UPDATE",
            qualified_table(&change.schema, &change.table),
            predicates.join(" AND ")
        ),
        parameters: builder.finish(),
    }))
}

fn writable_columns(row: &[ColumnDatum]) -> Vec<&ColumnDatum> {
    row.iter()
        .filter(|column| {
            !column.generated && !matches!(column.datum, Datum::Unavailable | Datum::Unchanged)
        })
        .collect()
}

fn column_list(columns: &[&ColumnDatum]) -> String {
    columns
        .iter()
        .map(|column| quote_identifier(&column.name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn ensure_supported_change_with_keyless_insert(
    change: &RowChange,
    allow_keyless_insert: bool,
) -> io::Result<()> {
    let require_primary_key = !allow_keyless_insert || change.operation != Operation::Insert;
    let identity = change
        .after
        .as_ref()
        .or(change.before.as_ref())
        .ok_or_else(|| capability_failure("row change image is missing"))?;
    ensure_supported_image_with_key_policy(identity, require_primary_key)?;
    if let Some(before) = &change.before {
        ensure_supported_image_with_key_policy(before, require_primary_key)?;
    }
    if let Some(after) = &change.after {
        ensure_supported_image_with_key_policy(after, require_primary_key)?;
    }
    Ok(())
}

fn ensure_supported_change_with_plans(
    change: &RowChange,
    plans: &[ColumnConversionPlan],
) -> io::Result<()> {
    let identity = change
        .after
        .as_ref()
        .or(change.before.as_ref())
        .ok_or_else(|| capability_failure("row change image is missing"))?;
    ensure_supported_image_with_plans(change, identity, plans)?;
    if let Some(before) = &change.before {
        ensure_supported_image_with_plans(change, before, plans)?;
    }
    if let Some(after) = &change.after {
        ensure_supported_image_with_plans(change, after, plans)?;
    }
    Ok(())
}

fn ensure_supported_image_with_plans(
    change: &RowChange,
    image: &[ColumnDatum],
    plans: &[ColumnConversionPlan],
) -> io::Result<()> {
    if image.is_empty() {
        return Err(capability_failure("row image has no columns"));
    }
    if !image
        .iter()
        .any(|column| column.primary_key_ordinal.is_some())
    {
        return Err(capability_failure("row has no primary key"));
    }
    for column in image {
        if column.generated && matches!(&column.datum, Datum::Unavailable | Datum::Unchanged) {
            return Err(capability_failure(format!(
                "generated column {} has no captured observation",
                column.name
            )));
        }
        let plan = column_plan(&change.schema, &change.table, column, Some(plans));
        let kind = plan.and_then(|plan| {
            plan.target
                .parameters
                .get("conversion_kind")
                .map(String::as_str)
        });
        match (&column.datum, kind) {
            (Datum::Value(_), Some("logical_value_json")) => {}
            (Datum::SourceRepresentationEnvelope(envelope), Some("source_representation")) => {
                change_event::validate_source_representation_envelope_against_plan(
                    plan.expect("conversion kind has a plan"),
                    envelope,
                )
                .map_err(io::Error::other)?;
            }
            (
                Datum::Null | Datum::Unchanged | Datum::Unavailable,
                Some("logical_value_json" | "source_representation"),
            ) => {}
            (Datum::SourceRepresentationEnvelope(_), _) => {
                return Err(capability_failure(format!(
                    "column {} has a Source Representation Envelope but no matching carrier plan",
                    column.name
                )));
            }
            (Datum::Value(value), _) => {
                let target_type = plan
                    .map(|plan| plan.target.native_type.as_str())
                    .unwrap_or(&column.native_type);
                parameter_for(value, target_type).map_err(|error| {
                    capability_failure(format!("column {}: {error}", column.name))
                })?;
            }
            (Datum::Null | Datum::Unchanged | Datum::Unavailable, _) => {}
        }
    }
    Ok(())
}

fn ensure_supported_image(image: &[ColumnDatum]) -> io::Result<()> {
    ensure_supported_image_with_key_policy(image, true)
}

fn ensure_supported_image_with_key_policy(
    image: &[ColumnDatum],
    require_primary_key: bool,
) -> io::Result<()> {
    if image.is_empty() {
        return Err(capability_failure("row image has no columns"));
    }
    if require_primary_key
        && !image
            .iter()
            .any(|column| column.primary_key_ordinal.is_some())
    {
        return Err(capability_failure("row has no primary key"));
    }
    for column in image {
        if column.generated && matches!(&column.datum, Datum::Unavailable | Datum::Unchanged) {
            return Err(capability_failure(format!(
                "generated column {} has no captured observation",
                column.name
            )));
        }
        if let Datum::Value(value) = &column.datum {
            parameter_for(value, &column.native_type)
                .map_err(|error| capability_failure(format!("column {}: {error}", column.name)))?;
        }
    }
    Ok(())
}

fn parameter_for(value: &LogicalValue, native_type: &str) -> io::Result<Parameter> {
    match value {
        LogicalValue::Boolean { value } => Ok(Parameter::Boolean(*value)),
        LogicalValue::Uuid { value } => Ok(Parameter::Uuid(value.clone())),
        LogicalValue::Integer { signed, value, .. } => {
            if *signed {
                value
                    .parse::<i64>()
                    .map(Parameter::Integer)
                    .map_err(|_| capability_failure("signed integer is outside PostgreSQL range"))
            } else {
                let integer = value
                    .parse::<u64>()
                    .map_err(|_| capability_failure("unsigned integer is invalid"))?;
                if native_type.eq_ignore_ascii_case("numeric")
                    || native_type.to_ascii_lowercase().starts_with("numeric(")
                {
                    Ok(Parameter::Numeric(value.clone()))
                } else if integer <= i64::MAX as u64 {
                    Ok(Parameter::Integer(integer as i64))
                } else {
                    Err(capability_failure(
                        "unsigned integer is outside the target PostgreSQL integer range",
                    ))
                }
            }
        }
        LogicalValue::Decimal { unscaled, scale } => Ok(Parameter::Numeric(
            render_decimal(unscaled, *scale).map_err(capability_failure)?,
        )),
        LogicalValue::Float { bits, ieee754_hex } => match bits {
            32 => Ok(Parameter::Float32(f32::from_bits(
                parse_hex_bits(ieee754_hex, 8)? as u32,
            ))),
            64 => Ok(Parameter::Float64(f64::from_bits(parse_hex_bits(
                ieee754_hex,
                16,
            )?))),
            _ => Err(capability_failure("unsupported floating point width")),
        },
        LogicalValue::Text {
            charset,
            bytes_base64url,
            ..
        } => {
            if !matches!(charset.to_ascii_lowercase().as_str(), "utf8" | "utf8mb4") {
                return Err(capability_failure(format!(
                    "text charset {charset} has no qualified PostgreSQL mapping"
                )));
            }
            let bytes = decode_bytes(bytes_base64url)?;
            let text = String::from_utf8(bytes)
                .map_err(|_| capability_failure("text value is not valid UTF-8"))?;
            Ok(Parameter::Text(text))
        }
        LogicalValue::Binary { bytes_base64url } => {
            Ok(Parameter::Binary(decode_bytes(bytes_base64url)?))
        }
        LogicalValue::CalendarInterval {
            months,
            days,
            microseconds,
        } if native_type.eq_ignore_ascii_case("interval") => Ok(Parameter::Interval(
            calendar_interval_text(*months, *days, *microseconds),
        )),
        LogicalValue::BitString {
            bytes_base64url,
            bit_length,
            bit_order,
            ..
        } => Ok(Parameter::Text(bit_string_text(
            &decode_bytes(bytes_base64url)?,
            *bit_length,
            *bit_order,
        )?)),
        LogicalValue::Date { year, month, day } => {
            Ok(Parameter::Date(postgres_date(*year, *month, *day)))
        }
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } => Ok(Parameter::Time(format!(
            "{hour:02}:{minute:02}:{second:02}.{microsecond:06}"
        ))),
        LogicalValue::OffsetTime {
            hour,
            minute,
            second,
            microsecond,
            offset_seconds,
        } => Ok(Parameter::TimeWithTimeZone(offset_time_text(
            *hour,
            *minute,
            *second,
            *microsecond,
            *offset_seconds,
        ))),
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } => Ok(Parameter::Timestamp(postgres_timestamp_text(
            (*year, *month, *day),
            (*hour, *minute, *second, *microsecond),
            "",
        ))),
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } => Ok(Parameter::Interval(format!(
            "{}{hours}:{minutes:02}:{seconds:02}.{microsecond:06}",
            if *negative { "-" } else { "" }
        ))),
        LogicalValue::Instant {
            unix_seconds,
            nanoseconds,
        } => {
            if !nanoseconds.is_multiple_of(1_000) {
                return Err(capability_failure(
                    "PostgreSQL 15 timestamp precision stops at microseconds",
                ));
            }
            let seconds = unix_seconds
                .parse::<i64>()
                .map_err(|_| capability_failure("instant seconds are outside PostgreSQL range"))?;
            if !(-210_866_803_200..9_224_318_016_000).contains(&seconds) {
                return Err(capability_failure(
                    "instant outside PostgreSQL timestamp range",
                ));
            }
            let day = seconds.div_euclid(86_400);
            let second_of_day = seconds.rem_euclid(86_400);
            let (year, month, day_of_month) = civil_from_days(day);
            Ok(Parameter::Timestamptz(postgres_timestamp_text(
                (year, month, day_of_month),
                (
                    (second_of_day / 3_600) as u8,
                    ((second_of_day % 3_600) / 60) as u8,
                    (second_of_day % 60) as u8,
                    nanoseconds / 1_000,
                ),
                "+00",
            )))
        }
        LogicalValue::TemporalInfinity { kind, negative } => {
            let infinity = temporal_infinity_text(*negative);
            match kind {
                change_event::TemporalInfinityKind::Date
                    if native_type.eq_ignore_ascii_case("date") =>
                {
                    Ok(Parameter::Date(infinity))
                }
                change_event::TemporalInfinityKind::LocalDatetime
                    if postgres_timestamp_type_matches(native_type, false) =>
                {
                    Ok(Parameter::Timestamp(infinity))
                }
                change_event::TemporalInfinityKind::Instant
                    if postgres_timestamp_type_matches(native_type, true) =>
                {
                    Ok(Parameter::Timestamptz(infinity))
                }
                change_event::TemporalInfinityKind::CalendarInterval
                    if native_type.eq_ignore_ascii_case("interval") =>
                {
                    Ok(Parameter::Interval(infinity))
                }
                _ => Err(capability_failure(format!(
                    "PostgreSQL has no qualified target representation for {kind:?} infinity in {native_type}"
                ))),
            }
        }
        LogicalValue::Year { value } => Ok(Parameter::Integer(i64::from(*value))),
        LogicalValue::Enum { label } => Ok(Parameter::Text(label.clone())),
        LogicalValue::Set { members } => Ok(Parameter::Structured(array_literal(members.clone()))),
        LogicalValue::Spatial {
            format,
            bytes_base64url,
            srid,
            ..
        } => {
            if postgis_native_kind(native_type).is_none() {
                return Err(capability_failure(
                    "spatial values require a qualified PostGIS geometry/geography target",
                ));
            }
            Ok(Parameter::Spatial {
                bytes: decode_bytes(bytes_base64url)?,
                srid: *srid,
                format: *format,
            })
        }
        LogicalValue::Array { .. }
        | LogicalValue::ArrayWithMetadata { .. }
        | LogicalValue::Struct { .. }
        | LogicalValue::Range { .. }
        | LogicalValue::MultiRange { .. }
        | LogicalValue::Network { .. }
        | LogicalValue::Xml { .. }
        | LogicalValue::Domain { .. } => Ok(Parameter::Structured(structured_text(value)?)),
        LogicalValue::Raw { carrier } => Ok(Parameter::CustomBinary(
            carrier.raw_bytes().map_err(capability_failure)?,
        )),
        LogicalValue::Map { .. }
        | LogicalValue::Null
        | LogicalValue::InvalidTemporal { .. }
        | LogicalValue::CalendarInterval { .. } => Err(capability_failure(
            "PostgreSQL has no qualified target representation for this value",
        )),
        LogicalValue::Json { value } => Ok(Parameter::Json(
            render_json(value).map_err(capability_failure)?,
        )),
    }
}

fn parameter_expression(
    index: usize,
    parameter: &Parameter,
    native_type: &str,
) -> io::Result<String> {
    let placeholder = format!("{}{}", "$", index);
    Ok(match parameter {
        Parameter::Numeric(_) => format!("CAST({placeholder} AS numeric)"),
        Parameter::Date(_) => format!("CAST({placeholder} AS date)"),
        Parameter::Time(_) => format!("CAST({placeholder} AS time)"),
        Parameter::TimeWithTimeZone(_) => format!(
            "CAST({placeholder} AS {})",
            safe_target_type(native_type, "time with time zone")?
        ),
        Parameter::Timestamp(_) => format!("CAST({placeholder} AS timestamp)"),
        Parameter::Timestamptz(_) => format!("CAST({placeholder} AS timestamptz)"),
        Parameter::Interval(_) => format!("CAST({placeholder} AS interval)"),
        Parameter::Uuid(_) => format!("CAST({placeholder} AS uuid)"),
        Parameter::Json(_) => format!("CAST({placeholder} AS jsonb)"),
        Parameter::Structured(_) => format!(
            "CAST({placeholder} AS {})",
            safe_target_type(native_type, "text")?
        ),
        Parameter::CustomBinary(_) => format!(
            "CAST({placeholder} AS {})",
            safe_target_type(native_type, "bytea")?
        ),
        Parameter::Spatial { srid, format, .. } => {
            let target = postgis_native_kind(native_type).ok_or_else(|| {
                capability_failure(
                    "spatial values require a qualified PostGIS geometry/geography target",
                )
            })?;
            let function = if matches!(format, change_event::SpatialFormat::Ewkb) {
                "ST_GeomFromEWKB"
            } else {
                "ST_GeomFromWKB"
            };
            let expression = if matches!(format, change_event::SpatialFormat::Ewkb) {
                format!("{function}({placeholder})")
            } else {
                let srid = srid.ok_or_else(|| {
                    capability_failure("WKB spatial values require an explicit SRID")
                })?;
                format!("{function}({placeholder}, {srid})")
            };
            if target == PostgisKind::Geography {
                format!("{expression}::geography")
            } else {
                expression
            }
        }
        Parameter::Integer(_)
        | Parameter::Float32(_)
        | Parameter::Float64(_)
        | Parameter::Boolean(_)
        | Parameter::Text(_)
        | Parameter::Binary(_) => placeholder,
    })
}

fn temporal_infinity_text(negative: bool) -> String {
    if negative {
        "-infinity".into()
    } else {
        "infinity".into()
    }
}

fn postgres_timestamp_type_matches(native_type: &str, with_time_zone: bool) -> bool {
    let native_type = native_type.trim().to_ascii_lowercase();
    let (timestamp_type, target_has_time_zone) =
        if let Some(timestamp_type) = native_type.strip_suffix(" with time zone") {
            (timestamp_type, true)
        } else if let Some(timestamp_type) = native_type.strip_suffix(" without time zone") {
            (timestamp_type, false)
        } else if native_type == "timestamptz" {
            ("timestamp", true)
        } else if native_type == "timestamp" {
            ("timestamp", false)
        } else {
            return false;
        };
    if target_has_time_zone != with_time_zone {
        return false;
    }
    timestamp_type == "timestamp"
        || timestamp_type
            .strip_prefix("timestamp(")
            .and_then(|precision| precision.strip_suffix(')'))
            .and_then(|precision| precision.parse::<u8>().ok())
            .is_some_and(|precision| precision <= 6)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PostgisKind {
    Geometry,
    Geography,
}

fn postgis_native_kind(native_type: &str) -> Option<PostgisKind> {
    let native_type = native_type.trim();
    let mut quoted = false;
    let mut type_end = native_type.len();
    let mut last_dot = None;
    for (index, character) in native_type.char_indices() {
        match character {
            '"' => quoted = !quoted,
            '(' if !quoted => {
                type_end = index;
                break;
            }
            '.' if !quoted => last_dot = Some(index),
            _ => {}
        }
    }
    if quoted {
        return None;
    }
    let name = native_type[last_dot.map_or(0, |index| index + 1)..type_end].trim();
    let normalized = if let Some(quoted) = name
        .strip_prefix('"')
        .and_then(|name| name.strip_suffix('"'))
    {
        // Quoted PostgreSQL identifiers are case-sensitive.
        quoted
    } else {
        if name.contains('"') {
            return None;
        }
        return match name.to_ascii_lowercase().as_str() {
            "geometry" => Some(PostgisKind::Geometry),
            "geography" => Some(PostgisKind::Geography),
            _ => None,
        };
    };
    match normalized {
        "geometry" => Some(PostgisKind::Geometry),
        "geography" => Some(PostgisKind::Geography),
        _ => None,
    }
}

fn postgis_target_kind(
    native_type: &str,
    type_schema: &str,
    extension_schema: Option<&str>,
) -> Option<PostgisKind> {
    (extension_schema == Some(type_schema))
        .then(|| postgis_native_kind(native_type))
        .flatten()
}

fn safe_target_type(native_type: &str, fallback: &str) -> io::Result<String> {
    let candidate = if native_type.trim().is_empty()
        || matches!(
            native_type.trim().to_ascii_lowercase().as_str(),
            "user-defined" | "set"
        ) {
        fallback
    } else {
        native_type.trim()
    };
    let mut quoted = false;
    let bytes = candidate.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'"' {
            if quoted && bytes.get(index + 1) == Some(&b'"') {
                index += 2;
                continue;
            }
            quoted = !quoted;
        } else if !bytes[index].is_ascii_alphanumeric() && !b"_.$[](), \"".contains(&bytes[index]) {
            return Err(capability_failure(
                "target type is not a safe PostgreSQL type name",
            ));
        }
        index += 1;
    }
    if candidate.is_empty()
        || quoted
        || candidate.contains(';')
        || candidate.contains("--")
        || candidate.contains("/*")
    {
        return Err(capability_failure(
            "target type is not a safe PostgreSQL type name",
        ));
    }
    Ok(candidate.to_owned())
}

fn network_input(address: &str, prefix_length: Option<u8>) -> String {
    match prefix_length {
        Some(prefix) => format!("{address}/{prefix}"),
        None => address.to_owned(),
    }
}

fn structured_text(value: &LogicalValue) -> io::Result<String> {
    match value {
        LogicalValue::Set { members } => Ok(array_literal(members.clone())),
        LogicalValue::Array { elements } => Ok(array_literal(
            elements
                .iter()
                .map(value_input)
                .collect::<io::Result<Vec<_>>>()?,
        )),
        LogicalValue::ArrayWithMetadata {
            elements,
            dimensions,
            lower_bounds,
            dimension_lengths,
        } => {
            if *dimensions == 0 {
                if !elements.is_empty() || !lower_bounds.is_empty() || !dimension_lengths.is_empty()
                {
                    return Err(capability_failure("zero-dimensional arrays must be empty"));
                }
                return Ok("{}".into());
            }
            if usize::from(*dimensions) != lower_bounds.len()
                || usize::from(*dimensions) != dimension_lengths.len()
            {
                return Err(capability_failure(
                    "array dimensions, lower bounds, and lengths do not agree",
                ));
            }
            let mut element_index = 0;
            let values =
                array_literal_with_shape(elements, dimension_lengths, 0, &mut element_index)?;
            if element_index != elements.len() {
                return Err(capability_failure(
                    "array dimension lengths do not match the flattened element count",
                ));
            }
            let mut bounds = String::new();
            for (lower, length) in lower_bounds.iter().zip(dimension_lengths) {
                let length = i32::try_from(*length).map_err(|_| {
                    capability_failure("array dimension length exceeds PostgreSQL limits")
                })?;
                let upper = lower
                    .checked_add(length - 1)
                    .ok_or_else(|| capability_failure("array bound exceeds PostgreSQL limits"))?;
                bounds.push_str(&format!("[{lower}:{upper}]"));
            }
            Ok(format!("{bounds}={values}"))
        }
        LogicalValue::Struct { fields } => Ok(format!(
            "({})",
            fields
                .iter()
                .map(|field| value_input(&field.value).map(|value| composite_item(&value)))
                .collect::<io::Result<Vec<_>>>()?
                .join(",")
        )),
        LogicalValue::Range {
            empty,
            lower,
            upper,
            lower_inclusive,
            upper_inclusive,
        } => {
            if *empty {
                Ok("empty".into())
            } else {
                Ok(format!(
                    "{}{},{}{}",
                    if *lower_inclusive { '[' } else { '(' },
                    lower
                        .as_deref()
                        .map(value_input)
                        .transpose()?
                        .unwrap_or_default(),
                    upper
                        .as_deref()
                        .map(value_input)
                        .transpose()?
                        .unwrap_or_default(),
                    if *upper_inclusive { ']' } else { ')' },
                ))
            }
        }
        LogicalValue::MultiRange { ranges } => Ok(format!(
            "{{{}}}",
            ranges
                .iter()
                .map(structured_text)
                .collect::<io::Result<Vec<_>>>()?
                .join(",")
        )),
        LogicalValue::Network {
            address,
            prefix_length,
            ..
        } => Ok(network_input(address, *prefix_length)),
        LogicalValue::Xml {
            bytes_base64url, ..
        } => {
            let bytes = decode_bytes(bytes_base64url)?;
            String::from_utf8(bytes).map_err(|_| capability_failure("XML value is not valid UTF-8"))
        }
        LogicalValue::Domain { value } => structured_text(value),
        _ => value_input(value),
    }
}

fn value_input(value: &LogicalValue) -> io::Result<String> {
    match value {
        LogicalValue::Null => Ok("NULL".into()),
        LogicalValue::Boolean { value } => Ok(value.to_string()),
        LogicalValue::Uuid { value } | LogicalValue::Enum { label: value } => Ok(value.clone()),
        LogicalValue::Network {
            address,
            prefix_length,
            ..
        } => Ok(network_input(address, *prefix_length)),
        LogicalValue::Integer { value, .. } => Ok(value.clone()),
        LogicalValue::Decimal { unscaled, scale } => render_decimal(unscaled, *scale),
        LogicalValue::Float { bits, ieee754_hex } => render_float(*bits, ieee754_hex),
        LogicalValue::Text {
            charset,
            bytes_base64url,
            ..
        } => {
            if !matches!(charset.to_ascii_lowercase().as_str(), "utf8" | "utf8mb4") {
                return Err(capability_failure("structured text value is not UTF-8"));
            }
            String::from_utf8(decode_bytes(bytes_base64url)?)
                .map_err(|_| capability_failure("structured text value is not valid UTF-8"))
        }
        LogicalValue::Binary { bytes_base64url } => Ok(hex(&decode_bytes(bytes_base64url)?)),
        LogicalValue::BitString {
            bytes_base64url,
            bit_length,
            bit_order,
            ..
        } => bit_string_text(&decode_bytes(bytes_base64url)?, *bit_length, *bit_order),
        LogicalValue::Date { year, month, day } => Ok(postgres_date(*year, *month, *day)),
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } => Ok(format!(
            "{hour:02}:{minute:02}:{second:02}.{microsecond:06}"
        )),
        LogicalValue::OffsetTime {
            hour,
            minute,
            second,
            microsecond,
            offset_seconds,
        } => Ok(offset_time_text(
            *hour,
            *minute,
            *second,
            *microsecond,
            *offset_seconds,
        )),
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } => Ok(format!(
            "{} {hour:02}:{minute:02}:{second:02}.{microsecond:06}",
            postgres_date(*year, *month, *day)
        )),
        LogicalValue::TemporalInfinity {
            kind:
                change_event::TemporalInfinityKind::Date
                | change_event::TemporalInfinityKind::LocalDatetime
                | change_event::TemporalInfinityKind::Instant
                | change_event::TemporalInfinityKind::CalendarInterval,
            negative,
        } => Ok(temporal_infinity_text(*negative)),
        LogicalValue::Array { .. }
        | LogicalValue::ArrayWithMetadata { .. }
        | LogicalValue::Struct { .. }
        | LogicalValue::Range { .. }
        | LogicalValue::MultiRange { .. }
        | LogicalValue::Set { .. }
        | LogicalValue::Domain { .. }
        | LogicalValue::Xml { .. } => structured_text(value),
        LogicalValue::Json { value } => render_json(value),
        LogicalValue::Raw { carrier } => {
            Ok(hex(&carrier.raw_bytes().map_err(capability_failure)?))
        }
        LogicalValue::Spatial {
            bytes_base64url, ..
        } => Ok(hex(&decode_bytes(bytes_base64url)?)),
        LogicalValue::Duration { .. }
        | LogicalValue::CalendarInterval { .. }
        | LogicalValue::Instant { .. }
        | LogicalValue::Map { .. }
        | LogicalValue::InvalidTemporal { .. } => Err(capability_failure(
            "value cannot be represented inside a PostgreSQL structured literal",
        )),
        LogicalValue::Year { value } => Ok(value.to_string()),
    }
}

fn array_literal(values: Vec<String>) -> String {
    format!(
        "{{{}}}",
        values
            .into_iter()
            .map(|value| {
                if value.starts_with('{') || value == "NULL" {
                    value
                } else {
                    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn array_literal_with_shape(
    elements: &[LogicalValue],
    lengths: &[u64],
    dimension: usize,
    element_index: &mut usize,
) -> io::Result<String> {
    if dimension == lengths.len() {
        let element = elements
            .get(*element_index)
            .ok_or_else(|| capability_failure("array shape exceeds its flattened values"))?;
        *element_index += 1;
        let value = value_input(element)?;
        return Ok(if value.starts_with('{') || value == "NULL" {
            value
        } else {
            format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
        });
    }
    let length = usize::try_from(lengths[dimension])
        .map_err(|_| capability_failure("array dimension length exceeds addressable memory"))?;
    let mut children = Vec::with_capacity(length);
    for _ in 0..length {
        children.push(array_literal_with_shape(
            elements,
            lengths,
            dimension + 1,
            element_index,
        )?);
    }
    Ok(format!("{{{}}}", children.join(",")))
}

fn composite_item(value: &str) -> String {
    if value.is_empty() || value == "NULL" {
        "\"\"".into()
    } else {
        format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

fn parse_hex_bits(value: &str, width: usize) -> io::Result<u64> {
    if value.len() != width || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(capability_failure("invalid IEEE-754 bit pattern"));
    }
    u64::from_str_radix(value, 16).map_err(|_| capability_failure("invalid IEEE-754 bit pattern"))
}

fn decode_bytes(value: &str) -> io::Result<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|error| capability_failure(format!("invalid base64url bytes: {error}")))
}

fn render_decimal(unscaled: &str, scale: i32) -> io::Result<String> {
    if matches!(unscaled, "NaN" | "Infinity" | "-Infinity") {
        return if scale == 0 {
            Ok(unscaled.into())
        } else {
            Err(capability_failure(
                "special numeric values must have scale zero",
            ))
        };
    }
    let negative = unscaled.starts_with('-');
    let digits = unscaled.strip_prefix(['-', '+']).unwrap_or(unscaled);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(capability_failure("invalid decimal"));
    }
    if scale > 16_383 {
        return Err(capability_failure(
            "numeric scale exceeds the PostgreSQL value limit",
        ));
    }
    if scale < 0 {
        let zeros = usize::try_from(scale.unsigned_abs())
            .map_err(|_| capability_failure("numeric scale is too large"))?;
        if digits.len().saturating_add(zeros) > 131_072 {
            return Err(capability_failure(
                "numeric integer precision exceeds the PostgreSQL value limit",
            ));
        }
        return Ok(format!(
            "{}{}{}",
            if negative { "-" } else { "" },
            digits,
            "0".repeat(zeros)
        ));
    }
    let scale = usize::try_from(scale)
        .map_err(|_| capability_failure("numeric scale is outside the PostgreSQL range"))?;
    if digits.len().saturating_sub(scale) > 131_072 {
        return Err(capability_failure(
            "numeric integer precision exceeds the PostgreSQL value limit",
        ));
    }
    let magnitude = if scale == 0 {
        digits.to_owned()
    } else if digits.len() > scale {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    };
    Ok(format!("{}{}", if negative { "-" } else { "" }, magnitude))
}

fn postgres_date(year: i32, month: u8, day: u8) -> String {
    if year <= 0 {
        format!("{:04}-{month:02}-{day:02} BC", 1_i64 - i64::from(year))
    } else {
        format!("{year:04}-{month:02}-{day:02}")
    }
}

fn postgres_timestamp_text(date: (i32, u8, u8), time: (u8, u8, u8, u32), zone: &str) -> String {
    let (year, month, day) = date;
    let (hour, minute, second, microsecond) = time;
    let date = postgres_date(year, month, day);
    let (date, era) = date
        .strip_suffix(" BC")
        .map_or((date.as_str(), ""), |date| (date, " BC"));
    format!("{date} {hour:02}:{minute:02}:{second:02}.{microsecond:06}{zone}{era}")
}

fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let days = days + 719_468;
    let era = if days >= 0 {
        days / 146_097
    } else {
        (days - 146_096) / 146_097
    };
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_part = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_part + 2) / 5 + 1;
    let month = month_part + if month_part < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    (year as i32, month as u8, day as u8)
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

fn offset_time_text(
    hour: u8,
    minute: u8,
    second: u8,
    microsecond: u32,
    offset_seconds: i32,
) -> String {
    let offset = offset_seconds.unsigned_abs();
    format!(
        "{hour:02}:{minute:02}:{second:02}.{microsecond:06}{}{hours:02}:{minutes:02}:{seconds:02}",
        if offset_seconds < 0 { '-' } else { '+' },
        hours = offset / 3_600,
        minutes = (offset % 3_600) / 60,
        seconds = offset % 60,
    )
}

fn render_logical_value(value: &LogicalValue) -> io::Result<String> {
    match value {
        LogicalValue::Boolean { value } => Ok(if *value { "TRUE" } else { "FALSE" }.into()),
        LogicalValue::Uuid { value } => Ok(format!("UUID {}", quote_literal(value))),
        LogicalValue::Integer { value, .. } => Ok(value.clone()),
        LogicalValue::Decimal { unscaled, scale } => render_decimal(unscaled, *scale),
        LogicalValue::Float { bits, ieee754_hex } => render_float(*bits, ieee754_hex),
        LogicalValue::Text {
            charset,
            bytes_base64url,
            ..
        } if charset.eq_ignore_ascii_case("utf8") || charset.eq_ignore_ascii_case("utf8mb4") => {
            let bytes = URL_SAFE_NO_PAD
                .decode(bytes_base64url)
                .map_err(capability_failure)?;
            Ok(format!(
                "convert_from(decode('{}', 'hex'), 'UTF8')",
                hex(&bytes)
            ))
        }
        LogicalValue::Text { charset, .. } => Err(capability_failure(format!(
            "PostgreSQL 15 Sink has no qualified text conversion for charset {charset}"
        ))),
        LogicalValue::Binary { bytes_base64url } => {
            let bytes = URL_SAFE_NO_PAD
                .decode(bytes_base64url)
                .map_err(capability_failure)?;
            Ok(format!("decode('{}', 'hex')", hex(&bytes)))
        }
        LogicalValue::BitString {
            bytes_base64url,
            bit_length,
            bit_order,
            ..
        } => Ok(format!(
            "B'{}'",
            bit_string_text(
                &URL_SAFE_NO_PAD
                    .decode(bytes_base64url)
                    .map_err(capability_failure)?,
                *bit_length,
                *bit_order,
            )?
        )),
        LogicalValue::Date { year, month, day } => {
            Ok(format!("DATE '{}'", postgres_date(*year, *month, *day)))
        }
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } => Ok(format!(
            "TIME '{hour:02}:{minute:02}:{second:02}.{microsecond:06}'"
        )),
        LogicalValue::OffsetTime {
            hour,
            minute,
            second,
            microsecond,
            offset_seconds,
        } => Ok(format!(
            "TIME WITH TIME ZONE {}",
            quote_literal(&offset_time_text(
                *hour,
                *minute,
                *second,
                *microsecond,
                *offset_seconds,
            ))
        )),
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } => Ok(format!(
            "TIMESTAMP '{} {hour:02}:{minute:02}:{second:02}.{microsecond:06}'",
            postgres_date(*year, *month, *day)
        )),
        LogicalValue::TemporalInfinity { kind, negative } => {
            let keyword = match kind {
                change_event::TemporalInfinityKind::Date => "DATE",
                change_event::TemporalInfinityKind::LocalDatetime => "TIMESTAMP",
                change_event::TemporalInfinityKind::Instant => "TIMESTAMPTZ",
                change_event::TemporalInfinityKind::CalendarInterval => "INTERVAL",
            };
            Ok(format!("{keyword} '{}'", temporal_infinity_text(*negative)))
        }
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } => Ok(format!(
            "({}({hours} * INTERVAL '1 hour' + {minutes} * INTERVAL '1 minute' + {seconds} * INTERVAL '1 second' + {microsecond} * INTERVAL '1 microsecond'))",
            if *negative { "-1 * " } else { "" }
        )),
        LogicalValue::CalendarInterval {
            months,
            days,
            microseconds,
        } => Ok(format!(
            "INTERVAL {}",
            quote_literal(&calendar_interval_text(*months, *days, *microseconds))
        )),
        LogicalValue::Instant {
            unix_seconds,
            nanoseconds,
        } => {
            if nanoseconds % 1_000 != 0 {
                return Err(capability_failure(
                    "PostgreSQL 15 timestamp precision stops at microseconds",
                ));
            }
            Ok(format!(
                "(TIMESTAMPTZ 'epoch' + {unix_seconds} * INTERVAL '1 second' + {} * INTERVAL '1 microsecond')",
                nanoseconds / 1_000
            ))
        }
        LogicalValue::Year { value } => Ok(value.to_string()),
        LogicalValue::Enum { label } => Ok(quote_literal(label)),
        LogicalValue::Set { .. }
        | LogicalValue::Array { .. }
        | LogicalValue::ArrayWithMetadata { .. }
        | LogicalValue::Struct { .. }
        | LogicalValue::Range { .. }
        | LogicalValue::MultiRange { .. }
        | LogicalValue::Network { .. }
        | LogicalValue::Xml { .. }
        | LogicalValue::Domain { .. } => Ok(quote_literal(&structured_text(value)?)),
        LogicalValue::Spatial {
            bytes_base64url,
            format,
            srid,
            ..
        } => {
            let bytes = hex(&decode_bytes(bytes_base64url)?);
            if matches!(format, change_event::SpatialFormat::Ewkb) {
                Ok(format!("ST_GeomFromEWKB(decode('{bytes}', 'hex'))"))
            } else {
                let srid =
                    srid.ok_or_else(|| capability_failure("WKB spatial value has no SRID"))?;
                Ok(format!("ST_GeomFromWKB(decode('{bytes}', 'hex'), {srid})"))
            }
        }
        LogicalValue::Raw { carrier } => Ok(format!(
            "decode('{}', 'hex')",
            hex(&carrier.raw_bytes().map_err(capability_failure)?)
        )),
        LogicalValue::Map { .. } | LogicalValue::Null | LogicalValue::InvalidTemporal { .. } => {
            Err(capability_failure(
                "PostgreSQL 15 has no qualified SQL rendering for this structured value",
            ))
        }
        LogicalValue::Json { value } => {
            Ok(format!("{}::jsonb", quote_literal(&render_json(value)?)))
        }
    }
}

fn bit_string_text(bytes: &[u8], bit_length: u64, bit_order: BitOrder) -> io::Result<String> {
    let bit_length = usize::try_from(bit_length)
        .map_err(|_| capability_failure("bit string length is too large"))?;
    if bit_length == 0 || bit_length > bytes.len().saturating_mul(8) {
        return Err(capability_failure(
            "bit string length exceeds its raw byte payload",
        ));
    }
    let mut text = String::with_capacity(bit_length);
    for position in 0..bit_length {
        let byte = bytes[position / 8];
        let offset = position % 8;
        let mask = match bit_order {
            BitOrder::MsbFirst => 1_u8 << (7 - offset),
            BitOrder::LsbFirst => 1_u8 << offset,
        };
        text.push(if byte & mask == 0 { '0' } else { '1' });
    }
    Ok(text)
}

fn render_float(bits: u8, hexadecimal: &str) -> io::Result<String> {
    match bits {
        32 => {
            let raw = u32::from_str_radix(hexadecimal, 16).map_err(capability_failure)?;
            let value = f32::from_bits(raw);
            if value == 0.0 && value.is_sign_negative() {
                Ok("-0.0".into())
            } else {
                render_float_text(value.to_string())
            }
        }
        64 => {
            let raw = u64::from_str_radix(hexadecimal, 16).map_err(capability_failure)?;
            let value = f64::from_bits(raw);
            if value == 0.0 && value.is_sign_negative() {
                Ok("-0.0".into())
            } else {
                render_float_text(value.to_string())
            }
        }
        _ => Err(capability_failure("unsupported floating point width")),
    }
}

fn render_float_text(value: String) -> io::Result<String> {
    match value.as_str() {
        "NaN" => Ok("'NaN'".into()),
        "inf" => Ok("'Infinity'".into()),
        "-inf" => Ok("'-Infinity'".into()),
        _ => Ok(value),
    }
}

fn calendar_interval_text(months: i32, days: i32, microseconds: i64) -> String {
    format!("{months} months {days} days {microseconds} microseconds")
}

fn render_json(value: &JsonValue) -> io::Result<String> {
    match value {
        JsonValue::Null => Ok("null".into()),
        JsonValue::Boolean(value) => Ok(value.to_string()),
        JsonValue::String(value) => serde_json::to_string(value).map_err(capability_failure),
        JsonValue::SignedInteger(value) | JsonValue::UnsignedInteger(value) => Ok(value.clone()),
        JsonValue::DoubleBits(value) => {
            let rendered = render_float(64, value)?;
            if rendered.starts_with('\'') {
                return Err(capability_failure(
                    "JSON does not support non-finite numbers",
                ));
            }
            Ok(rendered)
        }
        JsonValue::Decimal { unscaled, scale } => render_decimal(
            unscaled,
            i32::try_from(*scale)
                .map_err(|_| capability_failure("JSON numeric scale is too large"))?,
        ),
        JsonValue::Array(values) => values
            .iter()
            .map(render_json)
            .collect::<io::Result<Vec<_>>>()
            .map(|values| format!("[{}]", values.join(","))),
        JsonValue::Object(entries) => entries
            .iter()
            .map(render_json_entry)
            .collect::<io::Result<Vec<_>>>()
            .map(|entries| format!("{{{}}}", entries.join(","))),
    }
}

fn render_json_entry(entry: &JsonEntry) -> io::Result<String> {
    Ok(format!(
        "{}:{}",
        serde_json::to_string(&entry.key).map_err(capability_failure)?,
        render_json(&entry.value)?
    ))
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02X}")).collect()
}

fn capability_failure(message: impl std::fmt::Display) -> io::Error {
    io::Error::other(TargetCapabilityFailure::new(format!(
        "Target Capability Failure: {message}"
    )))
}

fn qualify_v04_locator_index(
    definition: &change_event::V04TableDefinition,
    probes: &[TargetCapabilityProbe],
) -> io::Result<()> {
    let mut locator_columns = definition
        .columns
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if locator_columns.is_empty() {
        return Err(capability_failure(
            "carrier readback requires a target unique index for the source primary-key locator",
        ));
    }
    locator_columns.sort();
    let required_index = format!(
        "unique_columns:{}",
        serde_json::to_string(&locator_columns).map_err(io::Error::other)?
    );
    for column in &locator_columns {
        let probe = probes
            .iter()
            .find(|probe| probe.column == *column)
            .ok_or_else(|| capability_failure("target primary-key locator probe is missing"))?;
        if !probe.column_metadata.indexes.contains(&required_index) {
            return Err(capability_failure(format!(
                "carrier readback requires a full-column target unique index over source primary-key locator [{}]",
                locator_columns.join(", ")
            )));
        }
    }
    Ok(())
}

fn sanitize_comment(value: &str) -> String {
    value.replace(['\r', '\n'], " ")
}

#[derive(Clone)]
pub struct TargetConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
}

impl std::fmt::Debug for TargetConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TargetConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

impl TargetConfig {
    pub fn new(
        host: impl Into<String>,
        database: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port: 5432,
            database: database.into(),
            user: user.into(),
            password: password.into(),
        }
    }

    pub const fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }
}

#[derive(Debug)]
struct CommitUnknown(String);

impl std::fmt::Display for CommitUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "COMMIT acknowledgement unavailable: {}", self.0)
    }
}

impl std::error::Error for CommitUnknown {}

/// A failed COMMIT acknowledgement must never be blindly retried.
pub fn commit_outcome_unknown(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|cause| cause.is::<CommitUnknown>())
}

/// PostgreSQL SQLSTATEs 40001 (serialization failure), 40P01 (deadlock) and
/// 55P03 (lock not available) are transaction-local failures. The complete
/// source transaction can be replayed after the failed transaction is gone.
pub fn classify_apply_error(error: &io::Error) -> change_event::TargetApplyErrorKind {
    if commit_outcome_unknown(error) {
        return change_event::TargetApplyErrorKind::CommitUnknown;
    }
    if error
        .get_ref()
        .is_some_and(|cause| cause.is::<TargetCapabilityFailure>())
    {
        return change_event::TargetApplyErrorKind::Capability;
    }
    if let Some(cause) = error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<sqlx::Error>())
    {
        if let sqlx::Error::Database(database) = cause {
            let code = database.code();
            if matches!(code.as_deref(), Some("40001" | "40P01" | "55P03")) {
                return change_event::TargetApplyErrorKind::LockTimeout;
            }
            if code.as_deref().is_some_and(|code| code.starts_with("23")) {
                return change_event::TargetApplyErrorKind::Constraint;
            }
            return change_event::TargetApplyErrorKind::Sql;
        }
        return change_event::TargetApplyErrorKind::Connection;
    }
    match error.kind() {
        io::ErrorKind::TimedOut
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::BrokenPipe
        | io::ErrorKind::UnexpectedEof => change_event::TargetApplyErrorKind::Connection,
        _ => change_event::TargetApplyErrorKind::Sql,
    }
}

pub(crate) fn commit_error(error: sqlx::Error) -> io::Error {
    if matches!(&error, sqlx::Error::Database(_)) {
        io::Error::other(error)
    } else {
        io::Error::other(CommitUnknown(error.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyResult {
    pub source_transaction_id: String,
    pub statements_executed: usize,
}

pub async fn execute(config: &TargetConfig, plan: &SqlTransaction) -> io::Result<ApplyResult> {
    execute_for_version(config, plan).await
}

pub async fn execute_for_version(
    config: &TargetConfig,
    plan: &SqlTransaction,
) -> io::Result<ApplyResult> {
    let mut connection = connect_for_version(config, plan.target_version).await?;
    let mut transaction = connection.begin().await.map_err(io::Error::other)?;
    execute_statements(&mut transaction, plan).await?;
    transaction.commit().await.map_err(commit_error)?;
    Ok(ApplyResult {
        source_transaction_id: plan.source_transaction_id.clone(),
        statements_executed: plan.statements.len(),
    })
}

pub(crate) async fn connect_for_version(
    config: &TargetConfig,
    target_version: &str,
) -> io::Result<PgConnection> {
    let options = PgConnectOptions::new()
        .host(&config.host)
        .port(config.port)
        .database(&config.database)
        .username(&config.user)
        .password(&config.password)
        .ssl_mode(PgSslMode::Prefer)
        .statement_cache_capacity(0);
    let mut connection = PgConnection::connect_with(&options)
        .await
        .map_err(io::Error::other)?;
    let version: String = sqlx::query_scalar("SHOW server_version")
        .fetch_one(&mut connection)
        .await
        .map_err(io::Error::other)?;
    if !version
        .split('.')
        .next()
        .is_some_and(|major| major == target_version)
    {
        return Err(capability_failure(format!(
            "postgresql_{target_version} cannot write target version {version}"
        )));
    }
    sqlx::query("SET TIME ZONE 'UTC'")
        .execute(&mut connection)
        .await
        .map_err(io::Error::other)?;
    sqlx::query("SET standard_conforming_strings = on")
        .execute(&mut connection)
        .await
        .map_err(io::Error::other)?;
    Ok(connection)
}

/// Read-only target evidence used by route activation.  The probe records the
/// exact PostgreSQL build, target column definition, installed extensions, and
/// session settings that the Sink will use; it never mutates the target.
pub async fn probe_target(
    config: &TargetConfig,
    schema: &str,
    table: &str,
    column: &str,
) -> io::Result<TargetCapabilityProbe> {
    probe_target_for_version(config, schema, table, column, POSTGRESQL_15_VERSION).await
}

pub async fn probe_target_for_version(
    config: &TargetConfig,
    schema: &str,
    table: &str,
    column: &str,
    target_version: &str,
) -> io::Result<TargetCapabilityProbe> {
    let mut connection = connect_for_version(config, target_version).await?;
    probe_target_on_connection_for_version(&mut connection, schema, table, column, target_version)
        .await
}

/// Probe another column through an existing catalog connection. Keep the
/// session profile identical to the Sink connection used for apply.
pub async fn probe_target_on_connection_for_version(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
    column: &str,
    target_version: &str,
) -> io::Result<TargetCapabilityProbe> {
    probe_targets_on_connection_for_version(
        connection,
        schema,
        table,
        &[column.to_owned()],
        target_version,
    )
    .await?
    .remove(column)
    .ok_or_else(|| capability_failure("target table or column was not found"))
}

/// Collect independent column fingerprints while reading the shared server,
/// session, and extension evidence only once for the whole table.
pub async fn probe_targets_on_connection_for_version(
    connection: &mut PgConnection,
    schema: &str,
    table: &str,
    columns: &[String],
    target_version: &str,
) -> io::Result<BTreeMap<String, TargetCapabilityProbe>> {
    let requested_columns = columns.iter().cloned().collect::<BTreeSet<_>>();
    if requested_columns.is_empty() {
        return Ok(BTreeMap::new());
    }
    let requested_columns = requested_columns.into_iter().collect::<Vec<_>>();
    let environment = sqlx::query(
        "SELECT current_setting('server_version') AS server_version, \
                current_database() AS database_name, \
                current_setting('server_version_num') AS server_version_num, \
                current_setting('server_encoding') AS server_encoding, \
                current_setting('client_encoding') AS client_encoding, \
                current_setting('search_path') AS search_path, \
                current_schemas(true) AS visible_schemas, \
                set_config('TimeZone','UTC',false) AS timezone, \
                set_config('standard_conforming_strings','on',false) AS standard_conforming_strings",
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(io::Error::other)?;
    let server_version: String = environment
        .try_get("server_version")
        .map_err(io::Error::other)?;
    if !server_version
        .split('.')
        .next()
        .is_some_and(|major| major == target_version)
    {
        return Err(capability_failure(format!(
            "postgresql_{target_version} cannot probe target version {server_version}"
        )));
    }
    let database: String = environment
        .try_get("database_name")
        .map_err(io::Error::other)?;
    let server_version_num: String = environment
        .try_get("server_version_num")
        .map_err(io::Error::other)?;
    let server_encoding: String = environment
        .try_get("server_encoding")
        .map_err(io::Error::other)?;
    let client_encoding: String = environment
        .try_get("client_encoding")
        .map_err(io::Error::other)?;
    let timezone: String = environment.try_get("timezone").map_err(io::Error::other)?;
    let standard_conforming_strings: String = environment
        .try_get("standard_conforming_strings")
        .map_err(io::Error::other)?;
    let search_path: String = environment
        .try_get("search_path")
        .map_err(io::Error::other)?;
    let visible_schemas: Vec<String> = environment
        .try_get("visible_schemas")
        .map_err(io::Error::other)?;
    let rows = sqlx::query(
        "SELECT a.attname AS column_name, \
                format_type(a.atttypid, a.atttypmod) AS native_type, \
                a.atttypid::bigint AS type_oid, a.atttypmod::bigint AS typmod, \
                t.typtype::text AS type_kind, n.nspname AS type_schema, \
                input.oid::regprocedure::text AS type_input, \
                CASE WHEN NOT t.typisdefined OR input.oid IS NULL THEN 'missing' \
                     WHEN NOT has_schema_privilege(n.oid, 'USAGE') \
                          OR NOT has_function_privilege(input.oid, 'EXECUTE') THEN 'permission_denied' \
                     ELSE 'qualified' END AS input_status \
         FROM pg_attribute a \
         JOIN pg_class c ON c.oid = a.attrelid \
         JOIN pg_namespace ns ON ns.oid = c.relnamespace \
         JOIN pg_type t ON t.oid = a.atttypid \
         JOIN pg_namespace n ON n.oid = t.typnamespace \
         LEFT JOIN pg_proc input ON input.oid = t.typinput \
         WHERE ns.nspname = $1 AND c.relname = $2 AND a.attname = ANY($3) \
           AND a.attnum > 0 AND NOT a.attisdropped",
    )
    .bind(schema)
    .bind(table)
    .bind(&requested_columns)
    .fetch_all(&mut *connection)
    .await
    .map_err(io::Error::other)?;
    let index_rows = sqlx::query(
        "SELECT ix.indisunique AS is_unique, ix.indisvalid AS is_valid, ix.indisready AS is_ready, ix.indislive AS is_live, ix.indpred IS NULL AS is_unconditional, \
                ix.indexprs IS NULL AS has_plain_columns, ix.indnkeyatts::bigint AS key_column_count, \
                (SELECT count(*) FROM unnest(ix.indkey) WITH ORDINALITY AS key(attnum, ordinality) \
                 WHERE key.ordinality <= ix.indnkeyatts AND key.attnum > 0)::bigint AS mapped_key_column_count, \
                ARRAY(SELECT a.attname FROM unnest(ix.indkey) WITH ORDINALITY AS key(attnum, ordinality) \
                      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = key.attnum \
                      WHERE key.ordinality <= ix.indnkeyatts ORDER BY key.ordinality) AS key_columns \
         FROM pg_index ix \
         JOIN pg_class c ON c.oid = ix.indrelid \
         JOIN pg_namespace ns ON ns.oid = c.relnamespace \
         WHERE ns.nspname = $1 AND c.relname = $2",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(&mut *connection)
    .await
    .map_err(io::Error::other)?;
    let mut indexes_by_column = BTreeMap::<String, Vec<String>>::new();
    for row in index_rows {
        let is_unique: bool = row.try_get("is_unique").map_err(io::Error::other)?;
        let is_valid: bool = row.try_get("is_valid").map_err(io::Error::other)?;
        let is_ready: bool = row.try_get("is_ready").map_err(io::Error::other)?;
        let is_live: bool = row.try_get("is_live").map_err(io::Error::other)?;
        let is_unconditional: bool = row.try_get("is_unconditional").map_err(io::Error::other)?;
        let has_plain_columns: bool = row.try_get("has_plain_columns").map_err(io::Error::other)?;
        let key_column_count: i64 = row.try_get("key_column_count").map_err(io::Error::other)?;
        let mapped_key_column_count: i64 = row
            .try_get("mapped_key_column_count")
            .map_err(io::Error::other)?;
        let mut key_columns: Vec<String> = row.try_get("key_columns").map_err(io::Error::other)?;
        if !is_unique
            || !is_valid
            || !is_ready
            || !is_live
            || !is_unconditional
            || !has_plain_columns
            || key_column_count <= 0
            || mapped_key_column_count != key_column_count
            || i64::try_from(key_columns.len()).ok() != Some(key_column_count)
        {
            continue;
        }
        key_columns.sort();
        key_columns.dedup();
        if i64::try_from(key_columns.len()).ok() != Some(key_column_count) {
            continue;
        }
        let identity = format!(
            "unique_columns:{}",
            serde_json::to_string(&key_columns).map_err(io::Error::other)?
        );
        for column in key_columns {
            indexes_by_column
                .entry(column)
                .or_default()
                .push(identity.clone());
        }
    }
    let found_columns = rows
        .iter()
        .map(|row| {
            row.try_get::<String, _>("column_name")
                .map_err(io::Error::other)
        })
        .collect::<io::Result<BTreeSet<_>>>()?;
    if let Some(missing) = requested_columns
        .iter()
        .find(|column| !found_columns.contains(*column))
    {
        return Err(capability_failure(format!(
            "target table or column {schema}.{table}.{missing} was not found"
        )));
    }
    let extension_rows = sqlx::query(
        "SELECT e.extname, e.extversion, n.nspname AS extension_schema \
         FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace ORDER BY e.extname",
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(io::Error::other)?;
    let postgis_schema = extension_rows.iter().find_map(|row| {
        let name: String = row.try_get("extname").ok()?;
        if name.eq_ignore_ascii_case("postgis") {
            row.try_get::<String, _>("extension_schema").ok()
        } else {
            None
        }
    });
    let postgis_visible = postgis_schema
        .as_ref()
        .is_some_and(|schema| visible_schemas.contains(schema));
    let mut postgis_inputs = Vec::new();
    if let Some(extension_schema) = postgis_schema.as_deref() {
        let rows = sqlx::query(
            "SELECT inputs.identity, \
                    CASE WHEN p.oid IS NULL THEN 'missing' \
                         WHEN NOT pg_function_is_visible(p.oid) \
                           OR NOT has_function_privilege(p.oid, 'EXECUTE') THEN 'permission_denied' \
                         WHEN NOT EXISTS ( \
                             SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid=d.refobjid \
                             WHERE d.classid='pg_proc'::regclass \
                               AND d.refclassid='pg_extension'::regclass \
                               AND d.objid=p.oid AND d.deptype='e' AND e.extname='postgis' \
                         ) THEN 'missing' \
                         ELSE 'qualified' END AS status \
             FROM (VALUES \
                 ('postgis.input.st_geomfromwkb.bytea_int4', 'st_geomfromwkb(bytea,integer)'), \
                 ('postgis.input.st_geomfromewkb.bytea', 'st_geomfromewkb(bytea)') \
             ) AS inputs(identity, signature) \
             LEFT JOIN pg_proc p ON p.oid=to_regprocedure(format('%I.%s', $1, inputs.signature))",
        )
        .bind(extension_schema)
        .fetch_all(&mut *connection)
        .await
        .map_err(io::Error::other)?;
        for row in rows {
            let identity: String = row.try_get("identity").map_err(io::Error::other)?;
            let status: String = row.try_get("status").map_err(io::Error::other)?;
            let status = match status.as_str() {
                "qualified" => CapabilityProbeStatus::Qualified,
                "permission_denied" => CapabilityProbeStatus::PermissionDenied,
                _ => CapabilityProbeStatus::Missing,
            };
            postgis_inputs.push(
                CapabilityProbeEntry::new(identity, status).with_evidence_digest(
                    change_event::stable_digest(&(extension_schema, &status, &server_version)),
                ),
            );
        }
    }
    let extensions = extension_rows
        .into_iter()
        .map(|row| {
            let name: String = row.try_get("extname").map_err(io::Error::other)?;
            let version: String = row.try_get("extversion").map_err(io::Error::other)?;
            Ok(CapabilityProbeEntry::installed(format!("extension:{name}")).with_version(version))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let target_build = ServerBuildIdentity::new(
        "postgresql",
        "community",
        server_version.clone(),
        format!("postgres-{server_version_num}"),
    );
    let manifest = crate::compatibility_manifest_for_version(target_build.clone(), target_version);
    let mut probes = BTreeMap::new();
    for row in rows {
        let column: String = row.try_get("column_name").map_err(io::Error::other)?;
        let native_type: String = row.try_get("native_type").map_err(io::Error::other)?;
        let type_oid: i64 = row.try_get("type_oid").map_err(io::Error::other)?;
        let typmod: i64 = row.try_get("typmod").map_err(io::Error::other)?;
        let type_kind: String = row.try_get("type_kind").map_err(io::Error::other)?;
        let type_schema: String = row.try_get("type_schema").map_err(io::Error::other)?;
        let input_status: String = row.try_get("input_status").map_err(io::Error::other)?;
        let indexes = indexes_by_column.remove(&column).unwrap_or_default();
        let native_lower = native_type.to_ascii_lowercase();
        let postgis_kind =
            postgis_target_kind(&native_type, &type_schema, postgis_schema.as_deref());
        let spatial_target = postgis_kind.is_some();
        let type_status = if spatial_target
            && (!postgis_visible
                || postgis_inputs
                    .iter()
                    .any(|input| input.status != CapabilityProbeStatus::Qualified))
        {
            CapabilityProbeStatus::Missing
        } else if spatial_target || is_probeable_target_type(&native_lower, &type_kind) {
            CapabilityProbeStatus::Qualified
        } else {
            CapabilityProbeStatus::Detected
        };
        let capability_identity = if spatial_target {
            let spatial_kind = match postgis_kind.expect("spatial target has a PostGIS kind") {
                PostgisKind::Geometry => "geometry",
                PostgisKind::Geography => "geography",
            };
            format!("postgresql{target_version}.target.spatial.{spatial_kind}")
        } else {
            format!("target_type:{type_schema}.{native_type}")
        };
        let mut capabilities = vec![
            CapabilityProbeEntry::new(capability_identity, type_status)
                .with_version(server_version.clone())
                .with_evidence_digest(change_event::stable_digest(&(
                    target_version,
                    &native_type,
                    type_oid,
                    typmod,
                ))),
        ];
        if spatial_target {
            capabilities.extend(postgis_inputs.iter().cloned());
        }
        if input_status != "qualified" {
            let type_input: Option<String> = row.try_get("type_input").map_err(io::Error::other)?;
            let identity = match type_input {
                Some(function) => {
                    format!("target_input:{type_schema}.{native_type} via {function}")
                }
                None => format!("target_input:{type_schema}.{native_type}"),
            };
            let status = if input_status == "permission_denied" {
                CapabilityProbeStatus::PermissionDenied
            } else {
                CapabilityProbeStatus::Missing
            };
            capabilities.push(CapabilityProbeEntry::new(identity, status));
        }
        capabilities.extend(
            manifest
                .capabilities
                .iter()
                .filter(|entry| {
                    entry.target.native_type.eq_ignore_ascii_case(&native_type)
                        || (entry
                            .target
                            .parameters
                            .get("target_decimal_shape")
                            .is_some_and(|shape| shape == "source_exact")
                            && native_lower.starts_with("numeric("))
                })
                .map(|entry| {
                    CapabilityProbeEntry::new(entry.code.clone(), type_status)
                        .with_version(server_version.clone())
                        .with_evidence_digest(change_event::stable_digest(&(
                            target_version,
                            &native_type,
                            type_oid,
                            typmod,
                            &entry.rule.evidence_digest,
                        )))
                }),
        );
        let definition_fingerprint = change_event::stable_digest(&(
            schema,
            table,
            &column,
            &native_type,
            type_oid,
            typmod,
            &type_kind,
            &indexes,
        ));
        let mut metadata = TargetColumnMetadata::new(definition_fingerprint)
            .with_native_type(native_type.clone())
            .with_indexes(indexes);
        metadata.type_oid = Some(u64::try_from(type_oid).map_err(io::Error::other)?);
        metadata.typmod = Some(typmod);
        if spatial_target {
            metadata = metadata.with_extension("postgis");
        }
        let session = TargetSessionProfile::new(
            format!("postgresql-{target_version};server_version_num={server_version_num}"),
            [
                ("TimeZone", timezone.clone()),
                (
                    "standard_conforming_strings",
                    standard_conforming_strings.clone(),
                ),
                ("server_encoding", server_encoding.clone()),
                ("client_encoding", client_encoding.clone()),
                ("search_path", search_path.clone()),
            ],
        );
        probes.insert(
            column.clone(),
            TargetCapabilityProbe::new(
                target_build.clone(),
                &database,
                table,
                &column,
                metadata,
                capabilities,
                extensions.clone(),
                session,
            )
            .with_schema(schema),
        );
    }
    Ok(probes)
}

fn is_probeable_target_type(native_type: &str, type_kind: &str) -> bool {
    [
        "boolean",
        "smallint",
        "integer",
        "bigint",
        "numeric",
        "real",
        "double precision",
        "text",
        "character varying",
        "bytea",
        "bit",
        "date",
        "time",
        "timestamp",
        "interval",
        "uuid",
        "json",
        "jsonb",
        "xml",
        "inet",
        "cidr",
        "macaddr",
        "macaddr8",
    ]
    .iter()
    .any(|known| {
        native_type == *known
            || native_type
                .strip_prefix(known)
                .is_some_and(|suffix| suffix.starts_with('(') || suffix.starts_with(' '))
    }) || native_type.ends_with("[]")
        || matches!(type_kind, "r" | "m")
}

pub(crate) async fn execute_statements(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    plan: &SqlTransaction,
) -> io::Result<()> {
    check_tables(transaction, &plan.tables).await?;
    for statement in &plan.statements {
        if let Some(probe) = &statement.probe {
            let rows = bind_query(&probe.sql, &probe.parameters)
                .fetch_all(&mut **transaction)
                .await
                .map_err(io::Error::other)?;
            if rows.len() != 1 {
                return Err(io::Error::other(format!(
                    "row locator matched {} rows; transaction rolled back",
                    rows.len()
                )));
            }
        }
        let result = bind_query(&statement.sql, &statement.parameters)
            .execute(&mut **transaction)
            .await
            .map_err(io::Error::other)?;
        if result.rows_affected() != 1 {
            return Err(io::Error::other(format!(
                "unexpected affected row count {}; transaction rolled back",
                result.rows_affected()
            )));
        }
        if let Some(verification) = &statement.verification {
            let rows = bind_query(&verification.sql, &verification.parameters)
                .fetch_all(&mut **transaction)
                .await
                .map_err(io::Error::other)?;
            if rows.len() != 1 {
                return Err(io::Error::other(
                    "generated-column observation disagrees with target; transaction rolled back",
                ));
            }
        }
        for readback in &statement.carrier_readbacks {
            verify_carrier_readback(transaction, readback).await?;
        }
    }
    Ok(())
}

async fn verify_carrier_readback(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    check: &CarrierReadbackCheck,
) -> io::Result<()> {
    let rows = bind_query(&check.query.sql, &check.query.parameters)
        .fetch_all(&mut **transaction)
        .await
        .map_err(io::Error::other)?;
    if rows.len() != 1 {
        return Err(capability_failure(format!(
            "carrier read-back for column {} matched {} rows; transaction rolled back",
            check.column,
            rows.len()
        )));
    }
    let row = &rows[0];
    let matches = match &check.expected {
        CarrierReadbackExpected::NativeSqlNull => {
            row.try_get_raw(0).map_err(io::Error::other)?.is_null()
        }
        CarrierReadbackExpected::SqlNull { text: true } => {
            let actual: Option<String> = row.try_get(0).map_err(io::Error::other)?;
            actual.is_none()
        }
        CarrierReadbackExpected::SqlNull { text: false } => {
            let actual: Option<Vec<u8>> = row.try_get(0).map_err(io::Error::other)?;
            actual.is_none()
        }
        CarrierReadbackExpected::LogicalValue(expected) => {
            let actual: Option<String> = row.try_get(0).map_err(io::Error::other)?;
            actual
                .and_then(|json| serde_json::from_str::<LogicalValue>(&json).ok())
                .is_some_and(|actual| actual == *expected)
        }
        CarrierReadbackExpected::SourceRepresentation(expected) => {
            let actual: Option<Vec<u8>> = row.try_get(0).map_err(io::Error::other)?;
            actual.is_some_and(|bytes| {
                let Ok(envelope) =
                    serde_json::from_slice::<change_event::SourceRepresentationEnvelope>(&bytes)
                else {
                    return false;
                };
                envelope.validate().is_ok() && bytes == *expected
            })
        }
    };
    if !matches {
        return Err(capability_failure(format!(
            "carrier read-back for column {} changed or invalidated its stored value; transaction rolled back",
            check.column
        )));
    }
    Ok(())
}

fn bind_query(sql: &str, parameters: &[Parameter]) -> Query<'static, Postgres, PgArguments> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()));
    for parameter in parameters {
        query = match parameter {
            Parameter::Integer(value) => query.bind(*value),
            Parameter::Numeric(value)
            | Parameter::Text(value)
            | Parameter::Date(value)
            | Parameter::Time(value)
            | Parameter::TimeWithTimeZone(value)
            | Parameter::Timestamp(value)
            | Parameter::Timestamptz(value)
            | Parameter::Interval(value)
            | Parameter::Uuid(value)
            | Parameter::Json(value)
            | Parameter::Structured(value) => query.bind(value.clone()),
            Parameter::Float32(value) => query.bind(*value),
            Parameter::Float64(value) => query.bind(*value),
            Parameter::Boolean(value) => query.bind(*value),
            Parameter::Binary(value) => query.bind(value.clone()),
            Parameter::CustomBinary(value) => query.bind(value.clone()),
            Parameter::Spatial { bytes, .. } => query.bind(bytes.clone()),
        };
    }
    query
}

async fn check_tables(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    tables: &[(String, String)],
) -> io::Result<()> {
    for (schema, table) in tables {
        if schema.eq_ignore_ascii_case("cdc") {
            return Err(capability_failure(
                "cdc schema is reserved for replication control data",
            ));
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {} IN ROW EXCLUSIVE MODE",
            qualified_table(schema, table)
        )))
        .execute(&mut **transaction)
        .await
        .map_err(io::Error::other)?;

        let relation = sqlx::query(
            "SELECT c.relkind::text AS relkind, c.relpersistence::text AS relpersistence, \
             c.relrowsecurity, c.relforcerowsecurity \
             FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace \
             WHERE n.nspname=$1 AND c.relname=$2",
        )
        .bind(schema)
        .bind(table)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(io::Error::other)?;
        let Some(relation) = relation else {
            return Err(capability_failure(format!(
                "target table {schema}.{table} does not exist"
            )));
        };
        let relkind: String = relation.try_get("relkind").map_err(io::Error::other)?;
        let relpersistence: String = relation
            .try_get("relpersistence")
            .map_err(io::Error::other)?;
        let row_security: bool = relation
            .try_get("relrowsecurity")
            .map_err(io::Error::other)?;
        let force_row_security: bool = relation
            .try_get("relforcerowsecurity")
            .map_err(io::Error::other)?;
        if relkind != "r" || relpersistence != "p" {
            return Err(capability_failure(format!(
                "target {schema}.{table} must be an ordinary permanent table"
            )));
        }
        if row_security || force_row_security {
            return Err(capability_failure(format!(
                "target {schema}.{table} uses row-level security"
            )));
        }
        let trigger_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_trigger t \
             JOIN pg_class c ON c.oid=t.tgrelid \
             JOIN pg_namespace n ON n.oid=c.relnamespace \
             WHERE n.nspname=$1 AND c.relname=$2 AND NOT t.tgisinternal AND t.tgenabled <> 'D'",
        )
        .bind(schema)
        .bind(table)
        .fetch_one(&mut **transaction)
        .await
        .map_err(io::Error::other)?;
        if trigger_count != 0 {
            return Err(capability_failure(format!(
                "target {schema}.{table} has user triggers"
            )));
        }
    }
    Ok(())
}

/// Snapshot SQL carries no invented source transaction ID or source cursor.
pub struct SnapshotSql {
    statements: Vec<String>,
    parameters: Vec<Vec<Parameter>>,
}

impl SnapshotSql {
    pub fn statements(&self) -> impl Iterator<Item = &str> {
        self.statements.iter().map(String::as_str)
    }

    pub fn parameters(&self) -> impl Iterator<Item = &[Parameter]> {
        self.parameters.iter().map(Vec::as_slice)
    }
}

pub fn snapshot_sql(validated: &change_event::ValidatedSnapshotBatch) -> io::Result<SnapshotSql> {
    let batch = validated.batch();
    if batch.schema.eq_ignore_ascii_case("cdc") {
        return Err(capability_failure(
            "cdc schema is reserved for replication control data",
        ));
    }
    let table = qualified_table(&batch.schema, &batch.table);
    let mut statements = Vec::with_capacity(batch.rows.len());
    let mut parameters = Vec::with_capacity(batch.rows.len());
    for row in &batch.rows {
        ensure_supported_image(row)?;
        let writable = writable_columns(row);
        if writable.is_empty() {
            return Err(capability_failure("snapshot has no writable columns"));
        }
        let mut builder = StatementBuilder::default();
        let values = writable
            .iter()
            .map(|column| builder.datum(column))
            .collect::<io::Result<Vec<_>>>()?;
        parameters.push(builder.finish());
        statements.push(format!(
            "INSERT INTO {table} ({}) VALUES ({});",
            column_list(&writable),
            values
                .iter()
                .map(|value| value.sql.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(SnapshotSql {
        statements,
        parameters,
    })
}

pub(crate) async fn execute_snapshot(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    plan: &SnapshotSql,
) -> io::Result<()> {
    for (statement, parameters) in plan.statements.iter().zip(&plan.parameters) {
        let result = bind_query(statement, parameters)
            .execute(&mut **transaction)
            .await
            .map_err(io::Error::other)?;
        if result.rows_affected() != 1 {
            return Err(io::Error::other(
                "snapshot INSERT affected an unexpected number of rows; rolling back",
            ));
        }
    }
    Ok(())
}

/// Lock and recheck snapshot targets inside the transaction that performs the copy.
pub(crate) async fn snapshot_targets(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    tables: &[change_event::SnapshotTable],
    lock: bool,
) -> io::Result<()> {
    if tables.is_empty() {
        return Err(capability_failure("snapshot scope is empty"));
    }
    let scopes = tables
        .iter()
        .map(|table| (table.schema.clone(), table.table.clone()))
        .collect::<Vec<_>>();
    check_tables(transaction, &scopes).await?;
    for table in tables {
        let query = format!(
            "SELECT 1 FROM {} LIMIT 1{}",
            qualified_table(&table.schema, &table.table),
            if lock { " FOR UPDATE" } else { "" }
        );
        let present = sqlx::query(sqlx::AssertSqlSafe(query))
            .fetch_optional(&mut **transaction)
            .await
            .map_err(io::Error::other)?;
        if present.is_some() {
            return Err(io::Error::other(format!(
                "全量同步要求目的表为空：{}.{}；未删除任何已有数据",
                table.schema, table.table
            )));
        }
        let foreign_keys: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_constraint con \
             JOIN pg_class c ON c.oid=con.conrelid \
             JOIN pg_namespace n ON n.oid=c.relnamespace \
             WHERE con.contype='f' AND n.nspname=$1 AND c.relname=$2",
        )
        .bind(&table.schema)
        .bind(&table.table)
        .fetch_one(&mut **transaction)
        .await
        .map_err(io::Error::other)?;
        if foreign_keys != 0 {
            return Err(capability_failure(format!(
                "snapshot target {}.{} has foreign keys",
                table.schema, table.table
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        Parameter, PostgisKind, is_probeable_target_type, parameter_expression, parameter_for,
        postgis_native_kind, postgis_target_kind, render_logical_value, safe_target_type,
        structured_text, value_input,
    };
    use change_event::LogicalValue;

    #[test]
    fn postgres_offset_time_has_a_parameterized_native_target_binding() {
        let value = LogicalValue::OffsetTime {
            hour: 12,
            minute: 34,
            second: 56,
            microsecond: 123_456,
            offset_seconds: 19_845,
        };
        let parameter = parameter_for(&value, "time with time zone")
            .expect("OffsetTime should bind to PostgreSQL timetz");
        assert_eq!(
            parameter_expression(1, &parameter, "time with time zone").unwrap(),
            "CAST($1 AS time with time zone)"
        );
        assert!(matches!(
            parameter,
            Parameter::TimeWithTimeZone(ref text) if text == "12:34:56.123456+05:30:45"
        ));
    }

    #[test]
    fn postgres_temporal_infinities_have_native_parameterized_bindings() {
        for (kind, native_type, parameter, cast, keyword) in [
            (
                change_event::TemporalInfinityKind::Date,
                "date",
                Parameter::Date("infinity".into()),
                "CAST($1 AS date)",
                "DATE",
            ),
            (
                change_event::TemporalInfinityKind::LocalDatetime,
                "timestamp(6) without time zone",
                Parameter::Timestamp("infinity".into()),
                "CAST($1 AS timestamp)",
                "TIMESTAMP",
            ),
            (
                change_event::TemporalInfinityKind::Instant,
                "timestamp(6) with time zone",
                Parameter::Timestamptz("infinity".into()),
                "CAST($1 AS timestamptz)",
                "TIMESTAMPTZ",
            ),
            (
                change_event::TemporalInfinityKind::CalendarInterval,
                "interval",
                Parameter::Interval("infinity".into()),
                "CAST($1 AS interval)",
                "INTERVAL",
            ),
        ] {
            for (negative, expected) in [(false, "infinity"), (true, "-infinity")] {
                let value = LogicalValue::TemporalInfinity { kind, negative };
                let expected_parameter = match parameter.clone() {
                    Parameter::Date(_) => Parameter::Date(expected.into()),
                    Parameter::Timestamp(_) => Parameter::Timestamp(expected.into()),
                    Parameter::Timestamptz(_) => Parameter::Timestamptz(expected.into()),
                    Parameter::Interval(_) => Parameter::Interval(expected.into()),
                    _ => unreachable!("test cases cover only temporal infinity parameters"),
                };
                let parameter = parameter_for(&value, native_type)
                    .expect("temporal infinity should bind to a compatible PostgreSQL type");
                assert_eq!(parameter, expected_parameter);
                assert_eq!(
                    parameter_expression(1, &parameter, native_type).unwrap(),
                    cast
                );
                assert_eq!(value_input(&value).unwrap(), expected);
                assert_eq!(
                    render_logical_value(&value).unwrap(),
                    format!("{keyword} '{}'", expected)
                );
                if kind == change_event::TemporalInfinityKind::Instant {
                    assert_eq!(
                        structured_text(&LogicalValue::Array {
                            elements: vec![value.clone()]
                        })
                        .unwrap(),
                        format!("{{\"{expected}\"}}")
                    );
                }
            }
        }
    }

    #[test]
    fn postgres_extended_temporal_range_keeps_bc_and_high_instant_values() {
        let earliest = LogicalValue::Instant {
            unix_seconds: "-210866803200".into(),
            nanoseconds: 0,
        };
        assert_eq!(
            parameter_for(&earliest, "timestamptz").unwrap(),
            Parameter::Timestamptz("4714-11-24 00:00:00.000000+00 BC".into())
        );
        let instant = LogicalValue::Instant {
            unix_seconds: "9224318015999".into(),
            nanoseconds: 999_999_000,
        };
        assert_eq!(
            parameter_for(&instant, "timestamptz").unwrap(),
            Parameter::Timestamptz("294276-12-31 23:59:59.999999+00".into())
        );
        let bc = LogicalValue::LocalDatetime {
            year: 0,
            month: 1,
            day: 2,
            hour: 3,
            minute: 4,
            second: 5,
            microsecond: 6,
        };
        assert_eq!(
            parameter_for(&bc, "timestamp").unwrap(),
            Parameter::Timestamp("0001-01-02 03:04:05.000006 BC".into())
        );
    }

    #[test]
    fn postgres_array_writer_requires_shape_for_multidimensional_values() {
        let legacy = LogicalValue::ArrayWithMetadata {
            elements: vec![LogicalValue::Integer {
                signed: true,
                bits: 32,
                value: "7".into(),
            }],
            dimensions: 2,
            lower_bounds: vec![0, 2],
            dimension_lengths: Vec::new(),
        };
        let error = structured_text(&legacy).unwrap_err();
        assert!(error.to_string().contains("array dimensions"));

        let complete = LogicalValue::ArrayWithMetadata {
            elements: ["1", "2", "3", "4"]
                .into_iter()
                .map(|value| LogicalValue::Integer {
                    signed: true,
                    bits: 32,
                    value: value.into(),
                })
                .collect(),
            dimensions: 2,
            lower_bounds: vec![0, 2],
            dimension_lengths: vec![2, 2],
        };
        assert_eq!(
            structured_text(&complete).unwrap(),
            "[0:1][2:3]={{\"1\",\"2\"},{\"3\",\"4\"}}"
        );
    }

    #[test]
    fn default_native_cast_uses_a_quoted_target_type_and_rejects_sql_fragments() {
        let native_type = "\"custom schema\".\"type name\"[]";
        assert_eq!(safe_target_type(native_type, "text").unwrap(), native_type);
        assert_eq!(
            parameter_expression(
                2,
                &Parameter::Structured("opaque source input".into()),
                native_type,
            )
            .unwrap(),
            "CAST($2 AS \"custom schema\".\"type name\"[])"
        );
        for invalid in ["text; DROP TABLE users", "text -- comment", "\"unclosed"] {
            assert!(safe_target_type(invalid, "text").is_err(), "{invalid}");
        }
    }

    #[test]
    fn postgis_probe_requires_the_real_extension_type_and_visible_schema() {
        assert_eq!(
            postgis_native_kind("geometry(Point,4326)"),
            Some(PostgisKind::Geometry)
        );
        assert_eq!(
            postgis_native_kind("spatial.geography(Point,4326)"),
            Some(PostgisKind::Geography)
        );
        assert_eq!(
            postgis_native_kind("\"spatial.v2\".geometry(Point,4326)"),
            Some(PostgisKind::Geometry)
        );
        for misleading in [
            "geometry_archive",
            "mygeography",
            "\"geometry.cache\"",
            "\"GEOGRAPHY\"",
        ] {
            assert_eq!(postgis_native_kind(misleading), None, "{misleading}");
            assert!(!is_probeable_target_type(misleading, "e"), "{misleading}");
        }
        assert_eq!(
            postgis_target_kind("geometry(Point,4326)", "public", Some("public")),
            Some(PostgisKind::Geometry)
        );
        assert_eq!(
            postgis_target_kind("geometry(Point,4326)", "custom", Some("public")),
            None
        );
        assert_eq!(
            postgis_target_kind("geometry(Point,4326)", "public", None),
            None
        );
        assert!(!is_probeable_target_type("numeric_archive", "e"));
        assert!(!is_probeable_target_type("rangefinder", "e"));
        assert!(is_probeable_target_type("int4range", "r"));
        assert!(is_probeable_target_type("numeric(30,6)", "b"));
    }
}
