use std::io;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

use change_event::{
    CapabilityManifest, ColumnConversionPlan, ColumnDatum, Datum, JsonEntry, JsonValue,
    LogicalValue, Operation, QualificationLevel, RowChange, ServerBuildIdentity,
    TargetCapabilityFailure, TargetCapabilityProbe, ValidatedTransaction,
};
use mysql_driver::prelude::Queryable;
use mysql_driver::{Conn, OptsBuilder, TxOpts, Value};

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

/// Classify an apply error without exposing driver-specific errors to the Web
/// worker.  MySQL error 1205 is a lock wait timeout and 1213 is a deadlock;
/// both roll back the whole transaction and are safe to replay.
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
        .and_then(|cause| cause.downcast_ref::<mysql_driver::Error>())
    {
        if cause.is_connectivity_error() {
            return change_event::TargetApplyErrorKind::Connection;
        }
        if let mysql_driver::Error::MySqlError(server) = cause {
            if matches!(server.code, 1205 | 1213) {
                return change_event::TargetApplyErrorKind::LockTimeout;
            }
            if matches!(server.code, 1022 | 1062 | 1216 | 1217 | 1451 | 1452 | 1048) {
                return change_event::TargetApplyErrorKind::Constraint;
            }
        }
        return change_event::TargetApplyErrorKind::Sql;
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

pub(crate) fn unknown_commit(error: mysql_driver::Error) -> io::Error {
    io::Error::other(CommitUnknown(error.to_string()))
}

struct SqlRenderer;

const TARGET_VERSION: &str = "5.7";
const UUID_KEY_CARRIER_TYPE: &str = "varchar(128) character set utf8mb4 collate utf8mb4_bin";

fn tagged_logical_carrier(value: &LogicalValue) -> io::Result<LogicalValue> {
    let tagged = serde_json::to_string(value).map_err(io::Error::other)?;
    Ok(LogicalValue::Text {
        charset: "utf8mb4".into(),
        bytes_base64url: URL_SAFE_NO_PAD.encode(tagged.as_bytes()),
        text: Some(tagged),
    })
}

pub const CAPABILITY_MANIFEST: CapabilityManifest = CapabilityManifest {
    connector: "mysql_5_7",
    target: "mysql-5.7",
    contract: change_event::FORMAT,
    supported_logical_types: &[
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
        "duration",
        "instant",
        "year",
        "json",
        "enum",
        "set",
    ],
    supported_presence: &["value", "null", "unchanged", "unavailable"],
    requires_primary_key: true,
};

#[derive(Debug, Clone, Copy, Default)]
pub struct SinkAdapter;

fn mysql_fractional_type(base: &str, precision: u8) -> String {
    if precision == 0 {
        base.into()
    } else {
        format!("{base}({precision})")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V04RecommendedColumn {
    pub source_definition_fingerprint: String,
    pub source_column: String,
    pub native_type: String,
    pub representation: &'static str,
    precision: u32,
    scale: i32,
}

fn plan_header_failure(error: io::Error) -> TargetCapabilityFailure {
    error
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<TargetCapabilityFailure>())
        .cloned()
        .unwrap_or_else(|| TargetCapabilityFailure::new(error.to_string()))
}

impl SinkAdapter {
    pub const fn new() -> Self {
        Self
    }

    /// Apply this Sink version's saved value conversions before SQL rendering.
    pub fn convert_transaction_with_plans(
        &self,
        transaction: change_event::ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> Result<change_event::ChangeTransaction, TargetCapabilityFailure> {
        validate_plan_headers(plans).map_err(plan_header_failure)?;
        crate::value_conversion::convert_transaction_with_plans(transaction, plans)
    }

    pub fn recommend_v04_column(
        &self,
        definition: &change_event::V04TableDefinition,
        column_name: &str,
    ) -> io::Result<V04RecommendedColumn> {
        definition.verify()?;
        let column = definition
            .columns
            .iter()
            .find(|column| column.name == column_name)
            .ok_or_else(|| capability_failure("source column is absent from v0.4 definition"))?;
        let (native_type, representation, precision, scale) = match &column.logical_type {
            Some(change_event::LogicalType::Boolean) => ("tinyint(1)".into(), "NATIVE", 0, 0),
            Some(change_event::LogicalType::Date)
                if column.value_domain
                    == Some(change_event::V04ValueDomain::DateYears1000To9999) =>
            {
                ("date".into(), "NATIVE", 0, 0)
            }
            Some(change_event::LogicalType::LocalDatetime {
                fractional_precision,
            }) if column.value_domain
                == Some(change_event::V04ValueDomain::LocalDatetimeYears1000To9999) =>
            {
                (
                    mysql_fractional_type("datetime", *fractional_precision),
                    "NATIVE",
                    u32::from(*fractional_precision),
                    0,
                )
            }
            Some(change_event::LogicalType::Duration {
                fractional_precision,
            }) if column.value_domain
                == Some(change_event::V04ValueDomain::DurationWithin838Hours) =>
            {
                (
                    mysql_fractional_type("time", *fractional_precision),
                    "NATIVE",
                    u32::from(*fractional_precision),
                    0,
                )
            }
            Some(change_event::LogicalType::Year)
                if column.value_domain
                    == Some(change_event::V04ValueDomain::YearZeroOr1901To2155) =>
            {
                ("year".into(), "NATIVE", 0, 0)
            }
            Some(
                change_event::LogicalType::Date
                | change_event::LogicalType::LocalTime { .. }
                | change_event::LogicalType::OffsetTime { .. }
                | change_event::LogicalType::LocalDatetime { .. }
                | change_event::LogicalType::Instant { .. }
                | change_event::LogicalType::Duration { .. }
                | change_event::LogicalType::Year,
            ) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(change_event::LogicalType::Decimal { precision, scale }) => {
                if *precision == 0 {
                    return Err(capability_failure("source decimal definition is invalid"));
                }
                if *precision > 65 || *scale < 0 || *scale > 30 || *scale > i32::from(*precision) {
                    if column.is_proven_non_unique() {
                        return Ok(V04RecommendedColumn {
                            source_definition_fingerprint: definition.fingerprint.clone(),
                            source_column: column.name.clone(),
                            native_type: "longtext character set utf8mb4 collate utf8mb4_bin"
                                .into(),
                            representation: "COMMON_VALUE_CARRIER",
                            precision: 0,
                            scale: 0,
                        });
                    }
                    return Err(capability_failure(
                        "source decimal key exceeds MySQL exact DECIMAL range",
                    ));
                }
                (
                    format!("decimal({precision},{scale})"),
                    "NATIVE",
                    u32::from(*precision),
                    *scale,
                )
            }
            Some(change_event::LogicalType::DecimalUnbounded) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(change_event::LogicalType::Uuid) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(change_event::LogicalType::Uuid)
                if column.primary_key_ordinal.is_some()
                    || (column.unique_singleton_full_value == Some(true) && !column.nullable) =>
            {
                (UUID_KEY_CARRIER_TYPE.into(), "COMMON_VALUE_CARRIER", 0, 0)
            }
            Some(change_event::LogicalType::Integer { signed, bits }) => {
                let base = match bits {
                    8 => "tinyint",
                    16 => "smallint",
                    24 => "mediumint",
                    32 => "int",
                    64 => "bigint",
                    _ => return Err(capability_failure("source integer width is invalid")),
                };
                (
                    format!("{base}{}", if *signed { "" } else { " unsigned" }),
                    "NATIVE",
                    0,
                    0,
                )
            }
            Some(change_event::LogicalType::Binary { max_length })
                if column.is_proven_non_unique()
                    && max_length
                        .as_ref()
                        .is_none_or(|length| *length <= u64::from(u32::MAX)) =>
            {
                ("longblob".into(), "NATIVE", 0, 0)
            }
            Some(change_event::LogicalType::Float { bits: 32 })
                if column.is_proven_non_unique()
                    && column.value_domain != Some(change_event::V04ValueDomain::FiniteFloat) =>
            {
                (
                    "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                    "COMMON_VALUE_CARRIER",
                    0,
                    0,
                )
            }
            Some(change_event::LogicalType::Float { bits: 64 })
                if column.is_proven_non_unique()
                    && column.value_domain != Some(change_event::V04ValueDomain::FiniteFloat) =>
            {
                (
                    "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                    "COMMON_VALUE_CARRIER",
                    0,
                    0,
                )
            }
            Some(change_event::LogicalType::Float { bits: 32 })
                if column.value_domain == Some(change_event::V04ValueDomain::FiniteFloat) =>
            {
                ("float".into(), "NATIVE", 0, 0)
            }
            Some(change_event::LogicalType::Float { bits: 64 })
                if column.value_domain == Some(change_event::V04ValueDomain::FiniteFloat) =>
            {
                ("double".into(), "NATIVE", 0, 0)
            }
            Some(change_event::LogicalType::Json { .. }) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(
                change_event::LogicalType::BitString { .. }
                | change_event::LogicalType::VariableBitString { .. },
            ) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(change_event::LogicalType::Text { charset, .. })
                if column.is_proven_non_unique()
                    && matches!(charset.to_ascii_lowercase().as_str(), "utf8" | "utf8mb4") =>
            {
                (
                    "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                    "NATIVE",
                    0,
                    0,
                )
            }
            Some(change_event::LogicalType::Text { .. }) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(
                change_event::LogicalType::Xml
                | change_event::LogicalType::Array { .. }
                | change_event::LogicalType::ArrayWithMetadata { .. },
            ) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(
                change_event::LogicalType::Enum { .. }
                | change_event::LogicalType::Set { .. }
                | change_event::LogicalType::Spatial { .. }
                | change_event::LogicalType::InvalidTemporal { .. }
                | change_event::LogicalType::Network { .. }
                | change_event::LogicalType::CalendarInterval { .. }
                | change_event::LogicalType::Struct { .. }
                | change_event::LogicalType::Map { .. }
                | change_event::LogicalType::Range { .. }
                | change_event::LogicalType::MultiRange { .. }
                | change_event::LogicalType::Domain { .. },
            ) if column.is_proven_non_unique() => (
                "longtext character set utf8mb4 collate utf8mb4_bin".into(),
                "COMMON_VALUE_CARRIER",
                0,
                0,
            ),
            Some(change_event::LogicalType::Raw { .. }) if column.is_proven_non_unique() => {
                ("longblob".into(), "SOURCE_REPRESENTATION_CARRIER", 0, 0)
            }
            _ => {
                return Err(capability_failure(format!(
                    "mysql_{TARGET_VERSION} has no v0.4 target representation for {}",
                    column.native_type
                )));
            }
        };
        Ok(V04RecommendedColumn {
            source_definition_fingerprint: definition.fingerprint.clone(),
            source_column: column.name.clone(),
            native_type,
            representation,
            precision,
            scale,
        })
    }

    pub fn qualify_v04_column(
        &self,
        recommendation: &V04RecommendedColumn,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<()> {
        if !probe.verify_digest()
            || !probe.is_qualified()
            || probe.column != recommendation.source_column
            || probe.target_build.product != "mysql"
            || !probe
                .target_build
                .version
                .starts_with(&format!("{TARGET_VERSION}."))
            || !probe
                .session
                .settings
                .get("sql_mode")
                .is_some_and(|mode| mode.split(',').any(|part| part == "STRICT_ALL_TABLES"))
        {
            return Err(capability_failure(
                "v0.4 target catalog probe is stale or incomplete",
            ));
        }
        let observed = probe
            .column_metadata
            .native_type
            .to_ascii_lowercase()
            .replace(' ', "");
        let equivalent = if recommendation.representation == "SOURCE_REPRESENTATION_CARRIER" {
            observed == "longblob"
                && probe.column_metadata.charset.is_none()
                && probe.column_metadata.collation.is_none()
        } else if recommendation.representation == "COMMON_VALUE_CARRIER"
            && recommendation.native_type == UUID_KEY_CARRIER_TYPE
        {
            observed == "varchar(128)"
                && probe.column_metadata.charset.as_deref() == Some("utf8mb4")
                && probe.column_metadata.collation.as_deref() == Some("utf8mb4_bin")
        } else if recommendation.representation == "COMMON_VALUE_CARRIER"
            || recommendation
                .native_type
                .contains("character set utf8mb4 collate utf8mb4_bin")
        {
            observed == "longtext"
                && probe.column_metadata.charset.as_deref() == Some("utf8mb4")
                && probe.column_metadata.collation.as_deref() == Some("utf8mb4_bin")
        } else if recommendation.native_type.starts_with("decimal(") {
            (observed == recommendation.native_type
                || observed == recommendation.native_type.replacen("decimal", "numeric", 1))
                && probe.column_metadata.precision == Some(recommendation.precision)
                && probe.column_metadata.scale == Some(recommendation.scale)
        } else if recommendation.native_type == "year" {
            observed == "year" || observed == "year(4)"
        } else if ["date", "time", "datetime", "timestamp"]
            .iter()
            .any(|type_name| recommendation.native_type.starts_with(type_name))
        {
            observed == recommendation.native_type.replace(' ', "")
        } else {
            let unsigned = recommendation.native_type.ends_with(" unsigned");
            let base = recommendation
                .native_type
                .split_whitespace()
                .next()
                .unwrap_or_default();
            let expected = format!("{base}{}", if unsigned { "unsigned" } else { "" });
            observed == expected
                || observed
                    .strip_prefix(&format!("{base}("))
                    .and_then(|rest| rest.split_once(')'))
                    .is_some_and(|(width, suffix)| {
                        !width.is_empty()
                            && width.bytes().all(|byte| byte.is_ascii_digit())
                            && suffix == if unsigned { "unsigned" } else { "" }
                    })
        };
        if !equivalent {
            return Err(capability_failure(format!(
                "target column {} has {}, but v0.4 recommends {}; alter the precreated target column",
                probe.column, probe.column_metadata.native_type, recommendation.native_type
            )));
        }
        Ok(())
    }

    pub fn plan_v04_with_probes(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[TargetCapabilityProbe],
    ) -> io::Result<SqlTransaction> {
        let [definition] = batch.definitions() else {
            return Err(capability_failure(
                "v0.4 MySQL plan requires one source table definition",
            ));
        };
        self.plan_v04_for_target(
            batch,
            probes,
            &change_event::V04TargetNameBinding {
                source_definition_fingerprint: definition.fingerprint.clone(),
                target_database: None,
                target_schema: definition.schema.clone(),
                target_table: definition.table.clone(),
            },
        )
    }

    pub fn plan_v04_for_target(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[TargetCapabilityProbe],
        binding: &change_event::V04TargetNameBinding,
    ) -> io::Result<SqlTransaction> {
        let [definition] = batch.definitions() else {
            return Err(capability_failure(
                "v0.4 MySQL plan requires one source table definition",
            ));
        };
        if batch
            .row_definitions()
            .iter()
            .any(|fingerprint| fingerprint != &definition.fingerprint)
            || binding.source_definition_fingerprint != definition.fingerprint
            || binding.target_database.is_some()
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
        if anchor.database != binding.target_schema
            || anchor.table != binding.target_table
            || anchor
                .schema
                .as_deref()
                .is_some_and(|schema| schema != binding.target_schema)
            || probes.iter().any(|probe| {
                probe.database != binding.target_schema
                    || probe.table != binding.target_table
                    || probe
                        .schema
                        .as_deref()
                        .is_some_and(|schema| schema != binding.target_schema)
                    || probe.target_build != anchor.target_build
                    || probe.session != anchor.session
            })
        {
            return Err(capability_failure(
                "v0.4 target probes must describe one table, build and session",
            ));
        }
        let mut recommendations = std::collections::BTreeMap::new();
        let mut ordered_probes = Vec::with_capacity(probes.len());
        for column in definition
            .columns
            .iter()
            .filter(|column| probed_columns.contains(&column.name))
        {
            let probe = probes
                .iter()
                .find(|probe| probe.column == column.name)
                .ok_or_else(|| capability_failure("v0.4 target column probe is missing"))?;
            let recommendation = self.recommend_v04_column(definition, &column.name)?;
            self.qualify_v04_column(&recommendation, probe)?;
            if matches!(column.logical_type, Some(change_event::LogicalType::Uuid))
                && column.primary_key_ordinal.is_none()
                && column.unique_singleton_full_value == Some(true)
            {
                mysql_sink_contract::qualify_v04_singleton_unique_index(probe)?;
            }
            recommendations.insert(column.name.as_str(), recommendation);
            ordered_probes.push(probe);
        }
        let has_logical_carrier = recommendations
            .values()
            .any(|recommendation| recommendation.representation == "COMMON_VALUE_CARRIER");
        let has_source_carrier = recommendations
            .values()
            .any(|recommendation| recommendation.representation == "SOURCE_REPRESENTATION_CARRIER");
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
        let has_carrier = has_logical_carrier || has_source_carrier;
        let native_null_verified = if has_carrier {
            mysql_sink_contract::qualify_v04_locator_index(definition, probes)?;
            true
        } else if has_native_null {
            match mysql_sink_contract::qualify_v04_locator_index(definition, probes) {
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
            change.database = None;
            change.schema = binding.target_schema.clone();
            change.table = binding.target_table.clone();
            for column in change
                .before
                .iter_mut()
                .chain(change.after.iter_mut())
                .flatten()
            {
                let recommendation = recommendations
                    .get(column.name.as_str())
                    .ok_or_else(|| capability_failure("v0.4 row column has no recommendation"))?;
                column.native_type = recommendation.native_type.clone();
                if recommendation.representation == "COMMON_VALUE_CARRIER" {
                    column.collation = None;
                    if let Datum::Value(value) = &column.datum {
                        column.datum = Datum::Value(tagged_logical_carrier(value)?);
                    }
                } else if recommendation.representation == "SOURCE_REPRESENTATION_CARRIER" {
                    column.collation = None;
                    match &column.datum {
                        Datum::SourceRepresentationEnvelope(envelope) => {
                            envelope.validate().map_err(io::Error::other)?;
                            let bytes = serde_json::to_vec(envelope).map_err(io::Error::other)?;
                            column.datum = Datum::Value(LogicalValue::Binary {
                                bytes_base64url: URL_SAFE_NO_PAD.encode(bytes),
                            });
                        }
                        Datum::Value(_) => {
                            return Err(capability_failure(
                                "v0.4 source representation cannot be treated as a logical value",
                            ));
                        }
                        Datum::Null | Datum::Unchanged | Datum::Unavailable => {}
                    }
                }
            }
        }
        let converted = change_event::validate(converted).map_err(io::Error::other)?;
        let mut plan = sql_with_keyless_insert(&converted, true)?;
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
                statement.verification = v04_carrier_readback_checks(change, &recommendations)?;
            }
        }
        let carrier_written = |representation| {
            batch
                .transaction()
                .transaction()
                .changes
                .iter()
                .filter(|change| change.operation != Operation::Delete)
                .flat_map(|change| change.after.iter().flatten())
                .any(|column| {
                    recommendations
                        .get(column.name.as_str())
                        .is_some_and(|recommendation| {
                            recommendation.representation == representation
                        })
                        && matches!(
                            column.datum,
                            Datum::Value(_) | Datum::SourceRepresentationEnvelope(_)
                        )
                })
        };
        let logical_written = carrier_written("COMMON_VALUE_CARRIER");
        let source_written = carrier_written("SOURCE_REPRESENTATION_CARRIER");
        plan.target_build = Some(anchor.target_build.clone());
        plan.v04_target_probes = Some(
            ordered_probes
                .iter()
                .map(|probe| (*probe).clone())
                .collect(),
        );
        let rule_version = format!("mysql-{TARGET_VERSION}.sink-v04-native-carrier.v1");
        let fields = v04_field_outcomes(
            batch,
            &recommendations,
            &anchor.target_build.version,
            &rule_version,
            native_null_verified,
        )?;
        plan.v04_outcome_summary = Some(V04OutcomeSummary {
            summary_format: change_event::V04_CONVERSION_OUTCOME_SUMMARY_FORMAT,
            outcome: match (logical_written, source_written) {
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
        if targets
            .iter()
            .flat_map(|target| target.probes.iter())
            .any(|probe| {
                probe.target_build != anchor_probe.target_build
                    || probe.session != anchor_probe.session
            })
        {
            return Err(capability_failure(
                "v0.4 target probe sets must describe one build and session",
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
        let mut probes = Vec::new();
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
                || plan.target_build != first.target_build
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
            probes.extend(
                plan.v04_target_probes
                    .as_ref()
                    .ok_or_else(|| capability_failure("v0.4 target probes are missing"))?
                    .iter()
                    .cloned(),
            );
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
        combined.v04_target_probes = Some(probes);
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
}

fn v04_field_outcomes(
    batch: &change_event::V04Transaction,
    recommendations: &std::collections::BTreeMap<&str, V04RecommendedColumn>,
    target_version: &str,
    rule: &str,
    native_null_verified: bool,
) -> io::Result<Vec<change_event::ConversionFieldOutcome>> {
    let representations = recommendations
        .iter()
        .map(|(column, recommendation)| ((*column).to_owned(), recommendation.representation))
        .collect::<std::collections::BTreeMap<_, _>>();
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

impl change_event::SinkAdapter for SinkAdapter {
    type Plan = SqlTransaction;
    type Error = io::Error;

    fn capability_manifest(&self) -> CapabilityManifest {
        CAPABILITY_MANIFEST
    }

    fn qualify(&self, transaction: &ValidatedTransaction) -> io::Result<()> {
        sql(transaction).map(|_| ())
    }

    fn plan(&self, transaction: &ValidatedTransaction) -> io::Result<SqlTransaction> {
        sql(transaction)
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

impl change_event::V04RecommendationAdapter for SinkAdapter {
    fn recommend_v04_type(
        &self,
        definition: &change_event::V04TableDefinition,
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
        let mut key_parameters = std::collections::BTreeMap::new();
        if recommended.native_type.starts_with("decimal(") {
            key_parameters.insert("precision".into(), recommended.precision.to_string());
            key_parameters.insert("scale".into(), recommended.scale.to_string());
        } else if recommended.precision > 0 {
            key_parameters.insert(
                "fractional_precision".into(),
                recommended.precision.to_string(),
            );
        }
        let mut required_conditions =
            std::collections::BTreeMap::from([("sql_mode".into(), "STRICT_ALL_TABLES".into())]);
        if recommended.native_type.contains("character set utf8mb4") {
            required_conditions.insert("charset".into(), "utf8mb4".into());
            required_conditions.insert("collation".into(), "utf8mb4_bin".into());
        }
        if representation != change_event::ConversionRepresentationClass::Native {
            required_conditions.insert("row_locator".into(), "full unique index".into());
        }
        let expression_kind = match representation {
            change_event::ConversionRepresentationClass::Native => "native",
            change_event::ConversionRepresentationClass::LogicalCarrier => "logical-carrier",
            change_event::ConversionRepresentationClass::SourceRepresentationCarrier => {
                "source-representation-carrier"
            }
        };
        let explanation = match representation {
            change_event::ConversionRepresentationClass::Native => {
                format!("MySQL {TARGET_VERSION} stores this logical type in {}", recommended.native_type)
            }
            change_event::ConversionRepresentationClass::LogicalCarrier => {
                "The target stores a reversible tagged LogicalValue; native operators for the source type are unavailable".into()
            }
            change_event::ConversionRepresentationClass::SourceRepresentationCarrier => {
                "The target preserves the checked source representation; native semantics are unverified".into()
            }
        };
        let needs_utf8_conversion = recommended.native_type.contains("character set utf8mb4");
        let input_charset = match definition
            .columns
            .iter()
            .find(|column| column.name == column_name)
            .and_then(|column| column.logical_type.as_ref())
        {
            Some(change_event::LogicalType::Text { charset, .. })
                if representation == change_event::ConversionRepresentationClass::Native =>
            {
                charset.as_str()
            }
            _ => "utf8mb4",
        };
        Ok(change_event::V04TargetRecommendation {
            contract: String::new(),
            source_definition_fingerprint: recommended.source_definition_fingerprint,
            source_column: recommended.source_column,
            target: change_event::ConnectorIdentity::new("mysql", TARGET_VERSION),
            native_declaration: recommended.native_type,
            key_parameters,
            representation,
            input_expression_id: format!("mysql-{TARGET_VERSION}.v04.{expression_kind}.v1"),
            input_expression: if needs_utf8_conversion {
                format!("CONVERT(CAST(? AS BINARY) USING {input_charset})")
            } else {
                "?".into()
            },
            required_conditions,
            explanation,
            digest: String::new(),
        }
        .seal())
    }

    fn qualify_v04_type(
        &self,
        definition: &change_event::V04TableDefinition,
        column_name: &str,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<()> {
        let recommendation = self.recommend_v04_column(definition, column_name)?;
        self.qualify_v04_column(&recommendation, probe)
    }
}

#[derive(Clone)]
pub struct TargetConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

impl std::fmt::Debug for TargetConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TargetConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

impl TargetConfig {
    pub fn new(
        host: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port: 3306,
            user: user.into(),
            password: password.into(),
        }
    }
}

#[derive(Debug, Clone)]
struct PlannedStatement {
    sql: String,
    params: Vec<Value>,
    probe: Option<PreparedQuery>,
    operation: Operation,
    verification: Vec<ReadbackCheck>,
}

#[derive(Debug, Clone)]
struct PreparedQuery {
    sql: String,
    params: Vec<Value>,
}

#[derive(Debug, Clone)]
struct ReadbackCheck {
    query: PreparedQuery,
    column: String,
    expected: ReadbackExpected,
}

#[derive(Debug, Clone)]
enum ReadbackExpected {
    SqlNull,
    LogicalValue(LogicalValue),
    SourceRepresentationEnvelope(Vec<u8>),
}

#[derive(Debug, Clone)]
pub struct SqlTransaction {
    source_transaction_id: String,
    pub(crate) source_uuid: String,
    target_build: Option<ServerBuildIdentity>,
    pub(crate) commit_cursor: change_event::SourceCursor,
    tables: Vec<(String, String)>,
    statements: Vec<PlannedStatement>,
    v04_outcome_summary: Option<V04OutcomeSummary>,
    v04_target_probes: Option<Vec<TargetCapabilityProbe>>,
}

#[derive(Debug, Clone)]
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
    pub fn statements(&self) -> impl Iterator<Item = &str> {
        self.statements
            .iter()
            .map(|statement| statement.sql.as_str())
    }
    pub fn parameters(&self) -> impl Iterator<Item = &[Value]> {
        self.statements
            .iter()
            .map(|statement| statement.params.as_slice())
    }
    pub fn script(&self) -> String {
        let mut output = format!(
            "-- cdc transaction={} target=mysql-{TARGET_VERSION}\nSTART TRANSACTION;\n",
            sanitize_comment(&self.source_transaction_id)
        );
        for statement in &self.statements {
            output.push_str(&statement.sql);
            output.push('\n');
        }
        output.push_str("COMMIT;\n");
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyResult {
    pub source_transaction_id: String,
    pub statements_executed: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct StatementDiagnostic {
    pub statement_index: usize,
    pub status: &'static str,
    pub warning_count: u64,
    pub codes: Vec<WarningCode>,
}

#[derive(Debug, Clone)]
pub(crate) struct WarningCode {
    pub severity: String,
    pub code: u16,
}

/// Convert one complete, validated ChangeEvent transaction to a MySQL 5.7 plan.
pub fn sql(validated: &ValidatedTransaction) -> io::Result<SqlTransaction> {
    sql_with_keyless_insert(validated, false)
}

fn sql_with_keyless_insert(
    validated: &ValidatedTransaction,
    allow_keyless_insert: bool,
) -> io::Result<SqlTransaction> {
    let transaction = validated.transaction();
    let mut statements = Vec::with_capacity(transaction.changes.len());
    for change in &transaction.changes {
        ensure_supported_change(change, allow_keyless_insert)?;
        let (sql, params) = SqlRenderer.write_change(change)?;
        let probe = match change.operation {
            Operation::Insert => None,
            Operation::Update | Operation::Delete => {
                let (predicates, params) =
                    key_predicates(change.before.as_ref().expect("validated image"))?;
                Some(PreparedQuery {
                    sql: format!(
                        "SELECT 1 FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                        qualified_table(&change.schema, &change.table),
                    ),
                    params,
                })
            }
        };
        statements.push(PlannedStatement {
            sql,
            params,
            probe,
            operation: change.operation,
            verification: Vec::new(),
        });
    }
    Ok(SqlTransaction {
        source_transaction_id: transaction.id.clone(),
        source_uuid: transaction.source.id.clone(),
        target_build: None,
        commit_cursor: transaction.commit_cursor.clone(),
        tables: transaction
            .changes
            .iter()
            .map(|c| (c.schema.clone(), c.table.clone()))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect(),
        statements,
        v04_outcome_summary: None,
        v04_target_probes: None,
    })
}

/// Render a transaction using the immutable ColumnConversionPlans selected by
/// route activation.  The legacy [`sql`] entry point remains available for
/// callers that have not adopted plan-backed routing, but production workers
/// should use this function so conversion and capability decisions cannot be
/// inferred from an observed row value.
pub fn sql_with_plans(
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<SqlTransaction> {
    validate_plan_headers(plans)?;
    validate_plan_coverage(validated, plans)?;
    let converted = SinkAdapter::new()
        .convert_transaction_with_plans(validated.transaction().clone(), plans)
        .map_err(io::Error::other)?;
    let converted = change_event::validate(converted).map_err(io::Error::other)?;
    planned_sql(&converted, plans)
}

fn planned_sql(
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<SqlTransaction> {
    let transaction = validated.transaction();
    let mut statements = Vec::with_capacity(transaction.changes.len());
    for change in &transaction.changes {
        ensure_supported_change_with_plans(change, plans)?;
        let (sql, params) = SqlRenderer.write_change_with_plans(change, plans)?;
        let probe = match change.operation {
            Operation::Insert => None,
            Operation::Update | Operation::Delete => {
                let (predicates, params) = key_predicates_with_plans(
                    &change.schema,
                    &change.table,
                    change.before.as_ref().expect("validated image"),
                    plans,
                )?;
                Some(PreparedQuery {
                    sql: format!(
                        "SELECT 1 FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                        qualified_table(&change.schema, &change.table),
                    ),
                    params,
                })
            }
        };
        statements.push(PlannedStatement {
            sql,
            params,
            probe,
            operation: change.operation,
            verification: readback_checks(change, plans)?,
        });
    }
    Ok(SqlTransaction {
        source_transaction_id: transaction.id.clone(),
        source_uuid: transaction.source.id.clone(),
        target_build: plans.first().and_then(|plan| plan.target_build.clone()),
        commit_cursor: transaction.commit_cursor.clone(),
        tables: transaction
            .changes
            .iter()
            .map(|c| (c.schema.clone(), c.table.clone()))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect(),
        statements,
        v04_outcome_summary: None,
        v04_target_probes: None,
    })
}

fn validate_plan_headers(plans: &[ColumnConversionPlan]) -> io::Result<()> {
    if plans.is_empty() {
        return Err(io::Error::other(
            TargetCapabilityFailure::new(
                "a plan-backed MySQL apply requires at least one ColumnConversionPlan",
            )
            .with_code("target_capability.plans_missing"),
        ));
    }
    for plan in plans {
        if !plan.verify_digest() {
            return Err(plan_failure(
                plan,
                "target_capability.plan_digest_invalid",
                "the stored ColumnConversionPlan digest is invalid",
            ));
        }
        if plan.sink_connector.kind != "mysql" || plan.sink_connector.version != TARGET_VERSION {
            return Err(plan_failure(
                plan,
                "target_capability.sink_connector_mismatch",
                format!(
                    "the plan targets mysql {}, not mysql {}",
                    plan.sink_connector.version, TARGET_VERSION
                ),
            ));
        }
        let Some(target_build) = plan.target_build.as_ref() else {
            return Err(plan_failure(
                plan,
                "target_capability.target_build_missing",
                "a plan-backed MySQL apply requires an exact target build identity",
            ));
        };
        if target_build.product != "mysql" || !target_build.version.starts_with(TARGET_VERSION) {
            return Err(plan_failure(
                plan,
                "target_capability.target_build_mismatch",
                format!("the plan targets a different MySQL server build than {TARGET_VERSION}"),
            ));
        }
        if plan.qualification == QualificationLevel::Unsupported {
            return Err(plan_failure(
                plan,
                "target_capability.unsupported_plan",
                "an unsupported conversion plan cannot be applied",
            ));
        }
    }
    let expected_build = plans[0].target_build.as_ref();
    if plans
        .iter()
        .any(|plan| plan.target_build.as_ref() != expected_build)
    {
        return Err(plan_failure(
            &plans[0],
            "target_capability.target_build_mismatch",
            "all column conversion plans must target the same exact server build",
        ));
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

fn column_plan<'a>(
    schema: &str,
    table: &str,
    column: &ColumnDatum,
    plans: &'a [ColumnConversionPlan],
) -> Option<&'a ColumnConversionPlan> {
    let lineage = format!("catalog:{schema}.{table}.{}", column.name);
    plans
        .iter()
        .find(|plan| plan.source_field.lineage_id == lineage)
}

fn value_placeholder(
    change: &RowChange,
    column: &ColumnDatum,
    plans: &[ColumnConversionPlan],
) -> String {
    value_placeholder_for_key(&change.schema, &change.table, column, plans)
}

fn value_placeholder_for_key(
    schema: &str,
    table: &str,
    column: &ColumnDatum,
    plans: &[ColumnConversionPlan],
) -> String {
    if let Datum::Value(LogicalValue::Text { charset, .. }) = &column.datum
        && let Ok(charset) = mysql_charset_name(charset)
    {
        return format!("CONVERT(CAST(? AS BINARY) USING {charset})");
    }
    let Some(plan) = column_plan(schema, table, column, plans) else {
        return "?".into();
    };
    if TARGET_VERSION == "5.7"
        || plan
            .target
            .parameters
            .get("conversion_kind")
            .map(String::as_str)
            != Some("spatial")
    {
        return "?".into();
    }
    plan.target
        .parameters
        .get("target_srid")
        .filter(|srid| srid.parse::<i32>().is_ok())
        .map_or_else(
            || "ST_GeomFromWKB(?)".into(),
            |srid| format!("ST_GeomFromWKB(?, {srid})"),
        )
}

fn validate_plan_coverage(
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<()> {
    for change in &validated.transaction().changes {
        for image in [&change.before, &change.after].into_iter().flatten() {
            for column in image.iter().filter(|column| !column.generated) {
                if column_plan(&change.schema, &change.table, column, plans).is_none() {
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

/// Execute the already rendered SQL as one target transaction.
pub fn execute(config: &TargetConfig, plan: &SqlTransaction) -> io::Result<ApplyResult> {
    let mut conn = connect(config, plan.target_build.as_ref())?;
    let mut tx = conn
        .start_transaction(TxOpts::default())
        .map_err(io::Error::other)?;
    let _ = execute_statements(&mut tx, plan)?;
    tx.commit().map_err(unknown_commit)?;
    Ok(ApplyResult {
        source_transaction_id: plan.source_transaction_id.clone(),
        statements_executed: plan.statements.len(),
    })
}

/// Convert and apply one complete transaction using the immutable route
/// plans. Conversion happens before the target transaction is opened, so a
/// failed plan cannot leave a partial write behind.
pub fn execute_with_plans(
    config: &TargetConfig,
    validated: &ValidatedTransaction,
    plans: &[ColumnConversionPlan],
) -> io::Result<ApplyResult> {
    let plan = sql_with_plans(validated, plans)?;
    execute(config, &plan)
}

pub(crate) fn connect(
    config: &TargetConfig,
    expected_build: Option<&ServerBuildIdentity>,
) -> io::Result<Conn> {
    let opts = OptsBuilder::new()
        .ip_or_hostname(Some(config.host.clone()))
        .tcp_port(config.port)
        .user(Some(config.user.clone()))
        .pass(Some(config.password.clone()))
        .tcp_connect_timeout(Some(std::time::Duration::from_secs(5)))
        .read_timeout(Some(std::time::Duration::from_secs(15)))
        .write_timeout(Some(std::time::Duration::from_secs(15)));
    let mut conn = Conn::new(opts).map_err(io::Error::other)?;
    let version: String = conn
        .query_first("SELECT VERSION()")
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("target returned no version"))?;
    if !version.starts_with(TARGET_VERSION)
        || expected_build.is_some_and(|build| build.version != version)
    {
        return Err(capability_failure(format!(
            "mysql_{TARGET_VERSION} cannot write target version {version}"
        )));
    }
    conn.query_drop("SET SESSION time_zone = '+00:00'")
        .map_err(io::Error::other)?;
    conn.query_drop(
        "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO'",
    )
    .map_err(io::Error::other)?;
    Ok(conn)
}

/// Read-only target catalog evidence used to qualify a persisted plan. The
/// target table is user-owned; this probe never creates or alters it.
pub fn probe_target(
    config: &TargetConfig,
    schema: &str,
    table: &str,
    column: &str,
) -> io::Result<TargetCapabilityProbe> {
    let mut conn = connect(config, None)?;
    probe_target_with_connection(&mut conn, schema, table, column)
}

/// Probe one target column using a caller-owned writer connection.
pub fn probe_target_with_connection(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    column: &str,
) -> io::Result<TargetCapabilityProbe> {
    mysql_sink_contract::probe_target_with_connection(
        conn,
        TARGET_VERSION,
        crate::compatibility::compatibility_manifest,
        schema,
        table,
        column,
    )
}

/// Probe multiple columns in a table with a fixed number of catalog queries.
pub fn probe_targets_with_connection(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    columns: &[String],
) -> io::Result<std::collections::BTreeMap<String, TargetCapabilityProbe>> {
    mysql_sink_contract::probe_targets_with_connection(
        conn,
        TARGET_VERSION,
        crate::compatibility::compatibility_manifest,
        schema,
        table,
        columns,
    )
}
pub(crate) fn execute_statements(
    tx: &mut mysql_driver::Transaction<'_>,
    plan: &SqlTransaction,
) -> io::Result<Vec<StatementDiagnostic>> {
    for (schema, table) in &plan.tables {
        if schema.eq_ignore_ascii_case("CDC") {
            return Err(capability_failure(
                "CDC is reserved for replication control data",
            ));
        }
        // Hold a metadata lock until COMMIT so ALTER ENGINE cannot race this check.
        tx.query_drop(format!(
            "SELECT * FROM {} LIMIT 0",
            qualified_table(schema, table)
        ))
        .map_err(io::Error::other)?;
        let engine: Option<String> = tx.exec_first(
            "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", (schema, table)
        ).map_err(io::Error::other)?;
        if engine.as_deref() != Some("InnoDB") {
            return Err(capability_failure(
                "atomic Sink writes require InnoDB business tables",
            ));
        }
        let triggers: u64 = tx.exec_first(
            "SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?", (schema, table)
        ).map_err(io::Error::other)?.unwrap_or(0);
        if triggers != 0 {
            return Err(capability_failure(
                "Sink triggers require separate qualification; transaction rolled back",
            ));
        }
    }
    if let Some(probes) = &plan.v04_target_probes {
        let [(schema, table)] = plan.tables.as_slice() else {
            return Err(capability_failure(
                "v0.4 target probe requires one locked business table",
            ));
        };
        let columns = probes
            .iter()
            .map(|probe| probe.column.clone())
            .collect::<Vec<_>>();
        let current = mysql_sink_contract::probe_targets_with_connection(
            tx,
            TARGET_VERSION,
            crate::compatibility::compatibility_manifest,
            schema,
            table,
            &columns,
        )?;
        if probes.iter().any(|stored| {
            current
                .get(&stored.column)
                .is_none_or(|observed| observed.digest != stored.digest)
        }) {
            return Err(capability_failure(
                "v0.4 target catalog changed since preflight",
            ));
        }
    }
    let mut diagnostics = Vec::new();
    for (statement_index, statement) in plan.statements.iter().enumerate() {
        if let Some(probe) = &statement.probe {
            let rows: Vec<u8> = tx
                .exec(&probe.sql, probe.params.clone())
                .map_err(io::Error::other)?;
            if rows.len() != 1 {
                return Err(io::Error::other(format!(
                    "row locator matched {} rows; transaction rolled back",
                    rows.len()
                )));
            }
        }
        tx.exec_drop(&statement.sql, statement.params.clone())
            .map_err(io::Error::other)?;
        let warning_count = u64::from(tx.warnings());
        let affected = tx.affected_rows();
        if plan.v04_outcome_summary.is_none() && warning_count != 0 {
            return Err(io::Error::other(
                "target reported SQL warnings; transaction rolled back",
            ));
        }
        if plan.v04_outcome_summary.is_some() {
            let (status, codes) = if warning_count == 0 {
                ("NO_WARNINGS", Vec::new())
            } else {
                let observed: Result<Vec<(String, u16, String)>, mysql_driver::Error> =
                    tx.query("SHOW WARNINGS");
                match observed {
                    Ok(rows) => {
                        let complete = rows.len() == warning_count as usize;
                        let codes = rows
                            .into_iter()
                            .map(|(severity, code, _message)| WarningCode { severity, code })
                            .collect();
                        (
                            if complete {
                                "WARNINGS_RECORDED"
                            } else {
                                "DIAGNOSTICS_UNAVAILABLE"
                            },
                            codes,
                        )
                    }
                    Err(_) => ("DIAGNOSTICS_UNAVAILABLE", Vec::new()),
                }
            };
            diagnostics.push(StatementDiagnostic {
                statement_index,
                status,
                warning_count,
                codes,
            });
        }
        if matches!(statement.operation, Operation::Insert | Operation::Delete) && affected != 1
            || matches!(statement.operation, Operation::Update) && affected > 1
        {
            return Err(io::Error::other(format!(
                "unexpected affected row count {affected}; transaction rolled back"
            )));
        }
        for check in &statement.verification {
            verify_readback(tx, check)?;
        }
    }
    Ok(diagnostics)
}

fn v04_carrier_readback_checks(
    change: &RowChange,
    recommendations: &std::collections::BTreeMap<&str, V04RecommendedColumn>,
) -> io::Result<Vec<ReadbackCheck>> {
    if change.operation == Operation::Delete {
        return Ok(Vec::new());
    }
    let after = change
        .after
        .as_deref()
        .ok_or_else(|| capability_failure("v0.4 write is missing its after image"))?;
    let before = change.before.as_deref().unwrap_or_default();
    let mut checks = Vec::new();
    for column in after.iter().filter(|column| !column.generated) {
        let Some(recommendation) = recommendations.get(column.name.as_str()) else {
            continue;
        };
        if !matches!(
            recommendation.representation,
            "COMMON_VALUE_CARRIER" | "SOURCE_REPRESENTATION_CARRIER"
        ) && !(recommendation.representation == "NATIVE" && matches!(column.datum, Datum::Null))
        {
            continue;
        }
        let expected = match (&column.datum, recommendation.representation) {
            (Datum::Value(value), "COMMON_VALUE_CARRIER") => {
                ReadbackExpected::LogicalValue(value.clone())
            }
            (Datum::SourceRepresentationEnvelope(envelope), "SOURCE_REPRESENTATION_CARRIER") => {
                envelope.validate().map_err(io::Error::other)?;
                ReadbackExpected::SourceRepresentationEnvelope(
                    serde_json::to_vec(envelope).map_err(io::Error::other)?,
                )
            }
            (Datum::Null, _) => ReadbackExpected::SqlNull,
            (Datum::Unchanged, _) => continue,
            _ => {
                return Err(capability_failure(
                    "v0.4 carrier has an unsupported presence state",
                ));
            }
        };
        let mut locator = after
            .iter()
            .filter(|key| key.primary_key_ordinal.is_some())
            .map(|key| {
                if matches!(key.datum, Datum::Unchanged | Datum::Unavailable) {
                    before
                        .iter()
                        .find(|prior| {
                            prior.primary_key_ordinal == key.primary_key_ordinal
                                && prior.name == key.name
                        })
                        .cloned()
                        .ok_or_else(|| capability_failure("v0.4 carrier has no row locator"))
                } else {
                    Ok(key.clone())
                }
            })
            .collect::<io::Result<Vec<_>>>()?;
        for key in &mut locator {
            if recommendations
                .get(key.name.as_str())
                .is_some_and(|recommendation| {
                    recommendation.representation == "COMMON_VALUE_CARRIER"
                })
            {
                let Datum::Value(value) = &key.datum else {
                    return Err(capability_failure("v0.4 carrier row locator has no value"));
                };
                key.datum = Datum::Value(tagged_logical_carrier(value)?);
            }
        }
        let (predicates, params) = key_predicates(&locator)?;
        checks.push(ReadbackCheck {
            query: PreparedQuery {
                sql: format!(
                    "SELECT {} FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                    quote_identifier(&column.name),
                    qualified_table(&change.schema, &change.table),
                ),
                params,
            },
            column: column.name.clone(),
            expected,
        });
    }
    Ok(checks)
}

fn readback_checks(
    change: &RowChange,
    plans: &[ColumnConversionPlan],
) -> io::Result<Vec<ReadbackCheck>> {
    if change.operation == Operation::Delete {
        return Ok(Vec::new());
    }
    let after = change
        .after
        .as_deref()
        .ok_or_else(|| capability_failure("write is missing its after image"))?;
    let before = change.before.as_deref().unwrap_or_default();
    let mut checks = Vec::new();
    for column in after {
        let Some(plan) = column_plan(&change.schema, &change.table, column, plans) else {
            continue;
        };
        let kind = plan
            .target
            .parameters
            .get("conversion_kind")
            .map(String::as_str);
        if !matches!(
            kind,
            Some("recursive" | "logical_value_json" | "source_representation")
        ) {
            continue;
        }
        let expected = match &column.datum {
            Datum::Null => ReadbackExpected::SqlNull,
            Datum::Value(value) if matches!(kind, Some("recursive" | "logical_value_json")) => {
                ReadbackExpected::LogicalValue(value.clone())
            }
            Datum::SourceRepresentationEnvelope(envelope)
                if kind == Some("source_representation") =>
            {
                change_event::validate_source_representation_envelope_against_plan(plan, envelope)
                    .map_err(io::Error::other)?;
                ReadbackExpected::SourceRepresentationEnvelope(
                    serde_json::to_vec(envelope).map_err(io::Error::other)?,
                )
            }
            Datum::Unchanged | Datum::Unavailable => continue,
            _ => {
                return Err(capability_failure(format!(
                    "carrier plan does not match the presence state for column {}",
                    column.name
                )));
            }
        };
        let locator = after
            .iter()
            .filter(|key| key.primary_key_ordinal.is_some())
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
                                "readback verification cannot resolve an unchanged row locator",
                            )
                        })
                } else {
                    Ok(key.clone())
                }
            })
            .collect::<io::Result<Vec<_>>>()?;
        let (predicates, params) =
            key_predicates_with_plans(&change.schema, &change.table, &locator, plans)?;
        let query = PreparedQuery {
            sql: format!(
                "SELECT {} FROM {} WHERE {predicates} LIMIT 2 FOR UPDATE",
                quote_identifier(&column.name),
                qualified_table(&change.schema, &change.table),
            ),
            params,
        };
        checks.push(ReadbackCheck {
            query,
            column: column.name.clone(),
            expected,
        });
    }
    Ok(checks)
}

fn verify_readback(
    tx: &mut mysql_driver::Transaction<'_>,
    check: &ReadbackCheck,
) -> io::Result<()> {
    let rows: Vec<Value> = tx
        .exec(&check.query.sql, check.query.params.clone())
        .map_err(io::Error::other)?;
    if rows.len() != 1 {
        return Err(capability_failure(format!(
            "carrier readback for column {} matched {} rows; transaction rolled back",
            check.column,
            rows.len()
        )));
    }
    let actual = rows.into_iter().next().expect("one readback row");
    match (&check.expected, actual) {
        (ReadbackExpected::SqlNull, Value::NULL) => Ok(()),
        (ReadbackExpected::SqlNull, _) => Err(capability_failure(format!(
            "carrier readback for column {} was not SQL NULL; transaction rolled back",
            check.column
        ))),
        (ReadbackExpected::LogicalValue(expected), Value::Bytes(bytes)) => {
            let recovered: LogicalValue = serde_json::from_slice(&bytes).map_err(|_| {
                capability_failure(format!(
                    "carrier readback for column {} is not a valid LogicalValue; transaction rolled back",
                    check.column
                ))
            })?;
            if &recovered == expected {
                Ok(())
            } else {
                Err(capability_failure(format!(
                    "carrier readback for column {} changed the LogicalValue; transaction rolled back",
                    check.column
                )))
            }
        }
        (ReadbackExpected::SourceRepresentationEnvelope(expected), Value::Bytes(actual)) => {
            let recovered: change_event::SourceRepresentationEnvelope =
                serde_json::from_slice(&actual).map_err(|_| {
                    capability_failure(format!(
                        "carrier readback for column {} is not a valid source envelope; transaction rolled back",
                        check.column
                    ))
                })?;
            recovered.validate().map_err(|_| {
                capability_failure(format!(
                    "carrier readback for column {} failed envelope integrity validation; transaction rolled back",
                    check.column
                ))
            })?;
            if actual == *expected {
                Ok(())
            } else {
                Err(capability_failure(format!(
                    "carrier readback for column {} changed the source envelope; transaction rolled back",
                    check.column
                )))
            }
        }
        (_, _) => Err(capability_failure(format!(
            "carrier readback for column {} returned an unexpected SQL type; transaction rolled back",
            check.column
        ))),
    }
}

impl SqlRenderer {
    fn write_change(&self, change: &RowChange) -> io::Result<(String, Vec<Value>)> {
        let table = qualified_table(&change.schema, &change.table);
        match change.operation {
            Operation::Insert => self.write_insert(&table, change),
            Operation::Update => self.write_update(&table, change),
            Operation::Delete => self.write_delete(&table, change),
        }
    }

    fn write_change_with_plans(
        &self,
        change: &RowChange,
        plans: &[ColumnConversionPlan],
    ) -> io::Result<(String, Vec<Value>)> {
        let table = qualified_table(&change.schema, &change.table);
        match change.operation {
            Operation::Insert => {
                let after = change.after.as_ref().ok_or_else(|| {
                    io::Error::other("INSERT ChangeEvent is missing its after image")
                })?;
                ensure_non_empty_row(after, "INSERT")?;
                let writable = writable_columns(after);
                if writable.is_empty() {
                    return Err(capability_failure("INSERT has no writable columns"));
                }
                let mut params = Vec::with_capacity(writable.len());
                let mut values = Vec::with_capacity(writable.len());
                for column in writable {
                    values.push(value_placeholder(change, column, plans));
                    params.push(bind_column_with_plan(change, column, plans)?);
                }
                Ok((
                    format!(
                        "INSERT INTO {table} ({}) VALUES ({});",
                        column_list(&writable_columns(after)),
                        values.join(", ")
                    ),
                    params,
                ))
            }
            Operation::Update => {
                let before = change.before.as_ref().ok_or_else(|| {
                    io::Error::other("UPDATE ChangeEvent is missing its before image")
                })?;
                let after = change.after.as_ref().ok_or_else(|| {
                    io::Error::other("UPDATE ChangeEvent is missing its after image")
                })?;
                ensure_non_empty_row(before, "UPDATE before")?;
                ensure_non_empty_row(after, "UPDATE after")?;
                let writable = writable_columns(after);
                if writable.is_empty() {
                    return Err(capability_failure("UPDATE has no writable columns"));
                }
                let assignments = writable
                    .iter()
                    .map(|column| {
                        format!(
                            "{} = {}",
                            quote_identifier(&column.name),
                            value_placeholder(change, column, plans)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut params = writable
                    .iter()
                    .map(|column| bind_column_with_plan(change, column, plans))
                    .collect::<io::Result<Vec<_>>>()?;
                let (predicates, key_params) =
                    key_predicates_with_plans(&change.schema, &change.table, before, plans)?;
                params.extend(key_params);
                Ok((
                    format!("UPDATE {table} SET {assignments} WHERE {predicates};"),
                    params,
                ))
            }
            Operation::Delete => {
                let before = change.before.as_ref().ok_or_else(|| {
                    io::Error::other("DELETE ChangeEvent is missing its before image")
                })?;
                ensure_non_empty_row(before, "DELETE before")?;
                let (predicates, params) =
                    key_predicates_with_plans(&change.schema, &change.table, before, plans)?;
                Ok((format!("DELETE FROM {table} WHERE {predicates};"), params))
            }
        }
    }

    fn write_insert(&self, table: &str, change: &RowChange) -> io::Result<(String, Vec<Value>)> {
        let after = change
            .after
            .as_ref()
            .ok_or_else(|| io::Error::other("INSERT ChangeEvent is missing its after image"))?;
        ensure_non_empty_row(after, "INSERT")?;
        let writable = writable_columns(after);
        if writable.is_empty() {
            return Err(capability_failure("INSERT has no writable columns"));
        }
        Ok((
            format!(
                "INSERT INTO {table} ({}) VALUES ({});",
                column_list(&writable),
                placeholders(writable.len())
            ),
            bind_columns(&writable)?,
        ))
    }

    fn write_update(&self, table: &str, change: &RowChange) -> io::Result<(String, Vec<Value>)> {
        let before = change
            .before
            .as_ref()
            .ok_or_else(|| io::Error::other("UPDATE ChangeEvent is missing its before image"))?;
        let after = change
            .after
            .as_ref()
            .ok_or_else(|| io::Error::other("UPDATE ChangeEvent is missing its after image"))?;
        ensure_non_empty_row(before, "UPDATE before")?;
        ensure_non_empty_row(after, "UPDATE after")?;

        let writable = writable_columns(after);
        let (assignments, mut params) = assignments(&writable)?;
        let (predicates, key_params) = key_predicates(before)?;
        params.extend(key_params);
        Ok((
            format!("UPDATE {table} SET {assignments} WHERE {predicates};"),
            params,
        ))
    }

    fn write_delete(&self, table: &str, change: &RowChange) -> io::Result<(String, Vec<Value>)> {
        let before = change
            .before
            .as_ref()
            .ok_or_else(|| io::Error::other("DELETE ChangeEvent is missing its before image"))?;
        ensure_non_empty_row(before, "DELETE before")?;
        let (predicates, params) = key_predicates(before)?;
        Ok((format!("DELETE FROM {table} WHERE {predicates};"), params))
    }
}

fn ensure_non_empty_row(row: &[ColumnDatum], label: &str) -> io::Result<()> {
    if row.is_empty() {
        return Err(capability_failure(format!("{label} image has no columns")));
    }
    Ok(())
}

pub(crate) fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
}

pub(crate) fn quote_identifier(identifier: &str) -> String {
    let quote = char::from(96);
    let escaped_quote = format!("{quote}{quote}");
    let escaped = identifier.replace(quote, &escaped_quote);
    format!("{quote}{escaped}{quote}")
}

fn writable_columns(row: &[ColumnDatum]) -> Vec<&ColumnDatum> {
    row.iter()
        .filter(|column| {
            !column.generated && !matches!(column.datum, Datum::Unavailable | Datum::Unchanged)
        })
        .collect()
}

fn column_list(row: &[&ColumnDatum]) -> String {
    row.iter()
        .map(|column| quote_identifier(&column.name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn placeholders(count: usize) -> String {
    std::iter::repeat_n("?", count)
        .collect::<Vec<_>>()
        .join(", ")
}

fn assignments(row: &[&ColumnDatum]) -> io::Result<(String, Vec<Value>)> {
    if row.is_empty() {
        return Err(capability_failure("UPDATE has no writable columns"));
    }
    Ok((
        row.iter()
            .map(|column| format!("{} = ?", quote_identifier(&column.name)))
            .collect::<Vec<_>>()
            .join(", "),
        bind_columns(row)?,
    ))
}

fn key_predicates(row: &[ColumnDatum]) -> io::Result<(String, Vec<Value>)> {
    let mut keys: Vec<_> = row
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .collect();
    keys.sort_by_key(|column| column.primary_key_ordinal);
    if keys.is_empty() {
        return Err(capability_failure(
            "table has no primary key; first Sink version requires one",
        ));
    }
    let mut params = Vec::new();
    let predicates = keys
        .into_iter()
        .map(|column| {
            let name = quote_identifier(&column.name);
            match &column.datum {
                Datum::Unavailable | Datum::Unchanged => Err(capability_failure(
                    "cannot use an absent value as a predicate",
                )),
                Datum::Null => Ok(format!("{name} IS NULL")),
                Datum::Value(LogicalValue::Text { .. } | LogicalValue::Binary { .. }) => {
                    params.push(bind_datum(&column.datum)?);
                    Ok(format!("CAST({name} AS BINARY) = CAST(? AS BINARY)"))
                }
                Datum::Value(_) => {
                    params.push(bind_datum(&column.datum)?);
                    Ok(format!("{name} = ?"))
                }
                Datum::SourceRepresentationEnvelope(_) => Err(capability_failure(
                    "source representation envelopes cannot be used as a row locator",
                )),
            }
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok((predicates.join(" AND "), params))
}

fn bind_columns(row: &[&ColumnDatum]) -> io::Result<Vec<Value>> {
    row.iter().map(|column| bind_datum(&column.datum)).collect()
}

fn bind_snapshot_columns(row: &[&ColumnDatum]) -> io::Result<Vec<Value>> {
    row.iter()
        .map(|column| match &column.datum {
            Datum::Value(value @ LogicalValue::Spatial { .. }) => mysql_spatial_value(value),
            Datum::Value(LogicalValue::Text {
                bytes_base64url, ..
            }) => Ok(Value::Bytes(decode_bytes(bytes_base64url)?)),
            datum => bind_datum(datum),
        })
        .collect()
}

fn bind_column_with_plan(
    change: &RowChange,
    column: &ColumnDatum,
    plans: &[ColumnConversionPlan],
) -> io::Result<Value> {
    bind_datum_with_plan(&change.schema, &change.table, column, plans)
}

fn bind_datum_with_plan(
    schema: &str,
    table: &str,
    column: &ColumnDatum,
    plans: &[ColumnConversionPlan],
) -> io::Result<Value> {
    let plan = column_plan(schema, table, column, plans);
    match &column.datum {
        Datum::Unavailable | Datum::Unchanged => Err(capability_failure(
            "cannot render an unavailable or unchanged datum",
        )),
        Datum::Null => Ok(Value::NULL),
        Datum::Value(value) => match plan {
            Some(plan)
                if plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("native_cast") =>
            {
                match value {
                    LogicalValue::Spatial { .. } => mysql_spatial_value(value),
                    _ => bind_logical_value(value).or_else(|_| {
                        crate::value_conversion::native_input_text(value)
                            .map(|text| Value::Bytes(text.into_bytes()))
                            .map_err(io::Error::other)
                    }),
                }
            }
            Some(plan)
                if plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    .is_some_and(|kind| matches!(kind, "recursive" | "logical_value_json")) =>
            {
                Ok(Value::Bytes(logical_value_json(value)?.into_bytes()))
            }
            Some(_) if matches!(value, LogicalValue::Text { .. }) => {
                let LogicalValue::Text {
                    charset,
                    bytes_base64url,
                    ..
                } = value
                else {
                    unreachable!("guarded text LogicalValue")
                };
                mysql_charset_name(charset)?;
                Ok(Value::Bytes(decode_bytes(bytes_base64url)?))
            }
            Some(plan)
                if plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("spatial") =>
            {
                mysql_spatial_value(value)
            }
            _ => bind_logical_value(value),
        },
        Datum::SourceRepresentationEnvelope(envelope) => match plan {
            Some(plan)
                if plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("source_representation") =>
            {
                change_event::validate_source_representation_envelope_against_plan(plan, envelope)
                    .map_err(io::Error::other)?;
                Ok(Value::Bytes(
                    serde_json::to_vec(envelope).map_err(io::Error::other)?,
                ))
            }
            Some(plan)
                if plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("native_cast") =>
            {
                Ok(Value::Bytes(
                    envelope.raw_bytes().map_err(capability_failure)?,
                ))
            }
            _ => Err(capability_failure(
                "MySQL Sink has no qualified carrier plan for source representation envelopes",
            )),
        },
    }
}

fn key_predicates_with_plans(
    schema: &str,
    table: &str,
    row: &[ColumnDatum],
    plans: &[ColumnConversionPlan],
) -> io::Result<(String, Vec<Value>)> {
    let mut keys: Vec<_> = row
        .iter()
        .filter(|column| column.primary_key_ordinal.is_some())
        .collect();
    keys.sort_by_key(|column| column.primary_key_ordinal);
    if keys.is_empty() {
        return Err(capability_failure(
            "table has no primary key; first Sink version requires one",
        ));
    }
    let mut params = Vec::new();
    let predicates = keys
        .into_iter()
        .map(|column| {
            let name = quote_identifier(&column.name);
            match &column.datum {
                Datum::Unavailable | Datum::Unchanged => Err(capability_failure(
                    "cannot use an absent value as a predicate",
                )),
                Datum::Null => Ok(format!("{name} IS NULL")),
                Datum::Value(LogicalValue::Text { .. } | LogicalValue::Binary { .. }) => {
                    params.push(bind_datum_with_plan(schema, table, column, plans)?);
                    Ok(format!(
                        "CAST({name} AS BINARY) = CAST({} AS BINARY)",
                        value_placeholder_for_key(schema, table, column, plans)
                    ))
                }
                Datum::Value(_) => {
                    params.push(bind_datum_with_plan(schema, table, column, plans)?);
                    Ok(format!(
                        "{name} = {}",
                        value_placeholder_for_key(schema, table, column, plans)
                    ))
                }
                Datum::SourceRepresentationEnvelope(_) => Err(capability_failure(
                    "source representation envelopes cannot be used as a row locator",
                )),
            }
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok((predicates.join(" AND "), params))
}

fn ensure_supported_change_with_plans(
    change: &RowChange,
    plans: &[ColumnConversionPlan],
) -> io::Result<()> {
    let identity = change
        .after
        .as_ref()
        .or(change.before.as_ref())
        .expect("validated image");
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
    if !image
        .iter()
        .any(|column| column.primary_key_ordinal.is_some())
    {
        return Err(capability_failure("row has no primary key"));
    }
    for column in image.iter().filter(|column| !column.generated) {
        if matches!(&column.datum, Datum::Unavailable | Datum::Unchanged) {
            continue;
        }
        let plan = column_plan(&change.schema, &change.table, column, plans);
        let kind = plan.and_then(|plan| {
            plan.target
                .parameters
                .get("conversion_kind")
                .map(String::as_str)
        });
        if matches!(
            kind,
            Some("recursive" | "logical_value_json" | "source_representation" | "spatial")
        ) || matches!(&column.datum, Datum::SourceRepresentationEnvelope(_))
            || matches!(&column.datum, Datum::Value(LogicalValue::Text { .. }))
            || kind == Some("native_cast")
        {
            bind_column_with_plan(change, column, plans)?;
        } else if let Datum::Value(value) = &column.datum {
            ensure_source_value_type(&column.native_type, value, column.primary_key_ordinal)?;
            bind_logical_value(value)
                .map_err(|error| capability_failure(format!("column {}: {error}", column.name)))?;
        }
    }
    Ok(())
}

fn logical_value_json(value: &LogicalValue) -> io::Result<String> {
    serde_json::to_string(value).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn mysql_spatial_value(value: &LogicalValue) -> io::Result<Value> {
    let LogicalValue::Spatial {
        format,
        bytes_base64url,
        srid,
        ..
    } = value
    else {
        return Err(capability_failure(
            "the spatial conversion plan received another LogicalValue family",
        ));
    };
    if *format != change_event::SpatialFormat::Wkb {
        return Err(capability_failure(
            "MySQL spatial writes require a qualified WKB value",
        ));
    }
    let srid = srid.ok_or_else(|| capability_failure("MySQL spatial writes require an SRID"))?;
    let srid = u32::try_from(srid)
        .map_err(|_| capability_failure("MySQL spatial SRID is outside the native range"))?;
    let wkb = decode_bytes(bytes_base64url)?;
    let mut bytes = if TARGET_VERSION == "5.7" {
        srid.to_le_bytes().to_vec()
    } else {
        Vec::new()
    };
    bytes.extend_from_slice(&wkb);
    Ok(Value::Bytes(bytes))
}

fn mysql_invalid_temporal_value(kind: &str, raw: &str) -> io::Result<Value> {
    let separators: &[(usize, u8)] = match kind {
        "mysql.date" => &[(4, b'-'), (7, b'-')],
        "mysql.datetime" | "mysql.timestamp" => &[
            (4, b'-'),
            (7, b'-'),
            (10, b' '),
            (13, b':'),
            (16, b':'),
            (19, b'.'),
        ],
        _ => return Err(capability_failure("unqualified invalid temporal kind")),
    };
    let expected_len = if kind == "mysql.date" { 10 } else { 26 };
    if raw.len() != expected_len
        || !raw.bytes().enumerate().all(|(index, byte)| {
            separators
                .iter()
                .find(|(position, _)| *position == index)
                .map_or(byte.is_ascii_digit(), |(_, separator)| byte == *separator)
        })
    {
        return Err(capability_failure(
            "invalid temporal raw spelling is outside the MySQL qualified format",
        ));
    }
    Ok(Value::Bytes(raw.as_bytes().to_vec()))
}

fn mysql_charset_name(charset: &str) -> io::Result<&str> {
    if charset.is_empty()
        || !charset
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(capability_failure("invalid MySQL charset identifier"));
    }
    Ok(charset)
}

fn bind_datum(datum: &Datum) -> io::Result<Value> {
    match datum {
        Datum::Unavailable | Datum::Unchanged => Err(capability_failure(
            "cannot render an unavailable or unchanged datum",
        )),
        Datum::Null => Ok(Value::NULL),
        Datum::Value(value) => bind_logical_value(value),
        Datum::SourceRepresentationEnvelope(_) => Err(capability_failure(
            "MySQL Sink has no qualified carrier plan for source representation envelopes",
        )),
    }
}

fn bind_logical_value(value: &LogicalValue) -> io::Result<Value> {
    match value {
        LogicalValue::Boolean { value } => Ok(Value::Int(i64::from(*value))),
        LogicalValue::Uuid { value } => {
            validate_uuid(value)?;
            Ok(Value::Bytes(value.as_bytes().to_vec()))
        }
        LogicalValue::Integer { signed, value, .. } => {
            if *signed {
                value
                    .parse::<i64>()
                    .map(Value::Int)
                    .map_err(|_| capability_failure("signed integer is outside MySQL range"))
            } else {
                value
                    .parse::<u64>()
                    .map(Value::UInt)
                    .map_err(|_| capability_failure("unsigned integer is outside MySQL range"))
            }
        }
        LogicalValue::Decimal { unscaled, scale } => {
            let digits = unscaled.strip_prefix(['-', '+']).unwrap_or(unscaled);
            if digits.len() > 65 || !(0..=30).contains(scale) {
                return Err(capability_failure(
                    "DECIMAL precision exceeds the MySQL target capability",
                ));
            }
            let value = render_decimal(
                unscaled,
                usize::try_from(*scale).map_err(|_| capability_failure("invalid DECIMAL scale"))?,
            )?;
            Ok(Value::Bytes(value.into_bytes()))
        }
        LogicalValue::Float { bits, ieee754_hex } => match bits {
            32 => {
                let value = f32::from_bits(
                    parse_hex_bits(ieee754_hex, 8)
                        .map_err(|error| capability_failure(error.to_string()))?
                        as u32,
                );
                if value.is_finite() {
                    Ok(Value::Float(value))
                } else {
                    Err(capability_failure(
                        "MySQL does not preserve non-finite FLOAT values",
                    ))
                }
            }
            64 => {
                let value = f64::from_bits(
                    parse_hex_bits(ieee754_hex, 16)
                        .map_err(|error| capability_failure(error.to_string()))?,
                );
                if value.is_finite() {
                    Ok(Value::Double(value))
                } else {
                    Err(capability_failure(
                        "MySQL does not preserve non-finite DOUBLE values",
                    ))
                }
            }
            _ => Err(capability_failure("unsupported floating point width")),
        },
        LogicalValue::Text {
            charset,
            bytes_base64url,
            ..
        } => {
            if !matches!(charset.to_ascii_lowercase().as_str(), "utf8" | "utf8mb4") {
                return Err(capability_failure(format!(
                    "text charset {charset} has no qualified MySQL mapping"
                )));
            }
            Ok(Value::Bytes(decode_bytes(bytes_base64url)?))
        }
        LogicalValue::Binary { bytes_base64url } => {
            Ok(Value::Bytes(decode_bytes(bytes_base64url)?))
        }
        LogicalValue::BitString {
            bytes_base64url, ..
        } => Ok(Value::Bytes(decode_bytes(bytes_base64url)?)),
        LogicalValue::Date { year, month, day } => {
            Ok(Value::Date(mysql_year(*year)?, *month, *day, 0, 0, 0, 0))
        }
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } => Ok(Value::Date(
            mysql_year(*year)?,
            *month,
            *day,
            *hour,
            *minute,
            *second,
            *microsecond,
        )),
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } => Ok(Value::Time(false, 0, *hour, *minute, *second, *microsecond)),
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } => {
            let days = hours / 24;
            let hours = hours % 24;
            let days =
                u32::try_from(days).map_err(|_| capability_failure("duration is too large"))?;
            Ok(Value::Time(
                *negative,
                days,
                u8::try_from(hours).unwrap_or(0),
                *minutes,
                *seconds,
                *microsecond,
            ))
        }
        LogicalValue::Instant {
            unix_seconds,
            nanoseconds,
        } => unix_instant_value(unix_seconds, *nanoseconds),
        LogicalValue::Year { value } => {
            Ok(Value::UInt(u64::try_from(*value).map_err(|_| {
                capability_failure("negative YEAR is unsupported")
            })?))
        }
        LogicalValue::InvalidTemporal { kind, raw } => mysql_invalid_temporal_value(kind, raw),
        LogicalValue::Enum { label } => Ok(Value::Bytes(label.as_bytes().to_vec())),
        LogicalValue::Set { members } => Ok(Value::Bytes(members.join(",").into_bytes())),
        LogicalValue::Spatial { .. }
        | LogicalValue::Array { .. }
        | LogicalValue::ArrayWithMetadata { .. }
        | LogicalValue::Struct { .. }
        | LogicalValue::Map { .. }
        | LogicalValue::Range { .. }
        | LogicalValue::MultiRange { .. }
        | LogicalValue::Null
        | LogicalValue::OffsetTime { .. }
        | LogicalValue::CalendarInterval { .. }
        | LogicalValue::TemporalInfinity { .. }
        | LogicalValue::Network { .. }
        | LogicalValue::Xml { .. }
        | LogicalValue::Domain { .. }
        | LogicalValue::Raw { .. } => Err(capability_failure(
            "MySQL 5.7 has no qualified target representation for this structured value",
        )),
        LogicalValue::Json { value } => {
            let json = render_json(value).map_err(|error| capability_failure(error.to_string()))?;
            Ok(Value::Bytes(json.into_bytes()))
        }
    }
}

fn unix_instant_value(seconds: &str, nanoseconds: u32) -> io::Result<Value> {
    if nanoseconds > 999_999_999 || !nanoseconds.is_multiple_of(1_000) {
        return Err(capability_failure(
            "MySQL target supports TIMESTAMP precision only through microseconds",
        ));
    }
    let seconds = validate_integer(seconds, true)?
        .parse::<i64>()
        .map_err(|_| capability_failure("instant seconds are outside MySQL range"))?;
    let days = seconds.div_euclid(86_400);
    let day_seconds = seconds.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let month_part = (5 * doy + 2) / 153;
    let day = doy - (153 * month_part + 2) / 5 + 1;
    let month = month_part + if month_part < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    if !(1..=65_535).contains(&year) {
        return Err(capability_failure("instant is outside MySQL date range"));
    }
    Ok(Value::Date(
        year as u16,
        month as u8,
        day as u8,
        (day_seconds / 3_600) as u8,
        ((day_seconds % 3_600) / 60) as u8,
        (day_seconds % 60) as u8,
        nanoseconds / 1_000,
    ))
}

fn decode_bytes(value: &str) -> io::Result<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn validate_integer(value: &str, signed: bool) -> io::Result<String> {
    let digits = if signed {
        value.strip_prefix(['-', '+']).unwrap_or(value)
    } else {
        value
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid integer literal {value:?}"),
        ));
    }
    if !signed && value.starts_with('-') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsigned integer cannot be negative: {value:?}"),
        ));
    }
    Ok(value.to_owned())
}

fn render_decimal(unscaled: &str, scale: usize) -> io::Result<String> {
    let negative = unscaled.starts_with('-');
    let digits = unscaled.strip_prefix(['-', '+']).unwrap_or(unscaled);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid decimal unscaled value {unscaled:?}"),
        ));
    }
    if scale == 0 {
        return Ok(format!("{}{}", if negative { "-" } else { "" }, digits));
    }

    let value = if digits.len() > scale {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    };
    Ok(format!("{}{}", if negative { "-" } else { "" }, value))
}

fn mysql_year(year: i32) -> io::Result<u16> {
    u16::try_from(year).map_err(|_| capability_failure("year is outside the MySQL driver range"))
}

fn render_float(bits: u8, hexadecimal: &str) -> io::Result<String> {
    match bits {
        32 => {
            let raw = parse_hex_bits(hexadecimal, 8)?;
            let value = f32::from_bits(raw as u32);
            if !value.is_finite() {
                return Err(io::Error::other(
                    "MySQL SQL output does not support non-finite FLOAT values",
                ));
            }
            Ok(if value == 0.0 && value.is_sign_negative() {
                "-0.0".to_owned()
            } else {
                value.to_string()
            })
        }
        64 => {
            let raw = parse_hex_bits(hexadecimal, 16)?;
            let value = f64::from_bits(raw);
            if !value.is_finite() {
                return Err(io::Error::other(
                    "MySQL SQL output does not support non-finite DOUBLE values",
                ));
            }
            Ok(if value == 0.0 && value.is_sign_negative() {
                "-0.0".to_owned()
            } else {
                value.to_string()
            })
        }
        _ => Err(io::Error::other(format!(
            "unsupported floating point width: {bits}"
        ))),
    }
}

fn parse_hex_bits(value: &str, width: usize) -> io::Result<u64> {
    if value.len() != width || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid IEEE-754 bit pattern {value:?}"),
        ));
    }
    u64::from_str_radix(value, 16)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn render_json(value: &JsonValue) -> io::Result<String> {
    match value {
        JsonValue::Null => Ok("null".to_owned()),
        JsonValue::Boolean(value) => Ok(value.to_string()),
        JsonValue::String(value) => serde_json::to_string(value)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
        JsonValue::SignedInteger(value) => validate_integer(value, true),
        JsonValue::UnsignedInteger(value) => validate_integer(value, false),
        JsonValue::DoubleBits(value) => render_json_double(value),
        JsonValue::Decimal { unscaled, scale } => render_decimal(unscaled, *scale),
        JsonValue::Array(values) => {
            let items = values
                .iter()
                .map(render_json)
                .collect::<io::Result<Vec<_>>>()?;
            Ok(format!("[{}]", items.join(",")))
        }
        JsonValue::Object(entries) => {
            let items = entries
                .iter()
                .map(render_json_entry)
                .collect::<io::Result<Vec<_>>>()?;
            Ok(format!("{{{}}}", items.join(",")))
        }
    }
}

fn render_json_double(value: &str) -> io::Result<String> {
    let mut rendered = render_float(64, value)?;
    if !rendered.contains(['.', 'e', 'E']) {
        rendered.push_str(".0");
    }
    Ok(rendered)
}

fn ensure_supported_change(change: &RowChange, allow_keyless_insert: bool) -> io::Result<()> {
    let require_primary_key = !allow_keyless_insert || change.operation != Operation::Insert;
    let identity = change
        .after
        .as_ref()
        .or(change.before.as_ref())
        .expect("validated image");
    ensure_supported_image(identity, require_primary_key)?;
    if let Some(before) = &change.before {
        ensure_supported_image(before, require_primary_key)?;
    }
    if let Some(after) = &change.after {
        ensure_supported_image(after, require_primary_key)?;
    }
    Ok(())
}
fn ensure_supported_image(image: &[ColumnDatum], require_primary_key: bool) -> io::Result<()> {
    if require_primary_key
        && !image
            .iter()
            .any(|column| column.primary_key_ordinal.is_some())
    {
        return Err(capability_failure("row has no primary key"));
    }
    for column in image.iter().filter(|column| !column.generated) {
        if let Datum::Value(value) = &column.datum {
            ensure_source_value_type(&column.native_type, value, column.primary_key_ordinal)?;
            bind_logical_value(value)
                .map_err(|error| capability_failure(format!("column {}: {error}", column.name)))?;
        }
    }
    Ok(())
}

fn ensure_supported_snapshot_image(image: &[ColumnDatum]) -> io::Result<()> {
    if !image
        .iter()
        .any(|column| column.primary_key_ordinal.is_some())
    {
        return Err(capability_failure("row has no primary key"));
    }
    for column in image.iter().filter(|column| !column.generated) {
        if let Datum::Value(value) = &column.datum {
            ensure_source_value_type(&column.native_type, value, column.primary_key_ordinal)?;
            match value {
                LogicalValue::Text {
                    charset,
                    bytes_base64url,
                    ..
                } => {
                    mysql_charset_name(charset)?;
                    decode_bytes(bytes_base64url)?;
                }
                LogicalValue::Spatial { .. } => {
                    mysql_spatial_value(value)?;
                }
                _ => {
                    bind_logical_value(value).map_err(|error| {
                        capability_failure(format!("column {}: {error}", column.name))
                    })?;
                }
            }
        }
    }
    Ok(())
}

fn ensure_source_value_type(
    native_type: &str,
    value: &LogicalValue,
    key: Option<usize>,
) -> io::Result<()> {
    let native_type = native_type.trim().to_ascii_lowercase();
    match value {
        LogicalValue::Boolean { .. }
            if !matches!(native_type.as_str(), "boolean" | "bool" | "tinyint(1)") =>
        {
            Err(capability_failure(format!(
                "Boolean value does not match its source or target type {native_type:?}"
            )))
        }
        LogicalValue::Uuid { .. } if native_type != "uuid" => Err(capability_failure(
            "Uuid value does not match its source type",
        )),
        LogicalValue::Boolean { .. } | LogicalValue::Uuid { .. } if key.is_some() => Err(
            capability_failure("Boolean and Uuid conversions cannot be used for a key"),
        ),
        _ => Ok(()),
    }
}

fn validate_uuid(value: &str) -> io::Result<()> {
    if value.len() != 36
        || !value.bytes().enumerate().all(|(index, byte)| {
            matches!(index, 8 | 13 | 18 | 23)
                .then_some(byte == b'-')
                .unwrap_or(byte.is_ascii_hexdigit())
        })
    {
        return Err(capability_failure("Uuid value is not in canonical form"));
    }
    Ok(())
}

fn capability_failure(message: impl std::fmt::Display) -> io::Error {
    io::Error::other(TargetCapabilityFailure::new(format!(
        "Target Capability Failure: {message}"
    )))
}

fn render_json_entry(entry: &JsonEntry) -> io::Result<String> {
    let key = serde_json::to_string(&entry.key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(format!("{key}:{}", render_json(&entry.value)?))
}

fn sanitize_comment(value: &str) -> String {
    value.replace(['\r', '\n'], " ")
}

/// Snapshot SQL carries no invented source transaction ID or binlog event cursor.
pub struct SnapshotSql {
    statements: Vec<String>,
    parameters: Vec<Vec<Value>>,
}
impl SnapshotSql {
    pub fn statements(&self) -> impl Iterator<Item = &str> {
        self.statements.iter().map(String::as_str)
    }
    pub fn parameters(&self) -> impl Iterator<Item = &[Value]> {
        self.parameters.iter().map(Vec::as_slice)
    }
}
pub fn snapshot_sql(validated: &change_event::ValidatedSnapshotBatch) -> io::Result<SnapshotSql> {
    let batch = validated.batch();
    let table = qualified_table(&batch.schema, &batch.table);
    if batch.schema.eq_ignore_ascii_case("CDC") {
        return Err(capability_failure("CDC is reserved"));
    }
    let mut statements = Vec::new();
    let mut parameters = Vec::new();
    for row in &batch.rows {
        ensure_supported_snapshot_image(row)?;
        let writable = writable_columns(row);
        if writable.is_empty() {
            return Err(capability_failure("snapshot has no writable columns"));
        }
        let placeholders = writable
            .iter()
            .map(|column| match &column.datum {
                Datum::Value(LogicalValue::Spatial { srid, .. }) if TARGET_VERSION != "5.7" => {
                    Ok(srid.map_or_else(
                        || "ST_GeomFromWKB(?)".into(),
                        |srid| format!("ST_GeomFromWKB(?, {srid})"),
                    ))
                }
                Datum::Value(LogicalValue::Text { charset, .. }) => Ok(format!(
                    "CONVERT(CAST(? AS BINARY) USING {})",
                    mysql_charset_name(charset)?
                )),
                _ => Ok("?".into()),
            })
            .collect::<io::Result<Vec<String>>>()?
            .join(", ");
        statements.push(format!(
            "INSERT INTO {table} ({}) VALUES ({placeholders});",
            column_list(&writable)
        ));
        parameters.push(bind_snapshot_columns(&writable)?);
    }
    Ok(SnapshotSql {
        statements,
        parameters,
    })
}
pub(crate) fn execute_snapshot(
    tx: &mut mysql_driver::Transaction<'_>,
    plan: &SnapshotSql,
) -> io::Result<()> {
    for (statement, parameters) in plan.statements.iter().zip(&plan.parameters) {
        tx.exec_drop(statement, parameters.clone())
            .map_err(io::Error::other)?;
        if tx.warnings() != 0 || tx.affected_rows() != 1 {
            return Err(io::Error::other(
                "snapshot INSERT warnings or unexpected affected rows; rolling back",
            ));
        }
    }
    Ok(())
}
/// Lock and recheck inside the final write transaction as well as before source locking.
pub(crate) fn snapshot_targets(
    conn: &mut impl Queryable,
    tables: &[change_event::SnapshotTable],
    lock: bool,
) -> io::Result<()> {
    if tables.is_empty() {
        return Err(capability_failure("snapshot scope is empty"));
    }
    for table in tables {
        if table.schema.eq_ignore_ascii_case("CDC") {
            return Err(capability_failure("CDC is reserved"));
        }
        let name = qualified_table(&table.schema, &table.table);
        let present: Option<u8> = conn
            .query_first(format!(
                "SELECT 1 FROM {name} LIMIT 1{}",
                if lock { " FOR UPDATE" } else { "" }
            ))
            .map_err(io::Error::other)?;
        if present.is_some() {
            return Err(io::Error::other(format!(
                "全量同步要求目的表为空：{name}；未删除任何已有数据"
            )));
        }
        let engine: Option<String> = conn.exec_first("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", (&table.schema, &table.table)).map_err(io::Error::other)?;
        if engine.as_deref() != Some("InnoDB") {
            return Err(capability_failure("snapshot targets require InnoDB"));
        }
        let triggers: u64 = conn.exec_first("SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?", (&table.schema, &table.table)).map_err(io::Error::other)?.unwrap_or(0);
        let foreign_keys: u64 = conn.exec_first("SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE WHERE (TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL) OR (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?)", (&table.schema, &table.table, &table.schema, &table.table)).map_err(io::Error::other)?.unwrap_or(0);
        if triggers != 0 || foreign_keys != 0 {
            return Err(capability_failure(format!(
                "{name}: 第一版全量同步暂不支持目的端触发器或外键"
            )));
        }
    }
    Ok(())
}
