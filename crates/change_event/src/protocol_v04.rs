//! Opt-in v0.4 definition-bound transaction transport. Historical transactions
//! remain readable through the v0.3 reader without invented definition evidence.
use crate::{
    ChangeTransaction, ColumnDatum, ConnectorIdentity, ConversionRepresentationClass, Datum,
    LogicalType, RowChange, ServerBuildIdentity, Source, SourceCursor, TargetColumnMetadata,
    ValidatedTransaction, stable_digest, validate,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    io::{self, BufRead},
};

pub const V04_FORMAT: &str = "cdc.change-event-json.v0.4";
pub const V04_TARGET_RECOMMENDATION_CONTRACT: &str = "cdc.type-conversion.v1";
const MAX_TRANSACTION_BYTES: usize = 64 * 1024 * 1024;

/// Database-neutral result data published by a version-owned Sink rule.
/// It contains no conversion policy; the Sink fills and seals every field.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct V04TargetRecommendation {
    pub contract: String,
    pub source_definition_fingerprint: String,
    pub source_column: String,
    pub target: ConnectorIdentity,
    pub native_declaration: String,
    pub key_parameters: BTreeMap<String, String>,
    pub representation: ConversionRepresentationClass,
    pub input_expression_id: String,
    pub input_expression: String,
    pub required_conditions: BTreeMap<String, String>,
    pub explanation: String,
    pub digest: String,
}

impl V04TargetRecommendation {
    pub fn seal(mut self) -> Self {
        self.contract = V04_TARGET_RECOMMENDATION_CONTRACT.into();
        self.digest = self.compute_digest();
        self
    }

    pub fn verify_digest(&self) -> bool {
        self.contract == V04_TARGET_RECOMMENDATION_CONTRACT
            && !self.source_definition_fingerprint.is_empty()
            && !self.source_column.is_empty()
            && !self.target.kind.is_empty()
            && !self.target.version.is_empty()
            && !self.native_declaration.is_empty()
            && !self.input_expression_id.is_empty()
            && !self.input_expression.is_empty()
            && !self.explanation.is_empty()
            && self.digest == self.compute_digest()
    }

    fn compute_digest(&self) -> String {
        stable_digest(&(
            &self.contract,
            &self.source_definition_fingerprint,
            &self.source_column,
            &self.target,
            &self.native_declaration,
            &self.key_parameters,
            &self.representation,
            &self.input_expression_id,
            &self.input_expression,
            &self.required_conditions,
            &self.explanation,
        ))
    }
}

/// A recommendation bound to an observed target column and catalog probe.
/// A blocked result is durable evidence of the exact mismatch seen by preflight.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct V04TargetAssessment {
    pub recommendation: V04TargetRecommendation,
    pub target_build: ServerBuildIdentity,
    pub target_database: String,
    pub target_table: String,
    pub observed_column: TargetColumnMetadata,
    pub observed_native_type: String,
    pub target_probe_digest: String,
    pub qualified: bool,
    pub block_reason: Option<String>,
    pub digest: String,
}

impl V04TargetAssessment {
    pub fn seal(mut self) -> Self {
        self.digest = self.compute_digest();
        self
    }

    pub fn verify_digest(&self) -> bool {
        self.recommendation.verify_digest()
            && !self.target_build.product.is_empty()
            && !self.target_build.version.is_empty()
            && !self.target_database.is_empty()
            && !self.target_table.is_empty()
            && !self.observed_column.definition_fingerprint.is_empty()
            && self.observed_native_type == self.observed_column.native_type
            && !self.observed_native_type.is_empty()
            && !self.target_probe_digest.is_empty()
            && self.qualified == self.block_reason.is_none()
            && self.digest == self.compute_digest()
    }

    fn compute_digest(&self) -> String {
        stable_digest(&(
            &self.recommendation,
            &self.target_build,
            &self.target_database,
            &self.target_table,
            &self.observed_column,
            &self.observed_native_type,
            &self.target_probe_digest,
            self.qualified,
            &self.block_reason,
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct V04ColumnDefinition {
    pub ordinal: usize,
    pub name: String,
    pub native_type: String,
    /// Source-proven limits on the entire declared value domain. A missing
    /// limit cannot be inferred from a sampled row or database name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_domain: Option<V04ValueDomain>,
    /// Stable source-catalog identity when the Source can report one. This is
    /// separate from `native_type`, which may be a display declaration (for
    /// example a PostgreSQL enum label list) that does not contain the catalog name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_type_identity: Option<String>,
    pub logical_type: Option<LogicalType>,
    pub primary_key_ordinal: Option<usize>,
    /// Whether the source catalog confirms this column participates in any
    /// unique index or constraint. `None` means the Source did not provide
    /// enough catalog evidence to safely use a carrier for this column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_constraint_member: Option<bool>,
    /// Source catalog proves that a complete, non-partial, single-column
    /// unique key covers this value. A mere unique-key membership is not
    /// enough evidence because it may belong to a composite key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_singleton_full_value: Option<bool>,
    pub nullable: bool,
    pub generated: bool,
    pub collation: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum V04ValueDomain {
    FiniteFloat,
    /// Every JSON number is decoded as an exact decimal, including nested values.
    JsonDecimalNumbers,
    DateYears1000To9999,
    DateYearsMinus4713To5874897OrInfinity,
    LocalDatetimeYears1000To9999,
    LocalDatetimeYearsMinus4713To294276OrInfinity,
    InstantYearsMinus4713To294276OrInfinity,
    MySqlTimestamp1970To2038,
    DurationWithin838Hours,
    /// The declared interval cannot contain positive or negative infinity.
    CalendarIntervalFinite,
    YearZeroOr1901To2155,
}

impl V04ValueDomain {
    fn contains(self, value: &crate::LogicalValue) -> bool {
        match (self, value) {
            (
                Self::FiniteFloat,
                crate::LogicalValue::Float {
                    bits: 32,
                    ieee754_hex,
                },
            ) => u32::from_str_radix(ieee754_hex, 16)
                .is_ok_and(|bits| f32::from_bits(bits).is_finite()),
            (
                Self::FiniteFloat,
                crate::LogicalValue::Float {
                    bits: 64,
                    ieee754_hex,
                },
            ) => u64::from_str_radix(ieee754_hex, 16)
                .is_ok_and(|bits| f64::from_bits(bits).is_finite()),
            (Self::JsonDecimalNumbers, crate::LogicalValue::Json { value }) => {
                json_has_decimal_numbers(value)
            }
            (Self::DateYears1000To9999, crate::LogicalValue::Date { year, .. }) => {
                (1000..=9999).contains(year)
            }
            (
                Self::DateYearsMinus4713To5874897OrInfinity,
                crate::LogicalValue::Date { year, month, day },
            ) => {
                (*year, *month, *day) >= (-4713, 11, 24)
                    && (*year, *month, *day) <= (5_874_897, 12, 31)
            }
            (
                Self::DateYearsMinus4713To5874897OrInfinity,
                crate::LogicalValue::TemporalInfinity {
                    kind: crate::TemporalInfinityKind::Date,
                    ..
                },
            ) => true,
            (
                Self::LocalDatetimeYears1000To9999,
                crate::LogicalValue::LocalDatetime {
                    year,
                    month,
                    day,
                    hour,
                    minute,
                    second,
                    microsecond,
                },
            ) => {
                *hour < 24
                    && (*year, *month, *day, *hour, *minute, *second, *microsecond)
                        >= (1000, 1, 1, 0, 0, 0, 0)
                    && (*year, *month, *day, *hour, *minute, *second, *microsecond)
                        <= (9999, 12, 31, 23, 59, 59, 499_999)
            }
            (
                Self::LocalDatetimeYearsMinus4713To294276OrInfinity,
                crate::LogicalValue::LocalDatetime {
                    year,
                    month,
                    day,
                    hour,
                    minute,
                    second,
                    microsecond,
                },
            ) => {
                *hour < 24
                    && (*year, *month, *day, *hour, *minute, *second, *microsecond)
                        >= (-4713, 11, 24, 0, 0, 0, 0)
                    && (*year, *month, *day, *hour, *minute, *second, *microsecond)
                        <= (294_276, 12, 31, 23, 59, 59, 999_999)
            }
            (
                Self::LocalDatetimeYearsMinus4713To294276OrInfinity,
                crate::LogicalValue::TemporalInfinity {
                    kind: crate::TemporalInfinityKind::LocalDatetime,
                    ..
                },
            ) => true,
            (
                Self::InstantYearsMinus4713To294276OrInfinity,
                crate::LogicalValue::Instant {
                    unix_seconds,
                    nanoseconds,
                },
            ) => unix_seconds.parse::<i64>().is_ok_and(|seconds| {
                seconds >= days_from_civil(-4713, 11, 24) * 86_400
                    && seconds < days_from_civil(294_277, 1, 1) * 86_400
                    && nanoseconds.is_multiple_of(1_000)
            }),
            (
                Self::InstantYearsMinus4713To294276OrInfinity,
                crate::LogicalValue::TemporalInfinity {
                    kind: crate::TemporalInfinityKind::Instant,
                    ..
                },
            ) => true,
            (
                Self::MySqlTimestamp1970To2038,
                crate::LogicalValue::Instant {
                    unix_seconds,
                    nanoseconds,
                },
            ) => {
                unix_seconds
                    .parse::<i64>()
                    .is_ok_and(|seconds| (1..=2_147_483_647).contains(&seconds))
                    && nanoseconds.is_multiple_of(1_000)
            }
            (Self::MySqlTimestamp1970To2038, crate::LogicalValue::InvalidTemporal { kind, .. }) => {
                kind == "mysql.timestamp"
            }
            (Self::CalendarIntervalFinite, crate::LogicalValue::CalendarInterval { .. }) => true,
            (
                Self::DurationWithin838Hours,
                crate::LogicalValue::Duration {
                    hours,
                    minutes,
                    seconds,
                    microsecond,
                    ..
                },
            ) => (*hours, *minutes, *seconds, *microsecond) <= (838, 59, 59, 0),
            (Self::YearZeroOr1901To2155, crate::LogicalValue::Year { value }) => {
                *value == 0 || (1901..=2155).contains(value)
            }
            _ => false,
        }
    }
}

fn json_has_decimal_numbers(value: &crate::JsonValue) -> bool {
    match value {
        crate::JsonValue::Null | crate::JsonValue::Boolean(_) | crate::JsonValue::String(_) => true,
        crate::JsonValue::Decimal { .. } => true,
        crate::JsonValue::Array(values) => values.iter().all(json_has_decimal_numbers),
        crate::JsonValue::Object(entries) => entries
            .iter()
            .all(|entry| json_has_decimal_numbers(&entry.value)),
        crate::JsonValue::SignedInteger(_)
        | crate::JsonValue::UnsignedInteger(_)
        | crate::JsonValue::DoubleBits(_) => false,
    }
}

fn days_from_civil(year: i32, month: u8, day: u8) -> i64 {
    let year = i64::from(year) - i64::from(month <= 2);
    let era = if year >= 0 {
        year / 400
    } else {
        (year - 399) / 400
    };
    let year_of_era = year - era * 400;
    let adjusted_month = i64::from(month) + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

impl V04ColumnDefinition {
    /// An unbounded carrier can be considered only when the source proves this
    /// is not a primary-key, unique, or otherwise unknown column.
    pub fn is_proven_non_unique(&self) -> bool {
        self.primary_key_ordinal.is_none() && self.unique_constraint_member == Some(false)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct V04TableDefinition {
    pub source: Source,
    pub database: Option<String>,
    pub schema: String,
    pub table: String,
    pub effective_cursor: SourceCursor,
    pub codec_version: String,
    pub server_build: String,
    pub environment_digest: String,
    pub columns: Vec<V04ColumnDefinition>,
    pub fingerprint: String,
}

impl V04TableDefinition {
    pub fn seal(mut self) -> Self {
        self.fingerprint = self.computed_fingerprint();
        self
    }

    fn computed_fingerprint(&self) -> String {
        // Exclude only the fingerprint itself; the source, cursor and every
        // declaration attribute contribute to the immutable identity.
        stable_digest(&(
            &self.source,
            &self.database,
            &self.schema,
            &self.table,
            &self.effective_cursor,
            &self.codec_version,
            &self.server_build,
            &self.environment_digest,
            &self.columns,
        ))
    }

    pub fn verify(&self) -> io::Result<()> {
        if self.fingerprint != self.computed_fingerprint() {
            return Err(invalid("v0.4 definition fingerprint mismatch"));
        }
        if self.schema.is_empty()
            || self.table.is_empty()
            || self.codec_version.is_empty()
            || self.server_build.is_empty()
            || self.environment_digest.is_empty()
            || self.effective_cursor.format.is_empty()
            || self.effective_cursor.value.is_empty()
            || self.columns.is_empty()
        {
            return Err(invalid("v0.4 definition evidence is incomplete"));
        }
        let mut names = HashSet::new();
        let mut primary_key_ordinals = HashSet::new();
        for (ordinal, column) in self.columns.iter().enumerate() {
            if column.ordinal != ordinal
                || column.name.is_empty()
                || column.native_type.is_empty()
                || !names.insert(&column.name)
                || column
                    .source_type_identity
                    .as_deref()
                    .is_some_and(str::is_empty)
            {
                return Err(invalid("v0.4 definition columns are invalid"));
            }
            if matches!(column.logical_type.as_ref(), Some(LogicalType::Raw { .. }))
                && column.source_type_identity.is_none()
            {
                return Err(invalid(
                    "v0.4 raw column definition lacks its source type identity",
                ));
            }
            if column.unique_singleton_full_value == Some(true)
                && column.unique_constraint_member != Some(true)
            {
                return Err(invalid(
                    "v0.4 singleton unique proof conflicts with source uniqueness",
                ));
            }
            if let Some(key_ordinal) = column.primary_key_ordinal
                && !primary_key_ordinals.insert(key_ordinal)
            {
                return Err(invalid(
                    "v0.4 definition has duplicate primary key ordinals",
                ));
            }
            if let Some(domain) = column.value_domain {
                let compatible = matches!(
                    (domain, column.logical_type.as_ref()),
                    (V04ValueDomain::FiniteFloat, Some(LogicalType::Float { .. }))
                        | (
                            V04ValueDomain::JsonDecimalNumbers,
                            Some(LogicalType::Json { .. })
                        )
                        | (V04ValueDomain::DateYears1000To9999, Some(LogicalType::Date))
                        | (
                            V04ValueDomain::DateYearsMinus4713To5874897OrInfinity,
                            Some(LogicalType::Date)
                        )
                        | (
                            V04ValueDomain::LocalDatetimeYears1000To9999,
                            Some(LogicalType::LocalDatetime { .. })
                        )
                        | (
                            V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity,
                            Some(LogicalType::LocalDatetime { .. })
                        )
                        | (
                            V04ValueDomain::InstantYearsMinus4713To294276OrInfinity,
                            Some(LogicalType::Instant { .. })
                        )
                        | (
                            V04ValueDomain::MySqlTimestamp1970To2038,
                            Some(LogicalType::Instant { .. })
                        )
                        | (
                            V04ValueDomain::DurationWithin838Hours,
                            Some(LogicalType::Duration { .. })
                        )
                        | (
                            V04ValueDomain::CalendarIntervalFinite,
                            Some(LogicalType::CalendarInterval { .. })
                        )
                        | (
                            V04ValueDomain::YearZeroOr1901To2155,
                            Some(LogicalType::Year)
                        )
                );
                if !compatible {
                    return Err(invalid(
                        "v0.4 column value domain conflicts with logical type",
                    ));
                }
            }
        }
        if !(0..primary_key_ordinals.len()).all(|ordinal| primary_key_ordinals.contains(&ordinal)) {
            return Err(invalid(
                "v0.4 definition primary key ordinals are not contiguous",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct V04Transaction {
    transaction: ValidatedTransaction,
    definitions: Vec<V04TableDefinition>,
    row_definitions: Vec<String>,
    route_columns: Option<BTreeMap<String, BTreeSet<String>>>,
}

impl V04Transaction {
    pub fn new(
        transaction: ValidatedTransaction,
        definitions: Vec<V04TableDefinition>,
        row_definitions: Vec<String>,
    ) -> io::Result<Self> {
        let tx = transaction.transaction();
        if row_definitions.len() != tx.changes.len() {
            return Err(invalid("v0.4 row/definition reference count differs"));
        }
        let cursor_format = &tx.begin_cursor.format;
        if tx.commit_cursor.format != *cursor_format {
            return Err(invalid("v0.4 transaction cursor formats differ"));
        }
        let mut known = BTreeMap::new();
        for definition in &definitions {
            definition.verify()?;
            if definition.source != tx.source
                || definition.effective_cursor.format != *cursor_format
                || known.insert(&definition.fingerprint, definition).is_some()
            {
                return Err(invalid(
                    "v0.4 definition source, cursor format or fingerprint is inconsistent",
                ));
            }
        }
        for (row, reference) in tx.changes.iter().zip(&row_definitions) {
            if row.source_cursor.format != *cursor_format {
                return Err(invalid("v0.4 row cursor format differs from transaction"));
            }
            let definition = known
                .get(reference)
                .ok_or_else(|| invalid("v0.4 row references a missing definition"))?;
            if definition.database != row.database
                || definition.schema != row.schema
                || definition.table != row.table
            {
                return Err(invalid("v0.4 row references a different table definition"));
            }
            for datum in row.before.iter().chain(row.after.iter()).flatten() {
                let column = definition
                    .columns
                    .get(datum.ordinal)
                    .ok_or_else(|| invalid("v0.4 row column is absent from definition"))?;
                if !same_column(column, datum) {
                    return Err(invalid("v0.4 row column disagrees with definition"));
                }
                match &datum.datum {
                    Datum::Value(value) => {
                        if !column
                            .logical_type
                            .as_ref()
                            .is_some_and(|logical| logical.matches_value(value))
                        {
                            return Err(invalid(
                                "v0.4 semantic value disagrees with source definition",
                            ));
                        }
                        if column
                            .value_domain
                            .is_some_and(|domain| !domain.contains(value))
                        {
                            return Err(invalid("v0.4 value exceeds the source-proven domain"));
                        }
                    }
                    Datum::SourceRepresentationEnvelope(envelope) => {
                        let Some(LogicalType::Raw {
                            source_definition_digest,
                            encoding,
                            ..
                        }) = column.logical_type.as_ref()
                        else {
                            return Err(invalid(
                                "v0.4 source representation requires a raw column definition",
                            ));
                        };
                        if envelope.context.connector.kind != definition.source.kind
                            || envelope.context.server_build.version != definition.server_build
                            || column.source_type_identity.as_deref()
                                != Some(envelope.context.source_type_identity.as_str())
                            || envelope.context.source_type_definition_digest
                                != *source_definition_digest
                            || envelope.encoding != *encoding
                        {
                            return Err(invalid(
                                "v0.4 source representation evidence disagrees with definition",
                            ));
                        }
                    }
                    Datum::Null | Datum::Unavailable | Datum::Unchanged => {}
                }
            }
            let mut expected_keys = definition
                .columns
                .iter()
                .filter_map(|column| {
                    column
                        .primary_key_ordinal
                        .map(|ordinal| (ordinal, column.name.as_str()))
                })
                .collect::<Vec<_>>();
            expected_keys.sort_by_key(|(ordinal, _)| *ordinal);
            if !expected_keys.is_empty() {
                for image in [row.before.as_deref(), row.after.as_deref()]
                    .into_iter()
                    .flatten()
                {
                    let mut actual_keys = image
                        .iter()
                        .filter_map(|column| {
                            column
                                .primary_key_ordinal
                                .map(|ordinal| (ordinal, column.name.as_str()))
                        })
                        .collect::<Vec<_>>();
                    actual_keys.sort_by_key(|(ordinal, _)| *ordinal);
                    if actual_keys != expected_keys {
                        return Err(invalid(
                            "v0.4 row image does not contain the complete source primary key",
                        ));
                    }
                }
            }
        }
        Ok(Self {
            transaction,
            definitions,
            row_definitions,
            route_columns: None,
        })
    }

    /// Create a table-scoped view for a Sink's per-table planning step. The
    /// source transaction identity and cursors remain unchanged; Sink adapters
    /// must merge the resulting statements and apply the original transaction
    /// atomically.
    pub fn project_for_definition(&self, fingerprint: &str) -> io::Result<Self> {
        let definition = self
            .definitions
            .iter()
            .find(|definition| definition.fingerprint == fingerprint)
            .ok_or_else(|| invalid("v0.4 transaction does not contain the requested definition"))?;
        let mut changes = Vec::new();
        let mut row_definitions = Vec::new();
        for (change, reference) in self
            .transaction
            .transaction()
            .changes
            .iter()
            .zip(&self.row_definitions)
        {
            if reference == fingerprint {
                changes.push(change.clone());
                row_definitions.push(reference.clone());
            }
        }
        if changes.is_empty() {
            return Err(invalid("v0.4 definition has no rows to plan"));
        }
        let mut transaction = self.transaction.transaction().clone();
        transaction.changes = changes;
        let transaction = crate::validate(transaction).map_err(io::Error::other)?;
        let mut projected = Self::new(transaction, vec![definition.clone()], row_definitions)?;
        projected.route_columns = self.route_columns.as_ref().map(|columns| {
            BTreeMap::from([(fingerprint.to_owned(), columns[fingerprint].clone())])
        });
        Ok(projected)
    }

    /// Select Source tables for one Replication Route without changing the
    /// committed transaction identity, row order, or definition fingerprints.
    /// A fully filtered transaction returns None; callers retain the original
    /// batch header for checkpoint observation without inventing a v0.4 row.
    pub fn project_for_tables(
        &self,
        selected_tables: &BTreeSet<(String, String)>,
    ) -> io::Result<Option<Self>> {
        let mut changes = Vec::new();
        let mut row_definitions = Vec::new();
        for (change, reference) in self
            .transaction
            .transaction()
            .changes
            .iter()
            .zip(&self.row_definitions)
        {
            if selected_tables.contains(&(change.schema.clone(), change.table.clone())) {
                changes.push(change.clone());
                row_definitions.push(reference.clone());
            }
        }
        if changes.is_empty() {
            return Ok(None);
        }
        let referenced = row_definitions
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        let definitions = self
            .definitions
            .iter()
            .filter(|definition| referenced.contains(definition.fingerprint.as_str()))
            .cloned()
            .collect();
        let mut transaction = self.transaction.transaction().clone();
        transaction.changes = changes;
        let transaction = crate::validate(transaction).map_err(io::Error::other)?;
        let mut projected = Self::new(transaction, definitions, row_definitions)?;
        projected.route_columns = self.route_columns.as_ref().map(|columns| {
            projected
                .definitions
                .iter()
                .map(|definition| {
                    (
                        definition.fingerprint.clone(),
                        columns[&definition.fingerprint].clone(),
                    )
                })
                .collect()
        });
        Ok(Some(projected))
    }

    /// Apply one Route Projection's table and column selection while keeping
    /// each original Source definition and its fingerprint intact. An empty
    /// column set selects every column of that table.
    pub fn project_for_route(
        &self,
        selected: &BTreeMap<(String, String), BTreeSet<String>>,
    ) -> io::Result<Option<Self>> {
        if self.route_columns.is_some() {
            return Err(invalid("v0.4 Route Projection cannot be applied twice"));
        }
        let tables = selected.keys().cloned().collect();
        let Some(projected) = self.project_for_tables(&tables)? else {
            return Ok(None);
        };
        let mut transaction = projected.transaction.transaction().clone();
        for (change, fingerprint) in transaction
            .changes
            .iter_mut()
            .zip(&projected.row_definitions)
        {
            let columns = &selected[&(change.schema.clone(), change.table.clone())];
            if columns.is_empty() {
                continue;
            }
            let definition = projected
                .definitions
                .iter()
                .find(|definition| definition.fingerprint == *fingerprint)
                .ok_or_else(|| invalid("v0.4 Route Projection lost its source definition"))?;
            if columns
                .iter()
                .any(|name| !definition.columns.iter().any(|column| &column.name == name))
            {
                return Err(invalid(
                    "v0.4 Route Projection selects a column absent from source definition",
                ));
            }
            if definition.columns.iter().any(|column| {
                column.primary_key_ordinal.is_some() && !columns.contains(&column.name)
            }) {
                return Err(invalid(
                    "v0.4 Route Projection omits a source primary-key column",
                ));
            }
            for image in [&mut change.before, &mut change.after]
                .into_iter()
                .flatten()
            {
                image.retain(|datum| columns.contains(&datum.name));
            }
        }
        let transaction = validate(transaction).map_err(io::Error::other)?;
        let mut route_columns = BTreeMap::new();
        for definition in &projected.definitions {
            let selected_columns =
                &selected[&(definition.schema.clone(), definition.table.clone())];
            let columns = if selected_columns.is_empty() {
                definition
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect()
            } else {
                selected_columns.clone()
            };
            route_columns.insert(definition.fingerprint.clone(), columns);
        }
        let mut projected = Self::new(
            transaction,
            projected.definitions,
            projected.row_definitions,
        )?;
        projected.route_columns = Some(route_columns);
        Ok(Some(projected))
    }

    pub fn transaction(&self) -> &ValidatedTransaction {
        &self.transaction
    }
    pub fn definitions(&self) -> &[V04TableDefinition] {
        &self.definitions
    }
    pub fn row_definitions(&self) -> &[String] {
        &self.row_definitions
    }

    /// Verify that target probes exactly cover the Route Projection's columns,
    /// including fields absent from this transaction's sparse row images.
    pub fn validate_target_probe_columns(
        &self,
        definition: &V04TableDefinition,
        probes: &[crate::TargetCapabilityProbe],
    ) -> io::Result<BTreeSet<String>> {
        if self
            .row_definitions
            .iter()
            .any(|fingerprint| fingerprint != &definition.fingerprint)
        {
            return Err(invalid(
                "v0.4 target probes do not describe one referenced source definition",
            ));
        }
        let declared = definition
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<BTreeSet<_>>();
        let mut probed = BTreeSet::new();
        for probe in probes {
            if !declared.contains(probe.column.as_str()) || !probed.insert(probe.column.clone()) {
                return Err(invalid(
                    "v0.4 target probes contain an unknown or repeated source column",
                ));
            }
        }
        let expected = self
            .route_columns
            .as_ref()
            .map(|columns| &columns[&definition.fingerprint]);
        if probed.is_empty()
            || expected.is_some_and(|columns| columns != &probed)
            || expected.is_none() && probed != declared.into_iter().map(str::to_owned).collect()
        {
            return Err(invalid(
                "v0.4 target probes do not exactly cover the selected source columns",
            ));
        }
        Ok(probed)
    }
}

fn same_column(definition: &V04ColumnDefinition, datum: &ColumnDatum) -> bool {
    definition.ordinal == datum.ordinal
        && definition.name == datum.name
        && definition.native_type == datum.native_type
        && definition.primary_key_ordinal == datum.primary_key_ordinal
        && definition.generated == datum.generated
        && definition.collation == datum.collation
}

#[derive(Serialize, Deserialize)]
struct WireEvent {
    format: String,
    source: Source,
    transaction: WireHeader,
    payload: WirePayload,
}

#[derive(Serialize, Deserialize)]
struct WireHeader {
    id: String,
    sequence: usize,
    begin_cursor: SourceCursor,
    commit_cursor: SourceCursor,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WirePayload {
    TransactionBegin,
    TableDefinition {
        definition: V04TableDefinition,
    },
    RowChange {
        definition_fingerprint: String,
        #[serde(flatten)]
        change: RowChange,
    },
    TransactionCommit {
        change_count: usize,
    },
}

pub fn json_v04(batch: &V04Transaction) -> io::Result<String> {
    if batch.route_columns.is_some() {
        return Err(invalid(
            "v0.4 Route Projection is ephemeral; serialize the Source transaction",
        ));
    }
    let tx = batch.transaction.transaction();
    let mut output = String::new();
    let mut sequence = 0;
    let mut emit = |payload| -> io::Result<()> {
        let event = WireEvent {
            format: V04_FORMAT.into(),
            source: tx.source.clone(),
            transaction: WireHeader {
                id: tx.id.clone(),
                sequence,
                begin_cursor: tx.begin_cursor.clone(),
                commit_cursor: tx.commit_cursor.clone(),
            },
            payload,
        };
        let line = serde_json::to_string(&event).map_err(io::Error::other)?;
        if line.len().saturating_add(1) > MAX_TRANSACTION_BYTES.saturating_sub(output.len()) {
            return Err(invalid("v0.4 transaction exceeds 64 MiB"));
        }
        output.push_str(&line);
        output.push('\n');
        sequence += 1;
        Ok(())
    };
    emit(WirePayload::TransactionBegin)?;
    for definition in &batch.definitions {
        emit(WirePayload::TableDefinition {
            definition: definition.clone(),
        })?;
    }
    for (change, reference) in tx.changes.iter().zip(&batch.row_definitions) {
        emit(WirePayload::RowChange {
            definition_fingerprint: reference.clone(),
            change: change.clone(),
        })?;
    }
    emit(WirePayload::TransactionCommit {
        change_count: tx.changes.len(),
    })?;
    Ok(output)
}

pub struct V04JsonReader<R> {
    reader: R,
    failed: bool,
}

impl<R: BufRead> V04JsonReader<R> {
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            failed: false,
        }
    }

    pub fn next_transaction(&mut self) -> io::Result<Option<V04Transaction>> {
        if self.failed {
            return Err(invalid("v0.4 reader stopped after an earlier error"));
        }
        let result = self.read_transaction();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn read_transaction(&mut self) -> io::Result<Option<V04Transaction>> {
        let mut source = None;
        let mut id = String::new();
        let mut begin_cursor = None;
        let mut commit_cursor = None;
        let mut definitions = Vec::new();
        let mut rows = Vec::new();
        let mut references = Vec::new();
        let mut sequence = 0;
        let mut total_bytes = 0;
        loop {
            let Some(line) =
                read_line_bounded(&mut self.reader, MAX_TRANSACTION_BYTES - total_bytes)?
            else {
                return if source.is_none() {
                    Ok(None)
                } else {
                    Err(invalid("incomplete v0.4 transaction"))
                };
            };
            total_bytes += line.len();
            let event: WireEvent = serde_json::from_slice(&line).map_err(invalid)?;
            if event.format != V04_FORMAT || event.transaction.sequence != sequence {
                return Err(invalid("v0.4 format or sequence mismatch"));
            }
            if let Some(expected) = &source {
                if expected != &event.source
                    || id != event.transaction.id
                    || begin_cursor.as_ref() != Some(&event.transaction.begin_cursor)
                    || commit_cursor.as_ref() != Some(&event.transaction.commit_cursor)
                {
                    return Err(invalid("v0.4 transaction identity changed"));
                }
            } else if !matches!(event.payload, WirePayload::TransactionBegin) {
                return Err(invalid("v0.4 transaction must start with begin"));
            }
            match event.payload {
                WirePayload::TransactionBegin if source.is_none() => {
                    source = Some(event.source);
                    id = event.transaction.id;
                    begin_cursor = Some(event.transaction.begin_cursor);
                    commit_cursor = Some(event.transaction.commit_cursor);
                }
                WirePayload::TableDefinition { definition } => {
                    if !rows.is_empty() {
                        return Err(invalid("v0.4 definition followed a row"));
                    }
                    definitions.push(definition);
                }
                WirePayload::RowChange {
                    definition_fingerprint,
                    change,
                } => {
                    references.push(definition_fingerprint);
                    rows.push(change);
                }
                WirePayload::TransactionCommit { change_count } => {
                    if change_count != rows.len() {
                        return Err(invalid("v0.4 change count mismatch"));
                    }
                    let tx = validate(ChangeTransaction {
                        source: source.ok_or_else(|| invalid("v0.4 commit without begin"))?,
                        id,
                        begin_cursor: begin_cursor.unwrap(),
                        commit_cursor: commit_cursor.unwrap(),
                        changes: rows,
                    })
                    .map_err(invalid)?;
                    return V04Transaction::new(tx, definitions, references).map(Some);
                }
                _ => return Err(invalid("v0.4 duplicate begin")),
            }
            sequence += 1;
        }
    }
}

fn read_line_bounded<R: BufRead>(reader: &mut R, remaining: usize) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Err(invalid("v0.4 event is missing its terminating newline"))
            };
        }
        let amount = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |index| index + 1);
        if amount > remaining.saturating_sub(line.len()) {
            return Err(invalid("v0.4 transaction exceeds 64 MiB"));
        }
        line.extend_from_slice(&available[..amount]);
        reader.consume(amount);
        if line.last() == Some(&b'\n') {
            return Ok(Some(line));
        }
    }
}

fn invalid(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
