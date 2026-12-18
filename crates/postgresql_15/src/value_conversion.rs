//! PostgreSQL Sink value conversion for saved ChangeEvent plans.
//!
//! Source adapters decode native values into [`change_event::LogicalValue`].
//! This module converts values selected by the versioned Sink plan before the
//! Sink binds the resulting values to native SQL.
#![allow(clippy::result_large_err)]

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    BitOrder, BitPadding, ChangeTransaction, ColumnConversionPlan, Datum, FailurePhase, JsonValue,
    LogicalValue, QualificationLevel, RowChange, TargetCapabilityFailure,
    validate_source_representation_envelope_against_plan, validate_value_against_plan,
};

/// Database-independent semantic family of a ChangeEvent value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogicalValueFamily {
    Boolean,
    Uuid,
    Integer,
    Decimal,
    Float,
    Text,
    Binary,
    BitString,
    Temporal,
    Json,
    Enum,
    Set,
    Spatial,
    Recursive,
    Other,
}

impl LogicalValueFamily {
    pub fn of(value: &LogicalValue) -> Self {
        match value {
            LogicalValue::Boolean { .. } => Self::Boolean,
            LogicalValue::Uuid { .. } => Self::Uuid,
            LogicalValue::Integer { .. } => Self::Integer,
            LogicalValue::Decimal { .. } => Self::Decimal,
            LogicalValue::Float { .. } => Self::Float,
            LogicalValue::Text { .. } => Self::Text,
            LogicalValue::Binary { .. } => Self::Binary,
            LogicalValue::BitString { .. } => Self::BitString,
            LogicalValue::Date { .. }
            | LogicalValue::LocalTime { .. }
            | LogicalValue::OffsetTime { .. }
            | LogicalValue::LocalDatetime { .. }
            | LogicalValue::Instant { .. }
            | LogicalValue::Duration { .. }
            | LogicalValue::CalendarInterval { .. }
            | LogicalValue::Year { .. }
            | LogicalValue::TemporalInfinity { .. }
            | LogicalValue::InvalidTemporal { .. } => Self::Temporal,
            LogicalValue::Json { .. } => Self::Json,
            LogicalValue::Enum { .. } => Self::Enum,
            LogicalValue::Set { .. } => Self::Set,
            LogicalValue::Spatial { .. } => Self::Spatial,
            LogicalValue::Array { .. }
            | LogicalValue::ArrayWithMetadata { .. }
            | LogicalValue::Struct { .. }
            | LogicalValue::Domain { .. }
            | LogicalValue::Range { .. }
            | LogicalValue::MultiRange { .. }
            | LogicalValue::Map { .. }
            | LogicalValue::Network { .. }
            | LogicalValue::Xml { .. }
            | LogicalValue::Raw { .. }
            | LogicalValue::Null => Self::Recursive,
        }
    }
}

/// A converter owns one source-value family and advertises the saved plan kinds
/// it can execute. Connector-specific SQL encoding is deliberately outside it.
pub trait TypeFamilyConverter: Send + Sync {
    fn supports_family(&self, family: LogicalValueFamily) -> bool;
    fn handles(&self, plan: &ColumnConversionPlan, value: &LogicalValue) -> bool;
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure>;
}

/// Apply reusable value-family conversion rules to complete transactions.
/// Values without a selected conversion plan pass through unchanged so the
/// target Sink can attempt its native parameter binding/cast.
pub struct ConversionEngine {
    converters: Vec<Box<dyn TypeFamilyConverter>>,
}

impl Default for ConversionEngine {
    fn default() -> Self {
        Self::new(vec![
            Box::new(BinaryConverter),
            Box::new(BitStringConverter),
            Box::new(TextConverter),
            Box::new(JsonConverter),
            Box::new(EnumSetConverter),
            Box::new(TemporalConverter),
            Box::new(IdentityConverter),
        ])
    }
}

impl ConversionEngine {
    pub fn new(converters: Vec<Box<dyn TypeFamilyConverter>>) -> Self {
        Self { converters }
    }

    pub fn convert_transaction(
        &self,
        mut transaction: ChangeTransaction,
        plans: &[ColumnConversionPlan],
    ) -> Result<ChangeTransaction, TargetCapabilityFailure> {
        for change in &mut transaction.changes {
            self.convert_image(change, true, plans)?;
            self.convert_image(change, false, plans)?;
        }
        Ok(transaction)
    }

    fn convert_image(
        &self,
        change: &mut RowChange,
        before: bool,
        plans: &[ColumnConversionPlan],
    ) -> Result<(), TargetCapabilityFailure> {
        let Some(image) = (if before {
            change.before.as_mut()
        } else {
            change.after.as_mut()
        }) else {
            return Ok(());
        };
        for column in image {
            let lineage = format!("catalog:{}.{}.{}", change.schema, change.table, column.name);
            let Some(plan) = plans
                .iter()
                .find(|plan| plan.source_field.lineage_id == lineage)
            else {
                continue;
            };
            if column.generated {
                continue;
            }
            if plan.qualification == QualificationLevel::Exact
                && plan
                    .target
                    .parameters
                    .get("conversion_kind")
                    .map(String::as_str)
                    == Some("spatial")
                && is_geography_native_type(&column.native_type)
                    != is_geography_native_type(&plan.target.native_type)
            {
                return Err(plan_failure(
                    plan,
                    "target_capability.spatial_geodetic_planar_mismatch",
                    "the saved spatial plan treats geodetic geography and planar geometry as equivalent; requalify this field before writing",
                ));
            }
            column.datum = match &column.datum {
                Datum::Value(value) => {
                    validate_value_against_plan(plan, value)?;
                    Datum::Value(self.convert_value(plan, value)?)
                }
                Datum::Null => Datum::Null,
                Datum::Unchanged => Datum::Unchanged,
                Datum::Unavailable => Datum::Unavailable,
                Datum::SourceRepresentationEnvelope(envelope) => {
                    validate_source_representation_envelope_against_plan(plan, envelope)?;
                    Datum::SourceRepresentationEnvelope(envelope.clone())
                }
            };
        }
        Ok(())
    }

    fn convert_value(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        let family = LogicalValueFamily::of(value);
        self.converters
            .iter()
            .find(|converter| converter.supports_family(family) && converter.handles(plan, value))
            .or_else(|| {
                self.converters
                    .iter()
                    .find(|converter| converter.supports_family(LogicalValueFamily::Other))
            })
            .map_or_else(
                || Ok(value.clone()),
                |converter| converter.convert(plan, value),
            )
    }
}

/// Execute this Sink's saved value conversion plan for a full transaction.
pub fn convert_transaction_with_plans(
    transaction: ChangeTransaction,
    plans: &[ColumnConversionPlan],
) -> Result<ChangeTransaction, TargetCapabilityFailure> {
    ConversionEngine::default().convert_transaction(transaction, plans)
}

/// Render a ChangeEvent value as a native input string for a Sink's default
/// parameter cast. This intentionally does not claim the target accepts the
/// value: the target database parses it, and a rejected value aborts its whole
/// transaction.
pub fn native_input_text(value: &LogicalValue) -> Result<String, TargetCapabilityFailure> {
    let invalid = |message: &str| {
        TargetCapabilityFailure::new(message)
            .with_code("target_capability.native_cast_value_unrenderable")
    };
    let text = match value {
        LogicalValue::Null => "NULL".into(),
        LogicalValue::Boolean { value } => value.to_string(),
        LogicalValue::Uuid { value } => value.clone(),
        LogicalValue::Integer { value, .. }
        | LogicalValue::Decimal {
            unscaled: value,
            scale: 0,
        } => value.clone(),
        LogicalValue::Decimal { unscaled, scale } => render_decimal_text(unscaled, *scale)?,
        LogicalValue::Float {
            bits: 32,
            ieee754_hex,
        } => {
            let bits =
                u32::from_str_radix(ieee754_hex, 16).map_err(|_| invalid("invalid FLOAT bits"))?;
            format_float(f32::from_bits(bits) as f64)
        }
        LogicalValue::Float {
            bits: 64,
            ieee754_hex,
        } => {
            let bits =
                u64::from_str_radix(ieee754_hex, 16).map_err(|_| invalid("invalid DOUBLE bits"))?;
            format_float(f64::from_bits(bits))
        }
        LogicalValue::Float { .. } => return Err(invalid("unsupported floating point width")),
        LogicalValue::Text {
            bytes_base64url,
            text,
            ..
        } => match text {
            Some(text) => text.clone(),
            None => String::from_utf8(decode_bytes(bytes_base64url)?)
                .map_err(|_| invalid("text value is not valid UTF-8 for a target native cast"))?,
        },
        LogicalValue::Binary { bytes_base64url } => {
            format!("\\x{}", hex(&decode_bytes(bytes_base64url)?))
        }
        LogicalValue::BitString {
            bytes_base64url,
            bit_length,
            bit_order,
            ..
        } => {
            let bytes = decode_bytes(bytes_base64url)?;
            let mut bits = String::with_capacity(usize::try_from(*bit_length).unwrap_or(0));
            for index in 0..*bit_length {
                let byte = bytes.get((index / 8) as usize).copied().unwrap_or_default();
                let bit = match bit_order {
                    BitOrder::MsbFirst => 7 - (index % 8),
                    BitOrder::LsbFirst => index % 8,
                };
                bits.push(if byte & (1 << bit) == 0 { '0' } else { '1' });
            }
            bits
        }
        LogicalValue::Date { year, month, day } => format_date(*year, *month, *day),
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } => {
            format!("{hour:02}:{minute:02}:{second:02}.{:06}", microsecond)
        }
        LogicalValue::OffsetTime {
            hour,
            minute,
            second,
            microsecond,
            offset_seconds,
        } => {
            format!(
                "{hour:02}:{minute:02}:{second:02}.{:06}{}",
                microsecond,
                format_offset(*offset_seconds)
            )
        }
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } => {
            format!(
                "{} {hour:02}:{minute:02}:{second:02}.{:06}",
                format_date(*year, *month, *day),
                microsecond
            )
        }
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } => {
            format!(
                "{}{hours}:{minutes:02}:{seconds:02}.{:06}",
                if *negative { "-" } else { "" },
                microsecond
            )
        }
        LogicalValue::CalendarInterval {
            months,
            days,
            microseconds,
        } => {
            format!("{months} months {days} days {microseconds} microseconds")
        }
        LogicalValue::Instant {
            unix_seconds,
            nanoseconds,
        } => {
            let seconds = unix_seconds
                .parse::<i64>()
                .map_err(|_| invalid("instant seconds are invalid"))?;
            let instant = chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, *nanoseconds)
                .ok_or_else(|| invalid("instant is outside the default formatter range"))?;
            instant.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        }
        LogicalValue::Year { value } => value.to_string(),
        LogicalValue::TemporalInfinity { negative, .. } => {
            if *negative {
                "-infinity".into()
            } else {
                "infinity".into()
            }
        }
        LogicalValue::Enum { label } => label.clone(),
        LogicalValue::Set { members } => members.join(","),
        LogicalValue::Spatial {
            bytes_base64url, ..
        } => format!("\\x{}", hex(&decode_bytes(bytes_base64url)?)),
        LogicalValue::Json { value } => {
            render_normalized_json(value).map_err(|message| invalid(&message))?
        }
        LogicalValue::Array { .. }
        | LogicalValue::ArrayWithMetadata { .. }
        | LogicalValue::Struct { .. }
        | LogicalValue::Map { .. }
        | LogicalValue::Range { .. }
        | LogicalValue::MultiRange { .. } => serde_json::to_string(value)
            .map_err(|_| invalid("structured value could not be serialized"))?,
        LogicalValue::InvalidTemporal { raw, .. } => raw.clone(),
        LogicalValue::Network {
            address,
            prefix_length,
            ..
        } => prefix_length.map_or_else(|| address.clone(), |prefix| format!("{address}/{prefix}")),
        LogicalValue::Xml {
            bytes_base64url,
            text,
        } => match text {
            Some(text) => text.clone(),
            None => String::from_utf8(decode_bytes(bytes_base64url)?)
                .map_err(|_| invalid("XML value is not valid UTF-8"))?,
        },
        LogicalValue::Domain { value } => return native_input_text(value),
        LogicalValue::Raw { carrier } => format!(
            "\\x{}",
            hex(&carrier
                .raw_bytes()
                .map_err(|_| invalid("raw value carrier bytes are unavailable"))?)
        ),
    };
    Ok(text)
}

fn decode_bytes(value: &str) -> Result<Vec<u8>, TargetCapabilityFailure> {
    URL_SAFE_NO_PAD.decode(value).map_err(|_| {
        TargetCapabilityFailure::new("ChangeEvent byte value is not valid base64url")
            .with_code("target_capability.native_cast_value_invalid")
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn format_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".into()
    } else if value == f64::INFINITY {
        "Infinity".into()
    } else if value == f64::NEG_INFINITY {
        "-Infinity".into()
    } else if value == 0.0 && value.is_sign_negative() {
        "-0.0".into()
    } else {
        value.to_string()
    }
}

fn render_decimal_text(unscaled: &str, scale: i32) -> Result<String, TargetCapabilityFailure> {
    if !(-1000..=1000).contains(&scale) {
        return Err(
            TargetCapabilityFailure::new("decimal scale is outside the formatter range")
                .with_code("target_capability.native_cast_value_invalid"),
        );
    }
    let negative = unscaled.starts_with('-');
    let digits = unscaled.strip_prefix(['-', '+']).unwrap_or(unscaled);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(
            TargetCapabilityFailure::new("decimal coefficient is invalid")
                .with_code("target_capability.native_cast_value_invalid"),
        );
    }
    let rendered = if scale < 0 {
        format!("{}{}", digits, "0".repeat((-scale) as usize))
    } else if scale == 0 {
        digits.to_owned()
    } else if digits.len() > scale as usize {
        let split = digits.len() - scale as usize;
        format!("{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("0.{}{}", "0".repeat(scale as usize - digits.len()), digits)
    };
    Ok(format!("{}{}", if negative { "-" } else { "" }, rendered))
}

fn format_date(year: i32, month: u8, day: u8) -> String {
    if year < 0 {
        format!("{:04}-{:02}-{:02} BC", year.unsigned_abs() + 1, month, day)
    } else if year == 0 {
        format!("0001-{:02}-{:02} BC", month, day)
    } else {
        format!("{year:04}-{month:02}-{day:02}")
    }
}

fn format_offset(offset_seconds: i32) -> String {
    let sign = if offset_seconds < 0 { '-' } else { '+' };
    let absolute = offset_seconds.unsigned_abs();
    format!(
        "{sign}{:02}:{:02}:{:02}",
        absolute / 3600,
        (absolute / 60) % 60,
        absolute % 60
    )
}

struct BinaryConverter;
struct BitStringConverter;
struct TextConverter;
struct JsonConverter;
struct EnumSetConverter;
struct TemporalConverter;
struct IdentityConverter;

impl TypeFamilyConverter for BinaryConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::Binary
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        plan_kind(plan) == Some("binary")
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_binary_value(plan, value)
    }
}
impl TypeFamilyConverter for BitStringConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::BitString
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        plan_kind(plan) == Some("bit_string")
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_bit_string_value(plan, value)
    }
}
impl TypeFamilyConverter for TextConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::Text
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        plan_kind(plan) == Some("text")
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_text_value(plan, value)
    }
}
impl TypeFamilyConverter for JsonConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::Json
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        plan_kind(plan) == Some("json")
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_json_value(plan, value)
    }
}
impl TypeFamilyConverter for EnumSetConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        matches!(family, LogicalValueFamily::Enum | LogicalValueFamily::Set)
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        matches!(plan_kind(plan), Some("enum" | "set"))
            || matches!(
                plan_value_strategy(plan),
                Some("enum_label" | "set_members")
            )
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_enum_set_value(plan, value)
    }
}
impl TypeFamilyConverter for TemporalConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::Temporal
    }
    fn handles(&self, plan: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        plan_kind(plan) == Some("temporal")
    }
    fn convert(
        &self,
        plan: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        convert_temporal_value(plan, value)
    }
}
impl TypeFamilyConverter for IdentityConverter {
    fn supports_family(&self, family: LogicalValueFamily) -> bool {
        family == LogicalValueFamily::Other
    }
    fn handles(&self, _: &ColumnConversionPlan, _: &LogicalValue) -> bool {
        true
    }
    fn convert(
        &self,
        _: &ColumnConversionPlan,
        value: &LogicalValue,
    ) -> Result<LogicalValue, TargetCapabilityFailure> {
        Ok(value.clone())
    }
}

fn plan_kind(plan: &ColumnConversionPlan) -> Option<&str> {
    plan.target
        .parameters
        .get("conversion_kind")
        .map(String::as_str)
}
fn plan_value_strategy(plan: &ColumnConversionPlan) -> Option<&str> {
    plan.target
        .parameters
        .get("value_strategy")
        .map(String::as_str)
}
fn plan_parameter<'a>(plan: &'a ColumnConversionPlan, name: &str) -> Option<&'a str> {
    plan.parameters
        .get(name)
        .or_else(|| plan.target.parameters.get(name))
        .map(String::as_str)
}
fn plan_members(
    plan: &ColumnConversionPlan,
    name: &str,
) -> Result<Vec<String>, TargetCapabilityFailure> {
    let encoded = plan
        .target
        .parameters
        .get(name)
        .or_else(|| plan.parameters.get(name))
        .ok_or_else(|| {
            plan_failure(
                plan,
                "target_capability.enum_set_mapping_missing",
                format!("the saved plan is missing {name}"),
            )
        })?;
    serde_json::from_str(encoded).map_err(|_| {
        plan_failure(
            plan,
            "target_capability.enum_set_mapping_invalid",
            format!("the saved plan contains invalid {name}"),
        )
    })
}
fn validate_enum_set_plan_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<(), TargetCapabilityFailure> {
    let target_members = plan_members(plan, "target_members")?;
    match value {
        LogicalValue::Enum { label } if target_members.iter().any(|member| member == label) => {
            Ok(())
        }
        LogicalValue::Enum { .. } => Err(plan_failure(
            plan,
            "target_capability.enum_unknown_label",
            "the ENUM label is not declared by the target definition",
        )),
        LogicalValue::Set { members } => {
            for (index, member) in members.iter().enumerate() {
                if members[..index].contains(member) {
                    return Err(plan_failure(
                        plan,
                        "target_capability.set_duplicate_member",
                        "the SET value contains a duplicate member",
                    ));
                }
                if !target_members.iter().any(|target| target == member) {
                    return Err(plan_failure(
                        plan,
                        "target_capability.set_unknown_member",
                        "the SET value contains a member not declared by the target definition",
                    ));
                }
            }
            Ok(())
        }
        _ => Err(plan_failure(
            plan,
            "target_capability.enum_set_type_mismatch",
            "the ENUM/SET conversion plan received another LogicalValue family",
        )),
    }
}
fn required_text_parameter<'a>(
    plan: &'a ColumnConversionPlan,
    name: &str,
) -> Result<&'a str, TargetCapabilityFailure> {
    plan.target
        .parameters
        .get(name)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            plan_failure(
                plan,
                "target_capability.text_parameter_missing",
                format!("text parameter {name} is missing"),
            )
        })
}
fn plan_failure(
    plan: &ColumnConversionPlan,
    code: &str,
    message: impl Into<String>,
) -> TargetCapabilityFailure {
    let mut failure = TargetCapabilityFailure::new(message)
        .with_code(code)
        .with_route(plan.route_id.clone())
        .with_plan_digest(plan.plan_digest.clone());
    failure.source_field_lineage = Some(plan.source_field.lineage_id.clone());
    failure.target_field_lineage = Some(plan.target_field.lineage_id.clone());
    failure.source_definition_fingerprint = Some(plan.source_field.schema_fingerprint.clone());
    failure.target_definition_fingerprint = Some(plan.target_field.schema_fingerprint.clone());
    failure.target_server_build = plan.target_build.clone();
    failure.capability_identity = Some(plan.capability_code.clone());
    failure.conversion_rule = Some(plan.rule.clone());
    failure.qualification = Some(plan.qualification);
    failure.risk_code = plan.risk_code.clone();
    failure.phase = FailurePhase::Conversion;
    failure
}
fn is_geography_native_type(native_type: &str) -> bool {
    native_type
        .trim()
        .split('(')
        .next()
        .unwrap_or(native_type)
        .rsplit('.')
        .next()
        .unwrap_or(native_type)
        .trim()
        .trim_matches('"')
        .eq_ignore_ascii_case("geography")
}

#[allow(clippy::result_large_err)]
fn convert_bit_string_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let LogicalValue::BitString {
        bytes_base64url,
        bit_length,
        bit_order: source_order,
        ..
    } = value
    else {
        return Err(plan_failure(
            plan,
            "target_capability.bit_string_type_mismatch",
            "the bit string conversion plan received another LogicalValue family",
        ));
    };
    let target_order = match plan_parameter(plan, "target_bit_order") {
        Some("msb_first") => BitOrder::MsbFirst,
        Some("lsb_first") => BitOrder::LsbFirst,
        _ => {
            return Err(plan_failure(
                plan,
                "target_capability.bit_order_missing",
                "the bit string plan must declare target bit order",
            ));
        }
    };
    let target_padding = match plan_parameter(plan, "target_padding") {
        Some("none") => BitPadding::None,
        Some("zero") => BitPadding::Zero,
        Some("one") => BitPadding::One,
        _ => {
            return Err(plan_failure(
                plan,
                "target_capability.bit_padding_missing",
                "the bit string plan must declare target padding semantics",
            ));
        }
    };
    let source = URL_SAFE_NO_PAD.decode(bytes_base64url).map_err(|_| {
        plan_failure(
            plan,
            "target_capability.bit_string_format_invalid",
            "the bit string value is not valid base64url bytes",
        )
    })?;
    let mut target = vec![0_u8; source.len()];
    for position in 0..usize::try_from(*bit_length).map_err(|_| {
        plan_failure(
            plan,
            "target_capability.bit_string_length_invalid",
            "the bit string length does not fit this runtime",
        )
    })? {
        let source_mask = bit_mask(*source_order, position);
        if source[position / 8] & source_mask != 0 {
            target[position / 8] |= bit_mask(target_order, position);
        }
    }
    let unused = (8 - (bit_length % 8)) % 8;
    if unused > 0 && target_padding == BitPadding::One {
        let padding_mask = match target_order {
            BitOrder::MsbFirst => (1_u8 << unused) - 1,
            BitOrder::LsbFirst => u8::MAX << (8 - unused),
        };
        let last = target.last_mut().ok_or_else(|| {
            plan_failure(
                plan,
                "target_capability.bit_string_length_invalid",
                "a padded bit string must contain at least one byte",
            )
        })?;
        *last |= padding_mask;
    }
    Ok(LogicalValue::BitString {
        bytes_base64url: URL_SAFE_NO_PAD.encode(target),
        bit_length: *bit_length,
        padding: target_padding,
        bit_order: target_order,
    })
}

fn bit_mask(order: BitOrder, position: usize) -> u8 {
    match order {
        BitOrder::MsbFirst => 1_u8 << (7 - position % 8),
        BitOrder::LsbFirst => 1_u8 << (position % 8),
    }
}

#[allow(clippy::result_large_err)]
fn convert_binary_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let LogicalValue::Binary { bytes_base64url } = value else {
        return Err(plan_failure(
            plan,
            "target_capability.binary_type_mismatch",
            "the binary conversion plan received a non-binary value",
        ));
    };
    let mut bytes = URL_SAFE_NO_PAD.decode(bytes_base64url).map_err(|_| {
        plan_failure(
            plan,
            "target_capability.binary_format_invalid",
            "the binary value is not valid base64url bytes",
        )
    })?;
    if plan_parameter(plan, "target_fixed") == Some("true")
        && let Some(length) = plan_parameter(plan, "target_length")
        && length != "unbounded"
    {
        let length = length.parse::<usize>().map_err(|_| {
            plan_failure(
                plan,
                "target_capability.binary_length_invalid",
                "the saved binary target length is invalid",
            )
        })?;
        let pad = match plan_parameter(plan, "target_padding") {
            Some("zero") => 0,
            Some("one") => u8::MAX,
            _ => {
                return Err(plan_failure(
                    plan,
                    "target_capability.binary_padding_invalid",
                    "fixed binary padding must be explicitly zero or one",
                ));
            }
        };
        if bytes.len() > length {
            return Err(plan_failure(
                plan,
                "target_capability.binary_length_out_of_range",
                "binary value exceeds the qualified target length",
            ));
        }
        bytes.resize(length, pad);
    }
    Ok(LogicalValue::Binary {
        bytes_base64url: URL_SAFE_NO_PAD.encode(bytes),
    })
}

#[allow(clippy::result_large_err)]
fn convert_json_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let LogicalValue::Json { value } = value else {
        return Err(plan_failure(
            plan,
            "target_capability.json_type_mismatch",
            "the JSON conversion plan received a non-JSON value",
        ));
    };
    let strategy = plan
        .parameters
        .get("json_strategy")
        .or_else(|| plan.target.parameters.get("json_strategy"))
        .map(String::as_str)
        .unwrap_or("structured");
    if strategy == "raw_text" {
        return Err(plan_failure(
            plan,
            "target_capability.json_raw_text_unavailable",
            "raw source JSON text is not retained by the ChangeEvent contract",
        ));
    }
    if strategy != "normalized_text" {
        return Err(plan_failure(
            plan,
            "target_capability.json_strategy_invalid",
            "only normalized_text is valid for a JSON-to-text conversion plan",
        ));
    }
    let normalized = render_normalized_json(value).map_err(|message| {
        plan_failure(plan, "target_capability.json_normalization_failed", message)
    })?;
    let target_charset = required_text_parameter(plan, "target_charset")?;
    let encoded = encode_supported_text(target_charset, &normalized).map_err(|code| {
        plan_failure(
            plan,
            code,
            "the normalized JSON cannot be represented by the target charset",
        )
    })?;
    Ok(LogicalValue::Text {
        charset: target_charset.to_owned(),
        bytes_base64url: URL_SAFE_NO_PAD.encode(encoded),
        text: Some(normalized),
    })
}

#[allow(clippy::result_large_err)]
fn convert_enum_set_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let target_members = plan_members(plan, "target_members")?;
    match value {
        LogicalValue::Enum { label } => {
            if target_members.iter().any(|member| member == label) {
                Ok(LogicalValue::Enum {
                    label: label.clone(),
                })
            } else {
                Err(plan_failure(
                    plan,
                    "target_capability.enum_unknown_label",
                    "the ENUM label is not declared by the target definition",
                ))
            }
        }
        LogicalValue::Set { members } => {
            validate_enum_set_plan_value(plan, value)?;
            // SET is a mathematical member collection.  Canonicalizing in
            // target declaration order makes order differences explicit while
            // preserving the set rather than binding comma-delimited text.
            let ordered = target_members
                .into_iter()
                .filter(|target| members.iter().any(|member| member == target))
                .collect();
            Ok(LogicalValue::Set { members: ordered })
        }
        _ => Err(plan_failure(
            plan,
            "target_capability.enum_set_type_mismatch",
            "the ENUM/SET conversion plan received another LogicalValue family",
        )),
    }
}

#[allow(clippy::result_large_err)]
fn convert_text_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let LogicalValue::Text {
        charset,
        bytes_base64url,
        text,
    } = value
    else {
        return Err(plan_failure(
            plan,
            "target_capability.text_type_mismatch",
            "the captured value is not text",
        ));
    };
    let bytes = URL_SAFE_NO_PAD.decode(bytes_base64url).map_err(|_| {
        plan_failure(
            plan,
            "target_capability.text_encoding_invalid",
            "the captured text bytes are not valid base64url",
        )
    })?;
    let decoded = decode_supported_text(charset, &bytes, text.as_deref())
        .map_err(|code| plan_failure(plan, code, "the captured text cannot be decoded"))?;
    let target_charset = required_text_parameter(plan, "target_charset")?;
    let encoded = encode_supported_text(target_charset, &decoded)
        .map_err(|code| plan_failure(plan, code, "the target charset cannot represent the text"))?;
    Ok(LogicalValue::Text {
        charset: target_charset.to_owned(),
        bytes_base64url: URL_SAFE_NO_PAD.encode(encoded),
        text: Some(decoded),
    })
}

#[allow(clippy::result_large_err)]
fn convert_temporal_value(
    plan: &ColumnConversionPlan,
    value: &LogicalValue,
) -> Result<LogicalValue, TargetCapabilityFailure> {
    let source_kind = plan
        .target
        .parameters
        .get("source_temporal_kind")
        .map(String::as_str)
        .unwrap_or_default();
    let target_kind = plan
        .target
        .parameters
        .get("target_temporal_kind")
        .map(String::as_str)
        .unwrap_or_default();
    match (source_kind, target_kind, value) {
        ("local_datetime", "local_datetime", LogicalValue::LocalDatetime { .. })
        | ("instant", "instant", LogicalValue::Instant { .. })
        | ("duration", "duration", LogicalValue::Duration { .. }) => Ok(value.clone()),
        (
            "local_datetime",
            "instant",
            LogicalValue::LocalDatetime {
                year,
                month,
                day,
                hour,
                minute,
                second,
                microsecond,
            },
        ) => {
            let offset = parse_timezone_offset(plan)?;
            let days = days_from_civil(*year, u32::from(*month), u32::from(*day));
            let seconds = days * 86_400
                + i64::from(*hour) * 3_600
                + i64::from(*minute) * 60
                + i64::from(*second)
                - i64::from(offset);
            Ok(LogicalValue::Instant {
                unix_seconds: seconds.to_string(),
                nanoseconds: *microsecond * 1_000,
            })
        }
        (
            "instant",
            "local_datetime",
            LogicalValue::Instant {
                unix_seconds,
                nanoseconds,
            },
        ) => {
            let offset = parse_timezone_offset(plan)?;
            let seconds = unix_seconds.parse::<i64>().map_err(|_| {
                plan_failure(
                    plan,
                    "target_capability.temporal_value_invalid",
                    "instant seconds are invalid",
                )
            })? + i64::from(offset);
            let days = seconds.div_euclid(86_400);
            let day_seconds = seconds.rem_euclid(86_400);
            let (year, month, day) = civil_from_days(days);
            let year = i32::try_from(year).map_err(|_| {
                plan_failure(
                    plan,
                    "target_capability.temporal_value_invalid",
                    "the converted local datetime year is outside the ChangeEvent range",
                )
            })?;
            Ok(LogicalValue::LocalDatetime {
                year,
                month: month as u8,
                day: day as u8,
                hour: (day_seconds / 3_600) as u8,
                minute: ((day_seconds % 3_600) / 60) as u8,
                second: (day_seconds % 60) as u8,
                microsecond: *nanoseconds / 1_000,
            })
        }
        _ => Err(plan_failure(
            plan,
            "target_capability.temporal_type_mismatch",
            "the captured temporal value does not match the saved conversion strategy",
        )),
    }
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let year = i64::from(year) - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_part = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_part + 2) / 5 + 1;
    let month = month_part + if month_part < 10 { 3 } else { -9 };
    (year + i64::from(month <= 2), month as u32, day as u32)
}

fn decode_supported_text(
    charset: &str,
    bytes: &[u8],
    declared_text: Option<&str>,
) -> Result<String, &'static str> {
    let normalized = charset.to_ascii_lowercase();
    let value = match normalized.as_str() {
        "utf8" | "utf8mb4" | "utf-8" => String::from_utf8(bytes.to_vec())
            .map_err(|_| "target_capability.text_encoding_invalid")?,
        "ascii" => {
            if bytes.iter().any(|byte| *byte > 0x7f) {
                return Err("target_capability.text_encoding_invalid");
            }
            bytes.iter().map(|byte| char::from(*byte)).collect()
        }
        "latin1" | "iso-8859-1" => bytes.iter().map(|byte| char::from(*byte)).collect(),
        _ => return Err("target_capability.text_charset_unsupported"),
    };
    if let Some(declared_text) = declared_text
        && (normalized == "utf8" || normalized == "utf8mb4" || normalized == "utf-8")
        && declared_text != value
    {
        return Err("target_capability.text_encoding_invalid");
    }
    Ok(value)
}

fn encode_supported_text(charset: &str, text: &str) -> Result<Vec<u8>, &'static str> {
    match charset.to_ascii_lowercase().as_str() {
        "utf8" | "utf-8" => {
            if text.chars().any(|character| character.len_utf8() > 3) {
                return Err("target_capability.text_character_unrepresentable");
            }
            Ok(text.as_bytes().to_vec())
        }
        "utf8mb4" => Ok(text.as_bytes().to_vec()),
        "ascii" => {
            if text.chars().any(|character| character as u32 > 0x7f) {
                return Err("target_capability.text_character_unrepresentable");
            }
            Ok(text.bytes().collect())
        }
        "latin1" | "iso-8859-1" => text
            .chars()
            .map(|character| {
                u8::try_from(character as u32)
                    .map_err(|_| "target_capability.text_character_unrepresentable")
            })
            .collect(),
        _ => Err("target_capability.text_charset_unsupported"),
    }
}

/// Render the normalized JSON strategy.  Objects are sorted by key, arrays
/// retain order, and the LogicalValue numeric kind is rendered deterministically.
/// This is intentionally not a promise to preserve source JSON spelling.
fn render_normalized_json(value: &JsonValue) -> Result<String, String> {
    match value {
        JsonValue::Null => Ok("null".into()),
        JsonValue::Boolean(value) => Ok(value.to_string()),
        JsonValue::String(value) => serde_json::to_string(value).map_err(|error| error.to_string()),
        JsonValue::SignedInteger(value) => normalized_integer(value, true),
        JsonValue::UnsignedInteger(value) => normalized_integer(value, false),
        JsonValue::DoubleBits(value) => {
            if value.len() != 16 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err("invalid JSON double bit pattern".into());
            }
            let bits = u64::from_str_radix(value, 16)
                .map_err(|_| "invalid JSON double bit pattern".to_owned())?;
            let number = f64::from_bits(bits);
            if !number.is_finite() {
                return Err("JSON text cannot represent a non-finite number".into());
            }
            if number == 0.0 && number.is_sign_negative() {
                Ok("-0.0".into())
            } else {
                serde_json::to_string(&number).map_err(|error| error.to_string())
            }
        }
        JsonValue::Decimal { unscaled, scale } => normalized_decimal(unscaled, *scale),
        JsonValue::Array(values) => values
            .iter()
            .map(render_normalized_json)
            .collect::<Result<Vec<_>, _>>()
            .map(|values| format!("[{}]", values.join(","))),
        JsonValue::Object(entries) => {
            let mut entries = entries.clone();
            entries.sort_by(|left, right| left.key.cmp(&right.key));
            for pair in entries.windows(2) {
                if pair[0].key == pair[1].key {
                    return Err("duplicate JSON object key".into());
                }
            }
            entries
                .iter()
                .map(|entry| {
                    let key =
                        serde_json::to_string(&entry.key).map_err(|error| error.to_string())?;
                    Ok(format!("{key}:{}", render_normalized_json(&entry.value)?))
                })
                .collect::<Result<Vec<_>, String>>()
                .map(|entries| format!("{{{}}}", entries.join(",")))
        }
    }
}

fn normalized_integer(value: &str, signed: bool) -> Result<String, String> {
    let digits = value.strip_prefix(['-', '+']).unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("invalid JSON integer".into());
    }
    if !signed && value.starts_with('-') {
        return Err("unsigned JSON integer is negative".into());
    }
    let digits = digits.trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    Ok(format!(
        "{}{}",
        if value.starts_with('-') { "-" } else { "" },
        digits
    ))
}

fn normalized_decimal(unscaled: &str, scale: usize) -> Result<String, String> {
    let digits = unscaled.strip_prefix(['-', '+']).unwrap_or(unscaled);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("invalid JSON decimal".into());
    }
    let sign = if unscaled.starts_with('-') { "-" } else { "" };
    if scale == 0 {
        let whole = digits.trim_start_matches('0');
        return Ok(format!(
            "{sign}{}",
            if whole.is_empty() { "0" } else { whole }
        ));
    }
    let split = digits.len().saturating_sub(scale);
    let (whole, fraction) = if split == 0 {
        (
            "0",
            format!("{}{}", "0".repeat(scale - digits.len()), digits),
        )
    } else {
        (&digits[..split], digits[split..].to_owned())
    };
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    // Preserve the declared decimal scale.  JSON has no separate decimal
    // type, but dropping trailing zeroes would erase the exact Decimal value
    // profile carried by the ChangeEvent and make the risk invisible.
    Ok(format!("{sign}{whole}.{fraction}"))
}

#[allow(clippy::result_large_err)]
fn parse_timezone_offset(plan: &ColumnConversionPlan) -> Result<i32, TargetCapabilityFailure> {
    let value = plan
        .parameters
        .get("time_zone")
        .or_else(|| plan.parameters.get("timezone"))
        .map(String::as_str)
        .ok_or_else(|| {
            plan_failure(
                plan,
                "target_capability.timezone_missing",
                "a fixed source time zone is required for local/absolute conversion",
            )
        })?;
    if value.eq_ignore_ascii_case("utc") || value == "Z" {
        return Ok(0);
    }
    let sign = match value.as_bytes().first() {
        Some(b'+') => 1_i32,
        Some(b'-') => -1_i32,
        _ => {
            return Err(plan_failure(
                plan,
                "target_capability.timezone_invalid",
                "time zone must be UTC or a fixed offset such as +08:00",
            ));
        }
    };
    let (hours, minutes) = value[1..].split_once(':').ok_or_else(|| {
        plan_failure(
            plan,
            "target_capability.timezone_invalid",
            "time zone must use a fixed +HH:MM or -HH:MM offset",
        )
    })?;
    let hours = hours.parse::<i32>().map_err(|_| {
        plan_failure(
            plan,
            "target_capability.timezone_invalid",
            "time zone hour is invalid",
        )
    })?;
    let minutes = minutes.parse::<i32>().map_err(|_| {
        plan_failure(
            plan,
            "target_capability.timezone_invalid",
            "time zone minute is invalid",
        )
    })?;
    if hours > 23 || minutes > 59 {
        return Err(plan_failure(
            plan,
            "target_capability.timezone_invalid",
            "time zone offset is outside its qualified range",
        ));
    }
    Ok(sign * (hours * 3_600 + minutes * 60))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_input_text_keeps_exact_numeric_and_temporal_values() {
        assert_eq!(
            native_input_text(&LogicalValue::Decimal {
                unscaled: "12345".into(),
                scale: -2,
            })
            .unwrap(),
            "1234500"
        );
        assert_eq!(
            native_input_text(&LogicalValue::Float {
                bits: 64,
                ieee754_hex: "8000000000000000".into(),
            })
            .unwrap(),
            "-0.0"
        );
        assert_eq!(
            native_input_text(&LogicalValue::TemporalInfinity {
                kind: change_event::TemporalInfinityKind::Date,
                negative: true,
            })
            .unwrap(),
            "-infinity"
        );
    }

    #[test]
    fn native_input_text_renders_binary_bits_and_network_values() {
        assert_eq!(
            native_input_text(&LogicalValue::Binary {
                bytes_base64url: URL_SAFE_NO_PAD.encode([0x01, 0xaf]),
            })
            .unwrap(),
            "\\x01af"
        );
        assert_eq!(
            native_input_text(&LogicalValue::BitString {
                bytes_base64url: URL_SAFE_NO_PAD.encode([0x05]),
                bit_length: 3,
                padding: BitPadding::Zero,
                bit_order: BitOrder::LsbFirst,
            })
            .unwrap(),
            "101"
        );
        assert_eq!(
            native_input_text(&LogicalValue::Network {
                family: "ipv4".into(),
                address: "192.0.2.1".into(),
                prefix_length: Some(24),
            })
            .unwrap(),
            "192.0.2.1/24"
        );
    }

    #[test]
    fn native_input_text_renders_json_content_without_logical_value_tags() {
        let value = LogicalValue::Json {
            value: JsonValue::Object(vec![change_event::JsonEntry {
                key: "n".into(),
                value: JsonValue::Decimal {
                    unscaled: "1".into(),
                    scale: 0,
                },
            }]),
        };

        assert_eq!(native_input_text(&value).unwrap(), r#"{"n":1}"#);
    }
}
