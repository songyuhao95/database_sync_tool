//! Persisted UI configuration. Saving never starts capture or writes business data.
use crate::{
    Store,
    auth::admin,
    catalog::{CatalogTable, EndpointRole},
    error::{Error, Result},
    registry::{
        ConnectorDescriptor, SinkRegistry, SourceRegistry, V04SqlPlan, catalog_fingerprint,
    },
    secrets,
    store::now,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const TASK_PLAN_VERSION: &str = "cdc.column-conversion-plan.v1";
pub(crate) const TASK_V04_PLAN_VERSION: &str = "cdc.task-plan.v0.4";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableMapping {
    pub source_schema: String,
    pub source_table: String,
    pub sink_schema: String,
    pub sink_table: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// Explicit per-source-column conversion parameters.  Keeping these in
    /// the mapping JSON makes the user-selected parameters part of the task
    /// configuration and lets requalification rebuild the same plan.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub conversion_options: BTreeMap<String, BTreeMap<String, String>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskInput {
    #[serde(default)]
    pub draft_id: Option<String>,
    pub name: String,
    pub source_id: String,
    pub sink_id: String,
    #[serde(default)]
    pub source_database: String,
    #[serde(default)]
    pub sink_database: String,
    pub source_revision: i64,
    pub sink_revision: i64,
    pub start_mode: String,
    pub mappings: Vec<TableMapping>,
    #[serde(default)]
    pub confirmations: Vec<change_event::RiskConfirmation>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FieldPreviewInput {
    pub draft_id: String,
    pub source_id: String,
    pub sink_id: String,
    #[serde(default)]
    pub source_database: String,
    #[serde(default)]
    pub sink_database: String,
    pub source_revision: i64,
    pub sink_revision: i64,
    pub schema: String,
    pub table: String,
    pub column: String,
    #[serde(default)]
    pub parameters: BTreeMap<String, String>,
    #[serde(default)]
    pub confirmations: Vec<change_event::RiskConfirmation>,
}

#[derive(Debug, Serialize)]
pub(crate) struct CompatibilityRuleOptions {
    pub rule: change_event::RuleReference,
    pub options: Vec<change_event::OptionSpec>,
}

#[derive(Serialize)]
pub(crate) struct FieldCompatibilityPreview {
    pub source: crate::catalog::CatalogColumn,
    pub target: crate::catalog::CatalogColumn,
    pub v04_assessment: Option<change_event::V04TargetAssessment>,
    pub v04_error: Option<String>,
    pub result: Option<change_event::CompatibilityResult>,
    pub error: Option<FieldCompatibilityPreviewError>,
    pub candidates: Vec<CompatibilityRuleOptions>,
    /// All target representations that qualify for this field binding. The
    /// selected result may contain only one candidate, but the UI must keep
    /// the other qualified choices available for comparison.
    pub available_candidates: Vec<change_event::TargetTypeCandidate>,
}

#[derive(Debug, Serialize)]
pub(crate) struct FieldCompatibilityPreviewError {
    pub class: change_event::FailureClass,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct TaskPlanSnapshot {
    pub plan_version: String,
    pub configuration_revision: i64,
    pub source_metadata_fingerprint: String,
    pub sink_metadata_fingerprint: String,
    pub connector_summary_json: String,
    pub capability_summary_json: String,
    pub capability_manifest_digest: String,
    pub rule_summary_digest: String,
    pub plan_set_digest: String,
    pub plans: Vec<change_event::ColumnConversionPlan>,
    pub v04_assessments: Vec<V04TaskFieldAssessment>,
    pub confirmations: Vec<change_event::RiskConfirmation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct V04TaskFieldAssessment {
    pub source_schema: String,
    pub source_table: String,
    pub source_kind: String,
    pub source_version: String,
    pub source_id: String,
    pub source_database: Option<String>,
    pub source_codec_version: String,
    pub source_server_build: String,
    pub source_environment_digest: String,
    pub source_column_definition: change_event::V04ColumnDefinition,
    pub target_schema: String,
    pub target_table: String,
    pub assessment: change_event::V04TargetAssessment,
}

#[derive(Clone, Serialize)]
pub(crate) struct ReplicationTask {
    pub id: String,
    pub name: String,
    pub source_id: String,
    pub sink_id: String,
    pub source_database: String,
    pub sink_database: String,
    pub source_name: String,
    pub sink_name: String,
    pub source_revision: i64,
    pub sink_revision: i64,
    pub start_mode: String,
    pub mappings: Vec<TableMapping>,
    pub status: String,
    pub created_at: i64,
    pub configuration_changed: bool,
    pub auto_start: bool,
    pub plan_version: Option<String>,
    pub plan_status: String,
    pub plan_invalid_reason: Option<String>,
    pub configuration_revision: i64,
    pub desired_configuration_revision: i64,
    pub effective_configuration_revision: Option<i64>,
    pub source_metadata_fingerprint: Option<String>,
    pub sink_metadata_fingerprint: Option<String>,
    pub connector_summary_json: String,
    pub capability_summary_json: String,
    pub capability_manifest_digest: Option<String>,
    pub rule_summary_digest: Option<String>,
    pub plan_set_digest: Option<String>,
    pub plans: Vec<change_event::ColumnConversionPlan>,
    pub v04_assessments: Vec<V04TaskFieldAssessment>,
    pub risk_confirmations: Vec<change_event::RiskConfirmation>,
    pub plan_needs_requalification: bool,
    pub runtime: crate::runtime_store::RuntimeInfo,
}
const FIELDS: &str = "t.id,t.name,t.source_id,t.sink_id,t.source_database,t.sink_database,s.name,d.name,t.source_revision,t.sink_revision,t.start_mode,t.mappings_json,t.status,t.created_at,(t.source_revision<>s.revision OR t.sink_revision<>d.revision),t.auto_start,t.plan_version,t.plan_status,t.plan_invalid_reason,t.configuration_revision,t.desired_configuration_revision,t.effective_configuration_revision,t.source_metadata_fingerprint,t.sink_metadata_fingerprint,t.connector_summary_json,t.capability_summary_json,t.capability_manifest_digest,t.rule_summary_digest,t.plan_set_digest,t.plans_json,t.risk_confirmations_json,t.v04_assessments_json";
const JOINS: &str =
    "replication_tasks t JOIN instances s ON s.id=t.source_id JOIN instances d ON d.id=t.sink_id";
fn task_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ReplicationTask> {
    let json: String = r.get(11)?;
    let mappings = serde_json::from_str(&json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(11, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let plans_json: String = r.get(29)?;
    let plans = serde_json::from_str(&plans_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(29, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let confirmations_json: String = r.get(30)?;
    let risk_confirmations = serde_json::from_str(&confirmations_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(30, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let v04_assessments_json: String = r.get(31)?;
    let v04_assessments = serde_json::from_str(&v04_assessments_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(31, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let configuration_changed: bool = r.get(14)?;
    let stored_plan_status: String = r.get(17)?;
    let plan_status = if configuration_changed && stored_plan_status == "valid" {
        "stale".to_owned()
    } else {
        stored_plan_status
    };
    let stored_plan_invalid_reason: Option<String> = r.get(18)?;
    let plan_invalid_reason = if plan_status == "stale" && stored_plan_invalid_reason.is_none() {
        Some("关联实例配置已变化，请重新预检".to_owned())
    } else {
        stored_plan_invalid_reason
    };
    Ok(ReplicationTask {
        id: r.get(0)?,
        name: r.get(1)?,
        source_id: r.get(2)?,
        sink_id: r.get(3)?,
        source_database: r.get(4)?,
        sink_database: r.get(5)?,
        source_name: r.get(6)?,
        sink_name: r.get(7)?,
        source_revision: r.get(8)?,
        sink_revision: r.get(9)?,
        start_mode: r.get(10)?,
        mappings,
        status: r.get(12)?,
        created_at: r.get(13)?,
        configuration_changed,
        auto_start: r.get(15)?,
        plan_version: r.get(16)?,
        plan_status: plan_status.clone(),
        plan_invalid_reason,
        configuration_revision: r.get(19)?,
        desired_configuration_revision: r.get(20)?,
        effective_configuration_revision: r.get(21)?,
        source_metadata_fingerprint: r.get(22)?,
        sink_metadata_fingerprint: r.get(23)?,
        connector_summary_json: r.get(24)?,
        capability_summary_json: r.get(25)?,
        capability_manifest_digest: r.get(26)?,
        rule_summary_digest: r.get(27)?,
        plan_set_digest: r.get(28)?,
        plans,
        v04_assessments,
        risk_confirmations,
        plan_needs_requalification: plan_status != "valid",
        runtime: crate::runtime_store::RuntimeInfo::default(),
    })
}

fn optional_database(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

fn server_build_identity(
    connector: &ConnectorDescriptor,
    metadata: &crate::model::Metadata,
) -> change_event::ServerBuildIdentity {
    if let crate::model::Metadata::Postgresql(metadata) = metadata
        && let Some(server_build) = &metadata.server_build
    {
        return server_build.clone();
    }
    let server_version = match metadata {
        crate::model::Metadata::Mysql { server_version, .. } => server_version,
        crate::model::Metadata::Postgresql(metadata) => &metadata.server_version,
    };
    change_event::ServerBuildIdentity::new(
        connector.identity.kind,
        connector.identity.kind,
        connector.identity.version,
        server_version.clone(),
    )
}

fn source_environment_fingerprint(metadata: &crate::model::Metadata) -> Option<&str> {
    match metadata {
        crate::model::Metadata::Postgresql(metadata) => metadata.environment_fingerprint.as_deref(),
        crate::model::Metadata::Mysql { .. } => None,
    }
}

pub(crate) fn catalog_v04_preview_definition(
    source_connector: &ConnectorDescriptor,
    source_uuid: &str,
    source_identity: Option<&change_event::Source>,
    source_database: &str,
    source_table: &CatalogTable,
    source_metadata: &crate::model::Metadata,
    source_type_catalog: Option<&postgresql_15::SourceTypeCatalog>,
) -> Result<change_event::V04TableDefinition> {
    if source_connector.identity.kind == "postgresql" && source_identity.is_none() {
        return Err(Error::Validation(
            "PostgreSQL Source v0.4 预检缺少复制流身份".into(),
        ));
    }
    if source_identity.is_some_and(|source| source.kind != source_connector.identity.kind) {
        return Err(Error::Validation(
            "Source v0.4 预检身份与连接器不一致".into(),
        ));
    }
    let source_build = server_build_identity(source_connector, source_metadata);
    let source_environment = source_environment_fingerprint(source_metadata);
    let mut mappings = Vec::with_capacity(source_table.columns.len());
    for column in &source_table.columns {
        let mapping = source_connector
            .source_type_mapping_with_evidence(
                column,
                source_type_catalog,
                Some(source_build.clone()),
                source_environment,
            )
            .map_err(|error| {
                Error::Validation(format!(
                    "Source 字段 {} 的 v0.4 类型定义不可用：{error}",
                    column.name
                ))
            })?;
        mappings.push(mapping);
    }
    let codec_version = mappings
        .first()
        .map(|mapping| mapping.mapping_version.clone())
        .ok_or_else(|| Error::Validation("Source 表没有可预检的字段".into()))?;
    if mappings
        .iter()
        .any(|mapping| mapping.mapping_version != codec_version)
    {
        return Err(Error::Validation(
            "Source 表字段的 v0.4 codec 版本不一致".into(),
        ));
    }
    let primary_key_len = source_table.primary_key.len();
    let columns = source_table
        .columns
        .iter()
        .zip(mappings)
        .enumerate()
        .map(|(ordinal, (column, mapping))| {
            let primary_key_ordinal = source_table
                .primary_key
                .iter()
                .position(|name| name == &column.name);
            let source_type_identity =
                if matches!(&mapping.logical_type, change_event::LogicalType::Raw { .. }) {
                    Some(
                        mapping
                            .source_representation_evidence
                            .as_ref()
                            .map(|evidence| evidence.source_type_identity.clone())
                            .or_else(|| mapping.source_definition_fingerprint.clone())
                            .ok_or_else(|| {
                                Error::Validation(format!(
                                    "Source 字段 {} 的 Raw 类型缺少身份依据",
                                    column.name
                                ))
                            })?,
                    )
                } else {
                    None
                };
            Ok(change_event::V04ColumnDefinition {
                ordinal,
                name: column.name.clone(),
                native_type: column.column_type.clone(),
                value_domain: match &mapping.logical_type {
                    change_event::LogicalType::Json { .. }
                        if source_connector.identity.kind == "postgresql"
                            && column.column_type.eq_ignore_ascii_case("jsonb") =>
                    {
                        Some(change_event::V04ValueDomain::JsonDecimalNumbers)
                    }
                    change_event::LogicalType::Date
                        if source_connector.identity.kind == "postgresql" =>
                    {
                        Some(
                            change_event::V04ValueDomain::DateYearsMinus4713To5874897OrInfinity,
                        )
                    }
                    change_event::LogicalType::LocalDatetime { .. }
                        if source_connector.identity.kind == "postgresql" =>
                    {
                        Some(
                            change_event::V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity,
                        )
                    }
                    change_event::LogicalType::Instant { .. }
                        if source_connector.identity.kind == "postgresql" =>
                    {
                        Some(
                            change_event::V04ValueDomain::InstantYearsMinus4713To294276OrInfinity,
                        )
                    }
                    change_event::LogicalType::Instant { .. }
                        if source_connector.identity.kind == "mysql" =>
                    {
                        Some(change_event::V04ValueDomain::MySqlTimestamp1970To2038)
                    }
                    change_event::LogicalType::CalendarInterval { .. }
                        if source_connector.identity.kind == "postgresql"
                            && source_connector.identity.version != "17" =>
                    {
                        Some(change_event::V04ValueDomain::CalendarIntervalFinite)
                    }
                    change_event::LogicalType::Duration { .. }
                        if source_connector.identity.kind == "mysql" =>
                    {
                        Some(change_event::V04ValueDomain::DurationWithin838Hours)
                    }
                    change_event::LogicalType::Year
                        if source_connector.identity.kind == "mysql" =>
                    {
                        Some(change_event::V04ValueDomain::YearZeroOr1901To2155)
                    }
                    _ => None,
                },
                source_type_identity,
                logical_type: Some(mapping.logical_type),
                primary_key_ordinal,
                // Catalog membership includes primary keys and unique index keys.
                // Expression indexes leave other columns unknown because their
                // source-column membership cannot be proven from catalog metadata.
                unique_constraint_member: if primary_key_ordinal.is_some()
                    || source_table
                        .unique_index_key_columns
                        .contains(&column.name)
                {
                    Some(true)
                } else if source_table.has_unique_expression_index {
                    None
                } else {
                    Some(false)
                },
                unique_singleton_full_value: (primary_key_len == 1
                    && primary_key_ordinal.is_some()
                    && !column.nullable
                    || source_table
                        .unique_singleton_full_value_columns
                        .contains(&column.name))
                    .then_some(true),
                nullable: column.nullable,
                generated: column.extra.to_ascii_lowercase().contains("generated"),
                collation: column.collation.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let environment_digest = digest_serialized(&(
        stable_plan_metadata(source_metadata),
        source_environment,
        source_type_catalog.map(postgresql_15::SourceTypeCatalog::evidence_digest),
    ));
    let source_version = match source_metadata {
        crate::model::Metadata::Mysql { server_version, .. } => server_version.clone(),
        crate::model::Metadata::Postgresql(metadata) => metadata.server_version.clone(),
    };
    let source_uuid = source_identity.map_or(source_uuid, |source| source.id.as_str());
    let source_version = source_identity.map_or(source_version, |source| source.version.clone());
    let definition_cursor = digest_serialized(&(
        source_uuid,
        source_database,
        &source_table.schema,
        &source_table.name,
        catalog_fingerprint(source_table),
        &source_build,
        &codec_version,
    ));
    let definition = change_event::V04TableDefinition {
        source: change_event::Source {
            kind: source_connector.identity.kind.into(),
            version: source_version,
            id: source_uuid.into(),
        },
        database: optional_database(source_database).map(str::to_owned),
        schema: source_table.schema.clone(),
        table: source_table.name.clone(),
        effective_cursor: change_event::SourceCursor {
            format: "cdc.web-catalog-preview.v1".into(),
            value: definition_cursor,
            display: "Web catalog preview".into(),
        },
        codec_version,
        server_build: match source_metadata {
            crate::model::Metadata::Mysql { server_version, .. } => server_version.clone(),
            crate::model::Metadata::Postgresql(metadata) => metadata.server_version.clone(),
        },
        environment_digest,
        columns,
        fingerprint: String::new(),
    }
    .seal();
    definition
        .verify()
        .map_err(|error| Error::Validation(format!("Source v0.4 定义无效：{error}")))?;
    Ok(definition)
}

fn validate_database_selection(connector: &ConnectorDescriptor, database: &str) -> Result<()> {
    if connector.identity.kind == "postgresql" {
        if database.is_empty() {
            return Err(Error::Invalid("PostgreSQL 任务必须选择连接数据库"));
        }
    } else if !database.is_empty() {
        return Err(Error::Invalid("MySQL 任务不需要选择连接数据库"));
    }
    Ok(())
}
pub(crate) fn validate_input(input: &TaskInput) -> Result<()> {
    if let Some(draft_id) = &input.draft_id
        && (draft_id.is_empty()
            || draft_id.len() > 128
            || !draft_id.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
            }))
    {
        return Err(Error::Invalid("任务草稿标识无效"));
    }
    if input.name.trim().is_empty()
        || input.name.len() > 128
        || input.name.chars().any(char::is_control)
    {
        return Err(Error::Invalid(
            "任务名称需要 1–128 字节，且不能包含控制字符",
        ));
    }
    if input.source_id == input.sink_id {
        return Err(Error::Invalid("源端与目的端不能是同一实例"));
    }
    if !["auto", "gtid", "binlog"].contains(&input.start_mode.as_str()) {
        return Err(Error::Invalid("起点模式无效"));
    }
    if input.mappings.is_empty() || input.mappings.len() > 100 {
        return Err(Error::Invalid("请选择 1–100 张表"));
    }
    let mut sources = BTreeSet::new();
    let mut sinks = BTreeSet::new();
    for m in &input.mappings {
        for name in [
            &m.source_schema,
            &m.source_table,
            &m.sink_schema,
            &m.sink_table,
        ] {
            if name.is_empty() || name.chars().count() > 64 || name.chars().any(char::is_control) {
                return Err(Error::Invalid("库表名称无效"));
            }
        }
        let mut columns = BTreeSet::new();
        if m.columns.len() > 4096 {
            return Err(Error::Invalid("单表选择字段过多"));
        }
        for column in &m.columns {
            if column.is_empty()
                || column.chars().count() > 64
                || column.chars().any(char::is_control)
                || !columns.insert(column)
            {
                return Err(Error::Invalid("字段名称无效或重复"));
            }
        }
        if [
            "mysql",
            "sys",
            "information_schema",
            "performance_schema",
            "cdc",
        ]
        .contains(&m.source_schema.to_ascii_lowercase().as_str())
        {
            return Err(Error::Invalid("不能同步系统库"));
        }
        if m.source_schema != m.sink_schema || m.source_table != m.sink_table {
            return Err(Error::Invalid("当前写入模块仅支持同库同名表映射"));
        }
        if !sources.insert((&m.source_schema, &m.source_table))
            || !sinks.insert((&m.sink_schema, &m.sink_table))
        {
            return Err(Error::Invalid("库表映射重复"));
        }
    }
    Ok(())
}
#[cfg(test)]
fn default_source_connector(source: &CatalogTable) -> &'static ConnectorDescriptor {
    let identity = if source.engine.eq_ignore_ascii_case("PostgreSQL") {
        ("postgresql", "15")
    } else {
        ("mysql", "5.7")
    };
    SourceRegistry
        .find(identity.0, identity.1)
        .expect("default Web source connector is registered")
}

#[cfg(test)]
fn default_sink_connector(sink: &CatalogTable) -> &'static ConnectorDescriptor {
    let identity = if sink.engine.eq_ignore_ascii_case("PostgreSQL") {
        ("postgresql", "15")
    } else {
        ("mysql", "5.7")
    };
    SinkRegistry
        .find(identity.0, identity.1)
        .expect("default Web sink connector is registered")
}

fn target_probe_key(schema: &str, table: &str, column: &str) -> String {
    format!("{schema}.{table}.{column}")
}

fn compatibility_status_allows_plan(status: change_event::CompatibilityStatus) -> bool {
    matches!(
        status,
        change_event::CompatibilityStatus::Compatible
            | change_event::CompatibilityStatus::NeedsConfirmation
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_field_for_sink(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &crate::catalog::CatalogColumn,
    sink_column: &crate::catalog::CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    parameters: &BTreeMap<String, String>,
    confirmations: &[change_event::RiskConfirmation],
    source_build: Option<change_event::ServerBuildIdentity>,
    target_build: Option<change_event::ServerBuildIdentity>,
    source_type_catalog: Option<&postgresql_15::SourceTypeCatalog>,
    source_environment_fingerprint: Option<&str>,
    target_probe: Option<&change_event::TargetCapabilityProbe>,
) -> Result<change_event::ColumnConversionPlan> {
    let fail =
        |reason: &str| Error::Validation(format!("{}.{}：{reason}", source.schema, source.name));
    let compatibility = crate::registry::field_compatibility_with_source_evidence_and_target_probe(
        source_connector,
        sink_connector,
        source,
        sink,
        source_column,
        sink_column,
        route_id,
        configuration_revision,
        source_build,
        target_build,
        source_type_catalog,
        source_environment_fingerprint,
        parameters,
        confirmations,
        target_probe,
    )
    .map_err(|error| fail(&format!("字段 {} 无法规划：{error}", source_column.name)))?;
    if !compatibility_status_allows_plan(compatibility.status) {
        return Err(fail(&format!(
            "字段 {} 无法规划：{}",
            source_column.name, compatibility.explanation
        )));
    }
    compatibility.plan.ok_or_else(|| {
        fail(&format!(
            "字段 {} 缺少 ColumnConversionPlan",
            source_column.name
        ))
    })
}

#[allow(clippy::too_many_arguments)]
fn plan_pair_for_sink(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    route_id: &str,
    configuration_revision: &str,
    conversion_options: &BTreeMap<String, BTreeMap<String, String>>,
    confirmations: &[change_event::RiskConfirmation],
    source_build: Option<change_event::ServerBuildIdentity>,
    target_build: Option<change_event::ServerBuildIdentity>,
    source_type_catalog: Option<&postgresql_15::SourceTypeCatalog>,
    source_environment_fingerprint: Option<&str>,
    target_probes: &BTreeMap<String, change_event::TargetCapabilityProbe>,
) -> Result<Vec<change_event::ColumnConversionPlan>> {
    let fail =
        |reason: &str| Error::Validation(format!("{}.{}：{reason}", source.schema, source.name));
    if let Some(reason) = source.unavailable_reason() {
        return Err(fail(reason));
    }
    if let Some(reason) = sink.unavailable_reason() {
        return Err(fail(&format!("目的表{reason}")));
    }
    if source.primary_key != sink.primary_key {
        return Err(fail("源表与目的表主键不一致"));
    }
    if source.columns.len() != sink.columns.len() {
        return Err(fail("源表与目的表列数不一致"));
    }
    let mut plans = Vec::with_capacity(source.columns.len());
    for (a, b) in source.columns.iter().zip(&sink.columns) {
        if a.name != b.name {
            return Err(fail(&format!(
                "列 {} 的名称、类型、空值、排序规则或生成属性不一致",
                a.name
            )));
        }
        plans.push(plan_field_for_sink(
            source_connector,
            sink_connector,
            source,
            sink,
            a,
            b,
            route_id,
            configuration_revision,
            conversion_options.get(&a.name).unwrap_or(&BTreeMap::new()),
            confirmations,
            source_build.clone(),
            target_build.clone(),
            source_type_catalog,
            source_environment_fingerprint,
            target_probes.get(&target_probe_key(&sink.schema, &sink.name, &b.name)),
        )?);
    }
    Ok(plans)
}

#[cfg_attr(not(test), allow(dead_code))]
fn validate_pair_for_sink(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
) -> Result<()> {
    plan_pair_for_sink(
        source_connector,
        sink_connector,
        source,
        sink,
        "web-preflight",
        "catalog",
        &BTreeMap::new(),
        &[],
        None,
        None,
        None,
        None,
        &BTreeMap::new(),
    )
    .map(|_| ())
}

#[cfg(test)]
pub(crate) fn validate_pair(source: &CatalogTable, sink: &CatalogTable) -> Result<()> {
    validate_pair_for_sink(
        default_source_connector(source),
        default_sink_connector(sink),
        source,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_selected_pair_for_sink(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    columns: &[String],
    route_id: &str,
    configuration_revision: &str,
    conversion_options: &BTreeMap<String, BTreeMap<String, String>>,
    confirmations: &[change_event::RiskConfirmation],
    source_build: Option<change_event::ServerBuildIdentity>,
    target_build: Option<change_event::ServerBuildIdentity>,
    source_type_catalog: Option<&postgresql_15::SourceTypeCatalog>,
    source_environment_fingerprint: Option<&str>,
    target_probes: &BTreeMap<String, change_event::TargetCapabilityProbe>,
) -> Result<Vec<change_event::ColumnConversionPlan>> {
    if columns.is_empty() {
        return plan_pair_for_sink(
            source_connector,
            sink_connector,
            source,
            sink,
            route_id,
            configuration_revision,
            conversion_options,
            confirmations,
            source_build,
            target_build,
            source_type_catalog,
            source_environment_fingerprint,
            target_probes,
        );
    }
    let fail =
        |reason: &str| Error::Validation(format!("{}.{}：{reason}", source.schema, source.name));
    if let Some(reason) = source.unavailable_reason() {
        return Err(fail(reason));
    }
    if let Some(reason) = sink.unavailable_reason() {
        return Err(fail(&format!("目的表{reason}")));
    }
    if source.primary_key != sink.primary_key {
        return Err(fail("源表与目的表主键不一致"));
    }

    let selected = columns.iter().map(String::as_str).collect::<BTreeSet<_>>();
    for key in &source.primary_key {
        if !selected.contains(key.as_str()) {
            return Err(fail(&format!("字段选择必须包含主键 {key}")));
        }
    }
    let mut plans = Vec::with_capacity(selected.len());
    for name in &selected {
        let a = source
            .columns
            .iter()
            .find(|column| column.name == *name)
            .ok_or_else(|| fail(&format!("源字段 {name} 不存在")))?;
        let b = sink
            .columns
            .iter()
            .find(|column| column.name == *name)
            .ok_or_else(|| fail(&format!("目的字段 {name} 不存在")))?;
        plans.push(plan_field_for_sink(
            source_connector,
            sink_connector,
            source,
            sink,
            a,
            b,
            route_id,
            configuration_revision,
            conversion_options.get(*name).unwrap_or(&BTreeMap::new()),
            confirmations,
            source_build.clone(),
            target_build.clone(),
            source_type_catalog,
            source_environment_fingerprint,
            target_probes.get(&target_probe_key(&sink.schema, &sink.name, &b.name)),
        )?);
    }
    for column in &sink.columns {
        let generated = column.extra.to_ascii_lowercase();
        if !selected.contains(column.name.as_str())
            && !column.nullable
            && column.default_value.is_none()
            && !generated.contains("auto_increment")
            && !generated.contains("generated")
        {
            return Err(fail(&format!(
                "目的字段 {} 未选择且没有默认值，INSERT 将无法执行",
                column.name
            )));
        }
    }
    Ok(plans)
}

#[cfg_attr(not(test), allow(dead_code))]
fn validate_selected_pair_for_sink(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    columns: &[String],
) -> Result<()> {
    plan_selected_pair_for_sink(
        source_connector,
        sink_connector,
        source,
        sink,
        columns,
        "web-preflight",
        "catalog",
        &BTreeMap::new(),
        &[],
        None,
        None,
        None,
        None,
        &BTreeMap::new(),
    )
    .map(|_| ())
}

#[cfg(test)]
pub(crate) fn validate_selected_pair(
    source: &CatalogTable,
    sink: &CatalogTable,
    columns: &[String],
) -> Result<()> {
    validate_selected_pair_for_sink(
        default_source_connector(source),
        default_sink_connector(sink),
        source,
        sink,
        columns,
    )
}

fn digest_serialized<T: Serialize>(value: &T) -> String {
    let bytes = serde_json::to_vec(value).expect("task plan inputs are serializable");
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn stable_plan_metadata(metadata: &crate::model::Metadata) -> crate::model::Metadata {
    let mut stable = metadata.clone();
    if let crate::model::Metadata::Postgresql(pg) = &mut stable {
        // Starting this task creates its replication slot. Slot count is a
        // capacity observation, not an input to column conversion semantics.
        pg.replication_slots = 0;
    }
    stable
}

#[cfg(test)]
#[test]
fn postgresql_plan_metadata_ignores_slot_count_but_retains_configuration() {
    let mut pg = postgresql_15::Metadata {
        server_version: "15.14".into(),
        server_build: None,
        database: "CDC_test".into(),
        schemas: vec!["CDC_test".into()],
        extensions: vec![],
        server_encoding: "UTF8".into(),
        wal_level: "logical".into(),
        max_replication_slots: 10,
        max_wal_senders: 10,
        replication_slots: 0,
        can_replicate: true,
        in_recovery: false,
        environment_fingerprint: Some("same-session-settings".into()),
    };
    let initial = digest_serialized(&stable_plan_metadata(&crate::model::Metadata::Postgresql(
        pg.clone(),
    )));
    pg.replication_slots = 1;
    let started = digest_serialized(&stable_plan_metadata(&crate::model::Metadata::Postgresql(
        pg.clone(),
    )));
    assert_eq!(initial, started);
    pg.wal_level = "replica".into();
    let changed = digest_serialized(&stable_plan_metadata(&crate::model::Metadata::Postgresql(
        pg,
    )));
    assert_ne!(initial, changed);
}

/// Recompute the digest that binds the runtime to one immutable plan set.
/// Keeping this calculation next to plan persistence prevents the worker from
/// accepting a collection whose individual plan digests are valid but whose
/// route-level summary was swapped or reordered.
pub(crate) fn computed_plan_set_digest(task: &ReplicationTask) -> String {
    let source_metadata_fingerprint = task.source_metadata_fingerprint.clone().unwrap_or_default();
    let sink_metadata_fingerprint = task.sink_metadata_fingerprint.clone().unwrap_or_default();
    let plan_digests = task
        .plans
        .iter()
        .map(|plan| plan.plan_digest.clone())
        .collect::<Vec<_>>();
    let rule_summary = task
        .plans
        .iter()
        .map(|plan| {
            (
                plan.capability_code.clone(),
                plan.rule.clone(),
                plan.parameters.clone(),
                plan.failure_policy,
            )
        })
        .collect::<Vec<_>>();
    let v04_assessment_digests = task
        .v04_assessments
        .iter()
        .map(|entry| entry.assessment.digest.as_str())
        .collect::<Vec<_>>();
    let rule_summary_digest = if task_uses_v04_runtime(task.plan_version.as_deref()) {
        digest_serialized(&(&rule_summary, &v04_assessment_digests))
    } else {
        digest_serialized(&rule_summary)
    };
    let confirmation_bindings = task
        .risk_confirmations
        .iter()
        .map(|confirmation| {
            (
                &confirmation.source_field_lineage,
                &confirmation.target_field_lineage,
                &confirmation.rule,
                &confirmation.plan_digest,
            )
        })
        .collect::<Vec<_>>();
    digest_serialized(&(
        task.plan_version.as_deref().unwrap_or_default(),
        &task.id,
        task.configuration_revision,
        &source_metadata_fingerprint,
        &sink_metadata_fingerprint,
        &task.connector_summary_json,
        &task.capability_summary_json,
        &rule_summary_digest,
        &plan_digests,
        &confirmation_bindings,
    ))
}

pub(crate) fn task_uses_v04_runtime(plan_version: Option<&str>) -> bool {
    plan_version == Some(TASK_V04_PLAN_VERSION)
}

#[allow(clippy::too_many_arguments)]
fn plan_snapshot(
    route_id: &str,
    configuration_revision: i64,
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    mappings: &[TableMapping],
    source_tables: &BTreeMap<(String, String), CatalogTable>,
    sink_tables: &BTreeMap<(String, String), CatalogTable>,
    source_metadata: &crate::model::Metadata,
    sink_metadata: &crate::model::Metadata,
    source_type_catalog_digest: Option<&str>,
    plans: Vec<change_event::ColumnConversionPlan>,
    v04_assessments: Vec<V04TaskFieldAssessment>,
    confirmations: &[change_event::RiskConfirmation],
    source_build: change_event::ServerBuildIdentity,
    target_build: change_event::ServerBuildIdentity,
) -> Result<TaskPlanSnapshot> {
    let source_catalog = mappings
        .iter()
        .map(|mapping| {
            let table = source_tables
                .get(&(mapping.source_schema.clone(), mapping.source_table.clone()))
                .expect("source table was checked during preflight");
            (
                format!("{}.{}", mapping.source_schema, mapping.source_table),
                catalog_fingerprint(table),
            )
        })
        .collect::<Vec<_>>();
    let sink_catalog = mappings
        .iter()
        .map(|mapping| {
            let table = sink_tables
                .get(&(mapping.sink_schema.clone(), mapping.sink_table.clone()))
                .expect("sink table was checked during preflight");
            (
                format!("{}.{}", mapping.sink_schema, mapping.sink_table),
                catalog_fingerprint(table),
            )
        })
        .collect::<Vec<_>>();
    // Catalog tables alone do not cover the evidence used by the source type
    // mapper or the target session. Keep the complete probe metadata in the
    // snapshot so a requalification observes extension, type-directory,
    // server/environment, and target-session changes as stale inputs.
    let source_metadata_fingerprint = digest_serialized(&(
        stable_plan_metadata(source_metadata),
        source_type_catalog_digest,
        source_catalog,
    ));
    let target_probe_digests = plans
        .iter()
        .map(|plan| {
            (
                plan.target_field.lineage_id.clone(),
                plan.target_probe_digest.clone(),
            )
        })
        .collect::<Vec<_>>();
    let v04_target_probe_digests = v04_assessments
        .iter()
        .map(|entry| {
            (
                entry.target_schema.as_str(),
                entry.target_table.as_str(),
                entry.assessment.recommendation.source_column.as_str(),
                entry.assessment.target_probe_digest.as_str(),
            )
        })
        .collect::<Vec<_>>();
    let sink_metadata_fingerprint = digest_serialized(&(
        stable_plan_metadata(sink_metadata),
        sink_catalog,
        target_probe_digests,
        v04_target_probe_digests,
    ));
    let manifest_build = plans
        .iter()
        .find_map(|plan| plan.target_build.clone())
        .unwrap_or(target_build);
    let manifest = sink_connector.structured_manifest(manifest_build.clone());
    let connector_summary_json = serde_json::to_string(&serde_json::json!({
        "source": source_connector.identity,
        "sink": sink_connector.identity,
        "source_build": source_build,
        "target_build": manifest_build,
    }))
    .map_err(|_| Error::Internal)?;
    let capability_summary_json = serde_json::to_string(&serde_json::json!({
        "connector": manifest.connector,
        "target_build": manifest.target_build,
        "contract": manifest.contract,
        "capability_codes": manifest.capabilities.iter().map(|entry| entry.code.clone()).collect::<Vec<_>>(),
    }))
    .map_err(|_| Error::Internal)?;
    let rule_summary = plans
        .iter()
        .map(|plan| {
            (
                plan.capability_code.clone(),
                plan.rule.clone(),
                plan.parameters.clone(),
                plan.failure_policy,
            )
        })
        .collect::<Vec<_>>();
    let v04_assessment_digests = v04_assessments
        .iter()
        .map(|entry| entry.assessment.digest.as_str())
        .collect::<Vec<_>>();
    let rule_summary_digest = digest_serialized(&(&rule_summary, &v04_assessment_digests));
    let plan_digests = plans
        .iter()
        .map(|plan| plan.plan_digest.clone())
        .collect::<Vec<_>>();
    // Server attribution and timestamp are audit metadata, regenerated on
    // every preflight. The activation digest binds the confirmed field/rule/
    // plan identities; otherwise an unchanged plan goes stale on first start.
    let confirmation_bindings = confirmations
        .iter()
        .map(|confirmation| {
            (
                &confirmation.source_field_lineage,
                &confirmation.target_field_lineage,
                &confirmation.rule,
                &confirmation.plan_digest,
            )
        })
        .collect::<Vec<_>>();
    let plan_set_digest = digest_serialized(&(
        TASK_V04_PLAN_VERSION,
        route_id,
        configuration_revision,
        &source_metadata_fingerprint,
        &sink_metadata_fingerprint,
        &connector_summary_json,
        &capability_summary_json,
        &rule_summary_digest,
        &plan_digests,
        &confirmation_bindings,
    ));
    Ok(TaskPlanSnapshot {
        plan_version: TASK_V04_PLAN_VERSION.into(),
        configuration_revision,
        source_metadata_fingerprint,
        sink_metadata_fingerprint,
        connector_summary_json,
        capability_summary_json,
        capability_manifest_digest: manifest.digest.clone(),
        rule_summary_digest,
        plan_set_digest,
        plans,
        v04_assessments,
        confirmations: confirmations.to_vec(),
    })
}

fn persist_plan_rows(
    tx: &rusqlite::Transaction<'_>,
    task_id: &str,
    snapshot: &TaskPlanSnapshot,
) -> Result<()> {
    tx.execute(
        "DELETE FROM task_conversion_plans WHERE task_id=?1",
        [task_id],
    )?;
    for (ordinal, plan) in snapshot.plans.iter().enumerate() {
        tx.execute(
            "INSERT INTO task_conversion_plans(task_id,ordinal,source_field_lineage,target_field_lineage,plan_digest,plan_json) VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                task_id,
                i64::try_from(ordinal).map_err(|_| Error::Internal)?,
                plan.source_field.lineage_id,
                plan.target_field.lineage_id,
                plan.plan_digest,
                serde_json::to_string(plan).map_err(|_| Error::Internal)?,
            ],
        )?;
    }
    Ok(())
}

fn persist_plan_snapshot(
    tx: &rusqlite::Transaction<'_>,
    task_id: &str,
    snapshot: &TaskPlanSnapshot,
) -> Result<()> {
    let plans_json = serde_json::to_string(&snapshot.plans).map_err(|_| Error::Internal)?;
    let confirmations_json =
        serde_json::to_string(&snapshot.confirmations).map_err(|_| Error::Internal)?;
    let v04_assessments_json =
        serde_json::to_string(&snapshot.v04_assessments).map_err(|_| Error::Internal)?;
    tx.execute(
        "UPDATE replication_tasks SET plan_version=?2,plan_status='valid',plan_invalid_reason=NULL,configuration_revision=?3,desired_configuration_revision=?3,source_metadata_fingerprint=?4,sink_metadata_fingerprint=?5,connector_summary_json=?6,capability_summary_json=?7,capability_manifest_digest=?8,rule_summary_digest=?9,plan_set_digest=?10,plans_json=?11,risk_confirmations_json=?12,v04_assessments_json=?13 WHERE id=?1",
        params![
            task_id,
            snapshot.plan_version,
            snapshot.configuration_revision,
            snapshot.source_metadata_fingerprint,
            snapshot.sink_metadata_fingerprint,
            snapshot.connector_summary_json,
            snapshot.capability_summary_json,
            snapshot.capability_manifest_digest,
            snapshot.rule_summary_digest,
            snapshot.plan_set_digest,
            plans_json,
            confirmations_json,
            v04_assessments_json,
        ],
    )?;
    persist_plan_rows(tx, task_id, snapshot)
}

fn persist_configuration_revision(
    tx: &rusqlite::Transaction<'_>,
    task_id: &str,
    actor: i64,
    input: &TaskInput,
    snapshot: Option<&TaskPlanSnapshot>,
) -> Result<()> {
    let revision = snapshot.map_or(1, |snapshot| snapshot.configuration_revision);
    let mappings_json = serde_json::to_string(&input.mappings).map_err(|_| Error::Internal)?;
    let (
        plan_version,
        plan_status,
        plan_invalid_reason,
        source_metadata_fingerprint,
        sink_metadata_fingerprint,
        connector_summary_json,
        capability_summary_json,
        capability_manifest_digest,
        rule_summary_digest,
        plan_set_digest,
        plans_json,
        risk_confirmations_json,
        v04_assessments_json,
    ) = if let Some(snapshot) = snapshot {
        (
            Some(snapshot.plan_version.clone()),
            "valid".to_owned(),
            None::<String>,
            Some(snapshot.source_metadata_fingerprint.clone()),
            Some(snapshot.sink_metadata_fingerprint.clone()),
            snapshot.connector_summary_json.clone(),
            snapshot.capability_summary_json.clone(),
            Some(snapshot.capability_manifest_digest.clone()),
            Some(snapshot.rule_summary_digest.clone()),
            Some(snapshot.plan_set_digest.clone()),
            serde_json::to_string(&snapshot.plans).map_err(|_| Error::Internal)?,
            serde_json::to_string(&snapshot.confirmations).map_err(|_| Error::Internal)?,
            serde_json::to_string(&snapshot.v04_assessments).map_err(|_| Error::Internal)?,
        )
    } else {
        (
            None,
            "legacy".to_owned(),
            None,
            None,
            None,
            "{}".to_owned(),
            "{}".to_owned(),
            None,
            None,
            None,
            "[]".to_owned(),
            serde_json::to_string(&input.confirmations).map_err(|_| Error::Internal)?,
            "[]".to_owned(),
        )
    };
    tx.execute(
        "INSERT INTO task_configuration_revisions(
             task_id,revision,name,source_id,sink_id,source_database,sink_database,
             source_revision,sink_revision,start_mode,mappings_json,plan_version,plan_status,
             plan_invalid_reason,source_metadata_fingerprint,sink_metadata_fingerprint,
             connector_summary_json,capability_summary_json,capability_manifest_digest,
             rule_summary_digest,plan_set_digest,plans_json,risk_confirmations_json,v04_assessments_json,
             created_at,created_by
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26)",
        params![
            task_id,
            revision,
            input.name.trim(),
            input.source_id,
            input.sink_id,
            input.source_database,
            input.sink_database,
            input.source_revision,
            input.sink_revision,
            input.start_mode,
            mappings_json,
            plan_version,
            plan_status,
            plan_invalid_reason,
            source_metadata_fingerprint,
            sink_metadata_fingerprint,
            connector_summary_json,
            capability_summary_json,
            capability_manifest_digest,
            rule_summary_digest,
            plan_set_digest,
            plans_json,
            risk_confirmations_json,
            v04_assessments_json,
            now(),
            actor,
        ],
    )?;
    Ok(())
}

fn input_from_task(task: &ReplicationTask) -> TaskInput {
    TaskInput {
        draft_id: Some(task.id.clone()),
        name: task.name.clone(),
        source_id: task.source_id.clone(),
        sink_id: task.sink_id.clone(),
        source_database: task.source_database.clone(),
        sink_database: task.sink_database.clone(),
        source_revision: task.source_revision,
        sink_revision: task.sink_revision,
        start_mode: task.start_mode.clone(),
        mappings: task.mappings.clone(),
        confirmations: task.risk_confirmations.clone(),
    }
}

impl Store {
    pub(crate) fn authoritative_confirmations(
        &self,
        actor: i64,
        confirmations: &[change_event::RiskConfirmation],
    ) -> Result<Vec<change_event::RiskConfirmation>> {
        let conn = self.db()?;
        admin(&conn, actor)?;
        let username: String = conn
            .query_row("SELECT username FROM users WHERE id=?1", [actor], |row| {
                row.get(0)
            })
            .optional()?
            .ok_or(Error::Forbidden)?;
        let confirmed_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        Ok(confirmations
            .iter()
            .cloned()
            .map(|mut confirmation| {
                confirmation.actor.clone_from(&username);
                confirmation.confirmed_at.clone_from(&confirmed_at);
                confirmation
            })
            .collect())
    }

    pub(crate) fn tasks(&self) -> Result<Vec<ReplicationTask>> {
        let conn = self.db()?;
        let mut tasks: Vec<ReplicationTask> = conn
            .prepare(&format!(
                "SELECT {FIELDS} FROM {JOINS} ORDER BY t.created_at DESC,t.id"
            ))?
            .query_map([], task_row)?
            .collect::<rusqlite::Result<_>>()?;
        drop(conn);
        for task in &mut tasks {
            self.load_runtime(task)?;
        }
        Ok(tasks)
    }
    pub(crate) fn task(&self, id: &str) -> Result<ReplicationTask> {
        let mut task = self
            .db()?
            .query_row(
                &format!("SELECT {FIELDS} FROM {JOINS} WHERE t.id=?1"),
                [id],
                task_row,
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        self.load_runtime(&mut task)?;
        Ok(task)
    }

    pub(crate) fn preview_field(
        &self,
        actor: i64,
        input: FieldPreviewInput,
    ) -> Result<FieldCompatibilityPreview> {
        if input.draft_id.is_empty()
            || input.draft_id.len() > 128
            || !input.draft_id.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '-' | '_')
            })
        {
            return Err(Error::Invalid("任务草稿标识无效"));
        }
        if input.schema.is_empty()
            || input.table.is_empty()
            || input.column.is_empty()
            || [
                input.schema.as_str(),
                input.table.as_str(),
                input.column.as_str(),
            ]
            .iter()
            .any(|value| value.chars().count() > 64 || value.chars().any(char::is_control))
        {
            return Err(Error::Invalid("库表字段名称无效"));
        }
        {
            let conn = self.db()?;
            admin(&conn, actor)?;
        }
        let source_connector = self.connector(&input.source_id, EndpointRole::Source)?;
        let sink_connector = self.connector(&input.sink_id, EndpointRole::Sink)?;
        validate_database_selection(source_connector, &input.source_database)?;
        validate_database_selection(sink_connector, &input.sink_database)?;
        let mut source = self.catalog_connection_for_database(
            actor,
            &input.source_id,
            EndpointRole::Source,
            optional_database(&input.source_database),
        )?;
        let mut sink = self.catalog_connection_for_database(
            actor,
            &input.sink_id,
            EndpointRole::Sink,
            optional_database(&input.sink_database),
        )?;
        if source.server_uuid == sink.server_uuid {
            return Err(Error::Invalid("源端与目的端不能指向同一个数据库实例"));
        }
        if source.revision != input.source_revision || sink.revision != input.sink_revision {
            return Err(Error::Conflict("实例配置已变化，请重新选择实例并加载库表"));
        }
        let source_table = source
            .table(&input.schema, &input.table)?
            .ok_or(Error::Validation("源表不存在或无权访问".into()))?;
        let sink_table = sink
            .table(&input.schema, &input.table)?
            .ok_or(Error::Validation("目的表不存在或无权访问".into()))?;
        let source_column = source_table
            .columns
            .iter()
            .find(|column| column.name == input.column)
            .cloned()
            .ok_or(Error::Validation("源字段不存在或无权访问".into()))?;
        let sink_column = sink_table
            .columns
            .iter()
            .find(|column| column.name == input.column)
            .cloned()
            .ok_or(Error::Validation("目的字段不存在或无权访问".into()))?;
        // Field preview must use the same target-side evidence as task
        // preflight.  Without this probe the dialog could show a manifest
        // candidate that the actual target column, extension, or session
        // cannot qualify.
        let target_probe = sink.probe_target(&input.schema, &input.table, &input.column)?;
        let source_build = server_build_identity(source_connector, &source.metadata);
        let target_build = server_build_identity(sink_connector, &sink.metadata);
        let (v04_assessment, v04_error) = match catalog_v04_preview_definition(
            source_connector,
            &source.server_uuid,
            source.source_identity.as_ref(),
            &input.source_database,
            &source_table,
            &source.metadata,
            source.source_type_catalog.as_ref(),
        )
        .and_then(|definition| {
            sink_connector
                .assess_v04_type(&definition, &input.column, &target_probe)
                .map_err(|error| Error::Validation(format!("Sink v0.4 预检失败：{error}")))
        }) {
            Ok(assessment) if assessment.verify_digest() => (Some(assessment), None),
            Ok(_) => (None, Some("Sink v0.4 评估摘要校验失败".into())),
            Err(error) => (None, Some(error.to_string())),
        };
        let route_id = input.draft_id;
        let configuration_revision = format!("{route_id}:r1");
        let mut discovery_parameters = input.parameters.clone();
        discovery_parameters.remove("__rule_id");
        discovery_parameters.remove("__rule_version");
        let available_candidates =
            crate::registry::field_compatibility_with_source_evidence_and_target_probe(
                source_connector,
                sink_connector,
                &source_table,
                &sink_table,
                &source_column,
                &sink_column,
                &route_id,
                &configuration_revision,
                Some(source_build.clone()),
                Some(target_build.clone()),
                source.source_type_catalog.as_ref(),
                source_environment_fingerprint(&source.metadata),
                &discovery_parameters,
                &[],
                Some(&target_probe),
            )
            .map(|result| result.candidates)
            .unwrap_or_default();
        let compatibility =
            crate::registry::field_compatibility_with_source_evidence_and_target_probe(
                source_connector,
                sink_connector,
                &source_table,
                &sink_table,
                &source_column,
                &sink_column,
                &route_id,
                &configuration_revision,
                Some(source_build),
                Some(target_build.clone()),
                source.source_type_catalog.as_ref(),
                source_environment_fingerprint(&source.metadata),
                &input.parameters,
                &input.confirmations,
                Some(&target_probe),
            );
        let (result, error) = match compatibility {
            Ok(result) => (Some(result), None),
            Err(error) => (
                None,
                Some(FieldCompatibilityPreviewError {
                    class: error.class(),
                    code: error.code().to_owned(),
                    message: error.to_string(),
                }),
            ),
        };
        let manifest = sink_connector.structured_manifest(target_build);
        let candidates = available_candidates
            .iter()
            .filter_map(|candidate| {
                manifest
                    .capabilities
                    .iter()
                    .find(|entry| {
                        entry.rule.id == candidate.rule.id
                            && entry.rule.version == candidate.rule.version
                    })
                    .map(|entry| CompatibilityRuleOptions {
                        rule: candidate.rule.clone(),
                        options: entry.rule.options.clone(),
                    })
            })
            .collect();
        Ok(FieldCompatibilityPreview {
            source: source_column,
            target: sink_column,
            v04_assessment,
            v04_error,
            result,
            error,
            candidates,
            available_candidates,
        })
    }

    #[allow(dead_code)]
    pub(crate) fn preflight_task(&self, actor: i64, input: &TaskInput) -> Result<()> {
        self.preflight_task_with_snapshot(actor, input, "web-preflight", 1)
            .map(|_| ())
    }

    pub(crate) fn preflight_task_with_snapshot(
        &self,
        actor: i64,
        input: &TaskInput,
        route_id: &str,
        configuration_revision: i64,
    ) -> Result<TaskPlanSnapshot> {
        self.preflight_task_with_snapshot_mode(actor, input, route_id, configuration_revision)
    }

    pub(crate) fn preflight_task_preview(
        &self,
        actor: i64,
        input: &TaskInput,
        route_id: &str,
        configuration_revision: i64,
    ) -> Result<TaskPlanSnapshot> {
        self.preflight_task_with_snapshot_mode(actor, input, route_id, configuration_revision)
    }

    fn preflight_task_with_snapshot_mode(
        &self,
        actor: i64,
        input: &TaskInput,
        route_id: &str,
        configuration_revision: i64,
    ) -> Result<TaskPlanSnapshot> {
        {
            let conn = self.db()?;
            admin(&conn, actor)?;
        }
        let confirmations = self.authoritative_confirmations(actor, &input.confirmations)?;
        validate_input(input)?;
        let source_connector = self.connector(&input.source_id, EndpointRole::Source)?;
        let sink_connector = self.connector(&input.sink_id, EndpointRole::Sink)?;
        validate_database_selection(source_connector, &input.source_database)?;
        validate_database_selection(sink_connector, &input.sink_database)?;
        let mut source = self.catalog_connection_for_database(
            actor,
            &input.source_id,
            EndpointRole::Source,
            optional_database(&input.source_database),
        )?;
        let mut sink = self.catalog_connection_for_database(
            actor,
            &input.sink_id,
            EndpointRole::Sink,
            optional_database(&input.sink_database),
        )?;
        if source.server_uuid == sink.server_uuid {
            return Err(Error::Invalid("源端与目的端指向同一个数据库实例"));
        }
        if source.revision != input.source_revision || sink.revision != input.sink_revision {
            return Err(Error::Conflict("实例配置已变化，请重新选择实例并加载库表"));
        }
        if input.start_mode == "gtid" && !source_connector.capabilities.supports_gtid {
            return Err(Error::Invalid("所选源连接器不支持 GTID 起点"));
        }
        if input.start_mode == "binlog" && !source_connector.capabilities.supports_file_position {
            return Err(Error::Invalid("所选源连接器不支持文件位点起点"));
        }
        if let crate::model::Metadata::Mysql {
            log_bin,
            binlog_format,
            binlog_row_image,
            gtid_mode,
            ..
        } = &source.metadata
        {
            if !log_bin || binlog_format != "ROW" || binlog_row_image != "FULL" {
                return Err(Error::Invalid("源端需要开启 binlog，且配置为 ROW / FULL"));
            }
            if input.start_mode == "gtid" && gtid_mode != "ON" {
                return Err(Error::Invalid(
                    "源端未启用 GTID，请使用自动模式或文件 + position",
                ));
            }
        }
        if let crate::model::Metadata::Postgresql(metadata) = &source.metadata
            && !metadata.can_replicate
        {
            return Err(Error::Invalid(
                "源端需要 PostgreSQL Logical Replication 权限",
            ));
        }
        let mut source_tables = BTreeMap::new();
        let mut sink_tables = BTreeMap::new();
        let source_build = server_build_identity(source_connector, &source.metadata);
        let target_build = server_build_identity(sink_connector, &sink.metadata);
        let source_type_catalog = source.source_type_catalog.clone();
        let source_type_catalog_digest = source_type_catalog
            .as_ref()
            .map(postgresql_15::SourceTypeCatalog::evidence_digest);
        let source_environment_fingerprint =
            source_environment_fingerprint(&source.metadata).map(str::to_owned);
        let mut target_probes = BTreeMap::new();
        for schema in input
            .mappings
            .iter()
            .map(|m| &m.source_schema)
            .collect::<BTreeSet<_>>()
        {
            for table in source.tables(schema)? {
                source_tables.insert((table.schema.clone(), table.name.clone()), table);
            }
            for table in sink.tables(schema)? {
                sink_tables.insert((table.schema.clone(), table.name.clone()), table);
            }
        }
        let mut v04_assessments = Vec::new();
        for mapping in &input.mappings {
            let sink_table = sink_tables
                .get(&(mapping.sink_schema.clone(), mapping.sink_table.clone()))
                .ok_or_else(|| {
                    Error::Validation(format!(
                        "目的表 {}.{} 不存在或无权访问",
                        mapping.sink_schema, mapping.sink_table
                    ))
                })?;
            let columns = if mapping.columns.is_empty() {
                sink_table
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>()
            } else {
                mapping.columns.clone()
            };
            let probes = sink.probe_targets(&mapping.sink_schema, &mapping.sink_table, &columns)?;
            for (column, probe) in probes {
                target_probes.insert(
                    target_probe_key(&mapping.sink_schema, &mapping.sink_table, &column),
                    probe,
                );
            }
        }
        // The field dialog is advisory UX; task creation/requalification is
        // the authority. Recheck every selected field using the same
        // version-owned Sink recommendation and actual catalog probe so a
        // caller cannot bypass a v0.4 target mismatch by skipping the dialog.
        for mapping in &input.mappings {
            let source_table = source_tables
                .get(&(mapping.source_schema.clone(), mapping.source_table.clone()))
                .ok_or_else(|| {
                    Error::Validation(format!(
                        "源表 {}.{} 不存在或无权访问",
                        mapping.source_schema, mapping.source_table
                    ))
                })?;
            let columns = if mapping.columns.is_empty() {
                source_table
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>()
            } else {
                mapping.columns.clone()
            };
            let definition = catalog_v04_preview_definition(
                source_connector,
                &source.server_uuid,
                source.source_identity.as_ref(),
                &input.source_database,
                source_table,
                &source.metadata,
                source_type_catalog.as_ref(),
            )?;
            for column in columns {
                let probe = target_probes
                    .get(&target_probe_key(
                        &mapping.sink_schema,
                        &mapping.sink_table,
                        &column,
                    ))
                    .ok_or_else(|| {
                        Error::Validation(format!(
                            "目的表 {}.{} 缺少字段 {column} 的 v0.4 能力探测",
                            mapping.sink_schema, mapping.sink_table
                        ))
                    })?;
                let assessment = sink_connector
                    .assess_v04_type(&definition, &column, probe)
                    .map_err(|error| {
                        Error::Validation(format!(
                            "v0.4 Sink 预检失败：{}.{}.{}：{error}",
                            mapping.sink_schema, mapping.sink_table, column
                        ))
                    })?;
                if !assessment.verify_digest() {
                    return Err(Error::Validation(format!(
                        "v0.4 Sink 预检摘要校验失败：{}.{}.{}",
                        mapping.sink_schema, mapping.sink_table, column
                    )));
                }
                if !assessment.qualified {
                    return Err(Error::Validation(format!(
                        "v0.4 目标列不兼容：{}.{}.{} 需要 {}，当前实际为 {}：{}",
                        mapping.sink_schema,
                        mapping.sink_table,
                        column,
                        assessment.recommendation.native_declaration,
                        assessment.observed_native_type,
                        assessment
                            .block_reason
                            .as_deref()
                            .unwrap_or("Sink 资格检查未通过")
                    )));
                }
                let source_column_definition = definition
                    .columns
                    .iter()
                    .find(|source_column| source_column.name == column)
                    .cloned()
                    .ok_or_else(|| {
                        Error::Validation(format!(
                            "Source v0.4 定义缺少字段：{}.{}.{}",
                            mapping.source_schema, mapping.source_table, column
                        ))
                    })?;
                v04_assessments.push(V04TaskFieldAssessment {
                    source_schema: mapping.source_schema.clone(),
                    source_table: mapping.source_table.clone(),
                    source_kind: definition.source.kind.clone(),
                    source_version: definition.source.version.clone(),
                    source_id: definition.source.id.clone(),
                    source_database: definition.database.clone(),
                    source_codec_version: definition.codec_version.clone(),
                    source_server_build: definition.server_build.clone(),
                    source_environment_digest: definition.environment_digest.clone(),
                    source_column_definition,
                    target_schema: mapping.sink_schema.clone(),
                    target_table: mapping.sink_table.clone(),
                    assessment,
                });
            }
        }
        let configuration_revision_label = format!("{route_id}:r{configuration_revision}");
        let mut plans = Vec::new();
        for m in &input.mappings {
            let a = source_tables
                .get(&(m.source_schema.clone(), m.source_table.clone()))
                .ok_or_else(|| {
                    Error::Validation(format!(
                        "源表 {}.{} 不存在或无权访问",
                        m.source_schema, m.source_table
                    ))
                })?;
            let b = sink_tables
                .get(&(m.sink_schema.clone(), m.sink_table.clone()))
                .ok_or_else(|| {
                    Error::Validation(format!(
                        "目的表 {}.{} 不存在或无权访问；请先建表",
                        m.sink_schema, m.sink_table
                    ))
                })?;
            plans.extend(plan_selected_pair_for_sink(
                source_connector,
                sink_connector,
                a,
                b,
                &m.columns,
                route_id,
                &configuration_revision_label,
                &m.conversion_options,
                &confirmations,
                Some(source_build.clone()),
                Some(target_build.clone()),
                source_type_catalog.as_ref(),
                source_environment_fingerprint.as_deref(),
                &target_probes,
            )?);
        }
        let snapshot = plan_snapshot(
            route_id,
            configuration_revision,
            source_connector,
            sink_connector,
            &input.mappings,
            &source_tables,
            &sink_tables,
            &source.metadata,
            &sink.metadata,
            source_type_catalog_digest.as_deref(),
            plans,
            v04_assessments,
            &confirmations,
            source_build,
            target_build,
        )?;
        Ok(snapshot)
    }
    pub(crate) fn create_task(&self, actor: i64, input: TaskInput) -> Result<ReplicationTask> {
        validate_input(&input)?;
        let id = input.draft_id.clone().unwrap_or_else(secrets::random_token);
        let snapshot = self.preflight_task_with_snapshot(actor, &input, &id, 1)?;
        self.insert_task_with_snapshot(actor, input, id, Some(&snapshot))
    }
    // Called only after database preflight. Recheck authority and connection revisions atomically.
    #[allow(dead_code)]
    pub(crate) fn insert_task(&self, actor: i64, input: TaskInput) -> Result<ReplicationTask> {
        let id = secrets::random_token();
        let mut input = input;
        input.confirmations = self.authoritative_confirmations(actor, &input.confirmations)?;
        self.insert_task_with_snapshot(actor, input, id, None)
    }

    fn insert_task_with_snapshot(
        &self,
        actor: i64,
        input: TaskInput,
        id: String,
        snapshot: Option<&TaskPlanSnapshot>,
    ) -> Result<ReplicationTask> {
        validate_input(&input)?;
        let json = serde_json::to_string(&input.mappings).map_err(|_| Error::Internal)?;
        let mut conn = self.db()?;
        let tx = conn.transaction()?;
        admin(&tx, actor)?;
        for (instance_id, expected, role) in [
            (
                &input.source_id,
                input.source_revision,
                EndpointRole::Source,
            ),
            (&input.sink_id, input.sink_revision, EndpointRole::Sink),
        ] {
            self.connector_in_transaction(&tx, instance_id, role)?;
            let actual: i64 = tx
                .query_row(
                    "SELECT revision FROM instances WHERE id=?1",
                    [instance_id],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(Error::NotFound)?;
            if actual != expected {
                return Err(Error::Conflict("检查期间实例配置已变化，请重新加载库表"));
            }
        }
        tx.execute("INSERT INTO replication_tasks(id,name,source_id,sink_id,source_database,sink_database,source_revision,sink_revision,start_mode,mappings_json,created_at,created_by) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![id,input.name.trim(),input.source_id,input.sink_id,input.source_database,input.sink_database,input.source_revision,input.sink_revision,input.start_mode,json,now(),actor])?;
        if let Some(snapshot) = snapshot {
            persist_plan_snapshot(&tx, &id, snapshot)?;
        }
        persist_configuration_revision(&tx, &id, actor, &input, snapshot)?;
        tx.commit()?;
        drop(conn);
        self.task(&id)
    }

    pub(crate) fn requalify_task(
        &self,
        actor: i64,
        id: &str,
        expected_plan_set_digest: &str,
        confirmations: Vec<change_event::RiskConfirmation>,
    ) -> Result<ReplicationTask> {
        self.require_admin(actor)?;
        let task = self.task(id)?;
        let active: bool = self.db()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_runtime WHERE task_id=?1 AND state IN ('starting','running','stopping'))",
            [id],
            |row| row.get(0),
        )?;
        if active {
            return Err(Error::Conflict("任务运行期间不能重新预检"));
        }
        require_checkpoint_recovery_evidence(&task, task.runtime.checkpoint.is_some())?;
        let (source_revision, sink_revision): (i64, i64) = self.db()?.query_row(
            "SELECT s.revision,d.revision FROM replication_tasks t JOIN instances s ON s.id=t.source_id JOIN instances d ON d.id=t.sink_id WHERE t.id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut input = input_from_task(&task);
        input.source_revision = source_revision;
        input.sink_revision = sink_revision;
        input.confirmations = confirmations;
        let next_revision = task.configuration_revision.max(1) + 1;
        let snapshot = match self.preflight_task_with_snapshot(actor, &input, id, next_revision) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.mark_plan_stale(id, &error.to_string())?;
                return Err(error);
            }
        };
        require_preview_digest_matches(&snapshot.plan_set_digest, expected_plan_set_digest)?;
        let mut conn = self.db()?;
        let tx = conn.transaction()?;
        admin(&tx, actor)?;
        for (instance_id, expected_revision) in [
            (&input.source_id, input.source_revision),
            (&input.sink_id, input.sink_revision),
        ] {
            let actual: i64 = tx
                .query_row(
                    "SELECT revision FROM instances WHERE id=?1",
                    [instance_id],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(Error::NotFound)?;
            if actual != expected_revision {
                return Err(Error::Conflict("重新预检期间实例配置已变化，请重试"));
            }
        }
        let changed = tx.execute(
            "UPDATE replication_tasks SET source_revision=?2,sink_revision=?3,source_database=?4,sink_database=?5,start_mode=?6,mappings_json=?7 WHERE id=?1 AND configuration_revision=?8 AND desired_configuration_revision=?8",
            params![
                id,
                input.source_revision,
                input.sink_revision,
                input.source_database,
                input.sink_database,
                input.start_mode,
                serde_json::to_string(&input.mappings).map_err(|_| Error::Internal)?,
                task.configuration_revision,
            ],
        )?;
        if changed != 1 {
            return Err(Error::Conflict("重新预检期间任务配置已变化，请重试"));
        }
        persist_plan_snapshot(&tx, id, &snapshot)?;
        persist_configuration_revision(&tx, id, actor, &input, Some(&snapshot))?;
        tx.commit()?;
        drop(conn);
        self.task(id)
    }

    pub(crate) fn preview_requalify_task(&self, actor: i64, id: &str) -> Result<TaskPlanSnapshot> {
        self.require_admin(actor)?;
        let task = self.task(id)?;
        let active: bool = self.db()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_runtime WHERE task_id=?1 AND state IN ('starting','running','stopping'))",
            [id],
            |row| row.get(0),
        )?;
        if active {
            return Err(Error::Conflict("任务运行期间不能重新预检"));
        }
        require_checkpoint_recovery_evidence(&task, task.runtime.checkpoint.is_some())?;
        let (source_revision, sink_revision): (i64, i64) = self.db()?.query_row(
            "SELECT s.revision,d.revision FROM replication_tasks t JOIN instances s ON s.id=t.source_id JOIN instances d ON d.id=t.sink_id WHERE t.id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut input = input_from_task(&task);
        input.source_revision = source_revision;
        input.sink_revision = sink_revision;
        input.confirmations.clear();
        let next_revision = task.configuration_revision.max(1) + 1;
        self.preflight_task_preview(actor, &input, id, next_revision)
    }

    fn mark_plan_stale(&self, id: &str, reason: &str) -> Result<()> {
        self.db()?.execute(
            "UPDATE replication_tasks SET plan_status='stale',plan_invalid_reason=?2 WHERE id=?1 AND plan_status<>'legacy'",
            params![id, reason.chars().take(512).collect::<String>()],
        )?;
        Ok(())
    }

    pub(crate) fn ensure_saved_plan_current(
        &self,
        actor: i64,
        task: &ReplicationTask,
    ) -> Result<()> {
        require_checkpoint_recovery_evidence(task, task.runtime.checkpoint.is_some())?;
        if task.configuration_changed {
            self.mark_plan_stale(task.id.as_str(), "关联实例配置已变化，请重新预检")?;
            return Err(Error::Conflict("关联实例配置已变化，请重新预检"));
        }
        if task.plan_status != "valid"
            || !matches!(
                task.plan_version.as_deref(),
                Some(TASK_PLAN_VERSION) | Some(TASK_V04_PLAN_VERSION)
            )
            || task.plans.is_empty()
            || !v04_assessment_set_complete(task)
        {
            return Err(Error::Conflict(
                "任务没有有效的 ColumnConversionPlan，请先重新预检",
            ));
        }
        if task.desired_configuration_revision != task.configuration_revision {
            return Err(Error::Conflict(
                "任务 Desired Configuration revision 不一致，请先重新预检",
            ));
        }
        let mappings_json = serde_json::to_string(&task.mappings).map_err(|_| Error::Internal)?;
        let plans_json = serde_json::to_string(&task.plans).map_err(|_| Error::Internal)?;
        let confirmations_json =
            serde_json::to_string(&task.risk_confirmations).map_err(|_| Error::Internal)?;
        let v04_assessments_json =
            serde_json::to_string(&task.v04_assessments).map_err(|_| Error::Internal)?;
        let revision_matches: bool = self.db()?.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM task_configuration_revisions
                  WHERE task_id=?1 AND revision=?2
                    AND name=?3 AND source_id=?4 AND sink_id=?5
                    AND source_database=?6 AND sink_database=?7
                    AND source_revision=?8 AND sink_revision=?9
                    AND start_mode=?10 AND mappings_json=?11
                    AND plan_version IS ?12 AND plan_status=?13
                    AND plan_invalid_reason IS ?14
                    AND source_metadata_fingerprint IS ?15
                    AND sink_metadata_fingerprint IS ?16
                    AND connector_summary_json=?17
                    AND capability_summary_json=?18
                    AND capability_manifest_digest IS ?19
                    AND rule_summary_digest IS ?20
                    AND plan_set_digest IS ?21
                    AND plans_json=?22
                    AND risk_confirmations_json=?23
                    AND v04_assessments_json=?24
             )",
            params![
                task.id,
                task.desired_configuration_revision,
                task.name,
                task.source_id,
                task.sink_id,
                task.source_database,
                task.sink_database,
                task.source_revision,
                task.sink_revision,
                task.start_mode,
                mappings_json,
                task.plan_version.as_deref(),
                task.plan_status,
                task.plan_invalid_reason.as_deref(),
                task.source_metadata_fingerprint.as_deref(),
                task.sink_metadata_fingerprint.as_deref(),
                task.connector_summary_json,
                task.capability_summary_json,
                task.capability_manifest_digest.as_deref(),
                task.rule_summary_digest.as_deref(),
                task.plan_set_digest.as_deref(),
                plans_json,
                confirmations_json,
                v04_assessments_json,
            ],
            |row| row.get(0),
        )?;
        if !revision_matches {
            return Err(Error::Conflict(
                "任务配置 revision 不存在或内容已损坏，请先重新预检",
            ));
        }
        let persisted_plan_rows: Vec<(i64, String, String, String, String)> = {
            let conn = self.db()?;
            let mut statement = conn.prepare(
                "SELECT ordinal,source_field_lineage,target_field_lineage,plan_digest,plan_json
                 FROM task_conversion_plans WHERE task_id=?1 ORDER BY ordinal",
            )?;
            statement
                .query_map([&task.id], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })?
                .collect::<rusqlite::Result<_>>()?
        };
        let plan_rows_match = persisted_plan_rows.len() == task.plans.len()
            && persisted_plan_rows.iter().zip(&task.plans).enumerate().all(
                |(ordinal, (row, plan))| {
                    row.0 == ordinal as i64
                        && row.1 == plan.source_field.lineage_id
                        && row.2 == plan.target_field.lineage_id
                        && row.3 == plan.plan_digest
                        && serde_json::from_str::<change_event::ColumnConversionPlan>(&row.4)
                            .map(|stored| stored == *plan)
                            .unwrap_or(false)
                },
            );
        if !plan_rows_match {
            return Err(Error::Conflict(
                "任务保存的 ColumnConversionPlan 明细不完整或已损坏，请先重新预检",
            ));
        }
        if task.plans.iter().any(|plan| !plan.verify_digest()) {
            return Err(Error::Conflict(
                "任务保存的 ColumnConversionPlan 不完整或已损坏，请先重新预检",
            ));
        }
        let input = input_from_task(task);
        let current = match self.preflight_task_with_snapshot(
            actor,
            &input,
            &task.id,
            task.configuration_revision,
        ) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.mark_plan_stale(&task.id, &error.to_string())?;
                return Err(Error::Conflict(
                    "任务元数据或能力输入已变化，请重新预检并确认",
                ));
            }
        };
        let changed = [
            (
                "源端元数据",
                task.source_metadata_fingerprint.as_deref()
                    != Some(current.source_metadata_fingerprint.as_str()),
            ),
            (
                "目的端元数据或探针",
                task.sink_metadata_fingerprint.as_deref()
                    != Some(current.sink_metadata_fingerprint.as_str()),
            ),
            (
                "目标能力清单",
                task.capability_manifest_digest.as_deref()
                    != Some(current.capability_manifest_digest.as_str()),
            ),
            (
                "转换规则摘要",
                task.rule_summary_digest.as_deref() != Some(current.rule_summary_digest.as_str()),
            ),
            (
                "计划集合摘要",
                task.plan_set_digest.as_deref() != Some(current.plan_set_digest.as_str()),
            ),
            (
                "连接器身份",
                task.connector_summary_json != current.connector_summary_json,
            ),
            (
                "能力清单内容",
                task.capability_summary_json != current.capability_summary_json,
            ),
            ("字段转换计划", task.plans != current.plans),
            (
                "v0.4 Sink 目标类型评估",
                task.v04_assessments != current.v04_assessments,
            ),
        ]
        .into_iter()
        .filter_map(|(name, changed)| changed.then_some(name))
        .collect::<Vec<_>>();
        if !changed.is_empty() {
            self.mark_plan_stale(
                &task.id,
                &format!("重新预检发现变化：{}", changed.join("、")),
            )?;
            return Err(Error::Conflict(
                "任务元数据或能力输入已变化，请重新预检并确认",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod compatibility_plan_policy_tests {
    use super::*;

    #[test]
    fn a_qualified_plan_with_a_risk_notice_does_not_require_confirmation() {
        assert!(compatibility_status_allows_plan(
            change_event::CompatibilityStatus::NeedsConfirmation
        ));
        assert!(compatibility_status_allows_plan(
            change_event::CompatibilityStatus::Compatible
        ));
        assert!(!compatibility_status_allows_plan(
            change_event::CompatibilityStatus::NeedsConfiguration
        ));
        assert!(!compatibility_status_allows_plan(
            change_event::CompatibilityStatus::Unsupported
        ));
        assert!(!compatibility_status_allows_plan(
            change_event::CompatibilityStatus::Blocked
        ));
        assert!(!compatibility_status_allows_plan(
            change_event::CompatibilityStatus::Stale
        ));
    }
}

#[cfg(test)]
mod v04_catalog_definition_tests {
    use super::*;
    use crate::{catalog::CatalogColumn, model::Metadata, registry::SourceRegistry};
    use std::collections::BTreeSet;

    #[test]
    fn mysql_timestamp_catalog_proves_the_instant_range() {
        for (version, server_version) in [("5.7", "5.7.44"), ("8.0", "8.0.44"), ("8.4", "8.4.3")] {
            let source = SourceRegistry.find("mysql", version).unwrap();
            let table = CatalogTable {
                schema: "CDC_test".into(),
                name: "sample".into(),
                engine: "InnoDB".into(),
                columns: vec![CatalogColumn {
                    name: "timestamp_value".into(),
                    column_type: "timestamp(6)".into(),
                    nullable: true,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                }],
                primary_key: Vec::new(),
                unique_index_key_columns: BTreeSet::new(),
                has_unique_expression_index: false,
                unique_singleton_full_value_columns: BTreeSet::new(),
            };
            let metadata = Metadata::Mysql {
                server_version: server_version.into(),
                log_bin: true,
                binlog_format: "ROW".into(),
                binlog_row_image: "FULL".into(),
                gtid_mode: "ON".into(),
            };

            let definition = catalog_v04_preview_definition(
                source, "source-1", None, "", &table, &metadata, None,
            )
            .unwrap();

            assert_eq!(
                definition.columns[0].value_domain,
                Some(change_event::V04ValueDomain::MySqlTimestamp1970To2038),
                "MySQL {version} TIMESTAMP maps to a bounded instant"
            );
        }
    }

    #[test]
    fn mysql_text_field_with_no_unique_index_is_proven_non_unique() {
        let source = SourceRegistry.find("mysql", "5.7").unwrap();
        let table = CatalogTable {
            schema: "CDC_test".into(),
            name: "sample".into(),
            engine: "InnoDB".into(),
            columns: vec![
                CatalogColumn {
                    name: "id".into(),
                    column_type: "int".into(),
                    nullable: false,
                    extra: String::new(),
                    collation: None,
                    default_value: None,
                },
                CatalogColumn {
                    name: "message".into(),
                    column_type: "varchar(40)".into(),
                    nullable: false,
                    extra: String::new(),
                    collation: Some("utf8mb4_bin".into()),
                    default_value: None,
                },
            ],
            primary_key: vec!["id".into()],
            unique_index_key_columns: BTreeSet::from(["id".into()]),
            has_unique_expression_index: false,
            unique_singleton_full_value_columns: std::collections::BTreeSet::new(),
        };
        let metadata = Metadata::Mysql {
            server_version: "5.7.44".into(),
            log_bin: true,
            binlog_format: "ROW".into(),
            binlog_row_image: "FULL".into(),
            gtid_mode: "ON".into(),
        };

        let definition =
            catalog_v04_preview_definition(source, "source-1", None, "", &table, &metadata, None)
                .unwrap();
        let message = definition
            .columns
            .iter()
            .find(|column| column.name == "message")
            .unwrap();

        assert_eq!(message.unique_constraint_member, Some(false));
        assert!(message.is_proven_non_unique());
    }
}

#[cfg(test)]
mod v04_runtime_assessment_tests {
    use super::*;
    use change_event::{
        ConnectorIdentity, ConversionRepresentationClass, LogicalType, ServerBuildIdentity, Source,
        SourceCursor, TargetColumnMetadata, V04ColumnDefinition, V04TableDefinition,
        V04TargetAssessment, V04TargetRecommendation,
    };

    fn source_definition(
        native_type: &str,
        logical_type: LogicalType,
        cursor: &str,
    ) -> V04TableDefinition {
        V04TableDefinition {
            source: Source {
                kind: "mysql".into(),
                version: "5.7.44".into(),
                id: "source-1".into(),
            },
            database: None,
            schema: "CDC_test".into(),
            table: "items".into(),
            effective_cursor: SourceCursor {
                format: "mysql.binlog.file-position.v1".into(),
                value: cursor.into(),
                display: cursor.into(),
            },
            codec_version: "mysql-5.7.source-type-mapping.v2".into(),
            server_build: "5.7.44".into(),
            environment_digest: "environment".into(),
            columns: vec![V04ColumnDefinition {
                ordinal: 0,
                name: "id".into(),
                native_type: native_type.into(),
                value_domain: None,
                source_type_identity: None,
                logical_type: Some(logical_type),
                primary_key_ordinal: Some(0),
                unique_constraint_member: Some(true),
                unique_singleton_full_value: Some(true),
                nullable: false,
                generated: false,
                collation: None,
            }],
            fingerprint: String::new(),
        }
        .seal()
    }

    fn assessment(definition: &V04TableDefinition) -> V04TargetAssessment {
        let recommendation = V04TargetRecommendation {
            contract: String::new(),
            source_definition_fingerprint: definition.fingerprint.clone(),
            source_column: "id".into(),
            target: ConnectorIdentity::new("mysql", "5.7"),
            native_declaration: "bigint".into(),
            key_parameters: BTreeMap::new(),
            representation: ConversionRepresentationClass::Native,
            input_expression_id: "identity.v1".into(),
            input_expression: "$value".into(),
            required_conditions: BTreeMap::new(),
            explanation: "native integer".into(),
            digest: String::new(),
        }
        .seal();
        V04TargetAssessment {
            recommendation,
            target_build: ServerBuildIdentity::new("mysql", "community", "5.7", "5.7.44"),
            target_database: "CDC_test".into(),
            target_table: "items".into(),
            observed_column: TargetColumnMetadata::new("target-column-v1")
                .with_native_type("bigint"),
            observed_native_type: "bigint".into(),
            target_probe_digest: "target-probe-v1".into(),
            qualified: true,
            block_reason: None,
            digest: String::new(),
        }
        .seal()
    }

    fn task_field(
        definition: &V04TableDefinition,
        target_assessment: V04TargetAssessment,
    ) -> V04TaskFieldAssessment {
        V04TaskFieldAssessment {
            source_schema: definition.schema.clone(),
            source_table: definition.table.clone(),
            source_kind: definition.source.kind.clone(),
            source_version: definition.source.version.clone(),
            source_id: definition.source.id.clone(),
            source_database: definition.database.clone(),
            source_codec_version: definition.codec_version.clone(),
            source_server_build: definition.server_build.clone(),
            source_environment_digest: definition.environment_digest.clone(),
            source_column_definition: definition.columns[0].clone(),
            target_schema: "CDC_test".into(),
            target_table: "items".into(),
            assessment: target_assessment,
        }
    }

    #[test]
    fn runtime_accepts_same_source_definition_with_a_new_effective_cursor() {
        let preview = source_definition("bigint", LogicalType::integer(true, 64), "catalog");
        let captured = source_definition("bigint", LogicalType::integer(true, 64), "binlog:4");
        let expected = task_field(&preview, assessment(&preview));
        let actual = assessment(&captured);

        require_v04_runtime_assessment(&expected, &captured, "CDC_test", "items", &actual).unwrap();
    }

    #[test]
    fn runtime_rejects_a_source_definition_change_even_when_target_type_is_unchanged() {
        let preview = source_definition("bigint", LogicalType::integer(true, 64), "catalog");
        let changed = source_definition("int", LogicalType::integer(true, 32), "binlog:4");
        let expected = task_field(&preview, assessment(&preview));
        let actual = assessment(&changed);

        assert!(
            require_v04_runtime_assessment(&expected, &changed, "CDC_test", "items", &actual)
                .is_err()
        );
    }
}

#[cfg(test)]
mod checkpoint_plan_version_tests {
    use super::*;

    #[test]
    fn checkpoint_policy_recognizes_plan_versions_but_requires_evidence() {
        assert!(checkpoint_plan_version_is_supported(Some(
            TASK_PLAN_VERSION
        )));
        assert!(checkpoint_plan_version_is_supported(Some(
            TASK_V04_PLAN_VERSION
        )));
        assert!(!checkpoint_plan_version_is_supported(None));
        assert!(!checkpoint_plan_version_is_supported(Some("unknown-plan")));
    }

    #[test]
    fn requalification_rejects_a_plan_that_differs_from_preview() {
        assert!(require_preview_digest_matches("new-plan", "old-plan").is_err());
        assert!(require_preview_digest_matches("same-plan", "same-plan").is_ok());
    }
}

pub(crate) fn require_checkpoint_recovery_evidence(
    task: &ReplicationTask,
    checkpoint_present: bool,
) -> Result<()> {
    if checkpoint_present
        && (!checkpoint_plan_version_is_supported(task.plan_version.as_deref())
            || !checkpoint_has_verified_plan_evidence(task))
    {
        return Err(Error::Conflict(
            "旧任务 checkpoint 未绑定可验证的源定义历史或有效计划版本，已保留目的端位点；请重新预检任务后再恢复",
        ));
    }
    Ok(())
}

fn v04_assessment_set_complete(task: &ReplicationTask) -> bool {
    if !task_uses_v04_runtime(task.plan_version.as_deref()) {
        return task.v04_assessments.is_empty();
    }
    if task.v04_assessments.is_empty() || task.v04_assessments.len() != task.plans.len() {
        return false;
    }
    let mut assessment_keys = BTreeSet::new();
    for entry in &task.v04_assessments {
        let assessment = &entry.assessment;
        if !assessment.verify_digest()
            || !assessment.qualified
            || entry.source_column_definition.name != assessment.recommendation.source_column
            || assessment.target_table != entry.target_table
        {
            return false;
        }
        let key = format!(
            "{}\0{}\0{}\0{}\0{}",
            entry.source_schema,
            entry.source_table,
            entry.source_column_definition.name,
            entry.target_schema,
            entry.target_table,
        );
        if !assessment_keys.insert(key) {
            return false;
        }
    }
    task.plans.iter().all(|plan| {
        task.v04_assessments.iter().any(|entry| {
            plan.source_field.lineage_id
                == format!(
                    "catalog:{}.{}.{}",
                    entry.source_schema, entry.source_table, entry.source_column_definition.name
                )
                && plan.target_field.lineage_id
                    == format!(
                        "catalog:{}.{}.{}",
                        entry.target_schema,
                        entry.target_table,
                        entry.source_column_definition.name
                    )
        })
    })
}

pub(crate) fn require_v04_runtime_assessment(
    expected: &V04TaskFieldAssessment,
    definition: &change_event::V04TableDefinition,
    target_schema: &str,
    target_table: &str,
    actual: &change_event::V04TargetAssessment,
) -> Result<()> {
    let source_column = definition
        .columns
        .iter()
        .find(|column| column.name == expected.source_column_definition.name);
    let expected_recommendation = &expected.assessment.recommendation;
    let actual_recommendation = &actual.recommendation;
    let same_recommendation = expected_recommendation.source_column
        == actual_recommendation.source_column
        && expected_recommendation.target == actual_recommendation.target
        && expected_recommendation.native_declaration == actual_recommendation.native_declaration
        && expected_recommendation.key_parameters == actual_recommendation.key_parameters
        && expected_recommendation.representation == actual_recommendation.representation
        && expected_recommendation.input_expression_id == actual_recommendation.input_expression_id
        && expected_recommendation.input_expression == actual_recommendation.input_expression
        && expected_recommendation.required_conditions == actual_recommendation.required_conditions
        && expected_recommendation.explanation == actual_recommendation.explanation;
    let same_source_column = source_column.is_some_and(|actual_column| {
        let expected_column = &expected.source_column_definition;
        actual_column.ordinal == expected_column.ordinal
            && actual_column.name == expected_column.name
            && actual_column.native_type == expected_column.native_type
            && actual_column.value_domain == expected_column.value_domain
            && actual_column.logical_type == expected_column.logical_type
            && actual_column.primary_key_ordinal == expected_column.primary_key_ordinal
            && actual_column.unique_constraint_member == expected_column.unique_constraint_member
            && actual_column.nullable == expected_column.nullable
            && actual_column.generated == expected_column.generated
            && (expected.source_kind != "mysql"
                || actual_column.collation == expected_column.collation)
            && (expected_column.primary_key_ordinal.is_none()
                || actual_column.unique_singleton_full_value
                    == expected_column.unique_singleton_full_value)
    });
    let same_source_definition = expected.source_schema == definition.schema
        && expected.source_table == definition.table
        && expected.source_kind == definition.source.kind
        && expected.source_version == definition.source.version
        && expected.source_id == definition.source.id
        && expected.source_database == definition.database
        && expected.source_codec_version == definition.codec_version
        && expected.source_server_build == definition.server_build
        && same_source_column;
    let same_target_evidence = expected.target_schema == target_schema
        && expected.target_table == target_table
        && expected.assessment.target_build == actual.target_build
        && expected.assessment.target_database == actual.target_database
        && expected.assessment.target_table == actual.target_table
        && expected.assessment.observed_column == actual.observed_column
        && expected.assessment.observed_native_type == actual.observed_native_type
        && expected.assessment.target_probe_digest == actual.target_probe_digest
        && expected.assessment.qualified == actual.qualified
        && expected.assessment.block_reason == actual.block_reason;
    if expected.assessment.verify_digest()
        && actual.verify_digest()
        && same_source_definition
        && same_target_evidence
        && same_recommendation
    {
        Ok(())
    } else {
        Err(Error::Validation(format!(
            "v0.4 Sink 推荐或绑定定义已变化：{}.{}.{}；请重新预检",
            expected.target_schema, expected.target_table, expected.source_column_definition.name
        )))
    }
}

fn checkpoint_has_verified_plan_evidence(task: &ReplicationTask) -> bool {
    let has_text = |value: Option<&str>| value.is_some_and(|value| !value.is_empty());
    has_text(task.source_metadata_fingerprint.as_deref())
        && has_text(task.sink_metadata_fingerprint.as_deref())
        && has_text(task.capability_manifest_digest.as_deref())
        && has_text(task.rule_summary_digest.as_deref())
        && task
            .plan_set_digest
            .as_deref()
            .is_some_and(|digest| digest == computed_plan_set_digest(task))
        && !task.plans.is_empty()
        && v04_assessment_set_complete(task)
        && task.plans.iter().all(|plan| {
            plan.verify_digest()
                && !plan.source_field.schema_fingerprint.is_empty()
                && !plan.target_field.schema_fingerprint.is_empty()
                && plan
                    .target_probe_digest
                    .as_deref()
                    .is_some_and(|digest| !digest.is_empty())
        })
}

fn require_preview_digest_matches(actual: &str, expected: &str) -> Result<()> {
    if actual.is_empty() || actual != expected {
        return Err(Error::Conflict("重新预检预览已变化，请重新预检后再确认"));
    }
    Ok(())
}

fn checkpoint_plan_version_is_supported(plan_version: Option<&str>) -> bool {
    matches!(
        plan_version,
        Some(TASK_PLAN_VERSION) | Some(TASK_V04_PLAN_VERSION)
    )
}

impl Store {
    /// Probe the actual Sink catalog for each definition in a captured v0.4
    /// transaction, then let the version-owned Sink plan the Route Projection.
    /// The source definition fingerprint is kept intact across target naming.
    pub(crate) fn plan_v04_batch_for_sink(
        &self,
        actor: i64,
        sink_id: &str,
        sink_database: &str,
        mappings: &[TableMapping],
        batch: &change_event::V04Transaction,
    ) -> Result<Option<V04SqlPlan>> {
        self.plan_v04_batch(actor, sink_id, sink_database, mappings, batch, None)
    }

    pub(crate) fn plan_v04_batch_for_task(
        &self,
        actor: i64,
        task: &ReplicationTask,
        batch: &change_event::V04Transaction,
    ) -> Result<Option<V04SqlPlan>> {
        self.plan_v04_batch(
            actor,
            &task.sink_id,
            &task.sink_database,
            &task.mappings,
            batch,
            Some(task),
        )
    }

    fn plan_v04_batch(
        &self,
        actor: i64,
        sink_id: &str,
        sink_database: &str,
        mappings: &[TableMapping],
        batch: &change_event::V04Transaction,
        expected_task: Option<&ReplicationTask>,
    ) -> Result<Option<V04SqlPlan>> {
        let connector = self.connector(sink_id, EndpointRole::Sink)?;
        validate_database_selection(connector, sink_database)?;
        let mut catalog = self.catalog_connection_for_database(
            actor,
            sink_id,
            EndpointRole::Sink,
            optional_database(sink_database),
        )?;
        let mut targets = Vec::new();
        for definition in batch.definitions() {
            let mut matches = mappings.iter().filter(|mapping| {
                mapping.source_schema == definition.schema
                    && mapping.source_table == definition.table
            });
            let Some(mapping) = matches.next() else {
                continue;
            };
            if matches.next().is_some() {
                return Err(Error::Validation(
                    "v0.4 Route Projection 重复映射源表".into(),
                ));
            }
            let columns = if mapping.columns.is_empty() {
                definition
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>()
            } else {
                mapping.columns.clone()
            };
            let mut probes =
                catalog.probe_targets(&mapping.sink_schema, &mapping.sink_table, &columns)?;
            let selected = columns
                .into_iter()
                .map(|column| {
                    probes.remove(&column).ok_or_else(|| {
                        Error::Validation(format!(
                            "目的表 {}.{} 缺少字段 {column} 的能力探测",
                            mapping.sink_schema, mapping.sink_table
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            if let Some(task) = expected_task {
                if !task_uses_v04_runtime(task.plan_version.as_deref()) {
                    return Err(Error::Conflict(
                        "活动任务未固定 v0.4 Sink 推荐，禁止运行 v0.4 应用路径",
                    ));
                }
                for probe in &selected {
                    let actual = connector
                        .assess_v04_type(definition, &probe.column, probe)
                        .map_err(|error| Error::Validation(error.to_string()))?;
                    let expected = task
                        .v04_assessments
                        .iter()
                        .find(|entry| {
                            entry.source_schema == definition.schema
                                && entry.source_table == definition.table
                                && entry.source_column_definition.name == probe.column
                                && entry.target_schema == mapping.sink_schema
                                && entry.target_table == mapping.sink_table
                        })
                        .ok_or_else(|| {
                            Error::Validation(format!(
                                "v0.4 任务缺少字段评估：{}.{}.{}；请重新预检",
                                mapping.sink_schema, mapping.sink_table, probe.column
                            ))
                        })?;
                    require_v04_runtime_assessment(
                        expected,
                        definition,
                        &mapping.sink_schema,
                        &mapping.sink_table,
                        &actual,
                    )?;
                }
            }
            targets.push(change_event::V04TargetTableProbeSet {
                binding: change_event::V04TargetNameBinding {
                    source_definition_fingerprint: definition.fingerprint.clone(),
                    target_database: (connector.identity.kind == "postgresql")
                        .then(|| sink_database.to_owned()),
                    target_schema: mapping.sink_schema.clone(),
                    target_table: mapping.sink_table.clone(),
                },
                probes: selected,
            });
        }
        connector
            .plan_v04_route(batch, mappings, &targets)
            .map_err(|error| Error::Validation(error.to_string()))
    }

    pub(crate) fn connector(
        &self,
        id: &str,
        role: EndpointRole,
    ) -> Result<&'static crate::registry::ConnectorDescriptor> {
        let conn = self.db()?;
        let (kind, version): (String, String) = conn
            .query_row(
                "SELECT kind,version FROM instances WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        let connector = match role {
            EndpointRole::Source => SourceRegistry.find(&kind, &version),
            EndpointRole::Sink => SinkRegistry.find(&kind, &version),
        };
        connector.ok_or(Error::Invalid("Web 未注册该数据库连接器"))
    }

    fn connector_in_transaction(
        &self,
        conn: &rusqlite::Transaction<'_>,
        id: &str,
        role: EndpointRole,
    ) -> Result<&'static crate::registry::ConnectorDescriptor> {
        let (kind, version): (String, String) = conn
            .query_row(
                "SELECT kind,version FROM instances WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        let connector = match role {
            EndpointRole::Source => SourceRegistry.find(&kind, &version),
            EndpointRole::Sink => SinkRegistry.find(&kind, &version),
        };
        connector.ok_or(Error::Invalid("Web 未注册该数据库连接器"))
    }
}
