//! PostgreSQL 16 SourceTypeMapping.
//!
//! PostgreSQL 16 shares the public value semantics of the PostgreSQL 15
//! mapping, but its connector identity and evidence are version-specific.
//! Replication uses the shared protocol runtime with an explicit PostgreSQL 16
//! server-version check; the live qualification suite asserts the connected
//! server major before it records capture evidence.

use change_event::{ServerBuildIdentity, SourceTypeMapping};
mod v04_recommendation;
mod value_conversion;

fn versioned_sink() -> postgresql_15::SinkAdapter {
    postgresql_15::SinkAdapter::with_v04_rules(
        "16",
        v04_recommendation::recommend,
        v04_recommendation::encode_carriers,
        v04_recommendation::RULE_VERSION,
    )
}
pub use postgresql_15::CAPABILITY_MANIFEST_16 as CAPABILITY_MANIFEST;
pub use postgresql_15::MAPPING_VERSION_16 as MAPPING_VERSION;
pub use postgresql_15::V04RecommendedColumn;
pub use postgresql_15::{
    ApplyResult, Parameter, SnapshotSql, SqlTransaction, TargetConfig, classify_apply_error,
    commit_outcome_unknown,
};
pub use postgresql_15::{
    CancellationToken, Config, Replication, SourceExtension, SourceTypeCatalog,
    SourceTypeDefinition, SourceTypeDefinitionKind, SourceTypeField, SourceTypeMappingError,
};
pub type Result<T> = postgresql_15::Result<T>;

#[derive(Debug, Clone, Copy, Default)]
pub struct SinkAdapter;

impl SinkAdapter {
    pub const fn new() -> Self {
        Self
    }

    pub fn recommend_v04_column(
        &self,
        definition: &change_event::V04TableDefinition,
        column_name: &str,
    ) -> std::io::Result<V04RecommendedColumn> {
        versioned_sink().recommend_v04_column(definition, column_name)
    }

    pub fn qualify_v04_column(
        &self,
        recommendation: &V04RecommendedColumn,
        probe: &change_event::TargetCapabilityProbe,
    ) -> std::io::Result<()> {
        versioned_sink().qualify_v04_column(recommendation, probe)
    }

    pub fn plan_v04(
        &self,
        batch: &change_event::V04Transaction,
        probe: &change_event::TargetCapabilityProbe,
    ) -> std::io::Result<SqlTransaction> {
        versioned_sink().plan_v04(batch, probe)
    }

    pub fn plan_v04_with_probes(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[change_event::TargetCapabilityProbe],
    ) -> std::io::Result<SqlTransaction> {
        versioned_sink().plan_v04_with_probes(batch, probes)
    }
}

impl change_event::SinkAdapter for SinkAdapter {
    type Plan = SqlTransaction;
    type Error = std::io::Error;

    fn capability_manifest(&self) -> change_event::CapabilityManifest {
        postgresql_15::capability_manifest_for_version("16")
    }

    fn qualify(&self, transaction: &change_event::ValidatedTransaction) -> std::io::Result<()> {
        versioned_sink().qualify(transaction)
    }

    fn plan(
        &self,
        transaction: &change_event::ValidatedTransaction,
    ) -> std::io::Result<Self::Plan> {
        versioned_sink().plan(transaction)
    }
}

impl change_event::V04SinkAdapter for SinkAdapter {
    fn plan_v04_with_probes(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[change_event::TargetCapabilityProbe],
    ) -> std::io::Result<Self::Plan> {
        SinkAdapter::plan_v04_with_probes(self, batch, probes)
    }

    fn plan_v04_for_target(
        &self,
        batch: &change_event::V04Transaction,
        probes: &[change_event::TargetCapabilityProbe],
        binding: &change_event::V04TargetNameBinding,
    ) -> std::io::Result<Self::Plan> {
        versioned_sink().plan_v04_for_target(batch, probes, binding)
    }

    fn plan_v04_for_targets(
        &self,
        batch: &change_event::V04Transaction,
        targets: &[change_event::V04TargetTableProbeSet],
    ) -> std::io::Result<Self::Plan> {
        versioned_sink().plan_v04_for_targets(batch, targets)
    }
}

impl change_event::V04RecommendationAdapter for SinkAdapter {
    fn recommend_v04_type(
        &self,
        definition: &change_event::V04TableDefinition,
        column_name: &str,
    ) -> std::io::Result<change_event::V04TargetRecommendation> {
        v04_recommendation::recommend_type(definition, column_name)
    }

    fn qualify_v04_type(
        &self,
        definition: &change_event::V04TableDefinition,
        column_name: &str,
        probe: &change_event::TargetCapabilityProbe,
    ) -> std::io::Result<()> {
        let recommendation = self.recommend_v04_column(definition, column_name)?;
        self.qualify_v04_column(&recommendation, probe)
    }
}

pub fn capability_manifest() -> change_event::CapabilityManifest {
    postgresql_15::capability_manifest_for_version("16")
}

pub fn compatibility_manifest(
    target_build: change_event::ServerBuildIdentity,
) -> change_event::TargetCapabilityManifest {
    postgresql_15::compatibility_manifest_for_version(target_build, "16")
}

pub fn target_capability_manifest(
    target_build: change_event::ServerBuildIdentity,
) -> change_event::TargetCapabilityManifest {
    compatibility_manifest(target_build)
}

pub fn structured_capability_manifest(
    target_build: change_event::ServerBuildIdentity,
) -> change_event::TargetCapabilityManifest {
    compatibility_manifest(target_build)
}

pub fn plan_compatibility(
    input: change_event::CompatibilityInput<'_>,
) -> std::result::Result<change_event::CompatibilityResult, change_event::CompatibilityError> {
    postgresql_15::plan_compatibility(input)
}

impl SinkAdapter {
    pub fn structured_capability_manifest(
        &self,
        target_build: change_event::ServerBuildIdentity,
    ) -> change_event::TargetCapabilityManifest {
        compatibility_manifest(target_build)
    }

    pub fn plan_compatibility(
        &self,
        input: change_event::CompatibilityInput<'_>,
    ) -> std::result::Result<change_event::CompatibilityResult, change_event::CompatibilityError>
    {
        plan_compatibility(input)
    }

    pub fn sql_with_plans(
        &self,
        transaction: &change_event::ValidatedTransaction,
        plans: &[change_event::ColumnConversionPlan],
    ) -> std::io::Result<SqlTransaction> {
        sql_with_plans(transaction, plans)
    }
}

pub fn sql(transaction: &change_event::ValidatedTransaction) -> std::io::Result<SqlTransaction> {
    postgresql_15::sql_for_version("16", transaction)
}

pub fn sql_with_plans(
    transaction: &change_event::ValidatedTransaction,
    plans: &[change_event::ColumnConversionPlan],
) -> std::io::Result<SqlTransaction> {
    postgresql_15::sql_with_plans_for_version_using(
        "16",
        transaction,
        plans,
        value_conversion::convert_transaction_with_plans,
    )
}

pub fn snapshot_sql(batch: &change_event::ValidatedSnapshotBatch) -> std::io::Result<SnapshotSql> {
    postgresql_15::snapshot_sql(batch)
}

pub async fn execute(config: &TargetConfig, plan: &SqlTransaction) -> std::io::Result<ApplyResult> {
    postgresql_15::execute_for_version(config, plan).await
}

pub async fn probe_target(
    config: &TargetConfig,
    schema: &str,
    table: &str,
    column: &str,
) -> std::io::Result<change_event::TargetCapabilityProbe> {
    postgresql_15::probe_target_for_version(config, schema, table, column, "16").await
}

pub fn source_type_mapping(
    native_type: &str,
) -> std::result::Result<SourceTypeMapping, SourceTypeMappingError> {
    postgresql_15::source_type_mapping_for_version("16", native_type)
}

pub fn source_type_mapping_with_catalog(
    native_type: &str,
    catalog: &SourceTypeCatalog,
) -> std::result::Result<SourceTypeMapping, SourceTypeMappingError> {
    postgresql_15::source_type_mapping_with_catalog_for_version("16", native_type, catalog)
}

pub fn source_type_mapping_with_source_evidence(
    native_type: &str,
    catalog: &SourceTypeCatalog,
    source_build: ServerBuildIdentity,
    environment_fingerprint: impl Into<String>,
) -> std::result::Result<SourceTypeMapping, SourceTypeMappingError> {
    postgresql_15::source_type_mapping_with_source_evidence_for_version(
        "16",
        native_type,
        catalog,
        source_build,
        environment_fingerprint,
    )
}

pub fn map_source_type(
    native_type: &str,
) -> std::result::Result<SourceTypeMapping, SourceTypeMappingError> {
    source_type_mapping(native_type)
}

pub fn validate_native_type(native_type: &str) -> std::result::Result<(), SourceTypeMappingError> {
    postgresql_15::validate_native_type_for_version("16", native_type)
}

pub fn validate_change_event(
    transaction: change_event::ChangeTransaction,
) -> Result<change_event::ValidatedTransaction> {
    postgresql_15::validate_change_event(transaction)
}

pub async fn replication(config: Config) -> Result<Replication> {
    postgresql_15::replication_for_version(config, 16).await
}

pub async fn metadata(
    host: &str,
    port: u16,
    database: &str,
    username: &str,
    password: &str,
) -> Result<postgresql_15::Metadata> {
    postgresql_15::metadata_for_version(host, port, database, username, password, 16).await
}

pub async fn databases(
    host: &str,
    port: u16,
    username: &str,
    password: &str,
) -> Result<Vec<String>> {
    postgresql_15::databases(host, port, username, password).await
}
