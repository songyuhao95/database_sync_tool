//! PostgreSQL 15 committed pgoutput capture. SQL access uses SQLx.
mod capture;
mod compatibility;
pub(crate) use capture::{decoder, replication};
mod schema;
pub use metadata::{Metadata, databases, metadata, metadata_for_version};
pub(crate) use schema::{catalog, metadata};
mod checkpoint;
mod source_contract;
mod sql;
mod type_mapping;
mod types;
mod value_conversion;
pub use catalog::source_type_catalog;
pub use checkpoint::{CheckpointApplyResult, CheckpointWriter, ReplicationCheckpoint};
pub use compatibility::{
    capability_manifest_for, compatibility_manifest, compatibility_manifest_for_version,
    plan_compatibility, structured_capability_manifest, target_capability_manifest,
};
pub use pg_walstream::CancellationToken;
pub fn retryable_capture_error(error: &(dyn std::error::Error + 'static)) -> bool {
    match error.downcast_ref::<pg_walstream::ReplicationError>() {
        Some(
            pg_walstream::ReplicationError::TransientConnection(_)
            | pg_walstream::ReplicationError::Timeout(_)
            | pg_walstream::ReplicationError::Backend(_),
        ) => true,
        Some(pg_walstream::ReplicationError::Protocol(message)) => {
            message.contains("SQLSTATE 57P01")
        }
        _ => false,
    }
}
pub use replication::{
    Config, Replication, identify_source_for_version, replication, replication_for_version,
};
pub use sql::{
    ApplyResult, CAPABILITY_MANIFEST, CAPABILITY_MANIFEST_16, CAPABILITY_MANIFEST_17, Parameter,
    SinkAdapter, SnapshotSql, SqlTransaction, TargetConfig, V04RecommendedColumn,
    capability_manifest, capability_manifest_for_version, classify_apply_error,
    commit_outcome_unknown, execute, execute_for_version, probe_target, probe_target_for_version,
    probe_target_on_connection_for_version, probe_targets_on_connection_for_version, snapshot_sql,
    sql, sql_for_version, sql_with_plans, sql_with_plans_for_version_using,
};
pub use type_mapping::{
    MAPPING_VERSION, MAPPING_VERSION_16, MAPPING_VERSION_17, SourceExtension, SourceTypeCatalog,
    SourceTypeDefinition, SourceTypeDefinitionKind, SourceTypeField, SourceTypeMappingError,
    map_source_type, source_type_mapping, source_type_mapping_for_version,
    source_type_mapping_with_catalog, source_type_mapping_with_catalog_for_version,
    source_type_mapping_with_source_evidence, source_type_mapping_with_source_evidence_for_version,
    validate_native_type, validate_native_type_for_version,
};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Validate one PostgreSQL 15 transaction at the SourceAdapter boundary.
pub fn validate_change_event(
    transaction: change_event::ChangeTransaction,
) -> Result<change_event::ValidatedTransaction> {
    let validated = change_event::validate(transaction)?;
    source_contract::validate(&validated)?;
    Ok(validated)
}
pub(crate) fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into()).into()
}
pub(crate) fn cursor(lsn: u64) -> change_event::SourceCursor {
    let value = pg_walstream::format_lsn(lsn);
    change_event::SourceCursor {
        format: "postgresql.lsn.v1".into(),
        display: value.clone(),
        value,
    }
}
