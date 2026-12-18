//! Database-independent ChangeEvent v0.3 model and validation. No database driver dependency.
use serde::{Deserialize, Serialize};

mod compatibility;
mod json;
mod model;
mod protocol_v04;
mod reader;
mod snapshot;
mod validate;
pub use snapshot::*;

pub use compatibility::*;

pub use json::json;
pub use model::*;
pub use protocol_v04::{
    V04_FORMAT, V04_TARGET_RECOMMENDATION_CONTRACT, V04ColumnDefinition, V04JsonReader,
    V04TableDefinition, V04TargetAssessment, V04TargetRecommendation, V04Transaction,
    V04ValueDomain, json_v04,
};
pub use reader::JsonReader;
pub use validate::{
    ChangeEventValidationError, SourceContractError, TargetCapabilityFailure, ValidatedTransaction,
    ValidationError, validate, validate_value,
};

/// The outcome of checking the destination's authoritative replication
/// metadata after a commit acknowledgement was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CommitResolution {
    Applied,
    NotApplied,
    Unprovable,
}

/// Stable runtime categories used by Sink adapters and the Web worker.
///
/// The category is deliberately independent of a vendor driver's error type.
/// It is the retry boundary: only connection and lock failures may replay the
/// complete source transaction. A commit acknowledgement is never classified
/// as an ordinary retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TargetApplyErrorKind {
    Conversion,
    Capability,
    Constraint,
    Sql,
    Connection,
    LockTimeout,
    CommitUnknown,
    CheckpointConflict,
}

impl TargetApplyErrorKind {
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Connection | Self::LockTimeout)
    }

    pub const fn retry_classification(self) -> RetryClassification {
        match self {
            Self::Connection | Self::LockTimeout => RetryClassification::Retryable,
            Self::CommitUnknown => RetryClassification::CommitUnknown,
            Self::Conversion
            | Self::Capability
            | Self::Constraint
            | Self::Sql
            | Self::CheckpointConflict => RetryClassification::NotRetryable,
        }
    }

    pub const fn failure_class(self) -> FailureClass {
        match self {
            Self::Connection | Self::LockTimeout => FailureClass::TransientTarget,
            Self::CommitUnknown => FailureClass::CommitUnknown,
            Self::Conversion | Self::Capability => FailureClass::TargetCapability,
            Self::Constraint | Self::Sql | Self::CheckpointConflict => FailureClass::InvalidInput,
        }
    }

    pub const fn phase(self) -> FailurePhase {
        match self {
            Self::Conversion => FailurePhase::Conversion,
            Self::Capability => FailurePhase::CapabilityQualification,
            Self::Constraint | Self::Sql | Self::CheckpointConflict => FailurePhase::Apply,
            Self::Connection | Self::LockTimeout => FailurePhase::Apply,
            Self::CommitUnknown => FailurePhase::Commit,
        }
    }

    pub const fn stable_code(self) -> &'static str {
        match self {
            Self::Conversion => "target_apply.conversion_failed",
            Self::Capability => "target_apply.capability_failed",
            Self::Constraint => "target_apply.constraint_failed",
            Self::Sql => "target_apply.sql_error",
            Self::Connection => "target_apply.connection_failed",
            Self::LockTimeout => "target_apply.lock_timeout",
            Self::CommitUnknown => "target_apply.commit_unknown",
            Self::CheckpointConflict => "target_apply.checkpoint_conflict",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CapabilityManifest {
    pub connector: &'static str,
    pub target: &'static str,
    pub contract: &'static str,
    pub supported_logical_types: &'static [&'static str],
    pub supported_presence: &'static [&'static str],
    pub requires_primary_key: bool,
}

/// Database-neutral boundary implemented by every target connector.
pub trait SinkAdapter {
    type Plan;
    type Error;

    fn capability_manifest(&self) -> CapabilityManifest;
    fn qualify(&self, transaction: &ValidatedTransaction) -> std::result::Result<(), Self::Error>;
    fn plan(
        &self,
        transaction: &ValidatedTransaction,
    ) -> std::result::Result<Self::Plan, Self::Error>;
}

/// Structured compatibility boundary shared by Web preflight, activation, and
/// runtime callers. Existing SinkAdapter implementations receive the default
/// database-neutral planner without adding source-target pair dispatch.
pub trait SinkCompatibilityAdapter: SinkAdapter {
    fn explain_compatibility(
        &self,
        input: CompatibilityInput<'_>,
    ) -> std::result::Result<CompatibilityResult, CompatibilityError> {
        compatibility::explain_compatibility(input)
    }

    fn plan_compatibility(
        &self,
        input: CompatibilityInput<'_>,
    ) -> std::result::Result<CompatibilityResult, CompatibilityError> {
        compatibility::plan_compatibility(input)
    }
}

impl<T: SinkAdapter + ?Sized> SinkCompatibilityAdapter for T {}

/// Database-neutral boundary for a source connector that publishes complete, validated
/// transaction batches. The associated error remains connector-owned so the core crate does
/// not depend on a driver or an error taxonomy.
pub trait SourceAdapter {
    type Error;

    fn next_transaction(
        &mut self,
    ) -> std::result::Result<Option<ValidatedTransaction>, Self::Error>;
}

/// A source that can publish a complete v0.4 transaction together with its
/// immutable source definition evidence. Older adapters retain the v0.3 seam
/// until they explicitly implement this protocol.
pub trait V04SourceAdapter: SourceAdapter {
    fn next_v04_transaction(&mut self) -> std::result::Result<Option<V04Transaction>, Self::Error>;
}

/// A sink that accepts definition-bound v0.4 transactions through the public
/// adapter boundary. Target catalog evidence stays sink-owned and is supplied
/// as verified probes for precreated target tables.
pub trait V04SinkAdapter: SinkAdapter {
    fn plan_v04_with_probes(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
    ) -> std::result::Result<Self::Plan, Self::Error>;

    /// Plan a source transaction using the target identifiers selected by
    /// this Replication Route. Probe evidence must identify that exact target.
    fn plan_v04_for_target(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
        binding: &V04TargetNameBinding,
    ) -> std::result::Result<Self::Plan, Self::Error>;

    /// Plan a complete source transaction that may reference multiple source
    /// table definitions. Implementations must preserve source row order and
    /// return one plan that is applied atomically.
    fn plan_v04_for_targets(
        &self,
        batch: &V04Transaction,
        targets: &[V04TargetTableProbeSet],
    ) -> std::result::Result<Self::Plan, Self::Error>;
}

/// Public recommendation seam consumed by task preflight and by the Sink
/// qualification path. Each target version owns the rule behind this result.
pub trait V04RecommendationAdapter: V04SinkAdapter
where
    Self::Error: std::fmt::Display,
{
    fn recommend_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> std::result::Result<V04TargetRecommendation, Self::Error>;

    fn qualify_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
        probe: &TargetCapabilityProbe,
    ) -> std::result::Result<(), Self::Error>;

    fn assess_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
        probe: &TargetCapabilityProbe,
    ) -> std::result::Result<V04TargetAssessment, Self::Error> {
        let recommendation = self.recommend_v04_type(definition, column_name)?;
        let block_reason = self
            .qualify_v04_type(definition, column_name, probe)
            .err()
            .map(|error| error.to_string());
        Ok(V04TargetAssessment {
            recommendation,
            target_build: probe.target_build.clone(),
            target_database: probe.database.clone(),
            target_table: probe.table.clone(),
            observed_column: probe.column_metadata.clone(),
            observed_native_type: probe.column_metadata.native_type.clone(),
            target_probe_digest: probe.digest.clone(),
            qualified: block_reason.is_none(),
            block_reason,
            digest: String::new(),
        }
        .seal())
    }
}

#[cfg(test)]
mod tests;
