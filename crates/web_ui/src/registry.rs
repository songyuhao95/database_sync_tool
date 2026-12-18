//! Independent connector catalogs for the Web control plane.
//!
//! A connector is selected by its own identity and role.  The registries do not
//! contain source-to-sink pair entries; a new Source or Sink therefore only
//! changes the catalog for that role.
use crate::{
    catalog::{CatalogColumn, CatalogTable},
    tasks::TableMapping,
};
use change_event::{
    CapabilityManifest, CompatibilityError, CompatibilityResult,
    ConnectorIdentity as ModelConnectorIdentity, DefinitionReference, FieldCompatibilityInput,
    FieldDefinition, LogicalType, Operation, PresenceState, RouteOptions, ServerBuildIdentity,
    SourceTypeMapping, TargetCapabilityManifest, TargetCapabilityProbe, V04RecommendationAdapter,
    V04SinkAdapter, V04TableDefinition, V04TargetAssessment, V04TargetRecommendation,
    V04TargetTableProbeSet, V04Transaction, ValidatedTargetCapabilityManifest,
};
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io,
    sync::{Arc, OnceLock, RwLock},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ConnectorIdentity {
    pub kind: &'static str,
    pub version: &'static str,
}

impl ConnectorIdentity {
    pub(crate) const fn new(kind: &'static str, version: &'static str) -> Self {
        Self { kind, version }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ConnectorCapabilities {
    pub supports_transactions: bool,
    pub supports_primary_key_rows: bool,
    pub supports_snapshot: bool,
    pub supports_gtid: bool,
    pub supports_file_position: bool,
    pub supported_logical_types: &'static [&'static str],
    pub supported_presence: &'static [&'static str],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ConnectorDescriptor {
    pub identity: ConnectorIdentity,
    pub role: &'static str,
    pub capabilities: ConnectorCapabilities,
    #[serde(skip)]
    pub(crate) adapter: AdapterKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AdapterKind {
    Mysql57,
    Mysql80,
    Mysql84,
    Postgresql15,
    Postgresql16,
    Postgresql17,
}

/// The target-specific SQL plan remains owned by the selected Sink version.
/// Web keeps its concrete type until the checkpoint writer applies it.
pub(crate) enum V04SqlPlan {
    Mysql57(mysql_5_7::SqlTransaction),
    Mysql80(mysql_8_0::SqlTransaction),
    Mysql84(mysql_8_4::SqlTransaction),
    Postgresql15(postgresql_15::SqlTransaction),
    Postgresql16(postgresql_16::SqlTransaction),
    Postgresql17(postgresql_17::SqlTransaction),
}

impl V04SqlPlan {
    pub(crate) fn target_identity(&self) -> ConnectorIdentity {
        match self {
            Self::Mysql57(_) => ConnectorIdentity::new("mysql", "5.7"),
            Self::Mysql80(_) => ConnectorIdentity::new("mysql", "8.0"),
            Self::Mysql84(_) => ConnectorIdentity::new("mysql", "8.4"),
            Self::Postgresql15(_) => ConnectorIdentity::new("postgresql", "15"),
            Self::Postgresql16(_) => ConnectorIdentity::new("postgresql", "16"),
            Self::Postgresql17(_) => ConnectorIdentity::new("postgresql", "17"),
        }
    }

    pub(crate) fn source_transaction_id(&self) -> &str {
        match self {
            Self::Mysql57(plan) => plan.source_transaction_id(),
            Self::Mysql80(plan) => plan.source_transaction_id(),
            Self::Mysql84(plan) => plan.source_transaction_id(),
            Self::Postgresql15(plan) => plan.source_transaction_id(),
            Self::Postgresql16(plan) => plan.source_transaction_id(),
            Self::Postgresql17(plan) => plan.source_transaction_id(),
        }
    }

    pub(crate) fn source_uuid(&self) -> &str {
        match self {
            Self::Mysql57(plan) => plan.source_uuid(),
            Self::Mysql80(plan) => plan.source_uuid(),
            Self::Mysql84(plan) => plan.source_uuid(),
            Self::Postgresql15(plan) => plan.source_uuid(),
            Self::Postgresql16(plan) => plan.source_uuid(),
            Self::Postgresql17(plan) => plan.source_uuid(),
        }
    }

    pub(crate) fn commit_cursor(&self) -> &change_event::SourceCursor {
        match self {
            Self::Mysql57(plan) => plan.commit_cursor(),
            Self::Mysql80(plan) => plan.commit_cursor(),
            Self::Mysql84(plan) => plan.commit_cursor(),
            Self::Postgresql15(plan) => plan.commit_cursor(),
            Self::Postgresql16(plan) => plan.commit_cursor(),
            Self::Postgresql17(plan) => plan.commit_cursor(),
        }
    }

    pub(crate) fn statements(&self) -> Vec<&str> {
        match self {
            Self::Mysql57(plan) => plan.statements().collect(),
            Self::Mysql80(plan) => plan.statements().collect(),
            Self::Mysql84(plan) => plan.statements().collect(),
            Self::Postgresql15(plan) => plan.statements().collect(),
            Self::Postgresql16(plan) => plan.statements().collect(),
            Self::Postgresql17(plan) => plan.statements().collect(),
        }
    }

    pub(crate) fn parameter_count(&self) -> usize {
        match self {
            Self::Mysql57(plan) => plan.parameters().map(<[_]>::len).sum(),
            Self::Mysql80(plan) => plan.parameters().map(<[_]>::len).sum(),
            Self::Mysql84(plan) => plan.parameters().map(<[_]>::len).sum(),
            Self::Postgresql15(plan) => plan.parameters().map(<[_]>::len).sum(),
            Self::Postgresql16(plan) => plan.parameters().map(<[_]>::len).sum(),
            Self::Postgresql17(plan) => plan.parameters().map(<[_]>::len).sum(),
        }
    }

    pub(crate) fn outcome(&self) -> Option<&str> {
        match self {
            Self::Mysql57(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
            Self::Mysql80(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
            Self::Mysql84(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
            Self::Postgresql15(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
            Self::Postgresql16(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
            Self::Postgresql17(plan) => plan.v04_outcome_summary().map(|summary| summary.outcome),
        }
    }
}

const MYSQL_LOGICAL_TYPES: &[&str] = &[
    "boolean",
    "uuid",
    "integer",
    "decimal",
    "float",
    "text",
    "binary",
    "bit_string",
    "date",
    "local_datetime",
    "instant",
    "duration",
    "year",
    "json",
    "enum",
    "set",
];
const POSTGRES_LOGICAL_TYPES: &[&str] = &[
    "boolean",
    "uuid",
    "integer",
    "decimal",
    "float",
    "text",
    "binary",
    "bit_string",
    "date",
    "local_datetime",
    "instant",
    "duration",
    "year",
    "json",
    "enum",
    "local_time",
    "network",
    "xml",
];
const PRESENCE: &[&str] = &["value", "null", "unchanged", "unavailable"];
const TRANSACTION_CAPABILITIES: ConnectorCapabilities = ConnectorCapabilities {
    supports_transactions: true,
    supports_primary_key_rows: true,
    supports_snapshot: true,
    supports_gtid: true,
    supports_file_position: true,
    supported_logical_types: MYSQL_LOGICAL_TYPES,
    supported_presence: PRESENCE,
};
const POSTGRES_SOURCE_CAPABILITIES: ConnectorCapabilities = ConnectorCapabilities {
    supports_transactions: true,
    supports_primary_key_rows: true,
    supports_snapshot: false,
    supports_gtid: false,
    supports_file_position: false,
    supported_logical_types: POSTGRES_LOGICAL_TYPES,
    supported_presence: PRESENCE,
};

const fn source(
    kind: &'static str,
    version: &'static str,
    adapter: AdapterKind,
    capabilities: ConnectorCapabilities,
) -> ConnectorDescriptor {
    ConnectorDescriptor {
        identity: ConnectorIdentity::new(kind, version),
        role: "source",
        capabilities,
        adapter,
    }
}

const fn sink(
    kind: &'static str,
    version: &'static str,
    adapter: AdapterKind,
    manifest: CapabilityManifest,
) -> ConnectorDescriptor {
    ConnectorDescriptor {
        identity: ConnectorIdentity::new(kind, version),
        role: "sink",
        capabilities: ConnectorCapabilities {
            supports_transactions: true,
            supports_primary_key_rows: manifest.requires_primary_key,
            supports_snapshot: true,
            supports_gtid: false,
            supports_file_position: true,
            supported_logical_types: manifest.supported_logical_types,
            supported_presence: manifest.supported_presence,
        },
        adapter,
    }
}

const SOURCES: &[ConnectorDescriptor] = &[
    source(
        "mysql",
        "5.7",
        AdapterKind::Mysql57,
        TRANSACTION_CAPABILITIES,
    ),
    source(
        "mysql",
        "8.0",
        AdapterKind::Mysql80,
        TRANSACTION_CAPABILITIES,
    ),
    source(
        "mysql",
        "8.4",
        AdapterKind::Mysql84,
        TRANSACTION_CAPABILITIES,
    ),
    source(
        "postgresql",
        "15",
        AdapterKind::Postgresql15,
        POSTGRES_SOURCE_CAPABILITIES,
    ),
    source(
        "postgresql",
        "16",
        AdapterKind::Postgresql16,
        POSTGRES_SOURCE_CAPABILITIES,
    ),
    source(
        "postgresql",
        "17",
        AdapterKind::Postgresql17,
        POSTGRES_SOURCE_CAPABILITIES,
    ),
];

const SINKS: &[ConnectorDescriptor] = &[
    sink(
        "mysql",
        "5.7",
        AdapterKind::Mysql57,
        mysql_5_7::CAPABILITY_MANIFEST,
    ),
    sink(
        "mysql",
        "8.0",
        AdapterKind::Mysql80,
        mysql_8_0::CAPABILITY_MANIFEST,
    ),
    sink(
        "mysql",
        "8.4",
        AdapterKind::Mysql84,
        mysql_8_4::CAPABILITY_MANIFEST,
    ),
    sink(
        "postgresql",
        "15",
        AdapterKind::Postgresql15,
        postgresql_15::CAPABILITY_MANIFEST,
    ),
    sink(
        "postgresql",
        "16",
        AdapterKind::Postgresql16,
        postgresql_16::CAPABILITY_MANIFEST,
    ),
    sink(
        "postgresql",
        "17",
        AdapterKind::Postgresql17,
        postgresql_17::CAPABILITY_MANIFEST,
    ),
];

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SourceRegistry;

impl SourceRegistry {
    pub(crate) fn all(&self) -> impl Iterator<Item = &'static ConnectorDescriptor> {
        SOURCES.iter()
    }

    pub(crate) fn find(&self, kind: &str, version: &str) -> Option<&'static ConnectorDescriptor> {
        SOURCES.iter().find(|connector| {
            connector.identity.kind == kind && connector.identity.version == version
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SinkRegistry;

impl SinkRegistry {
    pub(crate) fn all(&self) -> impl Iterator<Item = &'static ConnectorDescriptor> {
        SINKS.iter()
    }

    pub(crate) fn find(&self, kind: &str, version: &str) -> Option<&'static ConnectorDescriptor> {
        SINKS.iter().find(|connector| {
            connector.identity.kind == kind && connector.identity.version == version
        })
    }
}

#[derive(Serialize)]
pub(crate) struct ConnectorCatalog {
    pub sources: Vec<ConnectorDescriptor>,
    pub sinks: Vec<ConnectorDescriptor>,
}

pub(crate) fn catalog() -> ConnectorCatalog {
    ConnectorCatalog {
        sources: SourceRegistry.all().copied().collect(),
        sinks: SinkRegistry.all().copied().collect(),
    }
}

impl ConnectorDescriptor {
    /// Plan an immutable Source batch for the tables and columns selected by
    /// one Replication Route. Catalog probes may cover the full target table; only
    /// selected columns reach the Sink, while missing selected evidence blocks.
    pub(crate) fn plan_v04_route(
        &self,
        batch: &V04Transaction,
        mappings: &[TableMapping],
        targets: &[V04TargetTableProbeSet],
    ) -> io::Result<Option<V04SqlPlan>> {
        if self.role != "sink" {
            return Err(io::Error::other(
                "v0.4 route planning requires a Sink connector",
            ));
        }
        let mut selected = BTreeMap::new();
        for mapping in mappings {
            let key = (mapping.source_schema.clone(), mapping.source_table.clone());
            let columns = mapping.columns.iter().cloned().collect::<BTreeSet<_>>();
            if columns.len() != mapping.columns.len() || selected.insert(key, columns).is_some() {
                return Err(io::Error::other(
                    "v0.4 Route Projection repeats a table or column",
                ));
            }
        }
        let Some(projected) = batch.project_for_route(&selected)? else {
            return Ok(None);
        };
        let mut selected_targets = Vec::new();
        for definition in projected.definitions() {
            let mapping = mappings
                .iter()
                .find(|mapping| {
                    mapping.source_schema == definition.schema
                        && mapping.source_table == definition.table
                })
                .ok_or_else(|| io::Error::other("v0.4 projected table has no Route mapping"))?;
            let mut matching = targets.iter().filter(|target| {
                target.binding.source_definition_fingerprint == definition.fingerprint
            });
            let target = matching
                .next()
                .ok_or_else(|| io::Error::other("v0.4 target probe set is missing or stale"))?;
            if matching.next().is_some()
                || target.binding.target_schema != mapping.sink_schema
                || target.binding.target_table != mapping.sink_table
            {
                return Err(io::Error::other(
                    "v0.4 target probe set disagrees with the Route mapping",
                ));
            }
            let expected = &selected[&(definition.schema.clone(), definition.table.clone())];
            let expected = if expected.is_empty() {
                definition
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<BTreeSet<_>>()
            } else {
                expected.clone()
            };
            let mut target = target.clone();
            target
                .probes
                .retain(|probe| expected.contains(&probe.column));
            selected_targets.push(target);
        }
        self.plan_v04_for_targets(&projected, &selected_targets)
            .map(Some)
    }

    pub(crate) fn plan_v04_for_targets(
        &self,
        batch: &V04Transaction,
        targets: &[V04TargetTableProbeSet],
    ) -> io::Result<V04SqlPlan> {
        if self.role != "sink" {
            return Err(io::Error::other("v0.4 planning requires a Sink connector"));
        }
        match self.adapter {
            AdapterKind::Mysql57 => {
                V04SinkAdapter::plan_v04_for_targets(&mysql_5_7::SinkAdapter::new(), batch, targets)
                    .map(V04SqlPlan::Mysql57)
            }
            AdapterKind::Mysql80 => {
                V04SinkAdapter::plan_v04_for_targets(&mysql_8_0::SinkAdapter::new(), batch, targets)
                    .map(V04SqlPlan::Mysql80)
            }
            AdapterKind::Mysql84 => {
                V04SinkAdapter::plan_v04_for_targets(&mysql_8_4::SinkAdapter::new(), batch, targets)
                    .map(V04SqlPlan::Mysql84)
            }
            AdapterKind::Postgresql15 => V04SinkAdapter::plan_v04_for_targets(
                &postgresql_15::SinkAdapter::new(),
                batch,
                targets,
            )
            .map(V04SqlPlan::Postgresql15),
            AdapterKind::Postgresql16 => V04SinkAdapter::plan_v04_for_targets(
                &postgresql_16::SinkAdapter::new(),
                batch,
                targets,
            )
            .map(V04SqlPlan::Postgresql16),
            AdapterKind::Postgresql17 => V04SinkAdapter::plan_v04_for_targets(
                &postgresql_17::SinkAdapter::new(),
                batch,
                targets,
            )
            .map(V04SqlPlan::Postgresql17),
        }
    }

    pub(crate) fn recommend_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> io::Result<V04TargetRecommendation> {
        if self.role != "sink" {
            return Err(io::Error::other(
                "v0.4 target recommendation requires a Sink connector",
            ));
        }
        match self.adapter {
            AdapterKind::Mysql57 => {
                mysql_5_7::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
            AdapterKind::Mysql80 => {
                mysql_8_0::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
            AdapterKind::Mysql84 => {
                mysql_8_4::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
            AdapterKind::Postgresql15 => {
                postgresql_15::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
            AdapterKind::Postgresql16 => {
                postgresql_16::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
            AdapterKind::Postgresql17 => {
                postgresql_17::SinkAdapter::new().recommend_v04_type(definition, column_name)
            }
        }
    }

    pub(crate) fn assess_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
        probe: &change_event::TargetCapabilityProbe,
    ) -> io::Result<V04TargetAssessment> {
        if self.role != "sink" {
            return Err(io::Error::other(
                "v0.4 target assessment requires a Sink connector",
            ));
        }
        match self.adapter {
            AdapterKind::Mysql57 => {
                mysql_5_7::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
            AdapterKind::Mysql80 => {
                mysql_8_0::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
            AdapterKind::Mysql84 => {
                mysql_8_4::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
            AdapterKind::Postgresql15 => {
                postgresql_15::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
            AdapterKind::Postgresql16 => {
                postgresql_16::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
            AdapterKind::Postgresql17 => {
                postgresql_17::SinkAdapter::new().assess_v04_type(definition, column_name, probe)
            }
        }
    }

    pub(crate) fn structured_manifest(
        &self,
        target_build: ServerBuildIdentity,
    ) -> Arc<TargetCapabilityManifest> {
        // Version manifests contain thousands of static type/length entries.
        // A field preview repeatedly requests the same build; the live target
        // probe remains per-field and is deliberately not cached here.
        type ManifestCache = RwLock<HashMap<(AdapterKind, String), Arc<TargetCapabilityManifest>>>;
        static MANIFESTS: OnceLock<ManifestCache> = OnceLock::new();
        let manifests = MANIFESTS.get_or_init(|| RwLock::new(HashMap::new()));
        let key = (self.adapter, change_event::stable_digest(&target_build));
        if let Some(cached) = manifests.read().expect("manifest cache read").get(&key) {
            return Arc::clone(cached);
        }
        let manifest = Arc::new(match self.adapter {
            AdapterKind::Mysql57 => mysql_5_7::compatibility_manifest(target_build),
            AdapterKind::Mysql80 => mysql_8_0::compatibility_manifest(target_build),
            AdapterKind::Mysql84 => mysql_8_4::compatibility_manifest(target_build),
            AdapterKind::Postgresql15 => postgresql_15::compatibility_manifest(target_build),
            AdapterKind::Postgresql16 => postgresql_16::compatibility_manifest(target_build),
            AdapterKind::Postgresql17 => postgresql_17::compatibility_manifest(target_build),
        });
        Arc::clone(
            manifests
                .write()
                .expect("manifest cache write")
                .entry(key)
                .or_insert(manifest),
        )
    }

    fn validated_manifest(
        &self,
        target_build: ServerBuildIdentity,
    ) -> Result<Arc<ValidatedTargetCapabilityManifest>, CompatibilityError> {
        type ManifestCache =
            RwLock<HashMap<(AdapterKind, String), Arc<ValidatedTargetCapabilityManifest>>>;
        static MANIFESTS: OnceLock<ManifestCache> = OnceLock::new();
        let manifests = MANIFESTS.get_or_init(|| RwLock::new(HashMap::new()));
        let key = (self.adapter, change_event::stable_digest(&target_build));
        if let Some(cached) = manifests
            .read()
            .expect("validated manifest cache read")
            .get(&key)
        {
            return Ok(Arc::clone(cached));
        }
        let validated = Arc::new(ValidatedTargetCapabilityManifest::new(
            self.structured_manifest(target_build),
        )?);
        Ok(Arc::clone(
            manifests
                .write()
                .expect("validated manifest cache write")
                .entry(key)
                .or_insert(validated),
        ))
    }

    pub(crate) fn source_type_mapping(
        &self,
        column: &CatalogColumn,
    ) -> Result<SourceTypeMapping, String> {
        match self.adapter {
            AdapterKind::Mysql57 => mysql_5_7::source_type_mapping(
                &column.column_type,
                charset_from_collation(column.collation.as_deref()),
                column.collation.as_deref(),
            )
            .map_err(|error| error.to_string()),
            AdapterKind::Postgresql15 => postgresql_15::source_type_mapping(&column.column_type)
                .map_err(|error| error.to_string()),
            AdapterKind::Postgresql16 => postgresql_16::source_type_mapping(&column.column_type)
                .map_err(|error| error.to_string()),
            AdapterKind::Postgresql17 => postgresql_17::source_type_mapping(&column.column_type)
                .map_err(|error| error.to_string()),
            AdapterKind::Mysql80 => mysql_8_0::source_type_mapping(
                &column.column_type,
                charset_from_collation(column.collation.as_deref()),
                column.collation.as_deref(),
            ),
            AdapterKind::Mysql84 => mysql_8_4::source_type_mapping(
                &column.column_type,
                charset_from_collation(column.collation.as_deref()),
                column.collation.as_deref(),
            ),
        }
    }

    pub(crate) fn source_type_mapping_with_evidence(
        &self,
        column: &CatalogColumn,
        catalog: Option<&postgresql_15::SourceTypeCatalog>,
        source_build: Option<ServerBuildIdentity>,
        environment_fingerprint: Option<&str>,
    ) -> Result<SourceTypeMapping, String> {
        let Some(catalog) = catalog else {
            return self.source_type_mapping(column);
        };
        let map_with_catalog = |version: &str| match (source_build.clone(), environment_fingerprint)
        {
            (Some(build), Some(environment)) => {
                postgresql_15::source_type_mapping_with_source_evidence_for_version(
                    version,
                    &column.column_type,
                    catalog,
                    build,
                    environment,
                )
            }
            _ => postgresql_15::source_type_mapping_with_catalog_for_version(
                version,
                &column.column_type,
                catalog,
            ),
        };
        match self.adapter {
            AdapterKind::Postgresql15 => map_with_catalog("15").map_err(|error| error.to_string()),
            AdapterKind::Postgresql16 => map_with_catalog("16").map_err(|error| error.to_string()),
            AdapterKind::Postgresql17 => map_with_catalog("17").map_err(|error| error.to_string()),
            _ => self.source_type_mapping(column),
        }
    }
}

/// Build one public field-planning request from catalog metadata.  Both Web
/// preflight and any future compatibility preview use this function, so the
/// Web layer does not maintain native type-pair rules of its own.
#[allow(clippy::too_many_arguments)]
#[allow(dead_code)]
pub(crate) fn field_compatibility(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
) -> Result<CompatibilityResult, CompatibilityError> {
    field_compatibility_with_options(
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
        &[],
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn field_compatibility_with_options(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
    confirmations: &[change_event::RiskConfirmation],
) -> Result<CompatibilityResult, CompatibilityError> {
    field_compatibility_with_parameters(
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
        &BTreeMap::new(),
        confirmations,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn field_compatibility_with_parameters(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
    parameters: &BTreeMap<String, String>,
    confirmations: &[change_event::RiskConfirmation],
) -> Result<CompatibilityResult, CompatibilityError> {
    field_compatibility_with_source_evidence(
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
        None,
        None,
        parameters,
        confirmations,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn field_compatibility_with_source_evidence(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
    source_catalog: Option<&postgresql_15::SourceTypeCatalog>,
    source_environment_fingerprint: Option<&str>,
    parameters: &BTreeMap<String, String>,
    confirmations: &[change_event::RiskConfirmation],
) -> Result<CompatibilityResult, CompatibilityError> {
    field_compatibility_with_source_evidence_and_target_probe(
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
        source_catalog,
        source_environment_fingerprint,
        parameters,
        confirmations,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn field_compatibility_with_source_evidence_and_target_probe(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
    source_catalog: Option<&postgresql_15::SourceTypeCatalog>,
    source_environment_fingerprint: Option<&str>,
    parameters: &BTreeMap<String, String>,
    confirmations: &[change_event::RiskConfirmation],
    target_probe: Option<&change_event::TargetCapabilityProbe>,
) -> Result<CompatibilityResult, CompatibilityError> {
    let source_mapping = source_connector
        .source_type_mapping_with_evidence(
            source_column,
            source_catalog,
            source_build.clone(),
            source_environment_fingerprint,
        )
        .map_err(|message| {
            CompatibilityError::SourceContract(change_event::CompatibilityFailure {
                class: change_event::FailureClass::SourceContract,
                code: "source_contract.type_mapping_failed".into(),
                phase: change_event::FailurePhase::SourceContract,
                retry: change_event::RetryClassification::NotRetryable,
                message,
            })
        })?;
    field_compatibility_with_precomputed_source_mapping_and_target_probe(
        source_connector,
        sink_connector,
        source,
        sink,
        source_column,
        sink_column,
        source_mapping,
        route_id,
        configuration_revision,
        source_build,
        target_build,
        parameters,
        confirmations,
        target_probe,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn field_compatibility_with_precomputed_source_mapping_and_target_probe(
    source_connector: &ConnectorDescriptor,
    sink_connector: &ConnectorDescriptor,
    source: &CatalogTable,
    sink: &CatalogTable,
    source_column: &CatalogColumn,
    sink_column: &CatalogColumn,
    source_mapping: change_event::SourceTypeMapping,
    route_id: &str,
    configuration_revision: &str,
    source_build: Option<ServerBuildIdentity>,
    target_build: Option<ServerBuildIdentity>,
    parameters: &BTreeMap<String, String>,
    confirmations: &[change_event::RiskConfirmation],
    target_probe: Option<&change_event::TargetCapabilityProbe>,
) -> Result<CompatibilityResult, CompatibilityError> {
    // The task JSON keeps the selected rule beside its user-facing
    // conversion parameters. These reserved keys are consumed here and are
    // never forwarded to the rule option validator as arbitrary parameters.
    let selected_rule = match (
        parameters.get("__rule_id"),
        parameters.get("__rule_version"),
    ) {
        (Some(id), Some(version)) => Some(change_event::RuleReference {
            id: id.clone(),
            version: version.clone(),
        }),
        (None, None) => None,
        _ => {
            return Err(CompatibilityError::InvalidInput(
                change_event::CompatibilityFailure {
                    class: change_event::FailureClass::InvalidInput,
                    code: "compatibility.incomplete_rule_selection".into(),
                    phase: change_event::FailurePhase::PlanConstruction,
                    retry: change_event::RetryClassification::NotRetryable,
                    message: "selected compatibility rule id and version must be provided together"
                        .into(),
                },
            ));
        }
    };
    let mut planner_parameters = parameters.clone();
    planner_parameters.remove("__rule_id");
    planner_parameters.remove("__rule_version");
    let target_mapping = sink_connector.source_type_mapping(sink_column).ok();
    let target_logical_type = target_mapping
        .map(|mapping| mapping.logical_type)
        .or_else(|| {
            probed_postgresql_spatial_target_type(sink_connector, sink, sink_column, target_probe)
        })
        .unwrap_or_else(|| LogicalType::Opaque {
            source_type: sink_column.column_type.clone(),
            format: "catalog-native".into(),
        });
    let source_key = source
        .primary_key
        .iter()
        .position(|name| name == &source_column.name);
    let target_key = sink
        .primary_key
        .iter()
        .position(|name| name == &sink_column.name);
    let source_field = field_definition(
        source,
        source_column,
        source_mapping.logical_type.clone(),
        source_key,
        None,
    );
    let target_field = field_definition(
        sink,
        sink_column,
        target_logical_type,
        target_key,
        target_probe.map(|probe| probe.column_metadata.definition_fingerprint.as_str()),
    );
    let manifest_build = target_probe
        .map(|probe| probe.target_build.clone())
        .or(target_build.clone())
        .unwrap_or_else(|| {
            ServerBuildIdentity::new(
                sink_connector.identity.kind,
                "catalog",
                sink_connector.identity.version,
                "catalog",
            )
        });
    let manifest = sink_connector.validated_manifest(manifest_build)?;
    // A Raw field carries a protocol envelope, not a decoded Value. An
    // Unavailable before-image is still safe for a non-key field because the
    // sink does not write it; the common event validator checks its position.
    let value_presence = if matches!(source_mapping.logical_type, LogicalType::Raw { .. }) {
        PresenceState::SourceRepresentation
    } else {
        PresenceState::Value
    };
    change_event::plan_field_compatibility_with_validated_manifest(
        FieldCompatibilityInput {
            source_field,
            target_field,
            source_type_mapping: source_mapping,
            source_connector: ModelConnectorIdentity::new(
                source_connector.identity.kind,
                source_connector.identity.version,
            ),
            sink_connector: ModelConnectorIdentity::new(
                sink_connector.identity.kind,
                sink_connector.identity.version,
            ),
            source_build,
            target_build: Some(manifest.as_manifest().target_build.clone()),
            manifest: manifest.as_manifest(),
            operations: vec![Operation::Insert, Operation::Update, Operation::Delete],
            presences: vec![
                value_presence,
                PresenceState::Null,
                PresenceState::Unchanged,
                PresenceState::Unavailable,
            ],
            source_has_primary_key: !source.primary_key.is_empty(),
            options: RouteOptions {
                route_id: route_id.into(),
                configuration_revision: configuration_revision.into(),
                selected_rule,
                parameters: planner_parameters,
                confirmations: confirmations.to_vec(),
                target_probe: target_probe.cloned(),
            },
        },
        &manifest,
    )
}

fn probed_postgresql_spatial_target_type(
    sink_connector: &ConnectorDescriptor,
    sink: &CatalogTable,
    sink_column: &CatalogColumn,
    target_probe: Option<&TargetCapabilityProbe>,
) -> Option<LogicalType> {
    if !sink_connector
        .identity
        .kind
        .eq_ignore_ascii_case("postgresql")
    {
        return None;
    }
    let probe = target_probe?;
    if probe.schema.as_deref() != Some(sink.schema.as_str())
        || probe.table != sink.name
        || probe.column != sink_column.name
        || !probe.verify_digest()
        || probe.validate().is_err()
        || !probe.is_qualified()
    {
        return None;
    }
    let metadata = &probe.column_metadata;
    if metadata.extension.as_deref() != Some("postgis")
        || metadata.type_oid.is_none()
        || metadata.typmod != Some(-1)
    {
        return None;
    }
    let native_type = metadata.native_type.to_ascii_lowercase();
    if !matches!(native_type.as_str(), "geometry" | "geography") {
        return None;
    }
    let capability_identity = format!(
        "postgresql{}.exact.spatial.{native_type}",
        sink_connector.identity.version
    );
    if !probe.capabilities.iter().any(|entry| {
        entry.identity == capability_identity
            && entry.status == change_event::CapabilityProbeStatus::Qualified
    }) || !probe.extensions.iter().any(|entry| {
        entry.identity == "extension:postgis"
            && matches!(
                entry.status,
                change_event::CapabilityProbeStatus::Installed
                    | change_event::CapabilityProbeStatus::Qualified
            )
    }) {
        return None;
    }
    Some(LogicalType::spatial("*", None, 0))
}

fn field_definition(
    table: &CatalogTable,
    column: &CatalogColumn,
    logical_type: LogicalType,
    primary_key_ordinal: Option<usize>,
    schema_fingerprint: Option<&str>,
) -> FieldDefinition {
    let fingerprint = schema_fingerprint
        .map(str::to_owned)
        .unwrap_or_else(|| fingerprint(table));
    FieldDefinition {
        reference: DefinitionReference::new(
            format!("catalog:{}.{}.{}", table.schema, table.name, column.name),
            fingerprint,
        ),
        ordinal: table
            .columns
            .iter()
            .position(|item| item.name == column.name)
            .unwrap_or_default(),
        name: column.name.clone(),
        native_type: column.column_type.clone(),
        logical_type,
        nullable: column.nullable,
        collation: column.collation.clone(),
        generated: column.extra.to_ascii_lowercase().contains("generated"),
        primary_key_ordinal,
        unique: primary_key_ordinal.is_some(),
        row_locator: primary_key_ordinal.is_some(),
    }
}

fn fingerprint(table: &CatalogTable) -> String {
    let bytes = serde_json::to_vec(table).expect("catalog metadata is serializable");
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn catalog_fingerprint(table: &CatalogTable) -> String {
    fingerprint(table)
}

fn charset_from_collation(collation: Option<&str>) -> Option<&str> {
    collation.and_then(|value| value.split('_').next())
}
