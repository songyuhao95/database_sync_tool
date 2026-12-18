//! Exercise the public Sink entrypoint for each PostgreSQL major in root tests.

use change_event::{
    TargetCapabilityProbe, V04TableDefinition, V04TargetNameBinding, V04TargetTableProbeSet,
    V04Transaction,
};
use postgresql_15::{SqlTransaction, V04RecommendedColumn};
use std::io;

pub enum VersionedPostgresqlSink {
    Pg15(postgresql_15::SinkAdapter),
    Pg16(postgresql_16::SinkAdapter),
    Pg17(postgresql_17::SinkAdapter),
}

#[allow(dead_code)]
impl VersionedPostgresqlSink {
    pub fn new(major: &str) -> Self {
        match major {
            "15" => Self::Pg15(postgresql_15::SinkAdapter::new()),
            "16" => Self::Pg16(postgresql_16::SinkAdapter::new()),
            "17" => Self::Pg17(postgresql_17::SinkAdapter::new()),
            _ => panic!("unexpected PostgreSQL Sink version {major}"),
        }
    }

    pub fn recommend_v04_column(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> io::Result<V04RecommendedColumn> {
        match self {
            Self::Pg15(sink) => sink.recommend_v04_column(definition, column_name),
            Self::Pg16(sink) => sink.recommend_v04_column(definition, column_name),
            Self::Pg17(sink) => sink.recommend_v04_column(definition, column_name),
        }
    }

    pub fn recommend_v04_type(
        &self,
        definition: &V04TableDefinition,
        column_name: &str,
    ) -> io::Result<change_event::V04TargetRecommendation> {
        use change_event::V04RecommendationAdapter;
        match self {
            Self::Pg15(sink) => sink.recommend_v04_type(definition, column_name),
            Self::Pg16(sink) => sink.recommend_v04_type(definition, column_name),
            Self::Pg17(sink) => sink.recommend_v04_type(definition, column_name),
        }
    }

    pub fn plan_v04_with_probes(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
    ) -> io::Result<SqlTransaction> {
        match self {
            Self::Pg15(sink) => sink.plan_v04_with_probes(batch, probes),
            Self::Pg16(sink) => sink.plan_v04_with_probes(batch, probes),
            Self::Pg17(sink) => sink.plan_v04_with_probes(batch, probes),
        }
    }

    pub fn plan_v04_for_targets(
        &self,
        batch: &V04Transaction,
        targets: &[V04TargetTableProbeSet],
    ) -> io::Result<SqlTransaction> {
        use change_event::V04SinkAdapter;
        match self {
            Self::Pg15(sink) => sink.plan_v04_for_targets(batch, targets),
            Self::Pg16(sink) => sink.plan_v04_for_targets(batch, targets),
            Self::Pg17(sink) => sink.plan_v04_for_targets(batch, targets),
        }
    }

    pub fn plan_v04_for_target(
        &self,
        batch: &V04Transaction,
        probes: &[TargetCapabilityProbe],
        binding: &V04TargetNameBinding,
    ) -> io::Result<SqlTransaction> {
        use change_event::V04SinkAdapter;
        match self {
            Self::Pg15(sink) => sink.plan_v04_for_target(batch, probes, binding),
            Self::Pg16(sink) => sink.plan_v04_for_target(batch, probes, binding),
            Self::Pg17(sink) => sink.plan_v04_for_target(batch, probes, binding),
        }
    }

    pub fn qualify_v04_column(
        &self,
        recommendation: &V04RecommendedColumn,
        probe: &TargetCapabilityProbe,
    ) -> io::Result<()> {
        match self {
            Self::Pg15(sink) => sink.qualify_v04_column(recommendation, probe),
            Self::Pg16(sink) => sink.qualify_v04_column(recommendation, probe),
            Self::Pg17(sink) => sink.qualify_v04_column(recommendation, probe),
        }
    }
}
