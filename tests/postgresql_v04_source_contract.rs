use change_event::V04SourceAdapter;

fn require_v04_source<T: V04SourceAdapter>() {}

#[test]
fn postgresql_15_exposes_definition_bound_source_transactions() {
    require_v04_source::<postgresql_15::Replication>();
}

#[test]
fn postgresql_16_and_17_expose_definition_bound_source_transactions() {
    require_v04_source::<postgresql_16::Replication>();
    require_v04_source::<postgresql_17::Replication>();
}
