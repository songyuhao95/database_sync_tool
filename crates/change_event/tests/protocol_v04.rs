use change_event::{
    ChangeTransaction, ColumnDatum, ConnectorIdentity, Datum, LogicalType, LogicalValue, Operation,
    RowChange, ServerBuildIdentity, Source, SourceCursor, SourceRepresentationContext,
    SourceRepresentationEnvelope, SourceRepresentationFormat, V04ColumnDefinition, V04JsonReader,
    V04TableDefinition, V04Transaction, V04ValueDomain, json_v04, validate,
};

#[test]
fn v04_outcome_identity_ignores_diagnostics_and_presentation_text() {
    let expected = serde_json::json!({
        "summary_format": "cdc.conversion-outcome.v1",
        "outcome": "CARRIER_VERIFIED_NATIVE_UNVERIFIED",
        "source_definition_fingerprint": "source-fingerprint",
        "target_column_fingerprint": "target-fingerprint",
        "target_probe_digest": "probe-digest",
        "rule_version": "postgresql-16.v1",
        "fields": [{
            "schema": "public",
            "table": "sample",
            "column": "payload",
            "target_version": "16.4",
            "representation": "LOGICAL_CARRIER",
            "result": "LOGICAL_CARRIER_VERIFIED",
            "rule": "postgresql-16.v1",
            "explanation_code": "logical_carrier.readback_verified",
            "explanation": "original wording",
            "statement_diagnostics": [{
                "statement_index": 2,
                "scope": "STATEMENT",
                "status": "DIAGNOSTICS_UNAVAILABLE"
            }]
        }]
    });
    let stored = serde_json::json!({
        "summary_format": "cdc.conversion-outcome.v1",
        "outcome": "CARRIER_VERIFIED_NATIVE_UNVERIFIED",
        "source_definition_fingerprint": "source-fingerprint",
        "target_column_fingerprint": "target-fingerprint",
        "target_probe_digest": "probe-digest",
        "rule_version": "postgresql-16.v1",
        "fields": [{
            "schema": "public",
            "table": "sample",
            "column": "payload",
            "target_version": "16.4",
            "representation": "LOGICAL_CARRIER",
            "result": "LOGICAL_CARRIER_VERIFIED",
            "rule": "postgresql-16.v1",
            "explanation_code": "logical_carrier.readback_verified",
            "explanation": "updated wording",
            "statement_diagnostics": [{
                "statement_index": 2,
                "scope": "STATEMENT",
                "status": "NO_WARNINGS",
                "warning_count": 0,
                "codes": []
            }]
        }],
        "diagnostics": []
    });
    assert!(change_event::v04_outcome_identity_matches(
        &expected, &stored
    ));

    let mut missing_current_fields = stored.clone();
    missing_current_fields
        .as_object_mut()
        .unwrap()
        .remove("fields");
    assert!(!change_event::v04_outcome_identity_matches(
        &expected,
        &missing_current_fields
    ));

    let mut legacy = stored.clone();
    legacy.as_object_mut().unwrap().remove("summary_format");
    legacy.as_object_mut().unwrap().remove("fields");
    assert!(change_event::v04_outcome_identity_matches(
        &expected, &legacy
    ));
    let mut legacy_with_changed_identity = legacy.clone();
    legacy_with_changed_identity["target_probe_digest"] = serde_json::json!("different-probe");
    assert!(!change_event::v04_outcome_identity_matches(
        &expected,
        &legacy_with_changed_identity
    ));
    assert!(!change_event::v04_outcome_identity_matches(
        &expected,
        &serde_json::json!({"outcome":"CARRIER_VERIFIED_NATIVE_UNVERIFIED"})
    ));

    let mut moved_statement = stored.clone();
    moved_statement["fields"][0]["statement_diagnostics"][0]["statement_index"] =
        serde_json::json!(3);
    assert!(!change_event::v04_outcome_identity_matches(
        &expected,
        &moved_statement
    ));

    let mut changed_rule = stored;
    changed_rule["fields"][0]["result"] = serde_json::json!("NATIVE_UNVERIFIED");
    assert!(!change_event::v04_outcome_identity_matches(
        &expected,
        &changed_rule
    ));
}
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::Cursor;

fn cursor(position: &str) -> SourceCursor {
    SourceCursor {
        format: "mysql.binlog.v1".into(),
        value: position.into(),
        display: position.into(),
    }
}

fn fixture() -> (change_event::ValidatedTransaction, V04TableDefinition) {
    let source = Source {
        kind: "mysql".into(),
        version: "5.7".into(),
        id: "source-1".into(),
    };
    let column = ColumnDatum {
        ordinal: 0,
        name: "id".into(),
        native_type: "bigint(20)".into(),
        primary_key_ordinal: Some(0),
        generated: false,
        collation: None,
        datum: Datum::Value(LogicalValue::Integer {
            signed: true,
            bits: 64,
            value: "7".into(),
        }),
    };
    let transaction = validate(ChangeTransaction {
        source: source.clone(),
        id: "source-1:42".into(),
        begin_cursor: cursor("42"),
        commit_cursor: cursor("43"),
        changes: vec![RowChange {
            database: None,
            operation: Operation::Insert,
            schema: "CDC_test".into(),
            table: "sample".into(),
            source_cursor: cursor("42"),
            source_timestamp: 1,
            schema_basis: "information_schema_at_capture".into(),
            before: None,
            after: Some(vec![column]),
        }],
    })
    .unwrap();
    let definition = V04TableDefinition {
        source,
        database: None,
        schema: "CDC_test".into(),
        table: "sample".into(),
        effective_cursor: cursor("42"),
        codec_version: "mysql57.codec.v1".into(),
        server_build: "5.7.44".into(),
        environment_digest: "sha256:fixture".into(),
        columns: vec![V04ColumnDefinition {
            ordinal: 0,
            value_domain: None,
            name: "id".into(),
            native_type: "bigint(20)".into(),
            logical_type: Some(LogicalType::integer(true, 64)),
            primary_key_ordinal: Some(0),
            unique_constraint_member: Some(true),
            unique_singleton_full_value: None,
            nullable: false,
            generated: false,
            source_type_identity: None,
            collation: None,
        }],
        fingerprint: String::new(),
    }
    .seal();
    (transaction, definition)
}

#[test]
fn v04_singleton_unique_proof_requires_membership_and_is_fingerprinted() {
    let (_, original) = fixture();
    let mut proven = original.clone();
    proven.columns[0].unique_singleton_full_value = Some(true);
    proven = proven.seal();
    proven.verify().unwrap();
    assert_ne!(proven.fingerprint, original.fingerprint);
    let replay: V04TableDefinition =
        serde_json::from_str(&serde_json::to_string(&proven).unwrap()).unwrap();
    assert_eq!(replay.fingerprint, proven.fingerprint);
    assert_eq!(replay.columns[0].unique_singleton_full_value, Some(true));

    let mut contradictory = proven.clone();
    contradictory.columns[0].unique_constraint_member = Some(false);
    contradictory = contradictory.seal();
    assert!(contradictory.verify().is_err());
}

#[test]
fn v04_rejects_mixed_cursor_formats_before_planning_or_replay() {
    let (transaction, definition) = fixture();
    let mut other_definition = definition.clone();
    other_definition.effective_cursor.format = "postgresql.lsn.v1".into();
    other_definition = other_definition.seal();
    assert!(
        V04Transaction::new(
            transaction.clone(),
            vec![other_definition.clone()],
            vec![other_definition.fingerprint],
        )
        .is_err(),
        "a definition from another cursor format cannot establish row history"
    );

    let mut raw = transaction.transaction().clone();
    raw.changes[0].source_cursor.format = "postgresql.lsn.v1".into();
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_err(),
        "a row from another cursor format cannot share this transaction"
    );

    let mut raw = transaction.transaction().clone();
    raw.commit_cursor.format = "postgresql.lsn.v1".into();
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_err(),
        "one transaction cannot span incompatible cursor formats"
    );
}

#[test]
fn v04_route_projection_preserves_selected_row_order_and_definition_history() {
    let (transaction, first) = fixture();
    let mut second = first.clone();
    second.table = "other".into();
    second = second.seal();

    let mut raw = transaction.transaction().clone();
    let mut other_row = raw.changes[0].clone();
    other_row.table = "other".into();
    raw.changes = vec![raw.changes[0].clone(), other_row, raw.changes[0].clone()];
    let batch = V04Transaction::new(
        validate(raw).unwrap(),
        vec![first.clone(), second.clone()],
        vec![
            first.fingerprint.clone(),
            second.fingerprint.clone(),
            first.fingerprint.clone(),
        ],
    )
    .unwrap();

    let selected = BTreeSet::from([("CDC_test".to_owned(), "sample".to_owned())]);
    let projected = batch.project_for_tables(&selected).unwrap().unwrap();
    let tx = projected.transaction().transaction();
    assert_eq!(tx.id, "source-1:42");
    assert_eq!(tx.begin_cursor.value, "42");
    assert_eq!(tx.commit_cursor.value, "43");
    assert_eq!(tx.changes.len(), 2);
    assert!(tx.changes.iter().all(|row| row.table == "sample"));
    assert_eq!(projected.definitions().len(), 1);
    assert_eq!(projected.definitions()[0].fingerprint, first.fingerprint);
    projected.definitions()[0].verify().unwrap();
    assert_eq!(
        projected.row_definitions(),
        &[first.fingerprint.clone(), first.fingerprint.clone()]
    );

    let replay = V04JsonReader::new(Cursor::new(json_v04(&projected).unwrap()))
        .next_transaction()
        .unwrap()
        .unwrap();
    assert_eq!(replay.row_definitions(), projected.row_definitions());
    assert_eq!(replay.transaction().transaction().changes.len(), 2);

    assert!(
        batch
            .project_for_tables(&BTreeSet::from([("CDC_test".into(), "absent".into())]))
            .unwrap()
            .is_none()
    );
    assert_eq!(batch.transaction().transaction().id, "source-1:42");
    assert_eq!(batch.transaction().transaction().commit_cursor.value, "43");
}

#[test]
fn v04_route_projection_selects_columns_without_rewriting_source_history() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    raw.changes[0].after.as_mut().unwrap().push(ColumnDatum {
        ordinal: 1,
        name: "payload".into(),
        native_type: "varchar(20)".into(),
        primary_key_ordinal: None,
        generated: false,
        collation: None,
        datum: Datum::Value(LogicalValue::Text {
            charset: "utf8mb4".into(),
            bytes_base64url: "aGVsbG8".into(),
            text: Some("hello".into()),
        }),
    });
    definition.columns.push(V04ColumnDefinition {
        ordinal: 1,
        name: "payload".into(),
        native_type: "varchar(20)".into(),
        logical_type: Some(LogicalType::text("utf8mb4", Some(20))),
        value_domain: None,
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: false,
        generated: false,
        source_type_identity: None,
        collation: None,
    });
    let definition = definition.seal();
    let batch = V04Transaction::new(
        validate(raw).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )
    .unwrap();
    let table = ("CDC_test".to_owned(), "sample".to_owned());
    let selection = BTreeMap::from([(table.clone(), BTreeSet::from(["id".to_owned()]))]);
    let projected = batch.project_for_route(&selection).unwrap().unwrap();
    assert_eq!(projected.transaction().transaction().id, "source-1:42");
    assert_eq!(
        projected.transaction().transaction().commit_cursor.value,
        "43"
    );
    assert_eq!(
        projected.definitions()[0].fingerprint,
        definition.fingerprint
    );
    assert_eq!(projected.definitions()[0].columns.len(), 2);
    assert_eq!(
        projected.row_definitions(),
        &[definition.fingerprint.clone()]
    );
    let image = projected.transaction().transaction().changes[0]
        .after
        .as_ref()
        .unwrap();
    assert_eq!(image.len(), 1);
    assert_eq!(image[0].name, "id");
    assert!(
        projected
            .project_for_route(&BTreeMap::from([(
                table.clone(),
                BTreeSet::from(["id".to_owned(), "payload".to_owned()]),
            )]))
            .is_err(),
        "re-projecting cannot restore a value removed by the first projection"
    );
    assert!(
        json_v04(&projected).is_err(),
        "a route-local projection must not be persisted as immutable source history"
    );
    let replayed_source = V04JsonReader::new(Cursor::new(json_v04(&batch).unwrap()))
        .next_transaction()
        .unwrap()
        .unwrap();
    let replayed_projection = replayed_source
        .project_for_route(&selection)
        .unwrap()
        .unwrap();
    assert_eq!(
        replayed_projection.row_definitions(),
        projected.row_definitions()
    );
    assert_eq!(
        replayed_projection.transaction().transaction().changes[0]
            .after
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert!(
        batch
            .project_for_route(&BTreeMap::from([(
                table.clone(),
                BTreeSet::from(["payload".to_owned()])
            )]))
            .is_err(),
        "a row locator cannot be silently removed"
    );
    assert!(
        batch
            .project_for_route(&BTreeMap::from([(
                table.clone(),
                BTreeSet::from(["missing".to_owned(), "id".to_owned()])
            )]))
            .is_err(),
        "a stale Route Projection must fail closed"
    );
    assert!(
        batch
            .project_for_route(&BTreeMap::from([(table, BTreeSet::new())]))
            .unwrap()
            .is_some(),
        "an empty column selection means the complete row"
    );
}

#[test]
fn v04_rejects_a_row_outside_a_claimed_value_domain() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "date".into();
    column.datum = Datum::Value(LogicalValue::InvalidTemporal {
        kind: "mysql.date".into(),
        raw: "0000-00-00".into(),
    });
    definition.columns[0].native_type = "date".into();
    definition.columns[0].logical_type = Some(LogicalType::Date);
    definition.columns[0].value_domain = Some(V04ValueDomain::DateYears1000To9999);
    definition = definition.seal();
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_err()
    );

    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Date {
        year: 2024,
        month: 2,
        day: 29,
    });
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_ok()
    );
}

#[test]
fn v04_finite_calendar_interval_domain_rejects_infinity() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "interval".into();
    column.datum = Datum::Value(LogicalValue::TemporalInfinity {
        kind: change_event::TemporalInfinityKind::CalendarInterval,
        negative: false,
    });
    definition.columns[0].native_type = "interval".into();
    definition.columns[0].logical_type = Some(LogicalType::calendar_interval(6));
    definition.columns[0].value_domain = Some(V04ValueDomain::CalendarIntervalFinite);
    definition = definition.seal();
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_err()
    );

    raw.changes[0].after.as_mut().unwrap()[0].datum =
        Datum::Value(LogicalValue::CalendarInterval {
            months: -2,
            days: 3,
            microseconds: -7,
        });
    let finite = V04Transaction::new(
        validate(raw).unwrap(),
        vec![definition.clone()],
        vec![definition.fingerprint],
    );
    assert!(finite.is_ok(), "{finite:?}");
}

#[test]
fn v04_json_decimal_domain_checks_nested_number_kinds() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    raw.changes[0].after.as_mut().unwrap()[0].native_type = "jsonb".into();
    definition.columns[0].native_type = "jsonb".into();
    definition.columns[0].logical_type = Some(LogicalType::json());
    definition.columns[0].value_domain = Some(V04ValueDomain::JsonDecimalNumbers);
    definition = definition.seal();
    let nested = |number| {
        Datum::Value(LogicalValue::Json {
            value: change_event::JsonValue::Array(vec![change_event::JsonValue::Object(vec![
                change_event::JsonEntry {
                    key: "number".into(),
                    value: number,
                },
            ])]),
        })
    };
    for number in [
        change_event::JsonValue::DoubleBits("8000000000000000".into()),
        change_event::JsonValue::SignedInteger("1".into()),
        change_event::JsonValue::UnsignedInteger("1".into()),
    ] {
        raw.changes[0].after.as_mut().unwrap()[0].datum = nested(number);
        assert!(
            V04Transaction::new(
                validate(raw.clone()).unwrap(),
                vec![definition.clone()],
                vec![definition.fingerprint.clone()],
            )
            .is_err()
        );
    }
    raw.changes[0].after.as_mut().unwrap()[0].datum = nested(change_event::JsonValue::Decimal {
        unscaled: "1".into(),
        scale: 0,
    });
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_ok()
    );
}

#[test]
fn v04_rejects_non_finite_float_and_duration_beyond_source_proof() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "float".into();
    column.datum = Datum::Value(LogicalValue::Float {
        bits: 32,
        ieee754_hex: "7f800000".into(),
    });
    definition.columns[0].native_type = "float".into();
    definition.columns[0].logical_type = Some(LogicalType::Float { bits: 32 });
    definition.columns[0].value_domain = Some(V04ValueDomain::FiniteFloat);
    definition = definition.seal();
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_err()
    );

    raw.changes[0].after.as_mut().unwrap()[0].native_type = "time(6)".into();
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Duration {
        negative: false,
        hours: 838,
        minutes: 59,
        seconds: 59,
        microsecond: 1,
    });
    definition.columns[0].native_type = "time(6)".into();
    definition.columns[0].logical_type = Some(LogicalType::Duration {
        fractional_precision: 6,
    });
    definition.columns[0].value_domain = Some(V04ValueDomain::DurationWithin838Hours);
    definition = definition.seal();
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_err()
    );
}

#[test]
fn v04_mysql_datetime_domain_excludes_valid_public_midnight_at_hour_24() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "datetime(6)".into();
    column.datum = Datum::Value(LogicalValue::LocalDatetime {
        year: 2024,
        month: 1,
        day: 1,
        hour: 24,
        minute: 0,
        second: 0,
        microsecond: 0,
    });
    definition.columns[0].native_type = "datetime(6)".into();
    definition.columns[0].logical_type = Some(LogicalType::LocalDatetime {
        fractional_precision: 6,
    });
    definition.columns[0].value_domain = Some(V04ValueDomain::LocalDatetimeYears1000To9999);
    definition = definition.seal();
    let validated = validate(raw).unwrap();
    assert!(
        V04Transaction::new(
            validated,
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_err()
    );
}

#[test]
fn v04_extended_instant_domain_checks_the_full_timestamp_range() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "timestamptz".into();
    column.datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "9224318015999".into(),
        nanoseconds: 999_999_000,
    });
    definition.columns[0].native_type = "timestamptz".into();
    definition.columns[0].logical_type = Some(LogicalType::Instant {
        fractional_precision: 6,
    });
    definition.columns[0].value_domain =
        Some(V04ValueDomain::InstantYearsMinus4713To294276OrInfinity);
    definition = definition.seal();
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "-210866803200".into(),
        nanoseconds: 0,
    });
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_ok()
    );
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "9224318015999".into(),
        nanoseconds: 999_999_000,
    });
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_ok()
    );
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "-210866803201".into(),
        nanoseconds: 0,
    });
    assert!(
        V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        )
        .is_err()
    );
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "9224318016000".into(),
        nanoseconds: 0,
    });
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_err()
    );
}

#[test]
fn v04_mysql_timestamp_domain_checks_its_exact_instant_range() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let column = &mut raw.changes[0].after.as_mut().unwrap()[0];
    column.native_type = "timestamp(6)".into();
    column.datum = Datum::Value(LogicalValue::Instant {
        unix_seconds: "1".into(),
        nanoseconds: 0,
    });
    definition.columns[0].native_type = "timestamp(6)".into();
    definition.columns[0].logical_type = Some(LogicalType::Instant {
        fractional_precision: 6,
    });
    definition.columns[0].value_domain = Some(V04ValueDomain::MySqlTimestamp1970To2038);
    definition = definition.seal();

    for (seconds, nanoseconds) in [("1", 0), ("2147483647", 999_999_000)] {
        raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
            unix_seconds: seconds.into(),
            nanoseconds,
        });
        let result = V04Transaction::new(
            validate(raw.clone()).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint.clone()],
        );
        assert!(
            result.is_ok(),
            "{seconds}.{nanoseconds} is inside the MySQL TIMESTAMP range: {:?}",
            result.err()
        );
    }

    for (seconds, nanoseconds) in [("0", 999_999_000), ("2147483648", 0)] {
        raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Instant {
            unix_seconds: seconds.into(),
            nanoseconds,
        });
        assert!(
            V04Transaction::new(
                validate(raw.clone()).unwrap(),
                vec![definition.clone()],
                vec![definition.fingerprint.clone()],
            )
            .is_err(),
            "{seconds}.{nanoseconds} is outside the MySQL TIMESTAMP range"
        );
    }

    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::InvalidTemporal {
        kind: "mysql.timestamp".into(),
        raw: "0000-00-00 00:00:00".into(),
    });
    assert!(
        V04Transaction::new(
            validate(raw).unwrap(),
            vec![definition.clone()],
            vec![definition.fingerprint],
        )
        .is_ok(),
        "zero timestamps remain explicit invalid temporal values"
    );
}

#[test]
fn v04_definition_precedes_row_and_replays_from_json() {
    let (transaction, definition) = fixture();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )
    .unwrap();
    let lines = json_v04(&batch).unwrap();
    let values: Vec<serde_json::Value> = lines
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(values.len(), 4);
    assert_eq!(values[0]["payload"]["type"], "transaction_begin");
    assert_eq!(values[1]["payload"]["type"], "table_definition");
    assert_eq!(
        values[2]["payload"]["definition_fingerprint"],
        definition.fingerprint
    );
    assert_eq!(values[3]["payload"]["type"], "transaction_commit");
    let mut reader = V04JsonReader::new(Cursor::new(lines));
    let replay = reader.next_transaction().unwrap().unwrap();
    assert_eq!(replay.transaction().transaction().id, "source-1:42");
    assert_eq!(replay.definitions()[0].fingerprint, definition.fingerprint);
    assert!(reader.next_transaction().unwrap().is_none());
}

#[test]
fn v04_unique_membership_is_fingerprinted_and_legacy_definitions_remain_readable() {
    let (_, mut definition) = fixture();
    definition.columns[0].unique_constraint_member = None;
    definition = definition.seal();

    let mut legacy_json = serde_json::to_value(&definition).unwrap();
    legacy_json["columns"][0]
        .as_object_mut()
        .unwrap()
        .remove("unique_constraint_member");
    let legacy: V04TableDefinition = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(legacy.columns[0].unique_constraint_member, None);
    assert_eq!(legacy.clone().seal().fingerprint, definition.fingerprint);

    let mut changed = definition;
    changed.columns[0].unique_constraint_member = Some(false);
    assert_ne!(
        changed.seal().fingerprint,
        legacy.fingerprint,
        "catalog uniqueness changes must invalidate the definition fingerprint"
    );
}

#[test]
fn v04_rejects_missing_definition_without_guessing_from_row() {
    let (transaction, definition) = fixture();
    let result = V04Transaction::new(transaction, vec![], vec![definition.fingerprint]);
    assert!(result.is_err());
}

#[test]
fn v04_rejects_row_images_with_only_part_of_a_composite_primary_key() {
    let (transaction, mut definition) = fixture();
    let mut complete_transaction = transaction.transaction().clone();
    complete_transaction.changes[0]
        .after
        .as_mut()
        .unwrap()
        .push(ColumnDatum {
            ordinal: 1,
            name: "scope_id".into(),
            native_type: "bigint(20)".into(),
            primary_key_ordinal: Some(1),
            generated: false,
            collation: None,
            datum: Datum::Value(LogicalValue::Integer {
                signed: true,
                bits: 64,
                value: "9".into(),
            }),
        });
    definition.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "scope_id".into(),
        native_type: "bigint(20)".into(),
        logical_type: Some(LogicalType::integer(true, 64)),
        primary_key_ordinal: Some(1),
        unique_constraint_member: Some(true),
        unique_singleton_full_value: None,
        nullable: false,
        generated: false,
        source_type_identity: Some("mysql.opaque".into()),
        collation: None,
    });
    definition = definition.seal();
    let complete = validate(complete_transaction.clone()).unwrap();
    assert!(
        V04Transaction::new(
            complete,
            vec![definition.clone()],
            vec![definition.fingerprint.clone()]
        )
        .is_ok()
    );

    complete_transaction.changes[0]
        .after
        .as_mut()
        .unwrap()
        .pop();
    let partial = validate(complete_transaction).unwrap();
    assert!(
        V04Transaction::new(
            partial,
            vec![definition.clone()],
            vec![definition.fingerprint.clone()]
        )
        .is_err()
    );
}

#[test]
fn v04_rejects_tampered_definition() {
    let (transaction, mut definition) = fixture();
    definition.columns[0].native_type = "text".into();
    let result = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    );
    assert!(result.is_err());
}

#[test]
fn v04_reader_rejects_a_row_with_unknown_definition_fingerprint() {
    let (transaction, definition) = fixture();
    let batch = V04Transaction::new(
        transaction,
        vec![definition.clone()],
        vec![definition.fingerprint],
    )
    .unwrap();
    let mut lines = json_v04(&batch)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut row: serde_json::Value = serde_json::from_str(&lines[2]).unwrap();
    row["payload"]["definition_fingerprint"] = "not-a-known-definition".into();
    lines[2] = row.to_string();
    let mut reader = V04JsonReader::new(Cursor::new(format!("{}\n", lines.join("\n"))));
    assert!(reader.next_transaction().is_err());
    assert!(
        reader.next_transaction().is_err(),
        "failed reader cannot resume by guessing"
    );
}

#[test]
fn v04_rejects_a_value_that_does_not_match_its_definition() {
    let (transaction, definition) = fixture();
    let mut raw = transaction.transaction().clone();
    raw.changes[0].after.as_mut().unwrap()[0].datum = Datum::Value(LogicalValue::Text {
        charset: "utf8mb4".into(),
        bytes_base64url: "aGk".into(),
        text: Some("hi".into()),
    });
    let raw = validate(raw).unwrap();
    assert!(
        V04Transaction::new(raw, vec![definition.clone()], vec![definition.fingerprint]).is_err()
    );
}

#[test]
fn v04_replays_a_source_representation_without_claiming_a_logical_value() {
    let (transaction, mut definition) = fixture();
    let mut raw = transaction.transaction().clone();
    let digest = format!("sha256:{}", "a".repeat(64));
    let envelope = SourceRepresentationEnvelope::new(
        SourceRepresentationContext {
            connector: ConnectorIdentity::new("mysql", "5.7"),
            server_build: ServerBuildIdentity::new("mysql", "oracle", "5.7.44", "5.7.44"),
            source_type_identity: "mysql.opaque".into(),
            source_type_definition_digest: digest.clone(),
            protocol: "mysql.binlog.v1".into(),
            format: SourceRepresentationFormat::Binary,
            type_metadata: BTreeMap::new(),
            source_cursor: raw.changes[0].source_cursor.clone(),
        },
        "binary",
        &[0, 255, 1],
    );
    raw.changes[0].after.as_mut().unwrap().push(ColumnDatum {
        ordinal: 1,
        name: "opaque_value".into(),
        native_type: "opaque".into(),
        primary_key_ordinal: None,
        generated: false,
        collation: None,
        datum: Datum::SourceRepresentationEnvelope(envelope.clone()),
    });
    definition.columns.push(V04ColumnDefinition {
        ordinal: 1,
        value_domain: None,
        name: "opaque_value".into(),
        native_type: "opaque".into(),
        logical_type: Some(LogicalType::Raw {
            codec_identity: "mysql57.raw.v1".into(),
            native_type: "opaque".into(),
            source_definition_digest: digest,
            encoding: "binary".into(),
        }),
        primary_key_ordinal: None,
        unique_constraint_member: Some(false),
        unique_singleton_full_value: None,
        nullable: true,
        generated: false,
        source_type_identity: Some("mysql.opaque".into()),
        collation: None,
    });
    let definition = definition.seal();
    let transaction = validate(raw).unwrap();
    let batch = V04Transaction::new(
        transaction.clone(),
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )
    .unwrap();
    let mut reader = V04JsonReader::new(Cursor::new(json_v04(&batch).unwrap()));
    let replayed = reader.next_transaction().unwrap().unwrap();
    assert_eq!(
        replayed.transaction().transaction().changes[0]
            .after
            .as_ref()
            .unwrap()[1]
            .datum,
        Datum::SourceRepresentationEnvelope(envelope),
    );

    let mut mismatched_identity = transaction.transaction().clone();
    let datum = &mut mismatched_identity.changes[0].after.as_mut().unwrap()[1].datum;
    let Datum::SourceRepresentationEnvelope(current) = datum else {
        unreachable!("fixture contains a source representation envelope")
    };
    let mut context = current.context.clone();
    context.source_type_identity = "mysql.another_opaque_type".into();
    *datum = Datum::SourceRepresentationEnvelope(SourceRepresentationEnvelope::new(
        context,
        current.encoding.clone(),
        &current.raw_bytes().unwrap(),
    ));
    let mismatched_identity = validate(mismatched_identity).unwrap();
    assert!(
        V04Transaction::new(
            mismatched_identity,
            vec![definition.clone()],
            vec![definition.fingerprint.clone()]
        )
        .is_err(),
        "the raw envelope identity must match its immutable column definition"
    );

    let mut missing_identity = definition.clone();
    missing_identity.columns[1].source_type_identity = None;
    let missing_identity = missing_identity.seal();
    assert!(
        V04Transaction::new(
            transaction.clone(),
            vec![missing_identity.clone()],
            vec![missing_identity.fingerprint.clone()]
        )
        .is_err(),
        "raw definitions must declare the source type identity bound by their envelopes"
    );

    let mut wrong = definition;
    if let Some(LogicalType::Raw {
        source_definition_digest,
        ..
    }) = &mut wrong.columns[1].logical_type
    {
        *source_definition_digest = format!("sha256:{}", "b".repeat(64));
    }
    let wrong = wrong.seal();
    assert!(
        V04Transaction::new(transaction, vec![wrong.clone()], vec![wrong.fingerprint]).is_err()
    );
}
