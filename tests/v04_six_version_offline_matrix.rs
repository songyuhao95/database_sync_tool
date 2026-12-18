use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    ColumnDatum, ConversionFieldOutcome, ConversionRepresentationClass, Datum, LogicalType,
    LogicalValue, Operation, V04JsonReader, V04SinkAdapter as _, V04TableDefinition,
    V04TargetTableProbeSet, V04Transaction,
};
use flate2::read::GzDecoder;
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    error::Error,
    fs,
    io::{self, Cursor, Read},
    path::PathBuf,
};

#[path = "support/v04_spatial_fixture.rs"]
mod v04_spatial_fixture;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const SOURCES: [(&str, &str, &str, usize); 6] = [
    (
        "mysql_5_7",
        include_str!("fixtures/v04-source-transactions/mysql_5_7_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/mysql_5_7.json"),
        62,
    ),
    (
        "mysql_8_0",
        include_str!("fixtures/v04-source-transactions/mysql_8_0_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/mysql_8_0.json"),
        62,
    ),
    (
        "mysql_8_4",
        include_str!("fixtures/v04-source-transactions/mysql_8_4_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/mysql_8_4.json"),
        62,
    ),
    (
        "postgresql_15",
        include_str!("fixtures/v04-source-transactions/postgresql_15_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/postgresql_15.json"),
        154,
    ),
    (
        "postgresql_16",
        include_str!("fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/postgresql_16.json"),
        154,
    ),
    (
        "postgresql_17",
        include_str!("fixtures/v04-source-transactions/postgresql_17_all_types_dml_v04.jsonl"),
        include_str!("fixtures/v04-source-definitions/postgresql_17.json"),
        154,
    ),
];
const SINKS: [&str; 6] = [
    "mysql_5_7",
    "mysql_8_0",
    "mysql_8_4",
    "postgresql_15",
    "postgresql_16",
    "postgresql_17",
];

fn captured_transactions(
    encoded: &str,
    expected_columns: usize,
) -> TestResult<Vec<V04Transaction>> {
    let mut reader = V04JsonReader::new(Cursor::new(encoded));
    let mut transactions = Vec::new();
    while let Some(batch) = reader.next_transaction()? {
        let [definition] = batch.definitions() else {
            return Err(io::Error::other("source capture has multiple table definitions").into());
        };
        definition.verify()?;
        assert_eq!(definition.columns.len(), expected_columns);
        assert_eq!(batch.row_definitions(), &[definition.fingerprint.clone()]);
        transactions.push(batch);
    }
    assert_eq!(
        transactions.len(),
        3,
        "source corpus must contain three DML transactions"
    );
    for (batch, operation) in
        transactions
            .iter()
            .zip([Operation::Insert, Operation::Update, Operation::Delete])
    {
        let [change] = batch.transaction().transaction().changes.as_slice() else {
            return Err(io::Error::other("source transaction is not one row change").into());
        };
        assert_eq!(change.operation, operation);
    }
    Ok(transactions)
}

fn target_probe_sets() -> TestResult<BTreeMap<String, V04TargetTableProbeSet>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/v04-target-probes/all_target_probe_sets.json.gz");
    let mut decoded = Vec::new();
    GzDecoder::new(fs::File::open(path)?).read_to_end(&mut decoded)?;
    let probes: BTreeMap<String, V04TargetTableProbeSet> = serde_json::from_slice(&decoded)?;
    assert_eq!(
        probes.len(),
        36,
        "need one captured probe set per Source×Sink direction"
    );
    for target in probes.values() {
        assert!(
            target
                .probes
                .iter()
                .all(|probe| probe.verify_digest() && probe.is_qualified())
        );
    }
    Ok(probes)
}

#[test]
fn postgresql15_numeric_and_boolean_recommendations_cover_six_source_definitions() -> TestResult {
    let probes = target_probe_sets()?;
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, _, encoded_definition, _) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        definition.verify()?;
        let target = probes
            .get(&format!("{source_id}__postgresql_15"))
            .ok_or_else(|| {
                io::Error::other(format!("missing PostgreSQL 15 probe for {source_id}"))
            })?;
        let mut checked = 0;
        for column in &definition.columns {
            if !matches!(
                column.logical_type,
                Some(
                    LogicalType::Boolean
                        | LogicalType::Integer { .. }
                        | LogicalType::Decimal { .. }
                        | LogicalType::DecimalUnbounded
                        | LogicalType::Float { .. }
                )
            ) {
                continue;
            }
            let recommendation = sink.recommend_v04_column(&definition, &column.name)?;
            assert_eq!(
                recommendation.representation, "NATIVE",
                "{source_id}.{}",
                column.name
            );
            let probe = target
                .probes
                .iter()
                .find(|probe| probe.column == column.name)
                .ok_or_else(|| {
                    io::Error::other(format!("missing target column {}", column.name))
                })?;
            sink.qualify_v04_column(&recommendation, probe)
                .map_err(|error| {
                    io::Error::other(format!("{source_id}.{}: {error}", column.name))
                })?;
            checked += 1;
        }
        assert!(
            checked >= 4,
            "{source_id} has no useful numeric/Boolean coverage"
        );
    }
    Ok(())
}

#[test]
fn postgresql15_uuid_text_binary_and_bit_recommendations_cover_six_source_definitions() -> TestResult
{
    let probes = target_probe_sets()?;
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, _, encoded_definition, _) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        definition.verify()?;
        let target = probes
            .get(&format!("{source_id}__postgresql_15"))
            .ok_or_else(|| {
                io::Error::other(format!("missing PostgreSQL 15 probe for {source_id}"))
            })?;
        let mut checked = 0;
        for column in &definition.columns {
            if !matches!(
                column.logical_type,
                Some(
                    LogicalType::Uuid
                        | LogicalType::Text { .. }
                        | LogicalType::Binary { .. }
                        | LogicalType::BitString { .. }
                        | LogicalType::VariableBitString { .. }
                )
            ) {
                continue;
            }
            let recommendation = sink
                .recommend_v04_column(&definition, &column.name)
                .map_err(|error| {
                    io::Error::other(format!("{source_id}.{}: {error}", column.name))
                })?;
            let probe = target
                .probes
                .iter()
                .find(|probe| probe.column == column.name)
                .ok_or_else(|| {
                    io::Error::other(format!("missing target column {}", column.name))
                })?;
            sink.qualify_v04_column(&recommendation, probe)
                .map_err(|error| {
                    io::Error::other(format!("{source_id}.{}: {error}", column.name))
                })?;
            checked += 1;
        }
        assert!(
            checked >= 10,
            "{source_id} has too few UUID/text/binary/bit declarations"
        );
    }
    Ok(())
}

#[test]
fn postgresql15_enum_set_json_xml_values_cover_six_source_events() -> TestResult {
    let probes = target_probe_sets()?;
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, encoded, encoded_definition, expected_columns) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        definition.verify()?;
        let batches = captured_transactions(encoded, expected_columns)?;
        let inserted = batches[0].transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("canonical INSERT lacks its after image")?;
        let target = probes
            .get(&format!("{source_id}__postgresql_15"))
            .ok_or_else(|| {
                io::Error::other(format!("missing PostgreSQL 15 probe for {source_id}"))
            })?;
        let mut checked = 0;
        let mut observed = BTreeSet::new();
        for column in &definition.columns {
            if !matches!(
                column.logical_type,
                Some(
                    LogicalType::Enum { .. }
                        | LogicalType::Set { .. }
                        | LogicalType::Json { .. }
                        | LogicalType::Xml
                )
            ) {
                continue;
            }
            let recommendation = sink
                .recommend_v04_column(&definition, &column.name)
                .map_err(|error| {
                    io::Error::other(format!("{source_id}.{}: {error}", column.name))
                })?;
            let probe = target
                .probes
                .iter()
                .find(|probe| probe.column == column.name)
                .ok_or_else(|| {
                    io::Error::other(format!("missing target column {}", column.name))
                })?;
            sink.qualify_v04_column(&recommendation, probe)
                .map_err(|error| {
                    io::Error::other(format!("{source_id}.{}: {error}", column.name))
                })?;
            let datum = inserted
                .iter()
                .find(|datum| datum.name == column.name)
                .ok_or("canonical INSERT omits a document value")?;
            assert!(
                matches!(
                    datum.datum,
                    Datum::Value(
                        LogicalValue::Enum { .. }
                            | LogicalValue::Set { .. }
                            | LogicalValue::Json { .. }
                            | LogicalValue::Xml { .. }
                    )
                ),
                "{source_id}.{} is not a semantic domain value",
                column.name
            );
            if let Datum::Value(LogicalValue::Xml {
                bytes_base64url,
                text: Some(text),
            }) = &datum.datum
            {
                assert_eq!(URL_SAFE_NO_PAD.decode(bytes_base64url)?, text.as_bytes());
            }
            observed.insert(column.name.as_str());
            if matches!(column.logical_type, Some(LogicalType::Xml)) {
                assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            }
            if column.native_type == "json" {
                assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
            }
            checked += 1;
        }
        let mut target_for_batch = target.clone();
        target_for_batch.binding.source_definition_fingerprint =
            batches[0].definitions()[0].fingerprint.clone();
        let plan =
            sink.plan_v04_for_targets(&batches[0], std::slice::from_ref(&target_for_batch))?;
        let fields = &plan
            .v04_outcome_summary()
            .ok_or("canonical document plan lacks an outcome summary")?
            .fields;
        let mut parameters = plan.parameters().flatten();
        for datum in inserted {
            if matches!(datum.datum, Datum::Null) {
                continue;
            }
            let parameter = parameters
                .next()
                .ok_or("canonical document plan lacks a bound parameter")?;
            if !observed.contains(datum.name.as_str()) {
                continue;
            }
            let field = field_for(fields, &datum.name);
            match (&datum.datum, field.representation) {
                (
                    Datum::Value(LogicalValue::Json { .. }),
                    ConversionRepresentationClass::Native,
                ) => {
                    assert!(
                        matches!(parameter, postgresql_15::Parameter::Json(_)),
                        "{source_id}.{} normalized JSON was not bound natively",
                        datum.name
                    );
                }
                (Datum::Value(value), ConversionRepresentationClass::LogicalCarrier) => {
                    assert_eq!(
                        parameter,
                        &postgresql_15::Parameter::Text(serde_json::to_string(value)?),
                        "{source_id}.{} carrier changed the source LogicalValue",
                        datum.name
                    );
                }
                _ => panic!(
                    "{source_id}.{} used the wrong document representation",
                    datum.name
                ),
            }
        }
        assert!(
            checked >= 3,
            "{source_id} has too few enum/set/JSON/XML declarations"
        );
    }
    Ok(())
}

#[test]
fn postgresql15_xml_content_preserves_a_non_document_fragment() -> TestResult {
    let (_, encoded, _, expected_columns) = SOURCES[4];
    let batches = captured_transactions(encoded, expected_columns)?;
    let original = &batches[0];
    let mut transaction = original.transaction().transaction().clone();
    let content = "<left/><right/>";
    let xml = transaction.changes[0]
        .after
        .as_mut()
        .ok_or("canonical INSERT lacks an after image")?
        .iter_mut()
        .find(|column| column.name == "xml_value")
        .ok_or("canonical PostgreSQL fixture omits XML")?;
    xml.datum = Datum::Value(LogicalValue::Xml {
        bytes_base64url: URL_SAFE_NO_PAD.encode(content.as_bytes()),
        text: Some(content.into()),
    });
    let modified = V04Transaction::new(
        change_event::validate(transaction).map_err(io::Error::other)?,
        original.definitions().to_vec(),
        original.row_definitions().to_vec(),
    )?;
    let mut target = target_probe_sets()?
        .remove("postgresql_16__postgresql_15")
        .ok_or("missing PostgreSQL 16 to 15 target probes")?;
    target.binding.source_definition_fingerprint = modified.definitions()[0].fingerprint.clone();
    let plan = postgresql_15::SinkAdapter::new()
        .plan_v04_for_targets(&modified, std::slice::from_ref(&target))?;
    let field = field_for(
        &plan
            .v04_outcome_summary()
            .ok_or("XML content plan lacks outcome summary")?
            .fields,
        "xml_value",
    );
    assert_eq!(
        field.representation,
        ConversionRepresentationClass::LogicalCarrier
    );
    let xml_parameter = plan
        .parameters()
        .flatten()
        .zip(
            modified.transaction().transaction().changes[0]
                .after
                .as_ref()
                .ok_or("missing XML content image")?
                .iter()
                .filter(|column| !matches!(column.datum, Datum::Null)),
        )
        .find(|(_, column)| column.name == "xml_value")
        .map(|(parameter, _)| parameter)
        .ok_or("XML content parameter was not bound")?;
    assert_eq!(
        xml_parameter,
        &postgresql_15::Parameter::Text(serde_json::to_string(&LogicalValue::Xml {
            bytes_base64url: URL_SAFE_NO_PAD.encode(content.as_bytes()),
            text: Some(content.into()),
        })?)
    );
    Ok(())
}

#[test]
fn postgresql15_temporal_plans_preserve_values_from_six_source_events() -> TestResult {
    use postgresql_15::Parameter;

    let probes = target_probe_sets()?;
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, encoded, encoded_definition, expected_columns) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        definition.verify()?;
        let batch = captured_transactions(encoded, expected_columns)?
            .into_iter()
            .next()
            .ok_or("canonical source has no temporal INSERT")?;
        let temporal_columns = definition
            .columns
            .iter()
            .filter(|column| {
                matches!(
                    column.logical_type,
                    Some(
                        LogicalType::Date
                            | LogicalType::LocalTime { .. }
                            | LogicalType::OffsetTime { .. }
                            | LogicalType::LocalDatetime { .. }
                            | LogicalType::Instant { .. }
                            | LogicalType::Duration { .. }
                            | LogicalType::CalendarInterval { .. }
                    )
                )
            })
            .map(|column| column.name.clone())
            .collect::<BTreeSet<_>>();
        assert!(
            !temporal_columns.is_empty(),
            "{source_id} canonical definition has no temporal columns"
        );
        let mut selected = temporal_columns.clone();
        selected.extend(
            definition
                .columns
                .iter()
                .filter(|column| column.primary_key_ordinal.is_some())
                .map(|column| column.name.clone()),
        );
        let captured_definition = &batch.definitions()[0];
        let route = BTreeMap::from([(
            (
                captured_definition.schema.clone(),
                captured_definition.table.clone(),
            ),
            selected.clone(),
        )]);
        let projected = batch.project_for_route(&route)?.ok_or_else(|| {
            io::Error::other(format!(
                "{source_id} temporal INSERT was filtered using {}.{}",
                definition.schema, definition.table
            ))
        })?;
        let mut target = probes
            .get(&format!("{source_id}__postgresql_15"))
            .ok_or_else(|| {
                io::Error::other(format!("missing PostgreSQL 15 probes for {source_id}"))
            })?
            .clone();
        target
            .probes
            .retain(|probe| selected.contains(&probe.column));
        target.binding.source_definition_fingerprint =
            projected.definitions()[0].fingerprint.clone();
        for column in &temporal_columns {
            let recommendation = sink.recommend_v04_column(&definition, column)?;
            let probe = target
                .probes
                .iter()
                .find(|probe| probe.column == *column)
                .ok_or_else(|| {
                    io::Error::other(format!("{source_id}.{column} has no target probe"))
                })?;
            sink.qualify_v04_column(&recommendation, probe)
                .map_err(|error| io::Error::other(format!("{source_id}.{column}: {error}")))?;
        }
        let plan = sink
            .plan_v04_for_targets(&projected, &[target])
            .map_err(|error| io::Error::other(format!("{source_id} temporal DML plan: {error}")))?;
        let fields = &plan
            .v04_outcome_summary()
            .ok_or("temporal plan has no conversion outcome summary")?
            .fields;
        let image = projected.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("canonical temporal INSERT has no after image")?;
        let mut parameters = plan.parameters().flatten();
        let mut verified = 0;
        for datum in image {
            if matches!(datum.datum, Datum::Null) {
                continue;
            }
            let parameter = parameters
                .next()
                .ok_or("temporal INSERT has too few bound parameters")?;
            if !temporal_columns.contains(&datum.name) {
                continue;
            }
            let field = field_for(fields, &datum.name);
            match (&datum.datum, field.representation) {
                (Datum::Value(value), ConversionRepresentationClass::Native) => {
                    let expected_variant_matches = matches!(
                        (value, parameter),
                        (LogicalValue::Date { .. }, Parameter::Date(_))
                            | (LogicalValue::LocalTime { .. }, Parameter::Time(_))
                            | (
                                LogicalValue::OffsetTime { .. },
                                Parameter::TimeWithTimeZone(_)
                            )
                            | (LogicalValue::LocalDatetime { .. }, Parameter::Timestamp(_))
                            | (LogicalValue::Instant { .. }, Parameter::Timestamptz(_))
                            | (LogicalValue::Duration { .. }, Parameter::Interval(_))
                            | (
                                LogicalValue::CalendarInterval { .. },
                                Parameter::Interval(_)
                            )
                            | (LogicalValue::TemporalInfinity { .. }, _)
                    );
                    assert!(
                        expected_variant_matches,
                        "{source_id}.{} has the wrong native temporal binding: {parameter:?}",
                        datum.name
                    );
                    assert!(
                        !matches!(value, LogicalValue::InvalidTemporal { .. }),
                        "{source_id}.{} silently mapped an invalid temporal value natively",
                        datum.name
                    );
                    assert_native_postgresql_parameter(&datum.name, value, parameter)?;
                    verified += 1;
                }
                (Datum::Value(value), ConversionRepresentationClass::LogicalCarrier) => {
                    assert_eq!(
                        parameter,
                        &Parameter::Text(serde_json::to_string(value)?),
                        "{source_id}.{} carrier changed the temporal LogicalValue",
                        datum.name
                    );
                    verified += 1;
                }
                (
                    Datum::SourceRepresentationEnvelope(envelope),
                    ConversionRepresentationClass::SourceRepresentationCarrier,
                ) => {
                    assert_eq!(
                        parameter,
                        &Parameter::Binary(serde_json::to_vec(envelope)?),
                        "{source_id}.{} source carrier changed the temporal envelope",
                        datum.name
                    );
                    verified += 1;
                }
                _ => panic!(
                    "{source_id}.{} used an incompatible temporal representation",
                    datum.name
                ),
            }
        }
        assert!(
            verified > 0,
            "{source_id} had no value-level temporal binding checks"
        );
    }
    Ok(())
}

#[test]
fn postgresql15_network_recommendations_and_values_preserve_prefixes() -> TestResult {
    use postgresql_15::Parameter;

    let probes = target_probe_sets()?;
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, encoded, encoded_definition, expected_columns) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        let network = definition
            .columns
            .iter()
            .filter(|column| matches!(column.logical_type, Some(LogicalType::Network { .. })))
            .map(|column| column.name.clone())
            .collect::<BTreeSet<_>>();
        if source_id.starts_with("mysql") {
            assert!(
                network.is_empty(),
                "{source_id} unexpectedly declares network"
            );
            continue;
        }
        assert_eq!(network.len(), 4, "{source_id}");
        let mut selected = network.clone();
        selected.insert("id".into());
        let batch = captured_transactions(encoded, expected_columns)?
            .into_iter()
            .next()
            .ok_or("missing canonical network INSERT")?;
        let captured_definition = &batch.definitions()[0];
        let route = BTreeMap::from([(
            (
                captured_definition.schema.clone(),
                captured_definition.table.clone(),
            ),
            selected.clone(),
        )]);
        let projected = batch
            .project_for_route(&route)?
            .ok_or("network INSERT filtered")?;
        let mut target = probes
            .get(&format!("{source_id}__postgresql_15"))
            .ok_or("missing PostgreSQL 15 target probe set")?
            .clone();
        target
            .probes
            .retain(|probe| selected.contains(&probe.column));
        target.binding.source_definition_fingerprint =
            projected.definitions()[0].fingerprint.clone();
        for (column, native, oid) in [
            ("cidr_value", "cidr", 650),
            ("inet_value", "inet", 869),
            ("macaddr_value", "macaddr", 829),
            ("macaddr8_value", "macaddr8", 774),
        ] {
            let recommended = sink.recommend_v04_column(&definition, column)?;
            assert_eq!(recommended.native_type, native, "{source_id}.{column}");
            assert_eq!(recommended.expected_type_oid, oid, "{source_id}.{column}");
            assert_eq!(recommended.representation, "NATIVE", "{source_id}.{column}");
            let probe = target
                .probes
                .iter_mut()
                .find(|probe| probe.column == column)
                .ok_or("missing network target probe")?;
            assert_eq!(probe.column_metadata.native_type, native);
            assert_eq!(probe.column_metadata.type_oid, Some(oid));
            let mut mismatched = probe.clone();
            mismatched.column_metadata.native_type = "text".into();
            mismatched.column_metadata.type_oid = Some(25);
            mismatched.refresh_digest();
            assert!(
                sink.qualify_v04_column(&recommended, &mismatched).is_err(),
                "text column must block native network"
            );
            if column == "inet_value" {
                let mut missing_input = probe.clone();
                missing_input
                    .capabilities
                    .push(change_event::CapabilityProbeEntry::new(
                        "postgis.input.st_geomfromwkb.bytea_int4",
                        change_event::CapabilityProbeStatus::Missing,
                    ));
                missing_input.refresh_digest();
                let error = sink
                    .qualify_v04_column(&recommended, &missing_input)
                    .expect_err("a missing input capability must block qualification");
                assert!(
                    error
                        .to_string()
                        .contains("postgis.input.st_geomfromwkb.bytea_int4"),
                    "{error}"
                );
            }
            sink.qualify_v04_column(&recommended, probe)?;
        }
        let plan = sink.plan_v04_for_targets(&projected, &[target])?;
        let summary = plan
            .v04_outcome_summary()
            .ok_or("missing network outcome")?;
        assert!(network.iter().all(|column| {
            field_for(&summary.fields, column).representation
                == ConversionRepresentationClass::Native
        }));
        let image = projected.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("network INSERT has no after image")?;
        let parameters = plan.parameters().flatten().collect::<Vec<_>>();
        for (column, expected) in [
            ("cidr_value", "192.0.2.0/24"),
            ("inet_value", "2001:db8::1/64"),
            ("macaddr_value", "08:00:2b:01:02:03"),
            ("macaddr8_value", "08:00:2b:01:02:03:04:05"),
        ] {
            let index = image
                .iter()
                .filter(|datum| !matches!(datum.datum, Datum::Null))
                .position(|datum| datum.name == column)
                .ok_or("missing network datum")?;
            assert_eq!(
                parameters[index],
                &Parameter::Structured(expected.into()),
                "{source_id}.{column}"
            );
        }
    }
    Ok(())
}

#[test]
fn postgresql15_spatial_recommendations_keep_six_source_payloads_classified() -> TestResult {
    let sink = postgresql_15::SinkAdapter::new();
    for (source_id, encoded, encoded_definition, expected_columns) in SOURCES {
        let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
        let batch = captured_transactions(encoded, expected_columns)?
            .into_iter()
            .next()
            .ok_or("missing canonical spatial INSERT")?;
        let image = batch.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("spatial INSERT has no after image")?;
        if source_id.starts_with("mysql") {
            let spatial = definition
                .columns
                .iter()
                .filter(|column| matches!(column.logical_type, Some(LogicalType::Spatial { .. })))
                .collect::<Vec<_>>();
            assert_eq!(spatial.len(), 8, "{source_id}");
            for column in spatial {
                let recommendation = sink.recommend_v04_column(&definition, &column.name)?;
                if column.name != "geometry_value" {
                    assert_eq!(recommendation.native_type, "geometry", "{source_id}");
                    assert_eq!(recommendation.representation, "NATIVE", "{source_id}");
                } else {
                    assert_eq!(recommendation.native_type, "text", "{source_id}");
                    assert_eq!(
                        recommendation.representation, "COMMON_VALUE_CARRIER",
                        "{source_id}"
                    );
                }
                let datum = image
                    .iter()
                    .find(|datum| datum.name == column.name)
                    .ok_or("spatial datum absent")?;
                let Datum::Value(LogicalValue::Spatial {
                    format,
                    dimensions,
                    srid,
                    bytes_base64url,
                    ..
                }) = &datum.datum
                else {
                    return Err(io::Error::other("spatial value was not decoded").into());
                };
                assert_eq!(*format, change_event::SpatialFormat::Wkb);
                assert_eq!(*dimensions, 2);
                assert_eq!(*srid, Some(0));
                assert!(!URL_SAFE_NO_PAD.decode(bytes_base64url)?.is_empty());
            }
        } else {
            for name in [
                "point_value",
                "line_value",
                "box_value",
                "path_value",
                "polygon_value",
                "circle_value",
            ] {
                let recommendation = sink.recommend_v04_column(&definition, name)?;
                assert_eq!(recommendation.native_type, "bytea", "{source_id}.{name}");
                assert_eq!(
                    recommendation.representation, "SOURCE_REPRESENTATION_CARRIER",
                    "{source_id}.{name}"
                );
                let datum = image
                    .iter()
                    .find(|datum| datum.name == name)
                    .ok_or("geometric datum absent")?;
                let Datum::SourceRepresentationEnvelope(envelope) = &datum.datum else {
                    return Err(io::Error::other("geometric source envelope absent").into());
                };
                envelope.validate()?;
            }
        }
    }
    Ok(())
}

#[test]
fn six_captured_spatial_fixtures_preserve_reference_dimensions_and_coordinates() -> TestResult {
    let sink = postgresql_15::SinkAdapter::new();
    for (source, captured) in [
        (
            "mysql",
            include_str!("fixtures/v04-spatial/mysql_5_7_spatial_v04.jsonl"),
        ),
        (
            "mysql",
            include_str!("fixtures/v04-spatial/mysql_8_0_spatial_v04.jsonl"),
        ),
        (
            "mysql",
            include_str!("fixtures/v04-spatial/mysql_8_4_spatial_v04.jsonl"),
        ),
        (
            "postgresql",
            include_str!("fixtures/v04-spatial/postgresql_15_spatial_v04.jsonl"),
        ),
        (
            "postgresql",
            include_str!("fixtures/v04-spatial/postgresql_16_spatial_v04.jsonl"),
        ),
        (
            "postgresql",
            include_str!("fixtures/v04-spatial/postgresql_17_spatial_v04.jsonl"),
        ),
    ] {
        let mut reader = V04JsonReader::new(Cursor::new(captured));
        let batch = reader
            .next_transaction()?
            .ok_or("missing spatial boundary INSERT")?;
        let definition = &batch.definitions()[0];
        assert_eq!(definition.source.kind, source);
        let image = batch.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("missing spatial boundary after image")?;
        let points: &[(&str, change_event::SpatialFormat, i32, &[f64])] = if source == "mysql" {
            &[(
                "shape",
                change_event::SpatialFormat::Wkb,
                3857,
                &[-20_037_508.0, 20_037_508.0],
            )]
        } else {
            &[
                (
                    "location",
                    change_event::SpatialFormat::Ewkb,
                    3857,
                    &[-20_037_508.0, 20_037_508.0, 5_000.0],
                ),
                (
                    "earth_location",
                    change_event::SpatialFormat::Ewkb,
                    4326,
                    &[-180.0, 90.0],
                ),
            ]
        };
        for (column, format, srid, coordinates) in points {
            let datum = image
                .iter()
                .find(|datum| datum.name == *column)
                .ok_or("missing spatial boundary datum")?;
            v04_spatial_fixture::assert_point(&datum.datum, *format, *srid, coordinates);
            let recommendation = sink.recommend_v04_column(definition, column)?;
            assert_eq!(recommendation.native_type, "text");
            assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
        }
    }
    Ok(())
}

#[test]
fn pg15_recursive_recommendations_preserve_six_source_fixture_semantics() -> TestResult {
    use change_event::{ConversionRepresentationClass, V04RecommendationAdapter as _};

    let sink = postgresql_15::SinkAdapter::new();
    for (source, captured, _, column_count) in SOURCES {
        let transactions = captured_transactions(captured, column_count)?;
        let insert = &transactions[0];
        let definition = &insert.definitions()[0];
        let image = insert.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("missing Source after image")?;
        if source.starts_with("mysql_") {
            // These Source versions provide a JSON document and a typed SET,
            // and none declares a PostgreSQL catalog-defined type.
            let json = image
                .iter()
                .find(|field| field.name == "json_value")
                .unwrap();
            assert!(matches!(
                json.datum,
                Datum::Value(LogicalValue::Json { .. })
            ));
            assert_eq!(
                sink.recommend_v04_type(definition, &json.name)?
                    .representation,
                ConversionRepresentationClass::LogicalCarrier,
                "{source}"
            );
            let set = image
                .iter()
                .find(|field| field.name == "set_value")
                .unwrap();
            assert!(
                matches!(&set.datum, Datum::Value(LogicalValue::Set { members }) if members == &["a", "c"])
            );
            assert_eq!(
                sink.recommend_v04_type(definition, &set.name)?
                    .representation,
                ConversionRepresentationClass::LogicalCarrier,
                "{source}"
            );
        } else {
            let range = image
                .iter()
                .find(|field| field.name == "int4range_value")
                .unwrap();
            let multirange = image
                .iter()
                .find(|field| field.name == "int4multirange_value")
                .unwrap();
            assert!(matches!(
                &range.datum,
                Datum::Value(LogicalValue::Range { .. })
            ));
            assert!(matches!(
                &multirange.datum,
                Datum::Value(LogicalValue::MultiRange { .. })
            ));
            for field in [range, multirange] {
                assert_eq!(
                    sink.recommend_v04_type(definition, &field.name)?
                        .representation,
                    ConversionRepresentationClass::LogicalCarrier,
                    "{source}.{}",
                    field.name
                );
            }
        }
    }

    // The PostgreSQL spatial captures also contain a real catalog-defined
    // composite, domain, array, range, multirange, hstore and an opaque value.
    for captured in [
        include_str!("fixtures/v04-spatial/postgresql_15_spatial_v04.jsonl"),
        include_str!("fixtures/v04-spatial/postgresql_16_spatial_v04.jsonl"),
        include_str!("fixtures/v04-spatial/postgresql_17_spatial_v04.jsonl"),
    ] {
        let insert = V04JsonReader::new(Cursor::new(captured))
            .next_transaction()?
            .ok_or("missing PostgreSQL recursive INSERT")?;
        let definition = &insert.definitions()[0];
        let image = insert.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("missing PostgreSQL recursive after image")?;
        let datum = |name| &image.iter().find(|field| field.name == name).unwrap().datum;
        assert!(matches!(datum("nullable_marker"), Datum::Null));
        assert!(matches!(
            datum("score"),
            Datum::Value(LogicalValue::Domain { .. })
        ));
        let Datum::Value(LogicalValue::Struct { fields }) = datum("person") else {
            return Err("captured composite is not structured".into());
        };
        let address = &fields
            .iter()
            .find(|field| field.name == "address")
            .unwrap()
            .value;
        assert!(
            matches!(address, LogicalValue::Struct { fields } if fields.iter().any(|field| field.name == "note" && field.value == LogicalValue::Null))
        );
        assert!(
            matches!(datum("people"), Datum::Value(LogicalValue::Array { elements }) if matches!(elements.first(), Some(LogicalValue::Struct { .. })) && elements.contains(&LogicalValue::Null))
        );
        assert!(matches!(datum("matrix"),
            Datum::Value(LogicalValue::ArrayWithMetadata { dimensions: 2, lower_bounds, dimension_lengths, elements })
                if lower_bounds == &[0, 2] && dimension_lengths == &[2, 2] && elements[1] == LogicalValue::Null));
        assert!(matches!(
            datum("span"),
            Datum::Value(LogicalValue::Range {
                lower_inclusive: true,
                upper_inclusive: false,
                ..
            })
        ));
        assert!(
            matches!(datum("spans"), Datum::Value(LogicalValue::MultiRange { ranges }) if ranges.len() == 2)
        );
        assert!(
            matches!(datum("attributes"), Datum::Value(LogicalValue::Map { entries }) if entries.iter().any(|entry| entry.value == LogicalValue::Null))
        );
        for name in [
            "score",
            "person",
            "people",
            "matrix",
            "span",
            "spans",
            "attributes",
        ] {
            let recommendation = sink.recommend_v04_type(definition, name)?;
            assert_eq!(recommendation.native_declaration, "text", "{name}");
            assert_eq!(
                recommendation.representation,
                ConversionRepresentationClass::LogicalCarrier,
                "{name}"
            );
        }

        let Datum::SourceRepresentationEnvelope(envelope) = datum("catalog_internal") else {
            return Err("missing PostgreSQL opaque representation".into());
        };
        let column = definition
            .columns
            .iter()
            .find(|column| column.name == "catalog_internal")
            .unwrap();
        let Some(LogicalType::Raw {
            source_definition_digest,
            encoding,
            ..
        }) = &column.logical_type
        else {
            return Err("opaque representation missing raw type definition".into());
        };
        assert_eq!(
            column.source_type_identity.as_ref(),
            Some(&envelope.context.source_type_identity)
        );
        assert_eq!(
            source_definition_digest,
            &envelope.context.source_type_definition_digest
        );
        assert_eq!(encoding, &envelope.encoding);
        assert_eq!(envelope.raw_bytes()?.len() as u64, envelope.payload_length);
        let recommendation = sink.recommend_v04_type(definition, &column.name)?;
        assert_eq!(recommendation.native_declaration, "bytea");
        assert_eq!(
            recommendation.representation,
            ConversionRepresentationClass::SourceRepresentationCarrier
        );
    }
    Ok(())
}

#[test]
fn pg15_recursive_carrier_assessment_blocks_missing_target_input() -> TestResult {
    use change_event::{
        CapabilityProbeEntry, CapabilityProbeStatus, V04RecommendationAdapter as _,
    };

    let (source, _, encoded_definition, _) = SOURCES[3];
    assert_eq!(source, "postgresql_15");
    let definition: V04TableDefinition = serde_json::from_str(encoded_definition)?;
    let targets = target_probe_sets()?;
    let probe = targets["postgresql_15__postgresql_15"]
        .probes
        .iter()
        .find(|probe| probe.column == "array_014")
        .ok_or("missing PostgreSQL integer array carrier probe")?;
    let sink = postgresql_15::SinkAdapter::new();
    assert!(
        sink.assess_v04_type(&definition, &probe.column, probe)?
            .qualified
    );

    let mut missing_input = probe.clone();
    let identity = "target_input:pg_catalog.text";
    missing_input.capabilities.push(CapabilityProbeEntry::new(
        identity,
        CapabilityProbeStatus::Missing,
    ));
    missing_input.refresh_digest();
    let assessment = sink.assess_v04_type(&definition, &probe.column, &missing_input)?;
    assert!(assessment.verify_digest());
    assert!(!assessment.qualified);
    assert_eq!(assessment.observed_native_type, "text");
    let reason = assessment
        .block_reason
        .ok_or("missing target input failure reason")?;
    assert!(
        reason.contains(identity) && reason.contains("install the required extension/type"),
        "{reason}"
    );
    Ok(())
}

#[test]
fn postgresql15_postgis_point_reports_missing_input_and_extension_prerequisites() -> TestResult {
    let definition: V04TableDefinition = serde_json::from_str(include_str!(
        "fixtures/v04-source-definitions/mysql_8_4.json"
    ))?;
    let sink = postgresql_15::SinkAdapter::new();
    let recommendation = sink.recommend_v04_column(&definition, "point_value")?;
    let target = target_probe_sets()?
        .remove("mysql_8_4__postgresql_15")
        .ok_or("missing MySQL 8.4 to PostgreSQL 15 probes")?;
    let probe = target
        .probes
        .into_iter()
        .find(|probe| probe.column == "point_value")
        .ok_or("missing PostGIS point probe")?;
    sink.qualify_v04_column(&recommendation, &probe)?;
    for identity in [
        "postgis.input.st_geomfromwkb.bytea_int4",
        "extension:postgis",
    ] {
        let mut unavailable = probe.clone();
        let entry = unavailable
            .capabilities
            .iter_mut()
            .chain(unavailable.extensions.iter_mut())
            .find(|entry| entry.identity == identity)
            .ok_or("missing PostGIS prerequisite evidence")?;
        entry.status = change_event::CapabilityProbeStatus::Missing;
        unavailable.refresh_digest();
        let failure = sink
            .qualify_v04_column(&recommendation, &unavailable)
            .expect_err("missing PostGIS capability must block");
        assert!(failure.to_string().contains(identity), "{failure}");
        assert!(
            failure
                .to_string()
                .contains("install the required extension/type"),
            "{failure}"
        );
    }
    Ok(())
}

#[test]
fn selected_columns_from_all_six_sources_plan_for_all_six_sinks() -> TestResult {
    let probes = target_probe_sets()?;
    for (source_id, encoded, _, expected_columns) in SOURCES {
        let batches = captured_transactions(encoded, expected_columns)?;
        let selected = BTreeSet::from([
            "id".to_owned(),
            if source_id.starts_with("mysql") {
                "tiny_signed".to_owned()
            } else {
                "boolean_value".to_owned()
            },
        ]);
        let definition = &batches[0].definitions()[0];
        let projection = BTreeMap::from([(
            (definition.schema.clone(), definition.table.clone()),
            selected.clone(),
        )]);
        for sink_id in SINKS {
            let route = format!("{source_id}__{sink_id}");
            let mut target = probes
                .get(&route)
                .ok_or_else(|| io::Error::other(format!("missing target probes for {route}")))?
                .clone();
            let unselected_probes = target.probes.clone();
            target
                .probes
                .retain(|probe| selected.contains(&probe.column));
            assert_eq!(
                target.probes.len(),
                selected.len(),
                "{route} selected probes"
            );
            let first_projected = batches[0].project_for_route(&projection)?.unwrap();
            assert!(
                first_projected
                    .validate_target_probe_columns(
                        &first_projected.definitions()[0],
                        &unselected_probes,
                    )
                    .is_err(),
                "{route} must reject probes for unselected fields"
            );
            let only_key = target
                .probes
                .iter()
                .filter(|probe| probe.column == "id")
                .cloned()
                .collect::<Vec<_>>();
            assert!(
                first_projected
                    .validate_target_probe_columns(&first_projected.definitions()[0], &only_key)
                    .is_err(),
                "{route} must reject a missing selected field probe"
            );
            let mut repeated = target.probes.clone();
            repeated.push(target.probes[0].clone());
            assert!(
                first_projected
                    .validate_target_probe_columns(&first_projected.definitions()[0], &repeated)
                    .is_err(),
                "{route} must reject a repeated field probe"
            );
            for batch in &batches {
                let projected = batch.project_for_route(&projection)?.unwrap();
                assert!(
                    projected
                        .validate_target_probe_columns(&projected.definitions()[0], &only_key)
                        .is_err(),
                    "{route} must probe selected fields even if the current row omits them"
                );
                target.binding.source_definition_fingerprint =
                    projected.definitions()[0].fingerprint.clone();
                assert_eq!(projected.definitions()[0].columns.len(), expected_columns);
                let plan = match sink_id {
                    "mysql_5_7" => mysql_5_7::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    "mysql_8_0" => mysql_8_0::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    "mysql_8_4" => mysql_8_4::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    "postgresql_15" => postgresql_15::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    "postgresql_16" => postgresql_16::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    "postgresql_17" => postgresql_17::SinkAdapter::new()
                        .plan_v04_for_targets(&projected, std::slice::from_ref(&target))
                        .map(|plan| plan.statements().count()),
                    _ => unreachable!(),
                }
                .map_err(|error| io::Error::other(format!("{route}: {error}")))?;
                assert_eq!(plan, 1, "{route} projected DML plan");
            }
        }
    }
    Ok(())
}

fn field_for<'a>(fields: &'a [ConversionFieldOutcome], column: &str) -> &'a ConversionFieldOutcome {
    fields
        .iter()
        .find(|field| field.column == column)
        .expect("every INSERT column has an outcome")
}

fn expected_decimal_fixture(column: &str, unscaled: &str, scale: i32) -> Option<&'static str> {
    let (source_unscaled, source_scale, target_text) = match column {
        "decimal_default" | "decimal_precision" => ("1234567890", 0, "1234567890"),
        "decimal_scaled" | "numeric_value" => (
            "12345678901234567890123456",
            6,
            "12345678901234567890.123456",
        ),
        "decimal_unsigned" => ("12345678912", 2, "123456789.12"),
        "numeric_alias" => ("123456789123", 3, "123456789.123"),
        "negative_scale_numeric" => ("123456800", 0, "123456800"),
        "decimal_max_precision" => (
            "99999999999999999999999999999999999999999999999999999999999999999",
            30,
            "99999999999999999999999999999999999.999999999999999999999999999999",
        ),
        _ => return None,
    };
    assert_eq!(unscaled, source_unscaled, "{column} source decimal changed");
    assert_eq!(scale, source_scale, "{column} source scale changed");
    Some(target_text)
}

#[derive(Default)]
struct ParameterChecks {
    exact: usize,
    remaining_native_columns: Vec<String>,
}

fn assert_native_mysql_parameter(
    column: &str,
    value: &LogicalValue,
    parameter: &mysql::Value,
) -> TestResult<bool> {
    use mysql::Value;
    match value {
        LogicalValue::Boolean { value } => assert_eq!(parameter, &Value::Int(i64::from(*value))),
        LogicalValue::Uuid { value } => {
            assert_eq!(parameter, &Value::Bytes(value.as_bytes().to_vec()))
        }
        LogicalValue::Integer {
            signed: true,
            value,
            ..
        } => assert_eq!(parameter, &Value::Int(value.parse()?)),
        LogicalValue::Integer {
            signed: false,
            value,
            ..
        } => assert_eq!(parameter, &Value::UInt(value.parse()?)),
        LogicalValue::Float {
            bits: 32,
            ieee754_hex,
        } => match parameter {
            Value::Float(actual) => {
                assert_eq!(actual.to_bits(), u32::from_str_radix(ieee754_hex, 16)?)
            }
            other => panic!("32-bit float was bound as {other:?}"),
        },
        LogicalValue::Float {
            bits: 64,
            ieee754_hex,
        } => match parameter {
            Value::Double(actual) => {
                assert_eq!(actual.to_bits(), u64::from_str_radix(ieee754_hex, 16)?)
            }
            other => panic!("64-bit float was bound as {other:?}"),
        },
        LogicalValue::Text {
            bytes_base64url, ..
        }
        | LogicalValue::Binary { bytes_base64url } => {
            assert_eq!(
                parameter,
                &Value::Bytes(URL_SAFE_NO_PAD.decode(bytes_base64url)?)
            );
        }
        LogicalValue::Decimal { unscaled, scale } => {
            let Some(expected) = expected_decimal_fixture(column, unscaled, *scale) else {
                return Ok(false);
            };
            assert_eq!(parameter, &Value::Bytes(expected.as_bytes().to_vec()));
        }
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } if column == "time_value" => {
            assert_eq!(
                (*negative, *hours, *minutes, *seconds, *microsecond),
                (false, 838, 59, 58, 999_999)
            );
            assert_eq!(parameter, &Value::Time(false, 34, 22, 59, 58, 999_999));
        }
        LogicalValue::Year { value } if column == "year_value" => {
            assert_eq!(*value, 2024);
            assert_eq!(parameter, &Value::UInt(2024));
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn assert_mysql_insert_parameters(
    parameters: &[mysql::Value],
    image: &[ColumnDatum],
    fields: &[ConversionFieldOutcome],
) -> TestResult<ParameterChecks> {
    assert_eq!(parameters.len(), image.len());
    let mut checks = ParameterChecks::default();
    for (column, parameter) in image.iter().zip(parameters) {
        let field = field_for(fields, &column.name);
        match (&column.datum, field.representation) {
            (Datum::Null, _) => {
                assert_eq!(parameter, &mysql::Value::NULL);
                checks.exact += 1;
            }
            (Datum::Value(value), ConversionRepresentationClass::LogicalCarrier) => {
                assert_eq!(parameter, &mysql::Value::Bytes(serde_json::to_vec(value)?));
                checks.exact += 1;
            }
            (
                Datum::SourceRepresentationEnvelope(envelope),
                ConversionRepresentationClass::SourceRepresentationCarrier,
            ) => {
                assert_eq!(
                    parameter,
                    &mysql::Value::Bytes(serde_json::to_vec(envelope)?)
                );
                checks.exact += 1;
            }
            (Datum::Value(value), ConversionRepresentationClass::Native) => {
                if assert_native_mysql_parameter(&column.name, value, parameter)? {
                    checks.exact += 1;
                } else {
                    checks.remaining_native_columns.push(column.name.clone());
                }
            }
            _ => {
                return Err(io::Error::other(format!(
                    "{} has an incompatible source datum and MySQL representation",
                    column.name
                ))
                .into());
            }
        }
    }
    Ok(checks)
}

fn assert_native_postgresql_parameter(
    column: &str,
    value: &LogicalValue,
    parameter: &postgresql_15::Parameter,
) -> TestResult<bool> {
    use postgresql_15::Parameter;
    match value {
        LogicalValue::Boolean { value } => assert_eq!(parameter, &Parameter::Boolean(*value)),
        LogicalValue::Uuid { value } => assert_eq!(parameter, &Parameter::Uuid(value.clone())),
        LogicalValue::Integer { value, .. } => match parameter {
            Parameter::Integer(actual) => assert_eq!(actual.to_string(), *value),
            Parameter::Numeric(actual) | Parameter::Structured(actual) => assert_eq!(actual, value),
            other => panic!("integer was bound as {other:?}"),
        },
        LogicalValue::Float {
            bits: 32,
            ieee754_hex,
        } => match parameter {
            Parameter::Float32(actual) => {
                assert_eq!(actual.to_bits(), u32::from_str_radix(ieee754_hex, 16)?)
            }
            other => panic!("32-bit float was bound as {other:?}"),
        },
        LogicalValue::Float {
            bits: 64,
            ieee754_hex,
        } => match parameter {
            Parameter::Float64(actual) => {
                assert_eq!(actual.to_bits(), u64::from_str_radix(ieee754_hex, 16)?)
            }
            other => panic!("64-bit float was bound as {other:?}"),
        },
        LogicalValue::Text {
            bytes_base64url, ..
        } => {
            let expected = String::from_utf8(URL_SAFE_NO_PAD.decode(bytes_base64url)?)?;
            match parameter {
                Parameter::Text(actual) | Parameter::Structured(actual) => {
                    assert_eq!(actual, &expected)
                }
                other => panic!("text was bound as {other:?}"),
            }
        }
        LogicalValue::Binary { bytes_base64url } => assert_eq!(
            parameter,
            &Parameter::Binary(URL_SAFE_NO_PAD.decode(bytes_base64url)?)
        ),
        LogicalValue::Decimal { unscaled, scale } => {
            let Some(expected) = expected_decimal_fixture(column, unscaled, *scale) else {
                return Ok(false);
            };
            assert_eq!(parameter, &Parameter::Numeric(expected.to_owned()));
        }
        LogicalValue::Duration {
            negative,
            hours,
            minutes,
            seconds,
            microsecond,
        } if column == "time_value" => {
            assert_eq!(
                (*negative, *hours, *minutes, *seconds, *microsecond),
                (false, 838, 59, 58, 999_999)
            );
            assert_eq!(parameter, &Parameter::Interval("838:59:58.999999".into()));
        }
        LogicalValue::Year { value } if column == "year_value" => {
            assert_eq!(*value, 2024);
            assert_eq!(parameter, &Parameter::Integer(2024));
        }
        LogicalValue::Date { year, month, day } if column == "date_value" => {
            assert_eq!((*year, *month, *day), (0, 1, 1));
            assert_eq!(parameter, &Parameter::Date("0001-01-01 BC".into()));
        }
        LogicalValue::LocalTime {
            hour,
            minute,
            second,
            microsecond,
        } if column == "time_value" => {
            assert_eq!((*hour, *minute, *second, *microsecond), (24, 0, 0, 0));
            assert_eq!(parameter, &Parameter::Time("24:00:00.000000".into()));
        }
        LogicalValue::OffsetTime {
            hour,
            minute,
            second,
            microsecond,
            offset_seconds,
        } if column == "timetz_value" => {
            assert_eq!(
                (*hour, *minute, *second, *microsecond, *offset_seconds),
                (12, 34, 56, 123_456, 19_800)
            );
            assert_eq!(
                parameter,
                &Parameter::TimeWithTimeZone("12:34:56.123456+05:30:00".into())
            );
        }
        LogicalValue::LocalDatetime {
            year,
            month,
            day,
            hour,
            minute,
            second,
            microsecond,
        } if column == "timestamp_value" => {
            assert_eq!(
                (*year, *month, *day, *hour, *minute, *second, *microsecond),
                (0, 1, 1, 1, 2, 3, 0)
            );
            assert_eq!(
                parameter,
                &Parameter::Timestamp("0001-01-01 01:02:03.000000 BC".into())
            );
        }
        LogicalValue::TemporalInfinity { kind, negative } if column == "timestamptz_value" => {
            assert_eq!(*kind, change_event::TemporalInfinityKind::Instant);
            assert!(!negative);
            assert_eq!(parameter, &Parameter::Timestamptz("infinity".into()));
        }
        LogicalValue::CalendarInterval {
            months,
            days,
            microseconds,
        } if column == "interval_value" => {
            assert_eq!((*months, *days, *microseconds), (27, 4, 18_367_123_456));
            assert_eq!(
                parameter,
                &Parameter::Interval("27 months 4 days 18367123456 microseconds".into())
            );
        }
        LogicalValue::Json { value } if column == "jsonb_value" => {
            assert_eq!(
                serde_json::to_value(value)?,
                serde_json::json!({
                    "type": "object",
                    "value": [{"key": "n", "value": {
                        "type": "decimal", "value": {"unscaled": "1", "scale": 0}
                    }}]
                })
            );
            assert_eq!(parameter, &Parameter::Json("{\"n\":1}".into()));
        }
        LogicalValue::Network {
            family,
            address,
            prefix_length,
        } if matches!(
            column,
            "cidr_value" | "inet_value" | "macaddr_value" | "macaddr8_value"
        ) =>
        {
            let (expected_family, expected_address, expected_prefix, expected_input) = match column
            {
                "cidr_value" => ("ipv4", "192.0.2.0", Some(24), "192.0.2.0/24"),
                "inet_value" => ("ipv6", "2001:db8::1", Some(64), "2001:db8::1/64"),
                "macaddr_value" => ("macaddr", "08:00:2b:01:02:03", None, "08:00:2b:01:02:03"),
                "macaddr8_value" => (
                    "macaddr8",
                    "08:00:2b:01:02:03:04:05",
                    None,
                    "08:00:2b:01:02:03:04:05",
                ),
                _ => unreachable!(),
            };
            assert_eq!(family, expected_family);
            assert_eq!(address, expected_address);
            assert_eq!(*prefix_length, expected_prefix);
            assert_eq!(parameter, &Parameter::Structured(expected_input.into()));
        }
        LogicalValue::Spatial {
            format,
            bytes_base64url,
            srid,
            geometry_type,
            dimensions,
            ..
        } if column != "geometry_value" => {
            assert!(!geometry_type.is_empty());
            assert_eq!(*dimensions, 2);
            assert_eq!(
                parameter,
                &Parameter::Spatial {
                    bytes: URL_SAFE_NO_PAD.decode(bytes_base64url)?,
                    srid: *srid,
                    format: *format,
                }
            );
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn assert_postgresql_insert_parameters(
    parameters: &[postgresql_15::Parameter],
    image: &[ColumnDatum],
    fields: &[ConversionFieldOutcome],
) -> TestResult<ParameterChecks> {
    let mut remaining = parameters.iter();
    let mut checks = ParameterChecks::default();
    for column in image {
        let field = field_for(fields, &column.name);
        if matches!(column.datum, Datum::Null) {
            continue;
        }
        let parameter = remaining
            .next()
            .ok_or_else(|| io::Error::other("PostgreSQL INSERT has too few parameters"))?;
        match (&column.datum, field.representation) {
            (Datum::Value(value), ConversionRepresentationClass::LogicalCarrier) => {
                assert_eq!(
                    parameter,
                    &postgresql_15::Parameter::Text(serde_json::to_string(value)?)
                );
                checks.exact += 1;
            }
            (
                Datum::SourceRepresentationEnvelope(envelope),
                ConversionRepresentationClass::SourceRepresentationCarrier,
            ) => {
                assert_eq!(
                    parameter,
                    &postgresql_15::Parameter::Binary(serde_json::to_vec(envelope)?)
                );
                checks.exact += 1;
            }
            (Datum::Value(value), ConversionRepresentationClass::Native) => {
                if assert_native_postgresql_parameter(&column.name, value, parameter)? {
                    checks.exact += 1;
                } else {
                    checks.remaining_native_columns.push(column.name.clone());
                }
            }
            _ => {
                return Err(io::Error::other(format!(
                    "{} has an incompatible source datum and PostgreSQL representation",
                    column.name
                ))
                .into());
            }
        }
    }
    assert!(
        remaining.next().is_none(),
        "PostgreSQL INSERT has extra parameters"
    );
    Ok(checks)
}

#[test]
fn every_live_source_dml_capture_plans_offline_for_six_versioned_sinks() -> TestResult {
    let probes = target_probe_sets()?;
    let mut directions = Vec::new();
    for (source_id, encoded, fixture_json, expected_columns) in SOURCES {
        let transactions = captured_transactions(encoded, expected_columns)?;
        let fixture: V04TableDefinition = serde_json::from_str(fixture_json)?;
        fixture.verify()?;
        for batch in &transactions {
            let captured = &batch.definitions()[0];
            assert_eq!(
                captured.columns, fixture.columns,
                "{source_id} captured columns differ from the target-probe source fixture"
            );
            assert_eq!(
                captured.codec_version, fixture.codec_version,
                "{source_id} mapping version changed across captures"
            );
            assert_eq!(
                captured.server_build, fixture.server_build,
                "{source_id} server build changed across captures"
            );
            assert_eq!(
                captured.source.kind, fixture.source.kind,
                "{source_id} source kind changed across captures"
            );
        }
        for sink_id in SINKS {
            let route = format!("{source_id}__{sink_id}");
            let target = probes
                .get(&route)
                .ok_or_else(|| {
                    io::Error::other(format!("missing captured target probes for {route}"))
                })?
                .clone();
            assert_eq!(
                target.binding.source_definition_fingerprint, fixture.fingerprint,
                "{route} target probes were captured for another source fixture"
            );
            assert_eq!(
                target.probes.len(),
                fixture.columns.len(),
                "{route} target probe count"
            );
            let mut class_counts = BTreeMap::<String, usize>::new();
            let mut null_columns = 0usize;
            let mut verified_insert_parameters = 0usize;
            let mut remaining_native_columns = Vec::new();
            let mut insert_parameter_count = 0usize;
            macro_rules! check_sink {
                ($sink:expr, $verify:path) => {{
                    let sink = $sink;
                    for column in &fixture.columns {
                        let probe = target.probes.iter().find(|probe| probe.column == column.name)
                            .ok_or_else(|| io::Error::other(format!("{route} target probe omits {}", column.name)))?;
                        let previous = sink.recommend_v04_column(&fixture, &column.name)?;
                        let captured = sink.recommend_v04_column(&transactions[0].definitions()[0], &column.name)?;
                        assert_eq!(previous.native_type, captured.native_type, "{route} recommendation type changed for {}", column.name);
                        assert_eq!(previous.representation, captured.representation, "{route} representation changed for {}", column.name);
                        sink.qualify_v04_column(&previous, probe)?;
                        sink.qualify_v04_column(&captured, probe)?;
                    }
                    for (index, batch) in transactions.iter().enumerate() {
                        let mut target_for_batch = target.clone();
                        target_for_batch.binding.source_definition_fingerprint = batch.definitions()[0].fingerprint.clone();
                        let plan = sink
                            .plan_v04_for_targets(batch, std::slice::from_ref(&target_for_batch))
                            .map_err(|error| io::Error::other(format!("{route} transaction {index}: {error}")))?;
                        assert_eq!(plan.source_transaction_id(), batch.transaction().transaction().id, "{route}");
                        assert_eq!(plan.statements().count(), 1, "{route} DML plan {index}");
                        let parameter_count = plan.parameters().map(|parameters| parameters.len()).sum::<usize>();
                        assert!(parameter_count > 0, "{route} has no bound parameters");
                        let fields = &plan.v04_outcome_summary()
                            .ok_or_else(|| io::Error::other(format!("{route} lacks v0.4 outcome summary")))?
                            .fields;
                        let expected_fields = batch.transaction().transaction().changes[0]
                            .after
                            .as_ref()
                            .map(|image| {
                                image
                                    .iter()
                                    .filter(|column| {
                                        batch.definitions()[0].columns.iter().any(|definition| {
                                            definition.name == column.name && !definition.generated
                                        }) && matches!(
                                            column.datum,
                                            Datum::Value(_)
                                                | Datum::Null
                                                | Datum::SourceRepresentationEnvelope(_)
                                        )
                                    })
                                    .map(|column| column.name.as_str())
                                    .collect::<std::collections::BTreeSet<_>>()
                            })
                            .unwrap_or_default();
                        let observed_fields = fields
                            .iter()
                            .map(|field| field.column.as_str())
                            .collect::<std::collections::BTreeSet<_>>();
                        assert_eq!(observed_fields, expected_fields, "{route} field outcomes for transaction {index}");
                        assert_eq!(fields.len(), expected_fields.len(), "{route} duplicate field outcomes for transaction {index}");
                        if index == 0 {
                            let image = batch.transaction().transaction().changes[0].after.as_ref()
                                .ok_or_else(|| io::Error::other("INSERT has no after image"))?;
                            let expected_parameters = if sink_id.starts_with("mysql_") {
                                expected_columns
                            } else {
                                image
                                    .iter()
                                    .filter(|column| !matches!(column.datum, Datum::Null))
                                    .count()
                            };
                            assert_eq!(parameter_count, expected_parameters, "{route} INSERT bound parameter count");
                            insert_parameter_count = parameter_count;
                            let checks = $verify(
                                plan.parameters().next().ok_or_else(|| io::Error::other("INSERT plan has no parameter group"))?,
                                image,
                                fields,
                            )?;
                            verified_insert_parameters = checks.exact;
                            remaining_native_columns = checks.remaining_native_columns;
                            assert!(verified_insert_parameters > 0, "{route} has no exact parameter value checks");
                            for field in fields {
                                let column = image.iter().find(|column| column.name == field.column)
                                    .ok_or_else(|| io::Error::other(format!("{route} outcome omitted source column {}", field.column)))?;
                                match &column.datum {
                                    Datum::Null => null_columns += 1,
                                    Datum::Value(_) | Datum::SourceRepresentationEnvelope(_) => {
                                        let class = match field.representation {
                                            ConversionRepresentationClass::Native => "NATIVE",
                                            ConversionRepresentationClass::LogicalCarrier => "LOGICAL_CARRIER",
                                            ConversionRepresentationClass::SourceRepresentationCarrier => "SOURCE_REPRESENTATION_CARRIER",
                                        };
                                        *class_counts.entry(class.to_owned()).or_default() += 1;
                                    }
                                    _ => return Err(io::Error::other(format!("{route} has unavailable source datum")).into()),
                                }
                            }
                        }
                    }
                }};
            }
            match sink_id {
                "mysql_5_7" => check_sink!(
                    mysql_5_7::SinkAdapter::new(),
                    assert_mysql_insert_parameters
                ),
                "mysql_8_0" => check_sink!(
                    mysql_8_0::SinkAdapter::new(),
                    assert_mysql_insert_parameters
                ),
                "mysql_8_4" => check_sink!(
                    mysql_8_4::SinkAdapter::new(),
                    assert_mysql_insert_parameters
                ),
                "postgresql_15" => check_sink!(
                    postgresql_15::SinkAdapter::new(),
                    assert_postgresql_insert_parameters
                ),
                "postgresql_16" => check_sink!(
                    postgresql_16::SinkAdapter::new(),
                    assert_postgresql_insert_parameters
                ),
                "postgresql_17" => check_sink!(
                    postgresql_17::SinkAdapter::new(),
                    assert_postgresql_insert_parameters
                ),
                _ => unreachable!(),
            }
            assert_eq!(
                class_counts.values().sum::<usize>() + null_columns,
                expected_columns,
                "{route} incomplete INSERT classification"
            );
            assert!(
                remaining_native_columns.is_empty(),
                "{route} has native INSERT parameters without exact value checks: {remaining_native_columns:?}"
            );
            directions.push(serde_json::json!({
                "source": source_id,
                "sink": sink_id,
                "status": "PASS_OFFLINE_COMPOSED_PLAN",
                "transaction_count": 3,
                "source_columns": expected_columns,
                "non_null_representation_counts": class_counts,
                "null_columns": null_columns,
                "insert_bound_parameters": insert_parameter_count,
                "exact_insert_parameters_verified": verified_insert_parameters,
                "remaining_native_parameter_columns": remaining_native_columns,
            }));
        }
    }
    assert_eq!(directions.len(), 36);
    if let Ok(root) = env::var("CDC_TEST_ARTIFACT_DIR") {
        let report = serde_json::json!({
            "evidence_scope": "offline SourceAdapter capture replay plus SinkAdapter planning against captured live target probes; source columns and recommendations requalified across capture epochs; selected parameter values checked exactly; no SQL execution or target readback",
            "directions": directions,
        });
        fs::create_dir_all(&root)?;
        fs::write(
            PathBuf::from(root).join("v04-six-version-offline-plan-matrix.json"),
            serde_json::to_vec_pretty(&report)?,
        )?;
    }
    Ok(())
}
