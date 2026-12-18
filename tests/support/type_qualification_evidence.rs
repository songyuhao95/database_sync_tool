//! Writes machine-readable receipts only after a test has verified each listed
//! native declaration through planning, capture, ChangeEvent replay, and DML.

use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    path::PathBuf,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

#[allow(dead_code)]
pub fn record_source_type_evidence(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    representation_type_ids: impl IntoIterator<Item = String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    record_source_type_evidence_with_format(
        connector_id,
        suite_id,
        type_ids,
        representation_type_ids,
        change_event::FORMAT,
        None,
    )
}

#[allow(dead_code)]
pub fn record_v04_source_type_evidence(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    representation_type_ids: impl IntoIterator<Item = String>,
    source_definition: &change_event::V04TableDefinition,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    source_definition.verify()?;
    record_source_type_evidence_with_format(
        connector_id,
        suite_id,
        type_ids,
        representation_type_ids,
        change_event::V04_FORMAT,
        Some(source_definition),
    )
}

fn record_source_type_evidence_with_format(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    representation_type_ids: impl IntoIterator<Item = String>,
    protocol_format: &str,
    source_definition: Option<&change_event::V04TableDefinition>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;

    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-{timestamp}");
    let representation_types = representation_type_ids.into_iter().collect::<BTreeSet<_>>();
    let mut records = Vec::new();
    for type_id in type_ids.into_iter().collect::<BTreeSet<_>>() {
        let source_declaration_bindings = source_definition
            .map(|definition| source_type_declaration_bindings(connector_id, &type_id, definition))
            .unwrap_or_default();
        let mut axes = vec![
            "source.protocol_capture",
            "source.change_event",
            "source.live",
        ];
        if representation_types.contains(&type_id) {
            axes.extend([
                "source.source_representation_capture",
                "source.protocol_framing",
            ]);
        } else {
            axes.push("source.semantic_codec");
        }
        for axis in axes {
            let mut record = json!({
                "id": format!("{type_id}@{connector_id}:{axis}:{run_id}"),
                "type_id": type_id.clone(),
                "source_connector_id": connector_id,
                "sink_connector_id": null,
                "axis": axis,
                "status": "PASS",
                "protocol_format": protocol_format,
                "run_id": run_id
            });
            if let Some(definition) = source_definition {
                record["source_definition_fingerprint"] = json!(definition.fingerprint);
                record["source_declaration_bindings"] = json!(source_declaration_bindings);
            }
            records.push(record);
        }
    }
    if records.is_empty() {
        return Err(
            std::io::Error::other("live source test matched no native type declarations").into(),
        );
    }

    let file_name = format!("{run_id}.json");
    let relative_artifact_path = format!("{artifact_path}/{file_name}");
    let artifact_file = directory.join(file_name);
    let mut report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "protocol_format": protocol_format,
        "artifact_path": relative_artifact_path,
        "assertions": [
            "native declaration was present in the isolated live fixture",
            "source protocol value decoded to its checked logical representation",
            "committed INSERT, UPDATE and DELETE were captured as ChangeEvent transactions",
            "row-image presence and ChangeEvent JSON replay were verified"
        ],
        "evidence": records
    });
    if let Some(definition) = source_definition {
        report["source_definitions"] = json!([definition]);
    }
    fs::write(&artifact_file, serde_json::to_vec_pretty(&report)?)?;
    println!(
        "TYPE_EVIDENCE {}: {} source declarations",
        suite_id,
        report["evidence"].as_array().map_or(0, Vec::len)
    );
    Ok(())
}

#[allow(dead_code)]
pub fn record_source_null_only_type_evidence(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    record_source_null_only_type_evidence_with_format(
        connector_id,
        suite_id,
        type_ids,
        change_event::FORMAT,
        None,
    )
}

#[allow(dead_code)]
pub fn record_v04_source_null_only_type_evidence(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    source_definition: &change_event::V04TableDefinition,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    source_definition.verify()?;
    record_source_null_only_type_evidence_with_format(
        connector_id,
        suite_id,
        type_ids,
        change_event::V04_FORMAT,
        Some(source_definition),
    )
}

fn record_source_null_only_type_evidence_with_format(
    connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    protocol_format: &str,
    source_definition: Option<&change_event::V04TableDefinition>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-null-only-{timestamp}");
    let type_ids = type_ids.into_iter().collect::<BTreeSet<_>>();
    if type_ids.is_empty() {
        return Ok(());
    }
    let records = type_ids
        .into_iter()
        .flat_map(|type_id| {
            let connector_id = connector_id.to_owned();
            let run_id = run_id.clone();
            let source_declaration_bindings = source_definition
                .map(|definition| {
                    source_type_declaration_bindings(&connector_id, &type_id, definition)
                })
                .unwrap_or_default();
            [
                "source.protocol_capture",
                "source.change_event",
                "source.live",
                "source.null_only",
            ]
            .into_iter()
            .map(move |axis| {
                let mut record = json!({
                    "id": format!("{type_id}@{connector_id}:{axis}:{run_id}"),
                    "type_id": type_id,
                    "source_connector_id": connector_id,
                    "sink_connector_id": null,
                    "axis": axis,
                    "status": "PASS",
                    "protocol_format": protocol_format,
                    "value_coverage": "NULL_ONLY",
                    "run_id": run_id
                });
                if let Some(definition) = source_definition {
                    record["source_definition_fingerprint"] = json!(definition.fingerprint);
                    record["source_declaration_bindings"] = json!(source_declaration_bindings);
                }
                record
            })
        })
        .collect::<Vec<_>>();
    if records.is_empty() {
        return Err(std::io::Error::other("null-only source fixture qualified no types").into());
    }
    let file_name = format!("{run_id}.json");
    let mut report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "protocol_format": protocol_format,
        "artifact_path": format!("{artifact_path}/{file_name}"),
        "assertions": [
            "the exact catalog-defined column type was present in a live DML fixture",
            "a SQL NULL value was captured and retained through ChangeEvent replay",
            "the source type is explicitly classified as NULL-only; no non-NULL SQL value or semantic/representation codec claim is made"
        ],
        "evidence": records
    });
    if let Some(definition) = source_definition {
        report["source_definitions"] = json!([definition]);
    }
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn record_sink_type_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    type_ids: impl IntoIterator<Item = String>,
    outcome: &str,
    target_storage_mode: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let target_storage_mode = target_storage_mode.to_owned();
    let outcome = outcome.to_owned();
    record_sink_live_type_evidence(
        source_connector_id,
        sink_connector_id,
        suite_id,
        type_ids
            .into_iter()
            .map(|type_id| (type_id, outcome.clone(), target_storage_mode.clone())),
    )
}

#[allow(dead_code)]
pub fn record_sink_live_type_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    qualified_types: impl IntoIterator<Item = (String, String, String)>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{source_connector_id}-to-{sink_connector_id}-readback-{timestamp}");
    let mut records = Vec::new();
    for (type_id, outcome, target_storage_mode) in qualified_types {
        let expected = matches!(
            (outcome.as_str(), target_storage_mode.as_str()),
            (
                "VALUE_PRESERVED",
                "native_target_column" | "logical_value_json_carrier"
            ) | (
                "SOURCE_REPRESENTATION_PRESERVED",
                "source_representation_blob_carrier"
            ) | (
                "NULL_PRESERVED",
                "native_target_column"
                    | "logical_value_json_carrier"
                    | "source_representation_blob_carrier"
            )
        );
        if !expected {
            return Err(std::io::Error::other(format!(
                "sink outcome {outcome} is incompatible with target storage mode {target_storage_mode}"
            )).into());
        }
        records.push(json!({
            "id": format!("{type_id}@{source_connector_id}>{sink_connector_id}:sink.live:{run_id}"),
            "type_id": type_id,
            "source_connector_id": source_connector_id,
            "sink_connector_id": sink_connector_id,
            "axis": "sink.live",
            "protocol_format": change_event::FORMAT,
            "status": "PASS",
            "run_id": run_id,
            "outcome": outcome,
            "target_storage_mode": target_storage_mode,
            "target_readback_status": "PASS"
        }));
        if outcome == "SOURCE_REPRESENTATION_PRESERVED" {
            for axis in [
                "sink.representation_carrier",
                "sink.representation_preserved",
            ] {
                records.push(json!({
                    "id": format!("{type_id}@{source_connector_id}>{sink_connector_id}:{axis}:{run_id}"),
                    "type_id": type_id,
                    "source_connector_id": source_connector_id,
                    "sink_connector_id": sink_connector_id,
                    "axis": axis,
                    "protocol_format": change_event::FORMAT,
                    "status": "PASS",
                    "run_id": run_id,
                    "outcome": outcome,
                    "target_storage_mode": target_storage_mode,
                    "target_readback_status": "PASS"
                }));
            }
        }
    }
    if records.is_empty() {
        return Err(std::io::Error::other(
            "live sink readback qualified no catalog type instances",
        )
        .into());
    }
    let file_name = format!("{run_id}.json");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "protocol_format": change_event::FORMAT,
        "artifact_path": format!("{artifact_path}/{file_name}"),
        "assertions": [
            "a live CDC task applied each exact catalog type instance",
            "the target value was compared to the source ChangeEvent value or verified source-representation envelope",
            "the receipt records live target readback only; it makes no separate offline qualification claim"
        ],
        "evidence": records
    });
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

pub struct V04SinkColumnEvidence {
    pub type_id: String,
    pub column: String,
    pub source_declaration: String,
    pub parameter_axes: Vec<String>,
    pub source_definition_fingerprint: String,
    pub target_column_fingerprint: String,
    pub target_probe_digest: String,
    pub source_transaction_id: String,
    pub source_commit_cursor: String,
    pub sink_rule_version: String,
    pub target_recommendation: String,
    pub target_storage_mode: String,
    pub target_field_outcome: Value,
    pub external_readback_result: Option<String>,
    pub outcome: String,
}

pub fn mysql57_integer_display_width_matches(
    connector_id: &str,
    captured: &str,
    declared: &str,
) -> bool {
    if connector_id != "mysql_5_7" {
        return false;
    }
    let without_width = match captured {
        "tinyint(4)" => "tinyint",
        "tinyint(3) unsigned" => "tinyint unsigned",
        "smallint(6)" => "smallint",
        "smallint(5) unsigned" => "smallint unsigned",
        "mediumint(9)" => "mediumint",
        "mediumint(8) unsigned" => "mediumint unsigned",
        "int(11)" => "int",
        "int(10) unsigned" => "int unsigned",
        "bigint(20)" => "bigint",
        "bigint(20) unsigned" => "bigint unsigned",
        _ => return false,
    };
    without_width.eq_ignore_ascii_case(declared)
}

pub fn v04_parameter_axes_match_declaration(
    connector_id: &str,
    type_id: &str,
    declaration: &str,
    parameter_axes: &[String],
) -> bool {
    let unique_axes = parameter_axes.iter().collect::<BTreeSet<_>>();
    if unique_axes.len() != parameter_axes.len() {
        return false;
    }
    if parameter_axes.is_empty() {
        return true;
    }
    if !source_type_id_matches_declaration(connector_id, type_id, declaration) {
        return false;
    }

    let inventory = native_type_inventory();
    let entries = inventory["types"].as_array().expect("native type list");
    let static_type_ids = if entries
        .iter()
        .any(|entry| entry["id"].as_str() == Some(type_id))
    {
        vec![type_id.to_owned()]
    } else {
        source_native_type_ids(connector_id, [declaration.to_owned()])
    };
    let allowed_axes = entries
        .iter()
        .filter(|entry| {
            entry["id"]
                .as_str()
                .is_some_and(|id| static_type_ids.iter().any(|candidate| candidate == id))
        })
        .filter_map(|entry| entry["declaration_profile"].as_str())
        .flat_map(|profile_id| {
            inventory["native_declaration_profiles"][profile_id]["parameter_axes"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
        })
        .collect::<BTreeSet<_>>();

    parameter_axes
        .iter()
        .all(|axis| allowed_axes.contains(axis.as_str()))
}

pub fn v04_sink_evidence_matches_outcome(
    target_storage_mode: &str,
    outcome: &str,
    field_result: &str,
    external_readback_result: Option<&str>,
) -> bool {
    if external_readback_result.is_some() && field_result != "NATIVE_UNVERIFIED" {
        return false;
    }
    if field_result == "SQL_NULL_VERIFIED" {
        return outcome == "NULL_PRESERVED" && external_readback_result.is_none();
    }
    matches!(
        (
            target_storage_mode,
            outcome,
            field_result,
            external_readback_result
        ),
        (
            "native_target_column",
            "VALUE_PRESERVED",
            "NATIVE_EQUIVALENT",
            None
        ) | (
            "native_target_column",
            "VALUE_PRESERVED",
            "NATIVE_UNVERIFIED",
            Some("NATIVE_EQUIVALENT")
        ) | (
            "native_target_column",
            "NATIVE_CHANGED",
            "NATIVE_CHANGED",
            None
        ) | (
            "logical_value_json_carrier",
            "VALUE_PRESERVED",
            "LOGICAL_CARRIER_VERIFIED",
            None
        ) | (
            "source_representation_blob_carrier",
            "SOURCE_REPRESENTATION_PRESERVED",
            "SOURCE_REPRESENTATION_VERIFIED",
            None
        )
    )
}

#[allow(dead_code)]
pub fn record_v04_sink_live_type_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    columns: impl IntoIterator<Item = V04SinkColumnEvidence>,
    source_definition: &change_event::V04TableDefinition,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    record_v04_sink_live_type_evidence_with_mapping(
        source_connector_id,
        sink_connector_id,
        suite_id,
        columns,
        None,
        source_definition,
    )
}

#[derive(Debug, Clone)]
pub struct V04SourceTableMapping {
    pub captured_definition_fingerprint: String,
    pub planned_definition_fingerprint: String,
    pub captured_table: String,
    pub planned_table: String,
}

#[allow(dead_code)]
pub fn record_v04_sink_live_type_evidence_with_mapping(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    columns: impl IntoIterator<Item = V04SinkColumnEvidence>,
    source_table_mapping: Option<V04SourceTableMapping>,
    source_definition: &change_event::V04TableDefinition,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    record_v04_sink_type_evidence(
        source_connector_id,
        sink_connector_id,
        suite_id,
        columns,
        source_table_mapping,
        source_definition,
        false,
        &BTreeMap::new(),
    )
}

/// Record live readback and an independently checked offline plan built from
/// the captured transaction and saved target probes.
#[allow(dead_code)]
pub fn record_v04_catalog_sink_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    columns: impl IntoIterator<Item = V04SinkColumnEvidence>,
    source_definition: &change_event::V04TableDefinition,
    fixture_declarations: &BTreeMap<&str, &str>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    record_v04_sink_type_evidence(
        source_connector_id,
        sink_connector_id,
        suite_id,
        columns,
        None,
        source_definition,
        true,
        fixture_declarations,
    )
}

fn record_v04_sink_type_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    columns: impl IntoIterator<Item = V04SinkColumnEvidence>,
    source_table_mapping: Option<V04SourceTableMapping>,
    source_definition: &change_event::V04TableDefinition,
    include_offline_plan: bool,
    fixture_declarations: &BTreeMap<&str, &str>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{source_connector_id}-to-{sink_connector_id}-v04-{timestamp}");
    source_definition.verify()?;
    let mut records = Vec::new();
    let mut declared_columns = BTreeMap::<String, BTreeMap<String, String>>::new();
    for column in columns {
        let source_binding_matches = source_definition.columns.iter().any(|candidate| {
            candidate.name == column.column
                && candidate.native_type == column.source_declaration
                && source_column_matches_type_id(source_connector_id, &column.type_id, candidate)
        });
        if column.source_definition_fingerprint != source_definition.fingerprint
            || !source_binding_matches
        {
            return Err(std::io::Error::other(
                "v0.4 sink evidence does not match its source definition",
            )
            .into());
        }
        if !v04_parameter_axes_match_declaration(
            source_connector_id,
            &column.type_id,
            &column.source_declaration,
            &column.parameter_axes,
        ) {
            return Err(std::io::Error::other(
                "v0.4 sink evidence parameter axes do not match its source declaration",
            )
            .into());
        }
        let storage_mode = match column.target_storage_mode.as_str() {
            "NATIVE" => "native_target_column",
            "COMMON_VALUE_CARRIER" => "logical_value_json_carrier",
            "SOURCE_REPRESENTATION_CARRIER" => "source_representation_blob_carrier",
            mode => {
                return Err(std::io::Error::other(format!(
                    "unknown v0.4 sink representation {mode}"
                ))
                .into());
            }
        };
        if !matches!(
            column.outcome.as_str(),
            "VALUE_PRESERVED"
                | "NATIVE_CHANGED"
                | "SOURCE_REPRESENTATION_PRESERVED"
                | "NULL_PRESERVED"
        ) {
            return Err(std::io::Error::other(format!(
                "unknown v0.4 sink qualification outcome {}",
                column.outcome
            ))
            .into());
        }
        let field_result = column.target_field_outcome["result"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("v0.4 sink evidence lacks a field result"))?;
        if column.target_field_outcome["column"] != column.column
            || !v04_sink_evidence_matches_outcome(
                storage_mode,
                &column.outcome,
                field_result,
                column.external_readback_result.as_deref(),
            )
        {
            return Err(std::io::Error::other(
                "v0.4 sink evidence outcome does not match its field result and storage mode",
            )
            .into());
        }
        let axis = "sink.live";
        let mut live_record = json!({
            "id": format!("{}@{}>{}:{}:{}:{}", column.type_id, source_connector_id, sink_connector_id, axis, run_id, column.column),
            "type_id": column.type_id,
            "source_connector_id": source_connector_id,
            "sink_connector_id": sink_connector_id,
            "axis": axis,
            "protocol_format": change_event::V04_FORMAT,
            "conversion_contract": "cdc.type-conversion.v1",
            "status": "PASS",
            "value_coverage": if column.outcome == "NULL_PRESERVED" { "NULL_ONLY" } else { "NON_NULL_LIVE" },
            "run_id": run_id,
            "outcome": column.outcome,
            "source_definition_fingerprint": column.source_definition_fingerprint,
            "target_column_fingerprint": column.target_column_fingerprint,
            "target_probe_digest": column.target_probe_digest,
            "source_transaction_id": column.source_transaction_id,
            "source_commit_cursor": column.source_commit_cursor,
            "source_declaration": column.source_declaration,
            "parameter_axes": column.parameter_axes,
            "column": column.column,
            "sink_rule_version": column.sink_rule_version,
            "target_recommendation": column.target_recommendation,
            "target_storage_mode": storage_mode,
            "plan_status": "PASS",
            "parameterized_sql_status": "PASS",
            "parameterized_apply_status": "PASS",
            "target_field_outcome": column.target_field_outcome,
            "external_readback_result": column.external_readback_result,
            "target_readback_status": "PASS",
            "checkpoint_commit_status": "PASS"
        });
        if let Some(&declaration) = fixture_declarations.get(column.column.as_str())
            && mysql57_integer_display_width_matches(
                source_connector_id,
                &column.source_declaration,
                declaration,
            )
        {
            live_record["declared_source_declaration"] = json!(declaration);
            if column.outcome != "NULL_PRESERVED" {
                declared_columns
                    .entry(column.type_id.clone())
                    .or_default()
                    .insert(column.column.clone(), declaration.to_owned());
            }
        }
        records.push(live_record.clone());
        if column.outcome == "SOURCE_REPRESENTATION_PRESERVED" {
            for axis in [
                "sink.representation_carrier",
                "sink.representation_preserved",
            ] {
                let mut record = live_record.clone();
                record["id"] = json!(format!(
                    "{}@{}>{}:{}:{}:{}",
                    column.type_id,
                    source_connector_id,
                    sink_connector_id,
                    axis,
                    run_id,
                    column.column
                ));
                record["axis"] = json!(axis);
                records.push(record);
            }
        }
        if include_offline_plan {
            let mut record = live_record;
            let axis = "sink.offline";
            record["id"] = json!(format!(
                "{}@{}>{}:{}:{}:{}",
                column.type_id, source_connector_id, sink_connector_id, axis, run_id, column.column
            ));
            record["axis"] = json!(axis);
            let fields = record.as_object_mut().expect("v0.4 Sink evidence object");
            for name in [
                "value_coverage",
                "parameterized_apply_status",
                "target_field_outcome",
                "external_readback_result",
                "target_readback_status",
                "checkpoint_commit_status",
            ] {
                fields.remove(name);
            }
            records.push(record);
        }
    }
    if records.is_empty() {
        return Err(std::io::Error::other(
            "v0.4 sink readback qualified no catalog type instances",
        )
        .into());
    }
    for (type_id, declarations) in &declared_columns {
        let mut bindings =
            source_type_declaration_bindings(source_connector_id, type_id, source_definition);
        for binding in &mut bindings {
            if let Some(declaration) = binding["column_name"]
                .as_str()
                .and_then(|column| declarations.get(column))
            {
                binding["declared_source_declaration"] = json!(declaration);
            }
        }
        records.push(json!({
            "id": format!("{type_id}@{source_connector_id}:source.live:{run_id}"),
            "type_id": type_id,
            "source_connector_id": source_connector_id,
            "sink_connector_id": null,
            "axis": "source.live",
            "status": "PASS",
            "protocol_format": change_event::V04_FORMAT,
            "run_id": run_id,
            "source_definition_fingerprint": source_definition.fingerprint,
            "source_declaration_bindings": bindings
        }));
    }
    let file_name = format!("{run_id}.json");
    let mut report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": format!("{artifact_path}/{file_name}"),
        "protocol_format": change_event::V04_FORMAT,
        "conversion_contract": "cdc.type-conversion.v1",
        "assertions": [
            "the v0.4 sink planned from the exact source definition and target probe",
            "parameterized application committed the transaction and target checkpoint",
            "the test compared exact target readback for each listed source column"
        ],
        "source_definitions": [source_definition],
        "evidence": records
    });
    if include_offline_plan {
        report["assertions"]
            .as_array_mut()
            .expect("report assertions array")
            .push(json!(
                "offline replay with saved target probes rendered the same parameterized SQL and values as the live route plan"
            ));
    }
    if !declared_columns.is_empty() {
        report["assertions"]
            .as_array_mut()
            .expect("report assertions array")
            .push(json!(
                "the fixture DDL and the captured declaration were recorded for each verified non-NULL MySQL 5.7 integer column with a default display width"
            ));
    }
    if let Some(mapping) = source_table_mapping {
        if report["evidence"]
            .as_array()
            .expect("evidence was built as an array")
            .iter()
            .any(|record| {
                record["source_definition_fingerprint"] != mapping.planned_definition_fingerprint
            })
        {
            return Err(std::io::Error::other(
                "mapped Sink evidence does not reference the resealed definition",
            )
            .into());
        }
        report["captured_source_definition_fingerprint"] =
            json!(mapping.captured_definition_fingerprint);
        report["planned_source_definition_fingerprint"] =
            json!(mapping.planned_definition_fingerprint);
        report["qualification_target_table_mapping"] = json!({
            "captured_table": mapping.captured_table,
            "planned_table": mapping.planned_table,
            "definition_resealed": true
        });
        report["assertions"][0] = json!(
            "the v0.4 sink planned from the resealed table-mapped source definition and target probe"
        );
    }
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn record_web_plan_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    type_id: &str,
    plan: &change_event::ColumnConversionPlan,
    target_storage_mode: &str,
    risk_confirmation_verified: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    assert!(
        plan.verify_digest(),
        "Web plan evidence requires a valid digest"
    );
    assert!(
        matches!(
            target_storage_mode,
            "native_target_column"
                | "logical_value_json_carrier"
                | "source_representation_blob_carrier"
        ),
        "Web evidence needs a known target storage mode"
    );
    let target_probe_digest = plan
        .target_probe_digest
        .as_deref()
        .filter(|digest| digest.len() == 64)
        .ok_or_else(|| std::io::Error::other("Web plan lacks a target probe digest"))?;
    assert_ne!(
        plan.confirmation,
        change_event::PlanConfirmationState::Required,
        "unconfirmed Web plans cannot produce qualification evidence"
    );
    let risk_confirmation_required =
        plan.confirmation == change_event::PlanConfirmationState::Confirmed;
    assert!(
        !risk_confirmation_required || risk_confirmation_verified,
        "risk-required Web plans need verified confirmation"
    );
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("Web evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{source_connector_id}-to-{sink_connector_id}-web-{timestamp}");
    let file_name = format!("{run_id}.json");
    let relative_artifact_path = format!("{artifact_path}/{file_name}");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": relative_artifact_path,
        "assertions": [
            "the real Web preview listed the probed target representation",
            "the user selected a rule and, when required, confirmed its risk",
            "the saved task carried the same plan digest and confirmation",
            "the task passed its start gate and executed incremental DML with target readback"
        ],
        "evidence": [{
            "id": format!("{type_id}@{source_connector_id}>{sink_connector_id}:web.plan:{run_id}"),
            "type_id": type_id,
            "source_connector_id": source_connector_id,
            "sink_connector_id": sink_connector_id,
            "axis": "web.plan",
            "protocol_format": change_event::FORMAT,
            "status": "PASS",
            "run_id": run_id,
            "verification": "web_ui.preview_save_start_gate",
            "preview_status": "COMPATIBLE",
            "save_status": "PASS",
            "start_gate_status": "PASS",
            "plan_digest": plan.plan_digest,
            "target_probe_digest": target_probe_digest,
            "selected_rule_id": plan.rule.id,
            "target_storage_mode": target_storage_mode,
            "risk_confirmation_required": risk_confirmation_required,
            "risk_confirmation_verified": risk_confirmation_verified
        }]
    });
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn record_web_registry_plan_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    type_id: &str,
    plan: &change_event::ColumnConversionPlan,
    target_storage_mode: &str,
    risk_confirmation_verified: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    assert!(
        plan.verify_digest(),
        "registry plan evidence needs a valid digest"
    );
    assert!(
        matches!(
            target_storage_mode,
            "native_target_column"
                | "logical_value_json_carrier"
                | "source_representation_blob_carrier"
        ),
        "registry plan evidence needs a known target storage mode"
    );
    let target_probe_digest = plan
        .target_probe_digest
        .as_deref()
        .filter(|digest| digest.len() == 64)
        .ok_or_else(|| std::io::Error::other("registry plan lacks a target probe digest"))?;
    assert_ne!(
        plan.confirmation,
        change_event::PlanConfirmationState::Required,
        "unconfirmed registry plans cannot produce qualification evidence"
    );
    let risk_confirmation_required =
        plan.confirmation == change_event::PlanConfirmationState::Confirmed;
    assert!(
        !risk_confirmation_required || risk_confirmation_verified,
        "risk-required registry plans need a verified confirmation"
    );

    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("Web evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{source_connector_id}-to-{sink_connector_id}-plan-{timestamp}");
    let file_name = format!("{run_id}.json");
    let relative_artifact_path = format!("{artifact_path}/{file_name}");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": relative_artifact_path,
        "assertions": [
            "the Web registry planner returned a compatible per-type plan from explicit source and target definitions",
            "the selected target capability probe and plan digest were verified; no live task or end-to-end route is claimed"
        ],
        "evidence": [{
            "id": format!("{type_id}@{source_connector_id}>{sink_connector_id}:web.plan:{run_id}"),
            "type_id": type_id,
            "source_connector_id": source_connector_id,
            "sink_connector_id": sink_connector_id,
            "axis": "web.plan",
            "protocol_format": change_event::FORMAT,
            "status": "PASS",
            "run_id": run_id,
            "verification": "web_ui.registry_plan_matrix",
            "plan_status": "COMPATIBLE",
            "plan_digest": plan.plan_digest,
            "target_probe_digest": target_probe_digest,
            "selected_rule_id": plan.rule.id,
            "target_storage_mode": target_storage_mode,
            "risk_confirmation_required": risk_confirmation_required,
            "risk_confirmation_verified": risk_confirmation_verified
        }]
    });
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn record_dynamic_type_class_evidence(
    connector_id: &str,
    suite_id: &str,
    class_ids: impl IntoIterator<Item = String>,
    source_definition: &change_event::V04TableDefinition,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    source_definition.verify()?;
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;

    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-dynamic-types-{timestamp}");
    let records = class_ids
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .flat_map(|class_id| {
            let type_id = format!("dynamic:{class_id}");
            let run_id = run_id.clone();
            // A class fixture is not declaration-level evidence for every
            // catalog type in the class. Keep it on its own axis; exact
            // protocol/codec evidence is emitted per catalog type instance.
            let axes = ["source.dynamic_type_class_fixture"];
            axes.into_iter().map(move |axis| {
                let mut record = json!({
                    "id": format!("{type_id}@{connector_id}:{axis}:{run_id}"),
                    "type_id": type_id.clone(),
                    "source_connector_id": connector_id,
                    "sink_connector_id": null,
                    "axis": axis,
                    "status": "PASS",
                    "protocol_format": change_event::V04_FORMAT,
                    "run_id": run_id.clone()
                });
                record["source_definition_fingerprint"] = json!(source_definition.fingerprint);
                record
            })
        })
        .collect::<Vec<_>>();
    if records.is_empty() {
        return Err(
            std::io::Error::other("dynamic type fixture matched no catalog classes").into(),
        );
    }

    let file_name = format!("{run_id}.json");
    let relative_artifact_path = format!("{artifact_path}/{file_name}");
    let artifact_file = directory.join(file_name);
    let mut report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "protocol_format": change_event::V04_FORMAT,
        "artifact_path": relative_artifact_path,
        "assertions": [
            "the live catalog exposed the declared dynamic type class",
            "the isolated fixture used a concrete catalog-defined type from the class",
            "the source adapter captured INSERT, UPDATE and DELETE as validated ChangeEvent transactions",
            "the class-specific logical value or source representation was checked after JSON replay",
            "protocol capture, semantic decoding, ChangeEvent framing, and live source evidence all refer to the same verified fixture"
        ],
        "evidence": records
    });
    report["source_definitions"] = json!([source_definition]);
    fs::write(&artifact_file, serde_json::to_vec_pretty(&report)?)?;
    println!(
        "TYPE_EVIDENCE {suite_id}: {} dynamic PostgreSQL catalog classes exercised",
        report["evidence"].as_array().map_or(0, Vec::len)
    );
    Ok(())
}

#[allow(dead_code)]
pub fn record_dynamic_type_class_sink_evidence(
    source_connector_id: &str,
    sink_connector_id: &str,
    suite_id: &str,
    class_ids: impl IntoIterator<Item = String>,
    outcome: &str,
    target_storage_mode: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if outcome != "SOURCE_REPRESENTATION_PRESERVED"
        || target_storage_mode != "source_representation_blob_carrier"
    {
        return Err(std::io::Error::other(
            "dynamic catalog fallback evidence requires a read-back-verified source representation carrier",
        )
        .into());
    }
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{source_connector_id}-to-{sink_connector_id}-dynamic-{timestamp}");
    let records = class_ids
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .flat_map(|class_id| {
            let type_id = format!("dynamic:{class_id}");
            let run_id = run_id.clone();
            ["sink.live", "sink.representation_carrier", "sink.representation_preserved"]
                .into_iter()
                .map(move |axis| {
                    json!({
                        "id": format!("{type_id}@{source_connector_id}>{sink_connector_id}:{axis}:{run_id}"),
                        "type_id": type_id.clone(),
                        "source_connector_id": source_connector_id,
                        "sink_connector_id": sink_connector_id,
                        "axis": axis,
                        "protocol_format": change_event::FORMAT,
                        "status": "PASS",
                        "run_id": run_id.clone(),
                        "outcome": outcome,
                        "target_storage_mode": target_storage_mode
                    })
                })
        })
        .collect::<Vec<_>>();
    if records.is_empty() {
        return Err(std::io::Error::other("dynamic sink fixture matched no type classes").into());
    }
    let file_name = format!("{run_id}.json");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": format!("{artifact_path}/{file_name}"),
        "assertions": [
            "the same captured catalog-defined source representation was applied by the live Sink",
            "the precreated carrier returned the exact validated envelope including payload digest and type context"
        ],
        "evidence": records
    });
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn record_catalog_type_mapping_evidence(
    connector_id: &str,
    class_id: &str,
    suite_id: &str,
    catalog_type_count: usize,
    excluded_pseudotype_array_count: usize,
    catalog_scope: &str,
    catalog_digest: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-catalog-mapping-{timestamp}");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": format!("{artifact_path}/{run_id}.json"),
        "assertions": [
            "the live visible-column catalog scan bound all observed MySQL type mapping profiles by one stable digest"
        ],
        "catalog_type_count": catalog_type_count,
        "excluded_pseudotype_array_count": excluded_pseudotype_array_count,
        "catalog_scope": catalog_scope,
        "catalog_digest": catalog_digest,
        "evidence": [{
            "id": format!("dynamic:{class_id}@{connector_id}:source.catalog_type_mapping:{run_id}"),
            "type_id": format!("dynamic:{class_id}"),
            "source_connector_id": connector_id,
            "sink_connector_id": null,
            "axis": "source.catalog_type_mapping",
            "status": "PASS",
            "run_id": run_id,
            "catalog_type_count": catalog_type_count,
            "excluded_pseudotype_array_count": excluded_pseudotype_array_count,
            "catalog_digest": catalog_digest
        }]
    });
    fs::write(
        directory.join(format!("{run_id}.json")),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub struct ExactCatalogTypeMappingEvidence {
    pub connector_id: String,
    pub suite_id: String,
    pub catalog_type_count: usize,
    pub excluded_pseudotype_array_count: usize,
    pub catalog_scope: String,
    pub catalog_digest: String,
    pub type_roster: Vec<serde_json::Value>,
    pub non_storable_type_count: usize,
}

#[allow(dead_code)]
pub fn record_exact_catalog_type_mapping_evidence(
    evidence: ExactCatalogTypeMappingEvidence,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ExactCatalogTypeMappingEvidence {
        connector_id,
        suite_id,
        catalog_type_count,
        excluded_pseudotype_array_count,
        catalog_scope,
        catalog_digest,
        type_roster,
        non_storable_type_count,
    } = evidence;
    let connector_id = connector_id.as_str();
    let suite_id = suite_id.as_str();
    let catalog_scope = catalog_scope.as_str();
    let catalog_digest = catalog_digest.as_str();
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;

    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-catalog-mapping-{timestamp}");
    if type_roster.len() != catalog_type_count {
        return Err(std::io::Error::other(format!(
            "catalog mapping roster has {} entries for {catalog_type_count} mapped types",
            type_roster.len()
        ))
        .into());
    }
    if type_roster
        .iter()
        .filter(|definition| definition["user_storable"] == false)
        .count()
        != non_storable_type_count
    {
        return Err(std::io::Error::other(
            "catalog mapping roster non-storable count does not match its declared count",
        )
        .into());
    }
    let mut records = Vec::with_capacity(type_roster.len());
    let mut seen_type_ids = std::collections::BTreeSet::new();
    for definition in &type_roster {
        let type_id = definition["type_id"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type mapping has no type_id"))?;
        let schema = definition["schema"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type mapping has no schema"))?;
        let name = definition["name"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type mapping has no name"))?;
        let definition_digest = definition["definition_digest"].as_str().ok_or_else(|| {
            std::io::Error::other("catalog type mapping has no definition digest")
        })?;
        if schema.is_empty()
            || name.is_empty()
            || !seen_type_ids.insert(type_id)
            || definition_digest.len() != 64
            || !definition_digest
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || definition["catalog_class_id"].as_str().is_none()
            || definition["mapping_id"].as_str().is_none()
            || definition["logical_type_digest"].as_str().is_none()
            || !definition["user_storable"].is_boolean()
            || (definition["user_storable"] == false
                && definition["non_storable_reason"]
                    .as_str()
                    .is_none_or(str::is_empty))
            || (definition["user_storable"] == true && !definition["non_storable_reason"].is_null())
        {
            return Err(
                std::io::Error::other("catalog type mapping identity is incomplete").into(),
            );
        }
        records.push(json!({
            "id": format!("{type_id}@{connector_id}:source.catalog_type_mapping:{run_id}"),
            "type_id": type_id,
            "source_connector_id": connector_id,
            "sink_connector_id": null,
            "axis": "source.catalog_type_mapping",
            "status": "PASS",
            "run_id": run_id,
            "catalog_class_id": definition["catalog_class_id"],
            "schema": schema,
            "name": name,
            "type_oid": definition["type_oid"],
            "native_declaration": definition["native_declaration"],
            "definition_digest": definition_digest,
            "mapping_id": definition["mapping_id"],
            "mapping_evidence_digest": definition["mapping_evidence_digest"],
            "logical_type_digest": definition["logical_type_digest"],
            "representation_mode": definition["representation_mode"],
            "user_storable": definition["user_storable"],
            "non_storable_reason": definition["non_storable_reason"],
            "catalog_type_count": catalog_type_count,
            "non_storable_type_count": non_storable_type_count,
            "excluded_pseudotype_array_count": excluded_pseudotype_array_count,
            "catalog_scope": catalog_scope,
            "catalog_digest": catalog_digest
        }));
    }
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": format!("{artifact_path}/{run_id}.json"),
        "assertions": [
            "every supported stored pg_type definition in the live catalog resolved to a SourceTypeMapping",
            "every unhandled catalog type failed the suite instead of being omitted",
            "array types whose element is a PostgreSQL pseudotype were counted separately as non-storable exclusions",
            "mapped catalog definitions that recursively depend on a PostgreSQL pseudotype remain in the exact mapping roster and are explicitly excluded from user-table DML qualification",
            "the complete version-local catalog snapshot is bound by its stable digest"
        ],
        "catalog_type_count": catalog_type_count,
        "non_storable_type_count": non_storable_type_count,
        "excluded_pseudotype_array_count": excluded_pseudotype_array_count,
        "catalog_scope": catalog_scope,
        "catalog_digest": catalog_digest,
        "catalog_inventory_mode": "per_catalog_type_instance",
        "catalog_type_roster": type_roster,
        "evidence": records
    });
    fs::write(
        directory.join(format!("{run_id}.json")),
        serde_json::to_vec_pretty(&report)?,
    )?;
    println!(
        "TYPE_EVIDENCE {suite_id}: {catalog_type_count} live catalog types mapped; {non_storable_type_count} mapped definitions non-storable; {excluded_pseudotype_array_count} arrays of excluded pseudotypes"
    );
    Ok(())
}

#[allow(dead_code)]
pub fn record_catalog_type_roster_evidence(
    connector_id: &str,
    suite_id: &str,
    type_roster: Vec<serde_json::Value>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(directory) = env::var_os("CDC_TYPE_QUALIFICATION_ARTIFACT_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    fs::create_dir_all(&directory)?;
    let root = workspace_root()?;
    let artifact_directory = directory.canonicalize()?;
    let relative_directory = artifact_directory.strip_prefix(&root).map_err(|_| {
        std::io::Error::other("type qualification evidence directory must be within the workspace")
    })?;
    let artifact_path = relative_directory
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/");
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run_id = format!("{connector_id}-catalog-roster-{timestamp}");
    let mut roster_by_type = BTreeMap::new();
    for definition in &type_roster {
        let type_id = definition["type_id"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type roster entry has no type_id"))?;
        let schema = definition["schema"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type roster entry has no schema"))?;
        let name = definition["name"]
            .as_str()
            .ok_or_else(|| std::io::Error::other("catalog type roster entry has no name"))?;
        let digest = definition["definition_digest"].as_str().ok_or_else(|| {
            std::io::Error::other("catalog type roster entry has no definition digest")
        })?;
        if schema.is_empty()
            || name.is_empty()
            || digest.len() != 64
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(std::io::Error::other("catalog type roster identity is incomplete").into());
        }
        if let Some(previous) = roster_by_type.get(type_id) {
            if previous != definition {
                return Err(std::io::Error::other(format!(
                    "catalog type {schema}.{name} has conflicting mapping definitions in one roster"
                ))
                .into());
            }
            continue;
        }
        roster_by_type.insert(type_id, definition.clone());
    }
    let type_roster = roster_by_type.into_values().collect::<Vec<_>>();
    let mut records = Vec::with_capacity(type_roster.len());
    for definition in &type_roster {
        let type_id = definition["type_id"].as_str().unwrap();
        let schema = definition["schema"].as_str().unwrap();
        let name = definition["name"].as_str().unwrap();
        let digest = definition["definition_digest"].as_str().unwrap();
        records.push(json!({
            "id": format!("{type_id}@{connector_id}:source.catalog_type_mapping:{run_id}"),
            "type_id": type_id,
            "source_connector_id": connector_id,
            "sink_connector_id": null,
            "axis": "source.catalog_type_mapping",
            "status": "PASS",
            "run_id": run_id,
            "catalog_class_id": definition["catalog_class_id"],
            "schema": schema,
            "name": name,
            "type_oid": definition["type_oid"],
            "native_declaration": definition["native_declaration"],
            "definition_digest": digest,
            "mapping_id": definition["mapping_id"],
            "mapping_evidence_digest": definition["mapping_evidence_digest"],
            "logical_type_digest": definition["logical_type_digest"],
            "representation_mode": definition["representation_mode"]
        }));
    }
    let file_name = format!("{run_id}.json");
    let report = json!({
        "schema": "cdc.type_qualification_evidence_report.v1",
        "run_id": run_id,
        "suite_id": suite_id,
        "artifact_path": format!("{artifact_path}/{file_name}"),
        "assertions": [
            "the live server catalog enumerated each exact defined storable type identity",
            "each roster entry carries its source definition digest and versioned mapping identity",
            "pseudotypes and arrays of pseudotypes are excluded from stored-column coverage"
        ],
        "catalog_type_roster": type_roster,
        "evidence": records
    });
    fs::write(
        directory.join(file_name),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

#[allow(dead_code)]
pub fn source_native_type_ids(
    connector_id: &str,
    declarations: impl IntoIterator<Item = String>,
) -> Vec<String> {
    let declarations = declarations
        .into_iter()
        .map(|declaration| source_declaration_identity(connector_id, &declaration))
        .collect::<BTreeSet<_>>();
    let inventory = native_type_inventory();
    inventory["types"]
        .as_array()
        .expect("native type list")
        .iter()
        .filter_map(|entry| {
            let profile_id = entry["declaration_profile"].as_str()?;
            let profile = &inventory["native_declaration_profiles"][profile_id];
            let applies_to_connector = profile["connectors"]
                .as_array()?
                .iter()
                .any(|id| id.as_str() == Some(connector_id));
            let mut profile_names = profile["examples"]
                .as_array()?
                .iter()
                .chain(profile["aliases"].as_array().into_iter().flatten());
            let matches_fixture = profile_names.any(|example| {
                example.as_str().is_some_and(|example| {
                    let identity = source_declaration_identity(connector_id, example);
                    declarations.contains(&identity)
                        || (profile["parameter_axes"]
                            .as_array()
                            .is_some_and(|axes| !axes.is_empty())
                            && declarations.iter().any(|declaration| {
                                source_declaration_family_identity(connector_id, declaration)
                                    == source_declaration_family_identity(connector_id, &identity)
                            }))
                })
            });
            (applies_to_connector && matches_fixture)
                .then(|| entry["id"].as_str().map(str::to_owned))
                .flatten()
        })
        .collect()
}

/// Returns whether a source type identity can be justified by one exact
/// native declaration. PostgreSQL catalog instance IDs include the catalog
/// definition digest; their native declaration must still match the table
/// column (directly, or through a pg_catalog alias in the static roster).
pub fn source_type_id_matches_declaration(
    connector_id: &str,
    type_id: &str,
    declaration: &str,
) -> bool {
    let Some((schema, name, digest)) = postgres_catalog_type_identity(type_id) else {
        return source_native_type_ids(connector_id, [declaration.to_owned()])
            .iter()
            .any(|candidate| candidate == type_id);
    };
    if !connector_id.starts_with("postgresql_")
        || digest.len() != 64
        || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return false;
    }
    let is_array_declaration = declaration.trim_end().ends_with("[]");
    if is_array_declaration && !name.starts_with('_') {
        return false;
    }
    let declaration_name = if is_array_declaration {
        name.strip_prefix('_').unwrap_or(&name)
    } else {
        &name
    };
    if declaration_names_catalog_type(declaration, &schema, declaration_name) {
        return true;
    }
    if schema != "pg_catalog" {
        return false;
    }

    let alias_declaration = if is_array_declaration {
        declaration.trim_end_matches("[]")
    } else {
        declaration
    };
    let static_type_ids = source_native_type_ids(connector_id, [alias_declaration.to_owned()]);
    let inventory = native_type_inventory();
    inventory["types"].as_array().is_some_and(|types| {
        types.iter().any(|entry| {
            let Some(static_type_id) = entry["id"].as_str() else {
                return false;
            };
            if !static_type_ids
                .iter()
                .any(|candidate| candidate == static_type_id)
            {
                return false;
            }
            let Some(profile_id) = entry["declaration_profile"].as_str() else {
                return false;
            };
            let profile = &inventory["native_declaration_profiles"][profile_id];
            profile["examples"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(profile["aliases"].as_array().into_iter().flatten())
                .filter_map(serde_json::Value::as_str)
                .any(|alias| source_declaration_identity(connector_id, alias) == declaration_name)
        })
    })
}

/// Convert a captured PostgreSQL pg_type identity into a receipt identity only
/// when it names this exact column declaration and definition digest.
pub fn source_catalog_instance_type_id(
    connector_id: &str,
    column: &change_event::V04ColumnDefinition,
) -> Option<String> {
    if !connector_id.starts_with("postgresql_") {
        return None;
    }
    let source_identity = column.source_type_identity.as_deref()?;
    let catalog_identity = source_identity.strip_prefix("postgresql.pg_type.v1:")?;
    let (oid, qualified_definition) = catalog_identity.split_once(':')?;
    oid.parse::<u32>().ok()?;
    let type_id = format!("dynamic:postgresql.instance.{qualified_definition}");
    (source_type_id_matches_declaration(connector_id, &type_id, &column.native_type)
        && postgres_source_identity_matches_type_id(source_identity, &type_id))
    .then_some(type_id)
}

fn native_type_inventory() -> &'static Value {
    static INVENTORY: OnceLock<Value> = OnceLock::new();
    INVENTORY.get_or_init(|| {
        serde_json::from_str(include_str!("../../scripts/type-inventory.json"))
            .expect("native type inventory is valid JSON")
    })
}

pub fn source_type_declaration_bindings(
    connector_id: &str,
    type_id: &str,
    definition: &change_event::V04TableDefinition,
) -> Vec<Value> {
    definition
        .columns
        .iter()
        .filter(|column| source_column_matches_type_id(connector_id, type_id, column))
        .map(|column| {
            let catalog_type_identity = postgres_catalog_type_identity(type_id).map(
                |(schema, name, definition_digest)| {
                    json!({
                        "schema": schema,
                        "name": name,
                        "definition_digest": definition_digest,
                        "native_declaration": column.native_type
                    })
                },
            );
            let mut binding = json!({
                "column_name": column.name,
                "native_type": column.native_type,
                "declaration_digest": change_event::stable_digest(&(column.ordinal, &column.name, &column.native_type)),
                "catalog_type_identity": catalog_type_identity
            });
            if let Some(source_type_identity) = &column.source_type_identity {
                binding["source_type_identity"] = json!(source_type_identity);
            }
            binding
        })
        .collect()
}

pub fn source_column_matches_type_id(
    connector_id: &str,
    type_id: &str,
    column: &change_event::V04ColumnDefinition,
) -> bool {
    let Some((schema, name, _)) = postgres_catalog_type_identity(type_id) else {
        return source_type_id_matches_declaration(connector_id, type_id, &column.native_type);
    };
    let Some(version) = connector_id.strip_prefix("postgresql_") else {
        return false;
    };
    if !column
        .source_type_identity
        .as_deref()
        .is_some_and(|identity| postgres_source_identity_matches_type_id(identity, type_id))
    {
        return false;
    }
    source_type_id_matches_declaration(connector_id, type_id, &column.native_type)
        || (schema != "pg_catalog"
            && !name.starts_with('_')
            && column.native_type.trim_start().starts_with("enum(")
            && postgresql_15::source_type_mapping_for_version(version, &column.native_type)
                .is_ok_and(|mapping| {
                    matches!(mapping.logical_type, change_event::LogicalType::Enum { .. })
                        && column.logical_type.as_ref() == Some(&mapping.logical_type)
                }))
}

fn postgres_source_identity_matches_type_id(source_identity: &str, type_id: &str) -> bool {
    let Some(identity) = source_identity.strip_prefix("postgresql.pg_type.v1:") else {
        return false;
    };
    let Some((oid, qualified_identity)) = identity.split_once(':') else {
        return false;
    };
    let Some((qualified_name, definition_digest)) = qualified_identity.rsplit_once(':') else {
        return false;
    };
    oid.parse::<u32>().is_ok()
        && !qualified_name.is_empty()
        && definition_digest.len() == 64
        && definition_digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
        && type_id
            .strip_prefix("dynamic:postgresql.instance.")
            .is_some_and(|identity| identity == qualified_identity)
}

fn postgres_catalog_type_identity(type_id: &str) -> Option<(String, String, String)> {
    let identity = type_id.strip_prefix("dynamic:postgresql.instance.")?;
    let (qualified_name, digest) = identity.rsplit_once(':')?;
    let (schema, name) = qualified_name.rsplit_once('.')?;
    (!schema.is_empty() && !name.is_empty())
        .then(|| (schema.to_owned(), name.to_owned(), digest.to_owned()))
}

fn declaration_names_catalog_type(declaration: &str, schema: &str, name: &str) -> bool {
    let Some(path) = postgres_declaration_identifier_path(declaration) else {
        return false;
    };
    match path.as_slice() {
        [declared_name] => declared_name == name,
        [declared_schema, declared_name] => declared_schema == schema && declared_name == name,
        _ => false,
    }
}

fn postgres_declaration_identifier_path(declaration: &str) -> Option<Vec<String>> {
    let base = declaration.trim().trim_end_matches("[]").trim_end();
    let mut path = Vec::new();
    let mut part = String::new();
    let mut chars = base.chars().peekable();
    let mut quoted = false;
    let mut closed_quote = false;
    while let Some(ch) = chars.next() {
        if quoted {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    part.push('"');
                    chars.next();
                } else {
                    quoted = false;
                    closed_quote = true;
                }
            } else {
                part.push(ch);
            }
        } else if ch == '"' && part.is_empty() && !closed_quote {
            quoted = true;
        } else if ch == '.' {
            if part.is_empty() {
                return None;
            }
            path.push(std::mem::take(&mut part));
            closed_quote = false;
        } else if ch == '(' {
            break;
        } else if !ch.is_whitespace() {
            if closed_quote || ch == '"' || ch == '`' {
                return None;
            }
            part.push(ch.to_ascii_lowercase());
        }
    }
    if quoted || part.is_empty() {
        return None;
    }
    path.push(part);
    Some(path)
}

#[allow(dead_code)]
pub fn source_type_evidence_ids(connector_id: &str, declaration: &str) -> Vec<String> {
    let native = source_native_type_ids(connector_id, [declaration.to_owned()]);
    if !native.is_empty() {
        return native;
    }
    if connector_id.starts_with("postgresql_") && normalize_declaration(declaration).ends_with("[]")
    {
        return vec!["dynamic:postgresql.arrays".to_owned()];
    }
    Vec::new()
}

/// Return per-column receipt identities, replacing a PostgreSQL type-family
/// fallback with the exact catalog instance bound to this captured definition.
pub fn source_type_evidence_ids_for_column(
    connector_id: &str,
    column: &change_event::V04ColumnDefinition,
) -> Vec<String> {
    let mut type_ids = source_type_evidence_ids(connector_id, &column.native_type);
    let has_family_identity = type_ids.iter().any(|type_id| {
        type_id.starts_with("dynamic:postgresql.")
            && !type_id.starts_with("dynamic:postgresql.instance.")
    });

    if has_family_identity || type_ids.is_empty() {
        if let Some(exact_type_id) = source_catalog_instance_type_id(connector_id, column) {
            type_ids.retain(|type_id| {
                !type_id.starts_with("dynamic:postgresql.")
                    || type_id.starts_with("dynamic:postgresql.instance.")
            });
            type_ids.push(exact_type_id);
        } else if has_family_identity {
            type_ids.retain(|type_id| {
                !type_id.starts_with("dynamic:postgresql.")
                    || type_id.starts_with("dynamic:postgresql.instance.")
            });
        }
    }

    type_ids.sort();
    type_ids.dedup();
    type_ids
}

fn source_declaration_identity(connector_id: &str, declaration: &str) -> String {
    let normalized = normalize_declaration(declaration);
    if connector_id.starts_with("mysql_") {
        return normalized
            .split(['(', ' ', '\t'])
            .next()
            .unwrap_or_default()
            .to_owned();
    }
    normalized
}

fn source_declaration_family_identity(connector_id: &str, declaration: &str) -> String {
    let identity = source_declaration_identity(connector_id, declaration);
    let Some(open) = identity.find('(') else {
        return identity;
    };
    let Some(relative_close) = identity[open + 1..].find(')') else {
        return identity;
    };
    let close = open + 1 + relative_close;
    format!(
        "{} {}",
        identity[..open].trim(),
        identity[close + 1..].trim()
    )
    .trim()
    .to_owned()
}

#[allow(dead_code)]
fn normalize_declaration(declaration: &str) -> String {
    declaration
        .trim()
        .to_ascii_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn workspace_root() -> Result<PathBuf, std::io::Error> {
    let mut root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    while !root.join("scripts/type-inventory.json").is_file() {
        if !root.pop() {
            return Err(std::io::Error::other(
                "could not locate workspace type inventory",
            ));
        }
    }
    root.canonicalize()
}
