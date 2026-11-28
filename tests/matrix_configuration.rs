use std::collections::BTreeSet;

use serde_json::Value;

#[test]
fn postgresql_jsonpath_has_a_native_type_identity_on_every_source_version() {
    let inventory: Value = serde_json::from_str(include_str!("../scripts/type-inventory.json"))
        .expect("type inventory must be valid JSON");
    let native_type = inventory["types"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == "postgresql.jsonpath")
        .expect("jsonpath is a storable PostgreSQL built-in type");
    let profile_id = native_type["declaration_profile"].as_str().unwrap();
    let profile = &inventory["native_declaration_profiles"][profile_id];
    assert_eq!(profile["examples"], serde_json::json!(["jsonpath"]));
    assert_eq!(
        profile["connectors"],
        serde_json::json!(["postgresql_15", "postgresql_16", "postgresql_17"])
    );
    assert_eq!(profile["storable"], true);
    assert_eq!(
        native_type["qualification_case_ids"],
        serde_json::json!(["postgresql_jsonpath"]),
        "jsonpath needs its own source-representation qualification fixture"
    );
}

#[test]
fn issue_15_keeps_its_local_four_by_four_matrix_in_the_six_database_roster() {
    let matrix: Value = serde_json::from_str(include_str!("../scripts/test-matrix.json"))
        .expect("test matrix must be valid JSON");
    let inventory: Value = serde_json::from_str(include_str!("../scripts/type-inventory.json"))
        .expect("type inventory must be valid JSON");
    let databases = inventory["connectors"]
        .as_array()
        .expect("type inventory connectors must be an array");
    let expected: Vec<_> = databases
        .iter()
        .map(|item| item["id"].as_str().unwrap())
        .collect();
    assert!(
        matrix.get("databases").is_none(),
        "type inventory owns the connector roster"
    );
    assert_eq!(expected.len(), 6);
    assert!(expected.contains(&"mysql_5_7"));
    assert!(expected.contains(&"postgresql_17"));

    let suite = matrix["suites"]
        .as_array()
        .unwrap()
        .iter()
        .find(|suite| suite["id"] == "connector_matrix.local")
        .expect("Issue #15 requires a shared local matrix suite");
    for suite in matrix["suites"].as_array().unwrap() {
        for database in suite["databases"].as_array().unwrap() {
            assert!(
                expected.contains(&database.as_str().unwrap()),
                "test suite references a connector missing from the type inventory"
            );
        }
    }
    assert_eq!(suite["mode"], "Local");
    let suite_databases = suite["databases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        suite_databases,
        ["mysql_5_7", "mysql_8_0", "mysql_8_4", "postgresql_15"]
    );
    let stages = suite["stages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(stages, ["ChangeEvent", "Sql"]);
}

#[test]
fn issue_57_registers_live_components_and_capability_invalidation_without_claiming_live_routes() {
    let config: Value = serde_json::from_str(include_str!("../scripts/qualification-matrix.json"))
        .expect("qualification matrix must be valid JSON");
    let matrix: Value = serde_json::from_str(include_str!("../scripts/test-matrix.json"))
        .expect("test matrix must be valid JSON");
    let inventory: Value = serde_json::from_str(include_str!("../scripts/type-inventory.json"))
        .expect("type inventory must be valid JSON");
    let type_roster = inventory["connectors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(
        config.get("databases").is_none(),
        "type inventory owns the connector roster"
    );
    assert!(
        config["live_qualification"]
            .get("source_fixture_roster")
            .is_none()
    );

    let sources = config["live_qualification"]["sources"].as_array().unwrap();
    let sinks = config["live_qualification"]["sinks"].as_array().unwrap();
    assert_eq!(sources.len(), 6);
    assert_eq!(sinks.len(), 6);
    assert_eq!(
        sources
            .iter()
            .map(|entry| entry["database"].as_str().unwrap())
            .collect::<Vec<_>>(),
        type_roster
    );
    assert_eq!(
        sinks
            .iter()
            .map(|entry| entry["database"].as_str().unwrap())
            .collect::<Vec<_>>(),
        type_roster
    );
    assert!(
        !config["live_qualification"]["route_smoke"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let recovery_suites = config["live_qualification"]["transaction_recovery"]
        .as_array()
        .unwrap();
    let expected_recovery = [
        "transaction_recovery.common",
        "mysql_5_7.v04_manual_rollback_worker_helper",
        "mysql_5_7.v04_post_commit_ack_simulation_worker_helper",
        "mysql_8_0.v04_manual_rollback_worker_helper",
        "mysql_8_0.v04_post_commit_ack_simulation_worker_helper",
        "mysql_8_4.v04_manual_rollback_worker_helper",
        "mysql_8_4.v04_post_commit_ack_simulation_worker_helper",
        "mysql_5_7.v04_commit_resolution_cursor",
        "mysql_8_0.v04_commit_resolution_cursor",
        "mysql_8_4.v04_commit_resolution_cursor",
        "postgresql.v04_commit_resolution_cursor",
        "postgresql_15.v04_commit_connection_loss",
    ];
    assert_eq!(
        recovery_suites
            .iter()
            .map(|suite| suite.as_str().unwrap())
            .collect::<Vec<_>>(),
        expected_recovery,
        "the live recovery gate must register offline recovery and real-driver fault suites for all sink families"
    );
    let capability_invalidation = config["live_qualification"]["capability_invalidation"]
        .as_array()
        .unwrap();
    assert_eq!(capability_invalidation.len(), 1);
    for (database, expected_suite) in [
        ("postgresql_15", "postgresql_15.representation_carriers"),
        ("postgresql_16", "postgresql_16.representation_carriers"),
        ("postgresql_17", "postgresql_17.representation_carriers"),
    ] {
        let sink = sinks
            .iter()
            .find(|sink| sink["database"] == database)
            .expect("each PostgreSQL version is a live sink component");
        assert!(
            sink["additional_suites"]
                .as_array()
                .unwrap()
                .iter()
                .any(|suite| suite == expected_suite),
            "the PostgreSQL carrier suite must gate {database} qualification"
        );
    }
    let suites = matrix["suites"].as_array().unwrap();
    let web_previews = config["live_qualification"]["v04_web_preview"]
        .as_array()
        .unwrap();
    for source in &type_roster {
        let suite_id = format!("{source}.v04_web_preview_to_postgresql_15");
        assert!(
            web_previews.iter().any(|suite| suite == &suite_id)
                && suites
                    .iter()
                    .any(|suite| suite["id"] == suite_id && suite["mode"] == "Live"),
            "the PostgreSQL 15 Web preview gate must include {source}"
        );
    }
    for (database, suite_id, sink_host_env, sink_port_env) in [
        (
            "mysql_5_7",
            "mysql_5_7.web_same_version_all_types",
            "CDC_MYSQL57_SINK_HOST",
            "CDC_MYSQL57_SINK_PORT",
        ),
        (
            "mysql_8_0",
            "mysql_8_0.web_same_version_all_types",
            "CDC_MYSQL80_SINK_HOST",
            "CDC_MYSQL80_SINK_PORT",
        ),
        (
            "mysql_8_4",
            "mysql_8_4.web_same_version_all_types",
            "CDC_MYSQL84_SINK_HOST",
            "CDC_MYSQL84_SINK_PORT",
        ),
    ] {
        let route = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .unwrap_or_else(|| panic!("missing same-version Web route for {database}"));
        assert_eq!(route["category"], "route_smoke");
        assert!(
            route["required_for_live_qualified"] == false
                && route["required_env"].as_array().is_some_and(|env| {
                    env.iter().any(|name| name == sink_host_env)
                        && env.iter().any(|name| name == sink_port_env)
                }),
            "same-version Web E2E for {database} is optional and requires a separate target host and port"
        );
        assert!(
            !config["live_qualification"]["route_smoke"]
                .as_array()
                .unwrap()
                .iter()
                .any(|configured| configured == suite_id),
            "same-version MySQL Web E2E must not block adapter composition qualification"
        );
    }
    assert_eq!(
        config["same_version_mysql_route_policy"]["verification_mode"],
        "COMPONENTS_COMPOSED_MYSQL_SELF_ROUTE"
    );

    let registered_source_suites = suites
        .iter()
        .filter(|suite| suite["category"] == "source")
        .map(|suite| suite["id"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    let mut required_source_suites = BTreeSet::new();
    for source in sources {
        required_source_suites.insert(source["suite"].as_str().unwrap());
        for suite in source["additional_suites"].as_array().unwrap() {
            required_source_suites.insert(suite.as_str().unwrap());
        }
    }
    for suite in required_source_suites {
        assert!(
            registered_source_suites.contains(suite),
            "qualification source suite {suite} must be registered in the test matrix"
        );
    }
    for major in [15, 16, 17] {
        let database = format!("postgresql_{major}");
        let suite_id = format!("{database}.postgis_spatial");
        let source = sources
            .iter()
            .find(|source| source["database"] == database)
            .expect("each PostgreSQL version is a live source component");
        assert!(
            source["additional_suites"]
                .as_array()
                .unwrap()
                .iter()
                .any(|suite| suite == &suite_id),
            "PostGIS geometry and geography must gate {database} source qualification"
        );
        assert!(
            suites.iter().any(|suite| {
                suite["id"] == suite_id && suite["required_for_live_qualified"] == true
            }),
            "{suite_id} must be a required live suite"
        );
    }
    for (database, expected_suite) in [
        ("mysql_5_7", "mysql_5_7.visible_type_catalog"),
        ("mysql_8_0", "mysql_8_0.visible_type_catalog"),
        ("mysql_8_4", "mysql_8_4.visible_type_catalog"),
    ] {
        assert!(
            suites.iter().any(|suite| suite["id"] == expected_suite
                && suite["required_for_live_qualified"] == true),
            "the visible MySQL type catalog suite must gate {database} qualification"
        );
    }
    let mysql_snapshot_suite = suites
        .iter()
        .find(|suite| suite["id"] == "mysql.all_types_snapshot_round_trip")
        .expect("all native MySQL types must have a live full-snapshot round-trip suite");
    assert_eq!(mysql_snapshot_suite["mode"], "Live");
    assert_eq!(
        mysql_snapshot_suite["databases"],
        serde_json::json!(["mysql_5_7", "mysql_8_0", "mysql_8_4"])
    );
    assert_eq!(
        mysql_snapshot_suite["stages"],
        serde_json::json!(["Read", "Sql"])
    );
    let postgres_builtin_capture_suites: BTreeSet<_> = suites
        .iter()
        .filter(|suite| {
            suite["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("postgresql_") && id.ends_with(".builtins"))
        })
        .map(|suite| suite["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        postgres_builtin_capture_suites,
        BTreeSet::from([
            "postgresql_15.builtins",
            "postgresql_16.builtins",
            "postgresql_17.builtins",
        ])
    );
    for suite in suites.iter().filter(|suite| {
        suite["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("postgresql_") && id.ends_with(".builtins"))
    }) {
        assert_eq!(suite["mode"], "Live");
        assert_eq!(suite["category"], "source");
        assert!(
            suite["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|argument| argument == "live_builtin_capture")
        );
        assert!(suite["args"].as_array().unwrap().iter().any(|argument| {
            argument
                .as_str()
                .is_some_and(|argument| argument.ends_with("_all_builtin_types_capture"))
        }));
    }
    let postgres_recursive_capture_suites: BTreeSet<_> = suites
        .iter()
        .filter(|suite| {
            suite["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("postgresql_") && id.ends_with(".recursive_types"))
        })
        .map(|suite| suite["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        postgres_recursive_capture_suites,
        BTreeSet::from([
            "postgresql_15.recursive_types",
            "postgresql_16.recursive_types",
            "postgresql_17.recursive_types",
        ])
    );
    for suite in suites.iter().filter(|suite| {
        suite["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("postgresql_") && id.ends_with(".recursive_types"))
    }) {
        assert_eq!(suite["mode"], "Live");
        assert_eq!(suite["category"], "source");
        assert!(
            suite["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|argument| { argument == "live_builtin_capture" })
        );
        assert!(suite["args"].as_array().unwrap().iter().any(|argument| {
            argument
                .as_str()
                .is_some_and(|argument| argument.ends_with("_recursive_type_capture"))
        }));
    }
    let all_mysql_type_capture_suites: BTreeSet<_> = suites
        .iter()
        .filter(|suite| {
            suite["id"]
                .as_str()
                .is_some_and(|id| id.ends_with(".all_types_capture"))
        })
        .map(|suite| suite["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        all_mysql_type_capture_suites,
        BTreeSet::from([
            "mysql_5_7.all_types_capture",
            "mysql_8_0.all_types_capture",
            "mysql_8_4.all_types_capture",
        ])
    );
    assert!(
        suites
            .iter()
            .filter(|suite| suite["category"] == "sink")
            .count()
            >= 26
    );
    for version in ["mysql_5_7", "mysql_8_0", "mysql_8_4"] {
        let id = format!("{version}.v04_uuid_singleton_unique_carrier");
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == id)
            .expect("UUID singleton unique Sink suite is registered");
        assert_eq!(suite["category"], "sink");
        assert_eq!(suite["stages"], serde_json::json!(["Sql"]));
    }
    let all_mysql_target_schema = suites
        .iter()
        .find(|suite| suite["id"] == "mysql.all_types_v04_target_schema")
        .expect("all MySQL type target schema suite is registered");
    assert_eq!(all_mysql_target_schema["mode"], "Live");
    assert_eq!(all_mysql_target_schema["category"], "sink");
    assert_eq!(
        all_mysql_target_schema["stages"],
        serde_json::json!(["Sql"])
    );
    assert_eq!(all_mysql_target_schema["required_for_live_qualified"], true);
    assert_eq!(
        all_mysql_target_schema["source_fixtures"],
        serde_json::json!(["mysql_5_7", "mysql_8_0", "mysql_8_4"])
    );
    assert_eq!(
        all_mysql_target_schema["databases"],
        serde_json::json!([
            "mysql_5_7",
            "mysql_8_0",
            "mysql_8_4",
            "postgresql_15",
            "postgresql_16",
            "postgresql_17"
        ])
    );
    assert!(
        all_mysql_target_schema["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|argument| argument
                == "all_mysql_type_recommendations_create_and_probe_on_every_sink_version")
    );
    let all_postgresql_target_schema = suites
        .iter()
        .find(|suite| suite["id"] == "postgresql.all_types_v04_target_schema")
        .expect("all PostgreSQL type target schema suite is registered");
    assert_eq!(all_postgresql_target_schema["mode"], "Live");
    assert_eq!(all_postgresql_target_schema["category"], "sink");
    assert_eq!(
        all_postgresql_target_schema["stages"],
        serde_json::json!(["Sql"])
    );
    assert_eq!(
        all_postgresql_target_schema["required_for_live_qualified"],
        true
    );
    assert_eq!(
        all_postgresql_target_schema["source_fixtures"],
        serde_json::json!(["postgresql_15", "postgresql_16", "postgresql_17"])
    );
    assert_eq!(
        all_postgresql_target_schema["databases"],
        all_mysql_target_schema["databases"]
    );
    assert!(
        all_postgresql_target_schema["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|argument| argument
                == "all_postgresql_type_recommendations_create_and_probe_on_every_sink_version")
    );
    let postgresql_builtin_insert = suites
        .iter()
        .find(|suite| suite["id"] == "postgresql.all_types_v04_insert_to_mysql_sinks")
        .expect("PostgreSQL built-in v0.4 INSERT must have live MySQL Sink routes");
    assert_eq!(postgresql_builtin_insert["mode"], "Live");
    assert_eq!(postgresql_builtin_insert["category"], "route_smoke");
    assert_eq!(
        postgresql_builtin_insert["stages"],
        serde_json::json!(["Read", "ChangeEvent", "Sql"])
    );
    assert_eq!(
        postgresql_builtin_insert["stage_databases"],
        serde_json::json!({
            "Read": ["postgresql_15", "postgresql_16", "postgresql_17"],
            "ChangeEvent": ["postgresql_15", "postgresql_16", "postgresql_17"],
            "Sql": ["mysql_5_7", "mysql_8_0", "mysql_8_4"]
        })
    );
    assert_eq!(
        postgresql_builtin_insert["required_for_live_qualified"],
        true
    );
    assert_eq!(
        postgresql_builtin_insert["databases"],
        all_postgresql_target_schema["databases"]
    );
    assert!(
        postgresql_builtin_insert["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|argument| argument == "postgresql_all_builtin_types_v04_insert_to_mysql_sinks")
    );
    let all_mysql_dml = suites
        .iter()
        .find(|suite| suite["id"] == "mysql.all_types_v04_dml_to_distinct_sinks")
        .expect("all MySQL type DML route suite is registered");
    assert_eq!(all_mysql_dml["mode"], "Live");
    assert_eq!(all_mysql_dml["category"], "route_smoke");
    assert_eq!(
        all_mysql_dml["stages"],
        serde_json::json!(["Read", "ChangeEvent", "Sql"])
    );
    assert_eq!(
        all_mysql_dml["stage_databases"],
        serde_json::json!({
            "Read": ["mysql_5_7", "mysql_8_0", "mysql_8_4"],
            "ChangeEvent": ["mysql_5_7", "mysql_8_0", "mysql_8_4"],
            "Sql": ["mysql_5_7", "mysql_8_0", "mysql_8_4", "postgresql_15", "postgresql_16", "postgresql_17"]
        })
    );
    assert_eq!(all_mysql_dml["required_for_live_qualified"], true);
    assert_eq!(
        all_mysql_dml["databases"],
        all_mysql_target_schema["databases"]
    );
    assert!(
        all_mysql_dml["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|argument| argument == "mysql_full_type_dml_applies_to_distinct_sinks")
    );
    for (suite_id, test_name) in [
        (
            "mysql_5_7.v04_offset_time_carrier",
            "mysql57_v04_live_offset_time_carrier",
        ),
        (
            "mysql_8_0.v04_offset_time_carrier",
            "mysql80_v04_live_offset_time_carrier",
        ),
        (
            "mysql_8_4.v04_offset_time_carrier",
            "mysql84_v04_live_offset_time_carrier",
        ),
    ] {
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .unwrap_or_else(|| panic!("offset-time read-back suite {suite_id} is registered"));
        assert_eq!(suite["mode"], "Live");
        assert_eq!(suite["category"], "sink");
        assert_eq!(suite["stages"], serde_json::json!(["Sql"]));
        assert!(
            suite["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|argument| argument == test_name)
        );
    }
    for suite_id in [
        "mysql_5_7.representation_carriers",
        "mysql_8_0.representation_carriers",
        "mysql_8_4.representation_carriers",
    ] {
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .unwrap_or_else(|| panic!("representation read-back suite {suite_id} is registered"));
        assert_eq!(suite["mode"], "Live");
        assert_eq!(suite["category"], "sink");
        assert!(suite["args"].as_array().unwrap().iter().any(|argument| {
            argument.as_str().is_some_and(|argument| {
                argument.ends_with("_live_representation_readback_and_checkpoint")
            })
        }));
    }
    for suite_id in [
        "postgresql_15.representation_carriers",
        "postgresql_16.representation_carriers",
        "postgresql_17.representation_carriers",
    ] {
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .unwrap_or_else(|| panic!("PostgreSQL carrier suite {suite_id} is registered"));
        assert_eq!(suite["mode"], "Live");
        assert_eq!(suite["category"], "sink");
        assert_eq!(suite["required_for_live_qualified"], true);
        assert_eq!(
            suite["source_fixtures"],
            serde_json::json!(["postgresql_15"])
        );
        assert!(suite["args"].as_array().unwrap().iter().any(|argument| {
            argument.as_str().is_some_and(|argument| {
                argument.ends_with("_sink_representation_carriers_live_qualification")
            })
        }));
    }
    for suite_id in expected_recovery {
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .unwrap_or_else(|| panic!("recovery suite {suite_id} is registered"));
        assert_eq!(
            suite["mode"],
            if suite_id == "transaction_recovery.common" {
                "Recovery"
            } else {
                "Live"
            }
        );
        assert_eq!(suite["category"], "transaction_recovery");
        assert_eq!(suite["required_for_live_qualified"], false);
        if suite_id == "postgresql.v04_commit_resolution_cursor" {
            assert_eq!(
                suite["stage_databases"],
                serde_json::json!({
                    "Read": ["mysql_5_7", "mysql_8_0", "mysql_8_4"],
                    "ChangeEvent": ["mysql_5_7", "mysql_8_0", "mysql_8_4"],
                    "Sql": ["postgresql_15", "postgresql_16", "postgresql_17"]
                })
            );
        }
    }
    let invalidation_suite = suites
        .iter()
        .find(|suite| suite["id"] == capability_invalidation[0])
        .expect("live capability invalidation must have a registered suite");
    assert_eq!(invalidation_suite["mode"], "Live");
    assert_eq!(invalidation_suite["category"], "capability_invalidation");
    assert_eq!(invalidation_suite["required_for_live_qualified"], true);
    for key in [
        "CDC_MYSQL_HOST",
        "CDC_MYSQL57_PORT",
        "CDC_MYSQL_READER_USER",
        "CDC_MYSQL_READER_PASSWORD",
        "CDC_MYSQL_WRITER_USER",
        "CDC_MYSQL_WRITER_PASSWORD",
        "PG_CDC_HOST",
        "PG_CDC_PORT",
        "PG_CDC_ADMIN_USER",
        "PG_CDC_READER_USER",
        "PG_CDC_WRITER_USER",
        "PG_CDC_TEST_PASSWORD",
    ] {
        assert!(
            invalidation_suite["required_env"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value == key),
            "live capability invalidation must require {key}"
        );
    }
    assert!(
        invalidation_suite["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|arg| {
                arg.as_str().is_some_and(|arg| {
                    arg.contains("live_postgresql15_target_schema_change_invalidates_saved_plan")
                })
            })
    );
    for source in sources {
        let suite_id = source["suite"].as_str().unwrap();
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .expect("every Source component must have a registered live suite");
        assert_eq!(suite["category"], "source");
        let database = source["database"].as_str().unwrap();
        let expected_type_suites: Vec<String> = match database {
            "mysql_5_7" | "mysql_8_0" | "mysql_8_4" => {
                vec![
                    format!("{database}.all_types_capture"),
                    format!("{database}.all_types_capture_v04"),
                    format!("{database}.v04_declaration_boundaries"),
                    format!("{database}.v04_source_dml"),
                    format!("{database}.visible_type_catalog"),
                ]
            }
            "postgresql_15" | "postgresql_16" | "postgresql_17" => {
                let mut suites = Vec::new();
                if database != "postgresql_15" {
                    // PG15's primary capture suite already runs definition replay.
                    suites.push(format!("{database}.v04_definition_replay"));
                }
                suites.extend([
                    format!("{database}.builtins"),
                    format!("{database}.all_types_capture_v04"),
                    format!("{database}.recursive_types"),
                    format!("{database}.postgis_spatial"),
                ]);
                suites
            }
            _ => unreachable!("six connector roster is fixed"),
        };
        let additional = source["additional_suites"].as_array().unwrap();
        assert_eq!(
            additional
                .iter()
                .map(|value| value.as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            expected_type_suites,
            "every Source qualification must require its all-native-type fixtures"
        );
        for additional_suite in additional {
            let id = additional_suite.as_str().unwrap();
            let definition = suites
                .iter()
                .find(|candidate| candidate["id"] == id)
                .expect("all-native-type Source fixture must be registered");
            assert_eq!(definition["category"], "source");
            assert_eq!(definition["required_for_live_qualified"], true);
            assert!(
                definition["databases"]
                    .as_array()
                    .unwrap()
                    .contains(&serde_json::json!(database))
            );
        }
        if let Some(major) = source["database"]
            .as_str()
            .unwrap()
            .strip_prefix("postgresql_")
        {
            let prefix = if major == "15" {
                "PG_CDC".to_owned()
            } else {
                format!("PG_CDC{major}")
            };
            for key in [
                "HOST",
                "PORT",
                "ADMIN_USER",
                "READER_USER",
                "WRITER_USER",
                "TEST_PASSWORD",
            ] {
                assert!(
                    suite["required_env"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|value| value == &format!("{prefix}_{key}")),
                    "{suite_id} must require {prefix}_{key}"
                );
            }
            if major == "15" {
                assert!(suite["args"].as_array().unwrap().iter().any(|arg| {
                    arg.as_str()
                        .is_some_and(|arg| arg.contains("postgres15_capture_and_replay"))
                }));
            } else {
                let args = suite["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_str().unwrap())
                    .collect::<Vec<_>>();
                assert!(args.contains(&"-p") && args.contains(&"cdc-binlog-tail"));
                assert!(args.contains(&format!("postgres{major}_public_source_capture").as_str()));
            }
        }
    }
    for sink in sinks {
        let suite_id = sink["suite"].as_str().unwrap();
        let suite = suites
            .iter()
            .find(|suite| suite["id"] == suite_id)
            .expect("every Sink component must have a registered live suite");
        let database = sink["database"].as_str().unwrap();
        let carrier_suite = format!("{database}.representation_carriers");
        assert!(
            sink["additional_suites"]
                .as_array()
                .unwrap()
                .iter()
                .any(|candidate| candidate == &serde_json::json!(carrier_suite)),
            "all LogicalValue variants and source representations must qualify {database}"
        );
        let carrier_definition = suites
            .iter()
            .find(|candidate| candidate["id"] == carrier_suite)
            .expect("every Sink must register a carrier qualification suite");
        assert_eq!(carrier_definition["required_for_live_qualified"], true);
        assert!(
            suite.get("source_fixtures").is_none(),
            "primary sink suites derive canonical fixtures instead of duplicating the roster"
        );
        if let Some(major) = sink["database"]
            .as_str()
            .unwrap()
            .strip_prefix("postgresql_")
        {
            let prefix = if major == "15" {
                "PG_CDC".to_owned()
            } else {
                format!("PG_CDC{major}")
            };
            for key in ["HOST", "PORT", "ADMIN_USER", "WRITER_USER", "TEST_PASSWORD"] {
                assert!(
                    suite["required_env"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|value| value == &format!("{prefix}_{key}")),
                    "{} must require {prefix}_{key}",
                    suite["id"]
                );
            }
            assert!(suite["args"].as_array().unwrap().iter().any(|arg| {
                arg.as_str().is_some_and(|arg| {
                    arg.contains(&format!("postgres{major}_public_sink_apply"))
                        || (major == "15" && arg.contains("postgres15_writes_sql_transaction"))
                })
            }));
            let native_type_suite =
                format!("{}.native_type_apply", sink["database"].as_str().unwrap());
            assert!(
                sink["additional_suites"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| { entry == &serde_json::json!(native_type_suite) })
            );
            let native_type_definition = suites
                .iter()
                .find(|entry| entry["id"] == native_type_suite)
                .expect("every PostgreSQL Sink must qualify native logical values");
            assert_eq!(native_type_definition["required_for_live_qualified"], true);
            assert_eq!(native_type_definition["category"], "sink");
            assert_eq!(
                native_type_definition["source_fixtures"],
                serde_json::json!(["postgresql_15"])
            );
            assert!(
                native_type_definition["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|arg| {
                        arg.as_str().is_some_and(|arg| {
                            arg.contains(&format!("postgres{major}_writes_native_type_values"))
                        })
                    })
            );
            let postgis_suite = format!("{database}.postgis_native_sink");
            assert!(
                sink["additional_suites"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry == &serde_json::json!(postgis_suite))
            );
            let postgis_definition = suites
                .iter()
                .find(|entry| entry["id"] == postgis_suite)
                .expect("native PostGIS sink qualification must be registered");
            assert_eq!(postgis_definition["category"], "sink");
            assert_eq!(postgis_definition["required_for_live_qualified"], true);
            assert!(
                postgis_definition["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|arg| {
                        arg.as_str().is_some_and(|arg| {
                            arg.contains(&format!("postgres{major}_postgis_native_sink"))
                        })
                    })
            );
            let name_probe_suite = format!("{database}.spatial_name_probe");
            assert!(
                sink["additional_suites"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry == &serde_json::json!(name_probe_suite))
            );
            let name_probe_definition = suites
                .iter()
                .find(|entry| entry["id"] == name_probe_suite)
                .expect("user-defined names resembling PostGIS must be probed live");
            assert_eq!(name_probe_definition["category"], "sink");
            assert_eq!(name_probe_definition["required_for_live_qualified"], true);
        }
    }
    for suite_id in config["live_qualification"]["route_smoke"]
        .as_array()
        .unwrap()
    {
        let route = suites
            .iter()
            .find(|suite| suite["id"] == *suite_id)
            .unwrap_or_else(|| panic!("route-smoke suite {} is not registered", suite_id));
        assert_eq!(route["mode"], "Live");
        assert_eq!(route["category"], "route_smoke");
    }
}

#[test]
fn issue_37_live_status_failure_semantics_are_not_offline_pass() {
    fn status(unsupported: bool, source: Option<&str>, sink: Option<&str>) -> &'static str {
        if unsupported {
            "UNSUPPORTED"
        } else if source == Some("FAIL") || sink == Some("FAIL") {
            "FAIL"
        } else if source == Some("PASS") && sink == Some("PASS") {
            "PASS"
        } else {
            "REQUIRES_LIVE"
        }
    }

    assert_eq!(status(false, Some("PASS"), Some("PASS")), "PASS");
    assert_eq!(status(false, Some("FAIL"), Some("PASS")), "FAIL");
    assert_eq!(status(false, Some("PASS"), None), "REQUIRES_LIVE");
    assert_eq!(status(true, Some("PASS"), Some("PASS")), "UNSUPPORTED");
    assert_ne!(status(false, Some("PASS"), Some("PASS")), "OFFLINE_PASS");
}
