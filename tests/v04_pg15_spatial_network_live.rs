use change_event::{Datum, LogicalType, LogicalValue, V04JsonReader, V04Transaction, validate};
use sqlx::{Connection, PgConnection, Row};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    io::{self, Cursor},
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "support/postgres_env.rs"]
mod postgres_env;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::test]
#[ignore = "requires a live PostgreSQL 15 Sink"]
async fn pg16_network_values_apply_and_read_back_on_pg15() -> TestResult {
    let captured =
        include_str!("fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl");
    let batch = V04JsonReader::new(Cursor::new(captured))
        .next_transaction()?
        .ok_or("missing PostgreSQL 16 canonical INSERT")?;
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("pg15_network_{nonce}");
    let mut definition = batch.definitions()[0].clone();
    definition.table = table.clone();
    let definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    for change in &mut transaction.changes {
        change.table = table.clone();
    }
    let renamed = V04Transaction::new(
        validate(transaction).map_err(io::Error::other)?,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )?;
    let selected = [
        "id",
        "cidr_value",
        "inet_value",
        "macaddr_value",
        "macaddr8_value",
        "point_value",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    let route = BTreeMap::from([((definition.schema.clone(), table.clone()), selected.clone())]);
    let projected = renamed
        .project_for_route(&route)?
        .ok_or("network INSERT was filtered")?;
    let sink = postgresql_15::SinkAdapter::new();
    let columns = definition
        .columns
        .iter()
        .filter(|column| selected.contains(&column.name))
        .map(|column| {
            let recommended = sink.recommend_v04_column(&definition, &column.name)?;
            if column.name == "point_value" {
                assert_eq!(recommended.native_type, "bytea");
                assert_eq!(recommended.representation, "SOURCE_REPRESENTATION_CARRIER");
            } else {
                assert_eq!(recommended.representation, "NATIVE");
            }
            Ok::<_, io::Error>(format!(
                "\"{}\" {}{}",
                column.name,
                recommended.native_type,
                if column.name == "id" {
                    " PRIMARY KEY"
                } else {
                    ""
                }
            ))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let password = std::env::var("PG_CDC_TEST_PASSWORD")?;
    let admin_user = postgres_env::setting("15", "ADMIN_USER", "postgres");
    let writer_user = postgres_env::setting("15", "WRITER_USER", "postgresql_writer");
    let mut admin =
        PgConnection::connect_with(&postgres_env::options("15", &admin_user, &password)).await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\" ({})",
        columns.join(", ")
    )))
    .execute(&mut admin)
    .await?;
    let task = format!("pg15_network_{nonce}");
    let result = async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting("15", "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(postgres_env::setting("15", "PORT", "54321").parse()?);
        let mut probes = Vec::new();
        for column in &selected {
            probes.push(
                postgresql_15::probe_target_for_version(&target, "CDC_test", &table, column, "15")
                    .await?,
            );
        }
        let plan = sink.plan_v04_with_probes(&projected, &probes)?;
        let summary = plan.v04_outcome_summary().ok_or("missing network outcome")?;
        assert_eq!(summary.fields.len(), 6);
        assert!(summary.fields.iter().all(|field| {
            if field.column == "point_value" {
                field.representation
                    == change_event::ConversionRepresentationClass::SourceRepresentationCarrier
                    && field.result
                        == change_event::ConversionFieldResult::SourceRepresentationVerified
            } else {
                field.representation == change_event::ConversionRepresentationClass::Native
            }
        }));
        let source_id = projected.transaction().transaction().source.id.clone();
        let task_for_apply = task.clone();
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool)> {
            let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                &target,
                &task_for_apply,
                &source_id,
                &"c".repeat(64),
                "15",
            )?;
            checkpoint.initialize("postgresql_lsn", "0/0", 0, None)?;
            let first = checkpoint.apply(&plan)?;
            let replay = checkpoint.apply(&plan)?;
            Ok((first.already_applied, replay.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));
        let stored: (String, String, String, String) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT cidr_value::text, inet_value::text, macaddr_value::text, macaddr8_value::text \
                 FROM \"CDC_test\".\"{table}\" WHERE id=1"
            )))
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(
            stored,
            (
                "192.0.2.0/24".into(),
                "2001:db8::1/64".into(),
                "08:00:2b:01:02:03".into(),
                "08:00:2b:01:02:03:04:05".into(),
            )
        );
        let stored_point: Vec<u8> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT point_value FROM \"CDC_test\".\"{table}\" WHERE id=1"
        )))
        .fetch_one(&mut admin)
        .await?;
        let image = projected.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("network INSERT has no after image")?;
        let expected_point = image
            .iter()
            .find(|datum| datum.name == "point_value")
            .ok_or("point envelope absent")?;
        let Datum::SourceRepresentationEnvelope(envelope) = &expected_point.datum else {
            return Err(io::Error::other("point source representation was lost").into());
        };
        let readback: change_event::SourceRepresentationEnvelope =
            serde_json::from_slice(&stored_point)?;
        readback.validate()?;
        assert_eq!(readback, *envelope);
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    }
    .await;
    let outcome_cleanup = sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let checkpoint_cleanup = sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let table_cleanup = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut admin)
    .await;
    result?;
    outcome_cleanup?;
    checkpoint_cleanup?;
    table_cleanup?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL 15 Sink"]
async fn mysql84_qualified_spatial_native_and_generic_carrier_read_back_on_pg15() -> TestResult {
    let captured =
        include_str!("fixtures/v04-source-transactions/mysql_8_4_all_types_dml_v04.jsonl");
    let batch = V04JsonReader::new(Cursor::new(captured))
        .next_transaction()?
        .ok_or("missing MySQL 8.4 canonical INSERT")?;
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("pg15_spatial_{nonce}");
    let mut definition = batch.definitions()[0].clone();
    definition.table = table.clone();
    // Exercise a non-default reference system and coordinate extremes through
    // the same public plan/apply/readback seam as the captured source row.
    let point = definition
        .columns
        .iter_mut()
        .find(|column| column.name == "point_value")
        .ok_or("canonical point column absent")?;
    point.logical_type = Some(LogicalType::spatial("point", Some(4326), 2));
    let generic = definition
        .columns
        .iter_mut()
        .find(|column| column.name == "geometry_value")
        .ok_or("canonical generic geometry column absent")?;
    generic.logical_type = Some(LogicalType::spatial("*", Some(4326), 3));
    let definition = definition.seal();
    let mut transaction = batch.transaction().transaction().clone();
    for change in &mut transaction.changes {
        change.table = table.clone();
        for image in [change.before.as_mut(), change.after.as_mut()]
            .into_iter()
            .flatten()
        {
            for datum in image {
                if datum.name == "point_value" || datum.name == "geometry_value" {
                    let Datum::Value(LogicalValue::Spatial {
                        bytes_base64url,
                        srid,
                        dimensions,
                        geometry_type,
                        crs,
                        ..
                    }) = &mut datum.datum
                    else {
                        return Err(io::Error::other("canonical spatial datum absent").into());
                    };
                    let three_dimensions = datum.name == "geometry_value";
                    let mut wkb = vec![1_u8];
                    wkb.extend_from_slice(
                        &(if three_dimensions { 1001_u32 } else { 1 }).to_le_bytes(),
                    );
                    wkb.extend_from_slice(&(-180_f64).to_le_bytes());
                    wkb.extend_from_slice(&(90_f64).to_le_bytes());
                    if three_dimensions {
                        wkb.extend_from_slice(&(5000_f64).to_le_bytes());
                    }
                    use base64::Engine as _;
                    *bytes_base64url = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(wkb);
                    *srid = Some(4326);
                    *crs = Some("srid:4326".into());
                    *dimensions = if three_dimensions { 3 } else { 2 };
                    *geometry_type = "point".into();
                }
            }
        }
    }
    for change in &transaction.changes {
        for datum in change.before.iter().chain(change.after.iter()).flatten() {
            if let Datum::Value(value) = &datum.datum {
                let column = definition
                    .columns
                    .get(datum.ordinal)
                    .ok_or("spatial boundary datum ordinal is absent")?;
                if !column
                    .logical_type
                    .as_ref()
                    .is_some_and(|logical_type| logical_type.matches_value(value))
                {
                    return Err(io::Error::other(format!(
                        "boundary fixture value does not match {} definition {:?}: {:?}",
                        datum.name, column.logical_type, value
                    ))
                    .into());
                }
            }
        }
    }
    let renamed = V04Transaction::new(
        validate(transaction).map_err(io::Error::other)?,
        vec![definition.clone()],
        vec![definition.fingerprint.clone()],
    )?;
    let spatial = definition
        .columns
        .iter()
        .filter(|column| matches!(column.logical_type, Some(LogicalType::Spatial { .. })))
        .map(|column| column.name.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(spatial.len(), 8);
    let mut selected = spatial.clone();
    selected.insert("id".into());
    let route = BTreeMap::from([((definition.schema.clone(), table.clone()), selected.clone())]);
    let projected = renamed
        .project_for_route(&route)?
        .ok_or("spatial INSERT was filtered")?;
    let sink = postgresql_15::SinkAdapter::new();
    let columns = definition
        .columns
        .iter()
        .filter(|column| selected.contains(&column.name))
        .map(|column| {
            let recommendation = sink.recommend_v04_column(&definition, &column.name)?;
            if spatial.contains(&column.name) {
                if column.name != "geometry_value" {
                    assert_eq!(recommendation.native_type, "geometry");
                    assert_eq!(recommendation.representation, "NATIVE");
                } else {
                    assert_eq!(recommendation.native_type, "text");
                    assert_eq!(recommendation.representation, "COMMON_VALUE_CARRIER");
                }
            }
            Ok::<_, io::Error>(format!(
                "\"{}\" {}{}",
                column.name,
                recommendation.native_type,
                if column.name == "id" {
                    " PRIMARY KEY"
                } else {
                    ""
                }
            ))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let password = std::env::var("PG_CDC_TEST_PASSWORD")?;
    let admin_user = postgres_env::setting("15", "ADMIN_USER", "postgres");
    let writer_user = postgres_env::setting("15", "WRITER_USER", "postgresql_writer");
    let mut admin =
        PgConnection::connect_with(&postgres_env::options("15", &admin_user, &password)).await?;
    let postgis_installed: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='postgis')")
            .fetch_one(&mut admin)
            .await?;
    if !postgis_installed {
        sqlx::query("CREATE EXTENSION postgis")
            .execute(&mut admin)
            .await?;
    }
    sqlx::query("CREATE SCHEMA IF NOT EXISTS \"CDC_test\"")
        .execute(&mut admin)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{table}\" ({})",
        columns.join(", ")
    )))
    .execute(&mut admin)
    .await?;
    let task = format!("pg15_spatial_{nonce}");
    let result = async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT,INSERT,UPDATE,DELETE ON \"CDC_test\".\"{table}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let target = postgresql_15::TargetConfig::new(
            postgres_env::setting("15", "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(postgres_env::setting("15", "PORT", "54321").parse()?);
        let mut probes = Vec::new();
        for column in &selected {
            probes.push(
                postgresql_15::probe_target_for_version(&target, "CDC_test", &table, column, "15")
                    .await?,
            );
        }
        let plan = sink.plan_v04_with_probes(&projected, &probes)?;
        let summary = plan
            .v04_outcome_summary()
            .ok_or("missing spatial outcome")?;
        assert_eq!(summary.fields.len(), 9);
        assert!(spatial.iter().all(|column| {
            summary.fields.iter().any(|field| {
                field.column == *column
                    && if column != "geometry_value" {
                        field.representation == change_event::ConversionRepresentationClass::Native
                    } else {
                        field.representation
                            == change_event::ConversionRepresentationClass::LogicalCarrier
                            && field.result
                                == change_event::ConversionFieldResult::LogicalCarrierVerified
                    }
            })
        }));
        let source_id = projected.transaction().transaction().source.id.clone();
        let (file, position) = projected
            .transaction()
            .transaction()
            .begin_cursor
            .display
            .split_once(':')
            .ok_or("MySQL cursor has no file/position display")?;
        let file = file.to_owned();
        let position = position.parse::<u64>()? - 1;
        let task_for_apply = task.clone();
        let applied = std::thread::spawn(move || -> io::Result<(bool, bool)> {
            let mut checkpoint = postgresql_15::CheckpointWriter::open_for_version(
                &target,
                &task_for_apply,
                &source_id,
                &"c".repeat(64),
                "15",
            )?;
            checkpoint.initialize("binlog", &file, position, None)?;
            let first = checkpoint.apply(&plan)?;
            let replay = checkpoint.apply(&plan)?;
            Ok((first.already_applied, replay.already_applied))
        })
        .join()
        .map_err(|_| io::Error::other("PostgreSQL checkpoint worker panicked"))??;
        assert_eq!(applied, (false, true));
        let names = spatial
            .iter()
            .filter(|name| name.as_str() == "geometry_value")
            .map(|name| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {names} FROM \"CDC_test\".\"{table}\" WHERE id=1"
        )))
        .fetch_one(&mut admin)
        .await?;
        let image = projected.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("spatial INSERT has no after image")?;
        for name in &spatial {
            if name != "geometry_value" {
                continue;
            }
            let datum = image
                .iter()
                .find(|datum| datum.name == *name)
                .ok_or("missing spatial datum")?;
            let Datum::Value(LogicalValue::Spatial { .. }) = &datum.datum else {
                return Err(io::Error::other("spatial datum is not a LogicalValue").into());
            };
            let stored: String = row.try_get(name.as_str())?;
            assert_eq!(
                serde_json::from_str::<LogicalValue>(&stored)?,
                match &datum.datum {
                    Datum::Value(value) => value.clone(),
                    _ => unreachable!(),
                },
                "{name} carrier changed spatial metadata or WKB bytes"
            );
        }
        use base64::Engine as _;
        for name in spatial
            .iter()
            .filter(|name| name.as_str() != "geometry_value")
        {
            let datum = image
                .iter()
                .find(|datum| datum.name == *name)
                .ok_or("missing native spatial datum")?;
            let Datum::Value(LogicalValue::Spatial {
                srid,
                bytes_base64url,
                ..
            }) = &datum.datum
            else {
                return Err(io::Error::other("native datum is not spatial").into());
            };
            let (stored_wkb, stored_srid): (Vec<u8>, i32) =
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT ST_AsBinary(\"{name}\"), ST_SRID(\"{name}\") \
                     FROM \"CDC_test\".\"{table}\" WHERE id=1"
                )))
                .fetch_one(&mut admin)
                .await?;
            assert_eq!(
                stored_wkb,
                base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(bytes_base64url)?,
                "{name}"
            );
            assert_eq!(Some(stored_srid), *srid, "{name}");
            if name == "point_value" {
                assert_eq!(stored_srid, 4326);
                let coordinates: (f64, f64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT ST_X(\"{name}\"), ST_Y(\"{name}\") \
                         FROM \"CDC_test\".\"{table}\" WHERE id=1"
                )))
                .fetch_one(&mut admin)
                .await?;
                assert_eq!(coordinates, (-180.0, 90.0));
            }
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    }
    .await;
    let outcome_cleanup = sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let checkpoint_cleanup = sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let table_cleanup = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{table}\""
    )))
    .execute(&mut admin)
    .await;
    let extension_cleanup = if postgis_installed {
        Ok(())
    } else {
        sqlx::query("DROP EXTENSION postgis")
            .execute(&mut admin)
            .await
            .map(|_| ())
    };
    result?;
    outcome_cleanup?;
    checkpoint_cleanup?;
    table_cleanup?;
    extension_cleanup?;
    Ok(())
}
