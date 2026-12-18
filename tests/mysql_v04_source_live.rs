use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{
    BitOrder, BitPadding, Datum, LogicalType, LogicalValue, Operation, V04JsonReader,
    V04SourceAdapter, json_v04,
};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use std::{
    env,
    io::{self, Cursor},
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "support/mysql_contract.rs"]
mod mysql_contract;
#[path = "support/mysql_inventory.rs"]
mod mysql_inventory;
#[path = "support/v04_capture_artifact.rs"]
mod v04_capture_artifact;

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn source(
    version: &str,
    port: u16,
    file: String,
    position: u64,
    table: String,
    reject_statements: bool,
    non_blocking: bool,
) -> io::Result<Box<dyn V04SourceAdapter<Error = io::Error>>> {
    let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
    let user = setting("CDC_MYSQL_READER_USER", "mysql_reader");
    let password = env::var("CDC_MYSQL_READER_PASSWORD").map_err(io::Error::other)?;
    match version {
        "5.7" => {
            let mut config = mysql_5_7::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_5_7::BinlogStartMode::Position;
            config.start = Some(mysql_5_7::BinlogPosition { file, position });
            config.non_blocking = non_blocking;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            config.reject_statements = reject_statements;
            Ok(Box::new(mysql_5_7::binlog(config)?))
        }
        "8.0" => {
            let mut config = mysql_8_0::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_0::BinlogStartMode::Position;
            config.start = Some(mysql_8_0::BinlogPosition { file, position });
            config.non_blocking = non_blocking;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            config.reject_statements = reject_statements;
            Ok(Box::new(mysql_8_0::binlog(config)?))
        }
        "8.4" => {
            let mut config = mysql_8_4::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_4::BinlogStartMode::Position;
            config.start = Some(mysql_8_4::BinlogPosition { file, position });
            config.non_blocking = non_blocking;
            config.max_events = Some(10_000);
            config.tables = vec![("CDC_test".into(), table)];
            config.reject_statements = reject_statements;
            Ok(Box::new(mysql_8_4::binlog(config)?))
        }
        _ => Err(io::Error::other("unsupported MySQL test version")),
    }
}

fn source_gtid(
    version: &str,
    port: u16,
    gtid_set: String,
    history_file: String,
    history_position: u64,
    table: String,
) -> io::Result<Box<dyn V04SourceAdapter<Error = io::Error>>> {
    let host = setting("CDC_MYSQL_HOST", "192.168.0.10");
    let user = setting("CDC_MYSQL_READER_USER", "mysql_reader");
    let password = env::var("CDC_MYSQL_READER_PASSWORD").map_err(io::Error::other)?;
    match version {
        "5.7" => {
            let mut config = mysql_5_7::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_5_7::BinlogStartMode::Gtid;
            config.gtid_set = Some(gtid_set);
            config.schema_history_start = Some(mysql_5_7::BinlogPosition {
                file: history_file,
                position: history_position,
            });
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_5_7::binlog(config)?))
        }
        "8.0" => {
            let mut config = mysql_8_0::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_0::BinlogStartMode::Gtid;
            config.gtid_set = Some(gtid_set);
            config.schema_history_start = Some(mysql_8_0::BinlogPosition {
                file: history_file,
                position: history_position,
            });
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_8_0::binlog(config)?))
        }
        "8.4" => {
            let mut config = mysql_8_4::BinlogConfig::new(host, port, user, password);
            config.start_mode = mysql_8_4::BinlogStartMode::Gtid;
            config.gtid_set = Some(gtid_set);
            config.schema_history_start = Some(mysql_8_4::BinlogPosition {
                file: history_file,
                position: history_position,
            });
            config.tables = vec![("CDC_test".into(), table)];
            Ok(Box::new(mysql_8_4::binlog(config)?))
        }
        _ => Err(io::Error::other("unsupported MySQL test version")),
    }
}

fn assert_bit_value(image: &[change_event::ColumnDatum], expected_byte: u8) {
    let column = image
        .iter()
        .find(|column| column.name == "bits")
        .expect("captured image contains the BIT(5) column");
    assert_eq!(column.native_type, "bit(5)");
    let Datum::Value(LogicalValue::BitString {
        bytes_base64url,
        bit_length,
        padding,
        bit_order,
    }) = &column.datum
    else {
        panic!(
            "BIT(5) is captured as a logical bit string, got {:?}",
            column.datum
        );
    };
    assert_eq!(*bit_length, 5);
    assert_eq!(*padding, BitPadding::Zero);
    assert_eq!(*bit_order, BitOrder::LsbFirst);
    assert_eq!(
        URL_SAFE_NO_PAD.decode(bytes_base64url).unwrap(),
        [expected_byte]
    );
}

fn column_value<'a>(image: &'a [change_event::ColumnDatum], name: &str) -> &'a LogicalValue {
    let column = image
        .iter()
        .find(|column| column.name == name)
        .unwrap_or_else(|| panic!("captured image contains the {name} column"));
    match &column.datum {
        Datum::Value(value) => value,
        other => panic!("{name} is captured as a value, got {other:?}"),
    }
}

fn assert_duration(
    image: &[change_event::ColumnDatum],
    name: &str,
    negative: bool,
    hours: u64,
    seconds: u8,
    microsecond: u32,
) {
    assert_eq!(
        column_value(image, name),
        &LogicalValue::Duration {
            negative,
            hours,
            minutes: 59,
            seconds,
            microsecond,
        }
    );
}

fn qualify(
    version: &str,
    port_name: &str,
    default_port: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = setting(port_name, default_port).parse()?;
    let mut writer = Conn::new(
        OptsBuilder::new()
            .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
            .tcp_port(port)
            .user(Some(setting("CDC_MYSQL_WRITER_USER", "mysql_writer")))
            .pass(Some(env::var("CDC_MYSQL_WRITER_PASSWORD")?)),
    )?;
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("v04_src_{tag}");
    let qualified = format!("CDC_test.`{table}`");
    writer.query_drop(format!(
        "CREATE TABLE {qualified}(id BIGINT NOT NULL PRIMARY KEY, state ENUM('new','done'), flags SET('alpha','beta'), bits BIT(5), amount DECIMAL(20,6), note VARCHAR(40), zero_date DATE NULL, zero_datetime DATETIME(6) NULL, zero_timestamp TIMESTAMP(6) NULL DEFAULT NULL, time_edge TIME(6) NULL, UNIQUE KEY uq_note(note)) ENGINE=InnoDB"
    ))?;
    if version != "5.7" {
        writer.query_drop(format!(
            "CREATE UNIQUE INDEX uq_lower_note ON {qualified} ((LOWER(note)))"
        ))?;
    }
    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut reader = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
                .tcp_port(port)
                .user(Some(setting("CDC_MYSQL_READER_USER", "mysql_reader")))
                .pass(Some(env::var("CDC_MYSQL_READER_PASSWORD")?)),
        )?;
        let status = if version == "8.4" {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };
        let (file, position, _, _, _): (String, u64, String, String, String) =
            reader.query_first(status)?.ok_or("missing master status")?;
        let mut stream = source(version, port, file, position, table.clone(), true, false)?;
        writer.query_drop("SET SESSION sql_mode = ''")?;
        writer.query_drop(format!(
            "INSERT INTO {qualified} VALUES(7,'new','alpha,beta',b'10101',123.456789,'before','0000-00-00','0000-00-00 00:00:00.000000','0000-00-00 00:00:00.000000','-838:59:58.123456')"
        ))?;
        writer.query_drop(format!(
            "UPDATE {qualified} SET state='done',bits=b'01010',amount=-0.000001,note='after',zero_date='2024-02-29',zero_datetime='2024-02-29 12:34:56.123456',zero_timestamp='2024-02-29 12:34:56.123456',time_edge='838:59:58.999999' WHERE id=7"
        ))?;
        writer.query_drop(format!("DELETE FROM {qualified} WHERE id=7"))?;
        let mut first_fingerprint = None;
        for operation in [Operation::Insert, Operation::Update, Operation::Delete] {
            let batch = stream
                .next_v04_transaction()?
                .ok_or("missing v0.4 transaction")?;
            first_fingerprint.get_or_insert_with(|| batch.definitions()[0].fingerprint.clone());
            assert_eq!(
                batch.transaction().transaction().changes[0].operation,
                operation
            );
            assert_eq!(batch.definitions().len(), 1);
            assert_eq!(batch.definitions()[0].columns.len(), 10);
            let definition = &batch.definitions()[0];
            for name in ["zero_date", "zero_datetime"] {
                assert_eq!(
                    definition
                        .columns
                        .iter()
                        .find(|column| column.name == name)
                        .unwrap()
                        .value_domain,
                    None,
                    "a MySQL column may retain invalid temporal rows from an earlier session"
                );
            }
            assert_eq!(
                definition
                    .columns
                    .iter()
                    .find(|column| column.name == "time_edge")
                    .unwrap()
                    .value_domain,
                Some(change_event::V04ValueDomain::DurationWithin838Hours)
            );
            assert_eq!(
                definition
                    .columns
                    .iter()
                    .find(|column| column.name == "id")
                    .unwrap()
                    .unique_constraint_member,
                Some(true),
                "the primary key is a unique constraint member"
            );
            assert_eq!(
                definition
                    .columns
                    .iter()
                    .find(|column| column.name == "note")
                    .unwrap()
                    .unique_constraint_member,
                Some(true),
                "the secondary unique index is present in the source definition"
            );
            assert_eq!(
                definition
                    .columns
                    .iter()
                    .find(|column| column.name == "bits")
                    .unwrap()
                    .unique_constraint_member,
                if version == "5.7" { Some(false) } else { None },
                "an expression unique index leaves unmapped column membership unknown"
            );
            let bit_definition = batch.definitions()[0]
                .columns
                .iter()
                .find(|column| column.name == "bits")
                .expect("source definition includes BIT(5)");
            assert_eq!(bit_definition.native_type, "bit(5)");
            assert_eq!(
                bit_definition.logical_type,
                Some(LogicalType::bit_string(5))
            );
            assert_eq!(
                batch.definitions()[0].source.version.split('.').next(),
                Some(version.split('.').next().unwrap())
            );
            assert_eq!(
                batch.definitions()[0].codec_version,
                format!("mysql-{version}.source-type-mapping.v2")
            );
            let change = &batch.transaction().transaction().changes[0];
            match operation {
                Operation::Insert => {
                    let after = change.after.as_ref().expect("INSERT after image");
                    assert_bit_value(after, 0b10101);
                    assert_eq!(
                        column_value(after, "zero_date"),
                        &LogicalValue::InvalidTemporal {
                            kind: "mysql.date".into(),
                            raw: "0000-00-00".into(),
                        }
                    );
                    assert_eq!(
                        column_value(after, "zero_datetime"),
                        &LogicalValue::InvalidTemporal {
                            kind: "mysql.datetime".into(),
                            raw: "0000-00-00 00:00:00.000000".into(),
                        }
                    );
                    assert_eq!(
                        column_value(after, "zero_timestamp"),
                        &LogicalValue::InvalidTemporal {
                            kind: "mysql.timestamp".into(),
                            raw: "0000-00-00 00:00:00.000000".into(),
                        }
                    );
                    assert_duration(after, "time_edge", true, 838, 58, 123456);
                    assert_eq!(
                        column_value(after, "state"),
                        &LogicalValue::Enum {
                            label: "new".into(),
                        }
                    );
                    assert_eq!(
                        column_value(after, "flags"),
                        &LogicalValue::Set {
                            members: vec!["alpha".into(), "beta".into()],
                        }
                    );
                    assert_eq!(
                        column_value(after, "amount"),
                        &LogicalValue::Decimal {
                            unscaled: "123456789".into(),
                            scale: 6,
                        }
                    );
                }
                Operation::Update => {
                    let before = change.before.as_ref().expect("UPDATE before image");
                    let after = change.after.as_ref().expect("UPDATE after image");
                    assert_bit_value(before, 0b10101);
                    assert_bit_value(after, 0b01010);
                    assert_eq!(
                        column_value(before, "state"),
                        &LogicalValue::Enum {
                            label: "new".into(),
                        }
                    );
                    assert_eq!(
                        column_value(after, "state"),
                        &LogicalValue::Enum {
                            label: "done".into(),
                        }
                    );
                    assert_eq!(
                        column_value(before, "flags"),
                        &LogicalValue::Set {
                            members: vec!["alpha".into(), "beta".into()],
                        }
                    );
                    assert_eq!(
                        column_value(before, "amount"),
                        &LogicalValue::Decimal {
                            unscaled: "123456789".into(),
                            scale: 6,
                        }
                    );
                    assert_eq!(
                        column_value(after, "amount"),
                        &LogicalValue::Decimal {
                            unscaled: "-0000001".into(),
                            scale: 6,
                        }
                    );
                    for name in ["zero_date", "zero_datetime", "zero_timestamp"] {
                        assert!(matches!(
                            column_value(before, name),
                            LogicalValue::InvalidTemporal { .. }
                        ));
                    }
                    assert_duration(before, "time_edge", true, 838, 58, 123456);
                    assert_eq!(
                        column_value(after, "zero_date"),
                        &LogicalValue::Date {
                            year: 2024,
                            month: 2,
                            day: 29,
                        }
                    );
                    assert_eq!(
                        column_value(after, "zero_datetime"),
                        &LogicalValue::LocalDatetime {
                            year: 2024,
                            month: 2,
                            day: 29,
                            hour: 12,
                            minute: 34,
                            second: 56,
                            microsecond: 123456,
                        }
                    );
                    assert!(matches!(
                        column_value(after, "zero_timestamp"),
                        LogicalValue::Instant {
                            nanoseconds: 123456000,
                            ..
                        }
                    ));
                    assert_duration(after, "time_edge", false, 838, 58, 999999);
                }
                Operation::Delete => {
                    let before = change.before.as_ref().expect("DELETE before image");
                    assert_bit_value(before, 0b01010);
                    assert_eq!(
                        column_value(before, "state"),
                        &LogicalValue::Enum {
                            label: "done".into(),
                        }
                    );
                    assert_eq!(
                        column_value(before, "flags"),
                        &LogicalValue::Set {
                            members: vec!["alpha".into(), "beta".into()],
                        }
                    );
                    assert_eq!(
                        column_value(before, "amount"),
                        &LogicalValue::Decimal {
                            unscaled: "-0000001".into(),
                            scale: 6,
                        }
                    );
                    assert_eq!(
                        column_value(before, "zero_date"),
                        &LogicalValue::Date {
                            year: 2024,
                            month: 2,
                            day: 29,
                        }
                    );
                    assert_duration(before, "time_edge", false, 838, 58, 999999);
                }
            }
            let encoded = json_v04(&batch)?;
            let replay = V04JsonReader::new(Cursor::new(encoded))
                .next_transaction()?
                .ok_or("missing replay transaction")?;
            assert_eq!(replay.row_definitions(), batch.row_definitions());
            assert_eq!(
                replay.definitions()[0].fingerprint,
                batch.definitions()[0].fingerprint
            );
        }
        drop(stream);
        writer.query_drop(format!(
            "ALTER TABLE {qualified} ADD COLUMN extra_note VARCHAR(20) NULL"
        ))?;
        let (file, position, _, _, _): (String, u64, String, String, String) = reader
            .query_first(status)?
            .ok_or("missing master status after definition change")?;
        let mut stream = source(version, port, file, position, table.clone(), true, false)?;
        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,state,flags,bits,amount,note,extra_note) VALUES(9,'new','alpha',b'00001',1.0,'new schema','extra')"
        ))?;
        let changed = stream
            .next_v04_transaction()?
            .ok_or("missing transaction after definition change")?;
        assert_eq!(changed.definitions()[0].columns.len(), 11);
        assert_ne!(
            Some(&changed.definitions()[0].fingerprint),
            first_fingerprint.as_ref(),
            "source definition must change when the table definition changes"
        );
        assert!(
            V04JsonReader::new(Cursor::new(json_v04(&changed)?))
                .next_transaction()?
                .is_some()
        );
        assert_bit_value(
            changed.transaction().transaction().changes[0]
                .after
                .as_ref()
                .expect("post-ALTER INSERT after image"),
            0b00001,
        );
        Ok(())
    })();
    let cleanup = writer.query_drop(format!("DROP TABLE {qualified}"));
    result?;
    cleanup?;
    qualify_backlog_schema_change(version, port, &mut writer)?;
    qualify_consecutive_schema_changes(version, port, &mut writer)?;
    Ok(())
}

fn qualify_backlog_schema_change(
    version: &str,
    port: u16,
    writer: &mut Conn,
) -> Result<(), Box<dyn std::error::Error>> {
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("v04_schema_backlog_{tag}");
    let qualified = format!("CDC_test.`{table}`");
    writer.query_drop(format!(
        "CREATE TABLE {qualified}(id INT NOT NULL PRIMARY KEY, signed_probe INT NOT NULL) ENGINE=InnoDB"
    ))?;
    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut reader = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
                .tcp_port(port)
                .user(Some(setting("CDC_MYSQL_READER_USER", "mysql_reader")))
                .pass(Some(env::var("CDC_MYSQL_READER_PASSWORD")?)),
        )?;
        let status = if version == "8.4" {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };
        let (file, position, _, _, executed_gtids): (String, u64, String, String, String) = reader
            .query_first(status)?
            .ok_or("missing master status before schema backlog")?;
        let gtid_mode: String = reader.query_first("SELECT @@GLOBAL.GTID_MODE")?.unwrap();
        // Keep the reader open but do not consume events while the schema
        // changes. Each TABLE_MAP must retain the definition effective there.
        let mut stream = source(
            version,
            port,
            file.clone(),
            position,
            table.clone(),
            false,
            false,
        )?;
        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,signed_probe) VALUES(1,-7)"
        ))?;
        writer.query_drop(format!(
            "ALTER TABLE {qualified} MODIFY signed_probe INT UNSIGNED NOT NULL"
        ))?;
        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,signed_probe) VALUES(2,7)"
        ))?;

        let restart = source(
            version,
            port,
            file.clone(),
            position,
            table.clone(),
            false,
            false,
        );
        let error = match restart {
            Ok(_) => {
                return Err(
                    "restart from before ALTER must reject unverifiable schema history".into(),
                );
            }
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("schema DDL exists"),
            "restart should fail with a schema-history diagnostic, got: {error}"
        );

        if matches!(gtid_mode.as_str(), "ON" | "ON_PERMISSIVE") {
            let gtid_restart = source_gtid(
                version,
                port,
                executed_gtids,
                file.clone(),
                position,
                table.clone(),
            );
            let error = match gtid_restart {
                Ok(_) => {
                    return Err(
                        "GTID restart from before ALTER must reject unverifiable schema history"
                            .into(),
                    );
                }
                Err(error) => error,
            };
            assert!(
                error.to_string().contains("schema DDL exists"),
                "GTID restart should fail with a schema-history diagnostic, got: {error}"
            );
        }

        let before_alter = stream
            .next_v04_transaction()?
            .ok_or("missing pre-ALTER transaction from schema backlog")?;
        let before_definition = &before_alter.definitions()[0];
        assert!(
            !before_definition.columns[1]
                .native_type
                .contains("unsigned"),
            "pre-ALTER definition must remain signed: {:?}",
            before_definition.columns[1].native_type
        );
        assert_eq!(
            before_definition.columns[1].logical_type,
            Some(LogicalType::integer(true, 32))
        );
        let before_image = before_alter.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("pre-ALTER INSERT has no after image")?;
        assert_eq!(
            column_value(before_image, "signed_probe"),
            &LogicalValue::Integer {
                signed: true,
                bits: 32,
                value: "-7".into(),
            }
        );

        let after_alter = stream
            .next_v04_transaction()?
            .ok_or("missing post-ALTER transaction from schema backlog")?;
        let after_definition = &after_alter.definitions()[0];
        assert!(
            after_definition.columns[1].native_type.contains("unsigned"),
            "post-ALTER definition must preserve unsignedness: {:?}",
            after_definition.columns[1].native_type
        );
        assert_eq!(
            after_definition.columns[1].logical_type,
            Some(LogicalType::integer(false, 32))
        );
        assert_ne!(
            before_definition.fingerprint, after_definition.fingerprint,
            "same-width signedness changes must create a new effective definition"
        );
        let after_image = after_alter.transaction().transaction().changes[0]
            .after
            .as_ref()
            .ok_or("post-ALTER INSERT has no after image")?;
        assert_eq!(
            column_value(after_image, "signed_probe"),
            &LogicalValue::Integer {
                signed: false,
                bits: 32,
                value: "7".into(),
            }
        );

        Ok(())
    })();
    let cleanup = writer.query_drop(format!("DROP TABLE {qualified}"));
    result?;
    cleanup?;
    Ok(())
}

fn qualify_consecutive_schema_changes(
    version: &str,
    port: u16,
    writer: &mut Conn,
) -> Result<(), Box<dyn std::error::Error>> {
    let tag = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let table = format!("v04_consecutive_ddl_{tag}");
    let qualified = format!("CDC_test.`{table}`");
    writer.query_drop(format!(
        "CREATE TABLE {qualified}(id INT NOT NULL PRIMARY KEY, signed_probe INT NOT NULL) ENGINE=InnoDB"
    ))?;
    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut reader = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(setting("CDC_MYSQL_HOST", "192.168.0.10")))
                .tcp_port(port)
                .user(Some(setting("CDC_MYSQL_READER_USER", "mysql_reader")))
                .pass(Some(env::var("CDC_MYSQL_READER_PASSWORD")?)),
        )?;
        let status = if version == "8.4" {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };
        let (file, position, _, _, _): (String, u64, String, String, String) = reader
            .query_first(status)?
            .ok_or("missing master status before consecutive schema changes")?;
        let mut stream = source(version, port, file, position, table.clone(), false, false)?;

        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,signed_probe) VALUES(1,-7)"
        ))?;
        writer.query_drop(format!(
            "ALTER TABLE {qualified} MODIFY signed_probe INT UNSIGNED NOT NULL"
        ))?;
        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,signed_probe) VALUES(2,7)"
        ))?;
        writer.query_drop(format!(
            "ALTER TABLE {qualified} MODIFY signed_probe INT NOT NULL"
        ))?;
        writer.query_drop(format!(
            "INSERT INTO {qualified}(id,signed_probe) VALUES(3,-11)"
        ))?;

        let before_changes = stream
            .next_v04_transaction()?
            .ok_or("missing transaction before consecutive schema changes")?;
        assert_eq!(
            before_changes.definitions()[0].columns[1].logical_type,
            Some(LogicalType::integer(true, 32))
        );
        let error = match stream.next_v04_transaction() {
            Err(error) => error,
            Ok(Some(_)) => {
                return Err(
                    "the intermediate transaction was emitted with unverifiable schema history"
                        .into(),
                );
            }
            Ok(None) => {
                return Err("stream ended before detecting the later schema change".into());
            }
        };
        assert!(
            error.to_string().contains("schema DDL exists"),
            "expected schema-history diagnostic, got: {error}"
        );
        Ok(())
    })();
    let cleanup = writer.query_drop(format!("DROP TABLE {qualified}"));
    result?;
    cleanup?;
    Ok(())
}

#[test]
#[ignore = "requires configured MySQL 5.7 live test instance"]
fn mysql57_v04_source_dml() -> Result<(), Box<dyn std::error::Error>> {
    qualify("5.7", "CDC_MYSQL57_PORT", "33061")
}

#[test]
#[ignore = "requires configured MySQL 8.0 live test instance"]
fn mysql80_v04_source_dml() -> Result<(), Box<dyn std::error::Error>> {
    qualify("8.0", "CDC_MYSQL80_PORT", "33062")
}

#[test]
#[ignore = "requires configured MySQL 8.4 live test instance"]
fn mysql84_v04_source_dml() -> Result<(), Box<dyn std::error::Error>> {
    qualify("8.4", "CDC_MYSQL84_PORT", "33063")
}

#[test]
#[ignore = "requires configured MySQL 5.7/8.0/8.4 live test instances"]
fn mysql_three_versions_all_types_v04_source_dml() -> Result<(), Box<dyn std::error::Error>> {
    for (version, port_name, default_port) in [
        ("5.7", "CDC_MYSQL57_PORT", "33061"),
        ("8.0", "CDC_MYSQL80_PORT", "33062"),
        ("8.4", "CDC_MYSQL84_PORT", "33063"),
    ] {
        let port: u16 = setting(port_name, default_port).parse()?;
        let mut table = mysql_contract::AllMysqlTypesTable::create(port);
        let mut reader = mysql_contract::connection(port, true);
        let status = if version == "8.4" {
            "SHOW BINARY LOG STATUS"
        } else {
            "SHOW MASTER STATUS"
        };
        let (file, position, _, _, _): (String, u64, String, String, String) = reader
            .query_first(status)?
            .ok_or("missing MySQL binlog status")?;
        table.insert_update_delete()?;

        let mut stream = source(
            version,
            port,
            file,
            position,
            table.name.clone(),
            true,
            true,
        )?;
        let mut images = Vec::new();
        let mut columns = None;
        let mut replayed_batches = Vec::new();
        for operation in [Operation::Insert, Operation::Update, Operation::Delete] {
            let captured = stream
                .next_v04_transaction()?
                .ok_or("missing all-types v0.4 DML transaction")?;
            let replay = V04JsonReader::new(Cursor::new(json_v04(&captured)?))
                .next_transaction()?
                .ok_or("missing all-types v0.4 JSON replay")?;
            assert_eq!(
                json_v04(&captured)?,
                json_v04(&replay)?,
                "{version} JSON replay changed the event"
            );
            let definition = &replay.definitions()[0];
            definition.verify()?;
            assert_eq!(
                definition.columns.len(),
                mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
                "{version} source definition omits a declared type"
            );
            let current_columns = serde_json::to_value(&definition.columns)?;
            if let Some(expected) = &columns {
                assert_eq!(
                    &current_columns, expected,
                    "{version} changed one table declaration across DML"
                );
            } else {
                columns = Some(current_columns);
            }
            let changes = &replay.transaction().transaction().changes;
            assert_eq!(changes.len(), 1, "{version} expected one row per DML");
            assert_eq!(changes[0].operation, operation);
            assert_eq!(
                (changes[0].before.is_some(), changes[0].after.is_some()),
                match operation {
                    Operation::Insert => (false, true),
                    Operation::Update => (true, true),
                    Operation::Delete => (true, false),
                    _ => unreachable!("only row DML is exercised"),
                },
                "{version} {operation:?} row-image presence differs"
            );
            for image in [changes[0].before.as_ref(), changes[0].after.as_ref()]
                .into_iter()
                .flatten()
            {
                assert_eq!(
                    image.len(),
                    mysql_inventory::ALL_MYSQL_TYPES_COLUMN_COUNT,
                    "{version} {operation:?} did not preserve the full row image"
                );
            }
            images.push(changes[0].clone());
            replayed_batches.push(replay);
        }
        assert_eq!(
            serde_json::to_value(&images[0].after)?,
            serde_json::to_value(&images[1].before)?,
            "{version} UPDATE before image differs from INSERT"
        );
        assert_eq!(
            serde_json::to_value(&images[1].after)?,
            serde_json::to_value(&images[2].before)?,
            "{version} DELETE before image differs from UPDATE"
        );
        let LogicalValue::Text { text, .. } =
            column_value(images[1].after.as_ref().unwrap(), "varchar_value")
        else {
            panic!("{version} changed VARCHAR was not captured as text")
        };
        assert_eq!(text.as_deref(), Some("after"));
        assert_eq!(
            column_value(images[1].after.as_ref().unwrap(), "enum_value"),
            &LogicalValue::Enum {
                label: "gamma".into()
            }
        );
        assert_eq!(
            column_value(images[1].after.as_ref().unwrap(), "set_value"),
            &LogicalValue::Set {
                members: vec!["b".into()]
            }
        );
        table.cleanup();
        v04_capture_artifact::record_and_replay(
            &format!("mysql_{}", version.replace('.', "_")),
            &replayed_batches,
        )?;
        println!(
            "PASS mysql_{version}: all 62 source columns captured through INSERT/UPDATE/DELETE and v0.4 JSON replay"
        );
    }
    Ok(())
}
