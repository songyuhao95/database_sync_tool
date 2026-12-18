use change_event::{CommitResolution, TargetApplyErrorKind, V04JsonReader, V04TargetNameBinding};
use postgresql_15::{CheckpointWriter, SinkAdapter, TargetConfig, classify_apply_error};
use sqlx::{Connection, PgConnection};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "support/postgres_env.rs"]
mod postgres_env;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Copy)]
enum CommitFault {
    DropRequest,
    DropResponse,
}

struct CommitProxy {
    config: TargetConfig,
    armed: Arc<AtomicBool>,
    run: thread::JoinHandle<io::Result<()>>,
}

impl CommitProxy {
    fn start(target: &TargetConfig, fault: CommitFault) -> io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let mut config = target.clone();
        config.host = "127.0.0.1".into();
        config.port = listener.local_addr()?.port();
        let target = target.clone();
        let armed = Arc::new(AtomicBool::new(false));
        let proxy_armed = armed.clone();
        let run = thread::spawn(move || {
            let mut client = accept_writer(&listener)?;
            client.set_nonblocking(false)?;
            let mut server = TcpStream::connect((target.host.as_str(), target.port))?;
            for stream in [&client, &server] {
                stream.set_nodelay(true)?;
                stream.set_read_timeout(Some(Duration::from_secs(30)))?;
                stream.set_write_timeout(Some(Duration::from_secs(30)))?;
            }
            // The test relay needs to see COMMIT frames on this test connection.
            let mut ssl_request = [0; 8];
            client.read_exact(&mut ssl_request)?;
            if ssl_request != [0, 0, 0, 8, 4, 210, 22, 47] {
                return Err(io::Error::other("expected PostgreSQL SSL negotiation"));
            }
            client.write_all(b"N")?;
            relay_message(&mut client, &mut server)?;
            let mut from_server = server.try_clone()?;
            let mut to_client = client.try_clone()?;
            let drop_response = AtomicBool::new(false);
            thread::scope(|scope| {
                let replies = scope.spawn(|| {
                    let result = relay_replies(&mut from_server, &mut to_client, &drop_response);
                    let _ = to_client.shutdown(Shutdown::Both);
                    result
                });
                let request = relay_requests(
                    &mut client,
                    &mut server,
                    &proxy_armed,
                    &drop_response,
                    fault,
                );
                if !matches!(request, Ok(CommitFault::DropResponse)) {
                    let _ = server.shutdown(Shutdown::Both);
                    let _ = client.shutdown(Shutdown::Both);
                }
                let reply = replies
                    .join()
                    .map_err(|_| io::Error::other("commit reply relay panicked"))?;
                if matches!(request?, CommitFault::DropResponse) {
                    reply?;
                }
                Ok(())
            })
        });
        Ok(Self { config, armed, run })
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn finish(self) -> io::Result<()> {
        self.run
            .join()
            .map_err(|_| io::Error::other("PostgreSQL commit proxy panicked"))?
    }
}

fn accept_writer(listener: &TcpListener) -> io::Result<TcpStream> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match listener.accept() {
            Ok((writer, _)) => return Ok(writer),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the checkpoint writer did not connect to the commit proxy",
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => return Err(error),
        }
    }
}

fn read_message(stream: &mut TcpStream) -> io::Result<([u8; 4], Vec<u8>)> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let size = u32::from_be_bytes(length);
    if !(4..=1_048_576).contains(&size) {
        return Err(io::Error::other("invalid PostgreSQL test message length"));
    }
    let mut body = vec![0; (size - 4) as usize];
    stream.read_exact(&mut body)?;
    Ok((length, body))
}

fn relay_message(from: &mut TcpStream, to: &mut TcpStream) -> io::Result<()> {
    let (length, body) = read_message(from)?;
    to.write_all(&length)?;
    to.write_all(&body)
}

fn relay_requests(
    client: &mut TcpStream,
    server: &mut TcpStream,
    armed: &AtomicBool,
    drop_response: &AtomicBool,
    fault: CommitFault,
) -> io::Result<CommitFault> {
    loop {
        let mut kind = [0];
        client.read_exact(&mut kind)?;
        let (length, body) = read_message(client)?;
        let commit = kind == *b"Q" && body == b"COMMIT\0" && armed.load(Ordering::Acquire);
        if commit {
            match fault {
                CommitFault::DropRequest => return Ok(fault),
                CommitFault::DropResponse => drop_response.store(true, Ordering::Release),
            }
        }
        server.write_all(&kind)?;
        server.write_all(&length)?;
        server.write_all(&body)?;
        if commit {
            return Ok(fault);
        }
    }
}

fn relay_replies(
    server: &mut TcpStream,
    client: &mut TcpStream,
    drop_response: &AtomicBool,
) -> io::Result<()> {
    loop {
        let mut kind = [0];
        server.read_exact(&mut kind)?;
        let (length, body) = read_message(server)?;
        if kind == *b"R" && body == [0, 0, 0, 3] {
            return Err(io::Error::other(
                "the COMMIT test proxy requires non-plaintext password authentication",
            ));
        }
        if drop_response.load(Ordering::Acquire) {
            if kind == *b"C" && body == b"COMMIT\0" {
                return Ok(());
            }
            if kind == *b"E" || kind == *b"Z" {
                return Err(io::Error::other("server did not confirm COMMIT"));
            }
        } else {
            client.write_all(&kind)?;
            client.write_all(&length)?;
            client.write_all(&body)?;
        }
    }
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL 15 Sink reachable over TCP without TLS"]
async fn pg15_recovers_when_commit_request_or_response_is_lost() -> TestResult {
    let captured =
        include_str!("fixtures/v04-source-transactions/postgresql_16_all_types_dml_v04.jsonl");
    let batch = V04JsonReader::new(io::Cursor::new(captured))
        .next_transaction()?
        .ok_or("missing PostgreSQL 16 canonical INSERT")?;
    let definition = &batch.definitions()[0];
    let route = BTreeMap::from([(
        (definition.schema.clone(), definition.table.clone()),
        BTreeSet::from(["id".into()]),
    )]);
    let projected = batch
        .project_for_route(&route)?
        .ok_or("INSERT was filtered")?;
    let transaction = projected.transaction().transaction();
    let task = format!(
        "pg15_commit_{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let password = std::env::var("PG_CDC_TEST_PASSWORD")?;
    let admin_user = postgres_env::setting("15", "ADMIN_USER", "postgres");
    let writer_user = postgres_env::setting("15", "WRITER_USER", "postgresql_writer");
    let mut admin =
        PgConnection::connect_with(&postgres_env::options("15", &admin_user, &password)).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"CDC_test\".\"{task}\" (id bigint PRIMARY KEY)"
    )))
    .execute(&mut admin)
    .await?;

    let result: TestResult = async {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT, INSERT ON \"CDC_test\".\"{task}\" TO \"{}\"",
            writer_user.replace('"', "\"\"")
        )))
        .execute(&mut admin)
        .await?;
        let target = TargetConfig::new(
            postgres_env::setting("15", "HOST", "192.168.0.10"),
            "CDC_test",
            writer_user,
            password,
        )
        .with_port(postgres_env::setting("15", "PORT", "54321").parse()?);
        let probe =
            postgresql_15::probe_target_for_version(&target, "CDC_test", &task, "id", "15").await?;
        let binding = V04TargetNameBinding {
            source_definition_fingerprint: projected.definitions()[0].fingerprint.clone(),
            target_database: Some("CDC_test".into()),
            target_schema: "CDC_test".into(),
            target_table: task.clone(),
        };
        let plan = SinkAdapter::new().plan_v04_for_target(&projected, &[probe], &binding)?;
        let task_id = task.clone();
        let transaction = transaction.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let binding = "c".repeat(64);
            let open = |config: &TargetConfig| {
                CheckpointWriter::open(config, &task_id, &transaction.source.id, &binding)
            };
            open(&target)?.initialize("postgresql_lsn", "0/0", 0, None)?;
            for (fault, expected) in [
                (CommitFault::DropRequest, CommitResolution::NotApplied),
                (CommitFault::DropResponse, CommitResolution::Applied),
            ] {
                let proxy = CommitProxy::start(&target, fault)?;
                let (result, relay) = match open(&proxy.config) {
                    Ok(mut writer) => {
                        proxy.arm();
                        let result = writer.apply(&plan);
                        drop(writer);
                        (result, proxy.finish())
                    }
                    Err(error) => {
                        let _ = proxy.finish();
                        return Err(error);
                    }
                };
                relay?;
                let error = result.expect_err("the writer received a COMMIT response");
                assert_eq!(
                    classify_apply_error(&error),
                    TargetApplyErrorKind::CommitUnknown
                );

                let mut reopened = open(&target)?;
                assert_eq!(reopened.resolve_commit_unknown(&transaction)?, expected);
                if expected == CommitResolution::NotApplied {
                    assert!(reopened.verify_v04_applied(&plan).is_err());
                    assert_eq!(reopened.checkpoint().unwrap().applied_transactions, 0);
                } else {
                    reopened.verify_v04_applied(&plan)?;
                    let duplicate = reopened.apply(&plan)?;
                    assert!(duplicate.already_applied);
                    assert_eq!(duplicate.checkpoint.applied_transactions, 1);
                    assert_eq!(duplicate.checkpoint.applied_rows, 1);
                }
            }
            Ok(())
        })
        .await??;
        let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM \"CDC_test\".\"{task}\""
        )))
        .fetch_all(&mut admin)
        .await?;
        if rows != [1] {
            return Err("expected exactly one committed business row".into());
        }
        Ok(())
    }
    .await;

    let table = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"CDC_test\".\"{task}\""
    )))
    .execute(&mut admin)
    .await;
    let outcome = sqlx::query("DELETE FROM cdc.conversion_outcome WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    let checkpoint = sqlx::query("DELETE FROM cdc.log_info WHERE task_id=$1")
        .bind(&task)
        .execute(&mut admin)
        .await;
    result?;
    table?;
    outcome?;
    checkpoint?;
    Ok(())
}
