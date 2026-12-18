use change_event::{V04JsonReader, V04Transaction, json_v04};
use std::{
    env, fs,
    io::{self, BufReader},
    path::PathBuf,
};

/// Keep fixture-generated source values outside checked-in reports so later
/// Source×Sink matrices can replay exactly what the live connector captured.
pub fn record_and_replay(
    connector_id: &str,
    batches: &[V04Transaction],
) -> io::Result<Option<PathBuf>> {
    let root = match env::var("CDC_TEST_ARTIFACT_DIR") {
        Ok(root) => root,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(error) => return Err(io::Error::other(error)),
    };
    if batches.is_empty()
        || !connector_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(io::Error::other("invalid v0.4 source artifact identity"));
    }
    let directory = PathBuf::from(root).join("v04-source-transactions");
    fs::create_dir_all(&directory)?;
    let path = directory.join(format!("{connector_id}_all_types_dml_v04.jsonl"));
    let mut encoded = String::new();
    for batch in batches {
        encoded.push_str(&json_v04(batch)?);
    }
    fs::write(&path, encoded)?;

    let mut reader = V04JsonReader::new(BufReader::new(fs::File::open(&path)?));
    for batch in batches {
        let replay = reader
            .next_transaction()?
            .ok_or_else(|| io::Error::other("v0.4 source artifact ended early"))?;
        if json_v04(&replay)? != json_v04(batch)? {
            return Err(io::Error::other(
                "v0.4 source artifact changed a captured transaction",
            ));
        }
    }
    if reader.next_transaction()?.is_some() {
        return Err(io::Error::other(
            "v0.4 source artifact has extra transactions",
        ));
    }
    Ok(Some(path))
}
