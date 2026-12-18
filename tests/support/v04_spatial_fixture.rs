use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use change_event::{Datum, LogicalValue, SpatialFormat, V04JsonReader, V04Transaction, json_v04};
use std::{
    env, fs,
    io::{self, Cursor},
    path::Path,
};

pub fn assert_point(datum: &Datum, expected_format: SpatialFormat, srid: i32, coordinates: &[f64]) {
    let Datum::Value(LogicalValue::Spatial {
        format,
        bytes_base64url,
        geometry_type,
        dimensions,
        srid: actual_srid,
        ..
    }) = datum
    else {
        panic!("expected a spatial point");
    };
    assert_eq!(*format, expected_format);
    assert_eq!(geometry_type, "point");
    assert_eq!(usize::from(*dimensions), coordinates.len());
    assert_eq!(*actual_srid, Some(srid));
    let bytes = URL_SAFE_NO_PAD.decode(bytes_base64url).expect("valid WKB");
    let little_endian = match bytes[0] {
        0 => false,
        1 => true,
        other => panic!("invalid WKB byte order {other}"),
    };
    let word = |offset| {
        let raw = bytes[offset..offset + 4].try_into().unwrap();
        if little_endian {
            u32::from_le_bytes(raw)
        } else {
            u32::from_be_bytes(raw)
        }
    };
    let start = if *format == SpatialFormat::Ewkb {
        let expected_type = if coordinates.len() == 3 {
            0xa000_0001
        } else {
            0x2000_0001
        };
        assert_eq!(word(1), expected_type);
        assert_eq!(word(5), u32::try_from(srid).unwrap());
        9
    } else {
        assert_eq!(word(1), 1);
        5
    };
    assert_eq!(bytes.len(), start + coordinates.len() * 8);
    for (encoded, expected) in bytes[start..].chunks_exact(8).zip(coordinates) {
        let raw = encoded.try_into().unwrap();
        let actual = if little_endian {
            f64::from_le_bytes(raw)
        } else {
            f64::from_be_bytes(raw)
        };
        assert_eq!(actual, *expected);
    }
}

#[allow(dead_code)] // The offline matrix only reads the recorded fixtures.
pub fn record_and_replay(source: &str, transactions: &[V04Transaction]) -> io::Result<()> {
    let mut encoded = String::new();
    for batch in transactions {
        encoded.push_str(&json_v04(batch)?);
    }
    let mut replay = V04JsonReader::new(Cursor::new(encoded.as_bytes()));
    for batch in transactions {
        let restored = replay.next_transaction()?.ok_or_else(|| {
            io::Error::other("spatial fixture ended before its captured transaction")
        })?;
        assert_eq!(json_v04(&restored)?, json_v04(batch)?);
    }
    assert!(replay.next_transaction()?.is_none());
    if let Some(root) = env::var_os("CDC_SPATIAL_FIXTURE_DIR") {
        let directory = Path::new(&root);
        fs::create_dir_all(directory)?;
        fs::write(
            directory.join(format!("{source}_spatial_v04.jsonl")),
            encoded,
        )?;
    }
    Ok(())
}
