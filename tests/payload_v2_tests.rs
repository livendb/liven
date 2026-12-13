//! Step 2c: payload v2 only in v2-format segments, v1 round trips, and the
//! wire `Record` shape staying unchanged.

use liven::storage::key::StreamKey;
use liven::storage::{RecoveryMode, SEGMENT_MAGIC, StorageEngine, StorageOptions};
use liven::types::{DataValue, Record};
use std::fs;
use std::path::{Path, PathBuf};

const FLAG_PAYLOAD_V2: u8 = 0x10;

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    files
}

fn frame_start(data: &[u8]) -> usize {
    if data.len() >= 64 && data[..8] == SEGMENT_MAGIC {
        64
    } else {
        0
    }
}

/// `(offset, flags)` for each complete frame.
fn frames(path: &Path) -> Vec<(u64, u8)> {
    let data = fs::read(path).unwrap();
    let mut out = Vec::new();
    let mut off = frame_start(&data);
    while off + 26 <= data.len() {
        let len = u32::from_be_bytes([
            data[off + 18],
            data[off + 19],
            data[off + 20],
            data[off + 21],
        ]) as usize;
        if off + 26 + len > data.len() {
            break;
        }
        out.push((off as u64, data[off + 17]));
        off += 26 + len;
    }
    out
}

fn open_v1(path: &Path, seg: u64) -> StorageEngine {
    StorageOptions::new(path)
        .segment_size(seg)
        .recovery_mode(RecoveryMode::Default)
        .format_version(1)
        .open()
        .unwrap()
}

#[test]
fn v2_segments_write_payload_v2() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
        engine
            .append("s", "k", DataValue::String("v".into()), false)
            .unwrap();
    }
    let seg = segment_files(dir.path()).pop().unwrap();
    let data = fs::read(&seg).unwrap();
    assert_eq!(&data[..8], &SEGMENT_MAGIC);
    let frames = frames(&seg);
    assert_eq!(frames.len(), 1);
    assert_ne!(
        frames[0].1 & FLAG_PAYLOAD_V2,
        0,
        "v2 segment frames must set the payload-v2 flag"
    );

    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
    assert_eq!(
        engine.get("s", "k").unwrap().unwrap().value,
        DataValue::String("v".into())
    );
}

#[test]
fn format_version_1_writes_headerless_v1_payloads() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open_v1(dir.path(), 1 << 20);
        engine
            .append("s", "k", DataValue::String("v1".into()), false)
            .unwrap();
    }
    let seg = segment_files(dir.path()).pop().unwrap();
    let data = fs::read(&seg).unwrap();
    assert_ne!(&data[..8], &SEGMENT_MAGIC, "v1 must stay headerless");
    let frames = frames(&seg);
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].1 & FLAG_PAYLOAD_V2,
        0,
        "v1 segments must not write the payload-v2 flag"
    );

    // The v2-capable reader still opens it.
    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
    assert_eq!(
        engine.get("s", "k").unwrap().unwrap().value,
        DataValue::String("v1".into())
    );
}

#[test]
fn v1_then_v2_mixed_segments_read_back() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open_v1(dir.path(), 220);
        for i in 0..4 {
            engine
                .append(
                    "s",
                    &format!("old{i}"),
                    DataValue::String("v".into()),
                    false,
                )
                .unwrap();
        }
    }
    // Reopen with the default v2 format and roll into a v2 segment.
    {
        let engine = StorageEngine::new(dir.path(), 220).unwrap();
        for i in 0..8 {
            engine
                .append(
                    "s",
                    &format!("new{i}"),
                    DataValue::String("v".into()),
                    false,
                )
                .unwrap();
        }
    }

    let files = segment_files(dir.path());
    assert!(files.len() >= 2, "need a rollover");
    let mut saw_v1 = false;
    let mut saw_v2 = false;
    for file in &files {
        let data = fs::read(file).unwrap();
        let is_v2 = data.len() >= 8 && data[..8] == SEGMENT_MAGIC;
        if is_v2 {
            saw_v2 = true;
        } else if !data.is_empty() {
            saw_v1 = true;
        }
        for (_, flags) in frames(file) {
            if is_v2 {
                assert_ne!(flags & FLAG_PAYLOAD_V2, 0, "v2 segment frame must be v2");
            } else {
                assert_eq!(flags & FLAG_PAYLOAD_V2, 0, "v1 segment frame must be v1");
            }
        }
    }
    assert!(saw_v1 && saw_v2, "expected both segment formats");

    let engine = StorageEngine::new(dir.path(), 220).unwrap();
    for i in 0..4 {
        assert!(engine.get("s", &format!("old{i}")).unwrap().is_some());
    }
    for i in 0..8 {
        assert!(engine.get("s", &format!("new{i}")).unwrap().is_some());
    }
}

#[test]
fn namespace_is_not_serialized_on_the_wire() {
    let record = Record {
        sequence_id: 1,
        timestamp: 2,
        type_tag: 5,
        flags: 0x01,
        namespace: vec!["org".into(), "user".into()],
        stream_name: "s".into(),
        key: StreamKey::from_str("k").unwrap(),
        value: DataValue::String("v".into()),
    };
    let bytes = rmp_serde::to_vec(&record).unwrap();
    let decoded: Record = rmp_serde::from_slice(&bytes).unwrap();
    assert!(
        decoded.namespace.is_empty(),
        "namespace must stay off the positional MessagePack wire"
    );
    let json = serde_json::to_string(&record).unwrap();
    assert!(
        !json.contains("namespace"),
        "namespace must stay off the JSON wire too"
    );
}
