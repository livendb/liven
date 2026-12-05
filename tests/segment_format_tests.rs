//! Phase 0, step 1: v2 segment header, v1 read path, escape hatch, and
//! fail-closed detection.

use liven::storage::{
    SEGMENT_HEADER_LEN, SEGMENT_MAGIC, SEGMENT_VERSION, StorageEngine, StorageOptions,
};
use liven::types::DataValue;
use std::fs;
use std::path::Path;

const SEG: u64 = 1024 * 1024;

fn frame_bytes(seq_id: u64, key: &str, value: &str) -> Vec<u8> {
    let value = DataValue::String(value.to_string());
    let mut payload = Vec::new();
    liven::storage::serialize_payload_into("s", key, &value, &mut payload);
    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(26 + payload.len());
    frame.extend_from_slice(&seq_id.to_be_bytes());
    frame.extend_from_slice(&0i64.to_be_bytes());
    frame.push(value.type_tag());
    frame.push(0x01);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&crc.to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

fn only_segment(dir: &Path) -> std::path::PathBuf {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 1, "expected exactly one segment");
    files.pop().unwrap()
}

fn header_id(bytes: &[u8]) -> u64 {
    u64::from_be_bytes([
        bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23],
    ])
}

fn assert_v2_header(bytes: &[u8], expected_id: u64) {
    assert_eq!(&bytes[..8], &SEGMENT_MAGIC);
    assert_eq!(u16::from_be_bytes([bytes[8], bytes[9]]), SEGMENT_VERSION);
    assert_eq!(
        u16::from_be_bytes([bytes[10], bytes[11]]) as u64,
        SEGMENT_HEADER_LEN
    );
    assert_eq!(header_id(bytes), expected_id);
    let declared = u32::from_be_bytes([bytes[52], bytes[53], bytes[54], bytes[55]]);
    assert_eq!(crc32fast::hash(&bytes[..52]), declared, "header CRC");
}

#[test]
fn new_segments_carry_a_v2_header() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let seg = only_segment(dir.path());
    let bytes = fs::read(&seg).unwrap();
    let id = seg
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse().ok())
        .unwrap();
    assert_v2_header(&bytes, id);
    assert!(bytes.len() > SEGMENT_HEADER_LEN as usize);
}

#[test]
fn headerless_v1_segments_are_still_readable() {
    let dir = tempfile::tempdir().unwrap();
    let mut data = Vec::new();
    for (i, key) in ["k0", "k1", "k2"].iter().enumerate() {
        data.extend(frame_bytes(i as u64 + 1, key, "v"));
    }
    fs::write(dir.path().join("00000000000000000001.liven"), &data).unwrap();

    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    for key in ["k0", "k1", "k2"] {
        assert!(engine.get("s", key).unwrap().is_some(), "{key} lost");
    }
    // Appending to a v1 active segment must continue headerless, not splice a
    // header into the middle of the file.
    engine
        .append("s", "k3", DataValue::String("v".to_string()), false)
        .unwrap();
    drop(engine);

    let bytes = fs::read(dir.path().join("00000000000000000001.liven")).unwrap();
    assert_ne!(&bytes[..8], &SEGMENT_MAGIC);
    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    assert!(engine.get("s", "k3").unwrap().is_some());
}

#[test]
fn format_version_1_is_the_escape_hatch() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageOptions::new(dir.path())
            .segment_size(SEG)
            .recovery_mode(liven::storage::RecoveryMode::Default)
            .max_streams(32)
            .max_index_ram_bytes(16 * 1024 * 1024)
            .max_fds(64)
            .max_connections(100)
            .broadcast_capacity(4096)
            .commit_drain_window_us(5000)
            .commit_max_batch_size(2048)
            .format_version(1)
            .open()
            .unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let bytes = fs::read(only_segment(dir.path())).unwrap();
    assert_ne!(&bytes[..8], &SEGMENT_MAGIC, "v1 must stay headerless");

    // The default (v2) reader still opens it.
    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    assert!(engine.get("s", "k").unwrap().is_some());
}

#[test]
fn unsupported_v2_version_fails_closed_without_truncating() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let seg = only_segment(dir.path());
    let mut bytes = fs::read(&seg).unwrap();
    bytes[8..10].copy_from_slice(&9u16.to_be_bytes());
    let crc = crc32fast::hash(&bytes[..52]);
    bytes[52..56].copy_from_slice(&crc.to_be_bytes());
    fs::write(&seg, &bytes).unwrap();
    let before = fs::metadata(&seg).unwrap().len();

    let err = StorageEngine::new(dir.path(), SEG)
        .err()
        .expect("unsupported version must be rejected");
    assert!(
        err.to_string().contains("unsupported on-disk format"),
        "got: {err}"
    );
    assert_eq!(
        fs::metadata(&seg).unwrap().len(),
        before,
        "a fail-closed open must not truncate the segment"
    );
}

#[test]
fn segment_id_filename_mismatch_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let seg = only_segment(dir.path());
    let mut bytes = fs::read(&seg).unwrap();
    bytes[16..24].copy_from_slice(&99u64.to_be_bytes());
    let crc = crc32fast::hash(&bytes[..52]);
    bytes[52..56].copy_from_slice(&crc.to_be_bytes());
    fs::write(&seg, &bytes).unwrap();

    let err = StorageEngine::new(dir.path(), SEG)
        .err()
        .expect("id mismatch must be rejected");
    assert!(err.to_string().contains("declares id 99"), "got: {err}");
}

#[test]
fn torn_v2_header_is_reset_not_rejected() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let seg = only_segment(dir.path());
    let bytes = fs::read(&seg).unwrap();
    // Keep only the magic prefix: a crash mid-header-write on the newest
    // segment.
    fs::write(&seg, &bytes[..16]).unwrap();

    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    // No frame existed, so nothing is readable from it; the file is reset and
    // given a fresh header.
    assert!(engine.get("s", "k").unwrap().is_none());
    drop(engine);
    let bytes = fs::read(&seg).unwrap();
    assert_v2_header(&bytes, 1);
    assert_eq!(bytes.len() as u64, SEGMENT_HEADER_LEN);
}

#[test]
fn torn_header_on_an_older_segment_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), 200).unwrap();
        for i in 0..8 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String("v".to_string()),
                    false,
                )
                .unwrap();
        }
    }
    let mut files: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort();
    assert!(files.len() >= 2, "need an inactive segment");
    let older = files.first().unwrap().clone();
    let bytes = fs::read(&older).unwrap();
    fs::write(&older, &bytes[..20]).unwrap();

    let err = StorageEngine::new(dir.path(), 200)
        .err()
        .expect("a torn header on an older segment must fail closed");
    assert!(
        err.to_string().contains("inactive segment") || err.to_string().contains("format"),
        "got: {err}"
    );
    assert_eq!(fs::metadata(&older).unwrap().len(), 20, "must not reset");
}

#[test]
fn short_headerless_v1_file_is_not_treated_as_v2() {
    let dir = tempfile::tempdir().unwrap();
    // Older segment: 4 bytes that are not a magic prefix and contain no frame.
    fs::write(dir.path().join("00000000000000000001.liven"), b"BOOM").unwrap();
    // Newer segment: a valid headerless frame.
    fs::write(
        dir.path().join("00000000000000000002.liven"),
        frame_bytes(1, "k", "v"),
    )
    .unwrap();

    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    assert!(
        engine.get("s", "k").unwrap().is_some(),
        "the valid v1 segment must still be read"
    );
}

#[test]
fn nonzero_header_padding_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        engine
            .append("s", "k", DataValue::String("v".to_string()), false)
            .unwrap();
    }
    let seg = only_segment(dir.path());
    let mut bytes = fs::read(&seg).unwrap();
    // Bytes 56..64 are outside the header CRC; they must be zero.
    bytes[60] = 0xFF;
    fs::write(&seg, &bytes).unwrap();

    let err = StorageEngine::new(dir.path(), SEG)
        .err()
        .expect("nonzero header padding must be rejected");
    assert!(err.to_string().contains("corrupt v2 header"), "got: {err}");
}
