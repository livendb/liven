#![cfg(all(feature = "crypto", feature = "test-hooks"))]
//! V3 segment retention regression tests.

use liven::cipher::EncryptionMode;
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::executor::execute_query;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{DataValue, Query};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, mpsc};
use std::time::Duration;

const STREAM: &str = "s";
const COMPACTION_BASE: u64 = u64::MAX / 2;

fn v3_options(data: &Path, key: &Path, segment_size: u64) -> StorageOptions {
    let cipher = open(
        data,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap();
    StorageOptions::new(data)
        .format_version(2)
        .segment_size(segment_size)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher))
        .encrypt_metadata(true)
}

fn open_v3(data: &Path, key: &Path, segment_size: u64) -> StorageEngine {
    v3_options(data, key, segment_size).open().unwrap()
}

fn open_encrypted_v2(data: &Path, key: &Path, segment_size: u64) -> StorageEngine {
    let cipher = open(
        data,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap();
    StorageOptions::new(data)
        .format_version(2)
        .segment_size(segment_size)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher))
        .encrypt_metadata(false)
        .open()
        .unwrap()
}

fn fixture(_segment_size: u64) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();
    (root, data, key)
}

fn segment_id(path: &Path) -> u64 {
    path.file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.parse().ok())
        .unwrap()
}

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect();
    files.sort_by_key(|p| segment_id(p));
    files
}

fn header_version(path: &Path) -> u16 {
    let bytes = fs::read(path).unwrap();
    u16::from_be_bytes([bytes[8], bytes[9]])
}

fn has_footer(path: &Path) -> bool {
    let bytes = fs::read(path).unwrap();
    bytes.len() >= 8 && &bytes[bytes.len() - 4..] == b"LFTR"
}

fn write_keys(engine: &StorageEngine, count: usize) {
    for i in 0..count {
        engine
            .append(
                STREAM,
                &format!("k{i}"),
                DataValue::String("x".repeat(80)),
                false,
            )
            .unwrap();
    }
}

fn compacted_files(dir: &Path) -> Vec<PathBuf> {
    segment_files(dir)
        .into_iter()
        .filter(|p| segment_id(p) >= COMPACTION_BASE)
        .collect()
}

fn manifest_events(dir: &Path) -> Vec<serde_json::Value> {
    let text = fs::read_to_string(dir.join("integrity.log")).unwrap();
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["event"].clone())
        .collect()
}

#[test]
fn normally_sealed_v3_segment_expires_and_reopens() {
    let (_root, data, key) = fixture(512);
    {
        let engine = open_v3(&data, &key, 512);
        write_keys(&engine, 20);
        let active = engine.active_segment_id();
        let sealed: Vec<PathBuf> = segment_files(&data)
            .into_iter()
            .filter(|p| segment_id(p) != active)
            .collect();
        assert!(!sealed.is_empty(), "expected a sealed V3 segment");
        for segment in &sealed {
            assert_eq!(header_version(segment), 3);
            assert!(has_footer(segment), "sealed V3 segment needs a footer");
        }
        let first = fs::read(&sealed[0]).unwrap();
        assert_ne!(
            first[64 + 17] & liven::storage::FLAG_ENCRYPTED_METADATA,
            0,
            "fixture must exercise encrypted metadata frames"
        );

        std::thread::sleep(Duration::from_millis(20));
        engine.set_stream_retention(STREAM, Some(1));
        let report = engine.enforce_retention().unwrap();
        assert!(report.deleted_segments >= 1, "{report:?}");
        assert!(report.deleted_keys >= 1, "{report:?}");
        assert!(engine.get(STREAM, "k0").unwrap().is_none());
        assert!(engine.get(STREAM, "k19").unwrap().is_some());
        let manifest = fs::read_to_string(data.join("integrity.log")).unwrap();
        assert!(manifest.contains("\"retention_deleted\""), "{manifest}");
    }

    let reopened = open_v3(&data, &key, 512);
    assert!(reopened.get(STREAM, "k0").unwrap().is_none());
    assert!(reopened.get(STREAM, "k19").unwrap().is_some());
}

#[test]
fn compacted_v3_segment_expires() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    engine.compact().unwrap();

    let outputs = compacted_files(&data);
    assert_eq!(outputs.len(), 1);
    assert_eq!(header_version(&outputs[0]), 3);
    assert!(has_footer(&outputs[0]));
    let output_id = segment_id(&outputs[0]);

    let report = engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1, "{report:?}");
    assert!(
        !outputs[0].exists(),
        "expired compacted V3 segment was not reclaimed"
    );
    let events = manifest_events(&data);
    assert!(events.iter().any(|e| {
        e["type"] == "compacted"
            && e["outputs"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|id| id.as_u64() == Some(output_id)))
    }));
    assert!(events.iter().any(|e| {
        e["type"] == "retention_deleted"
            && e["ids"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|id| id.as_u64() == Some(output_id)))
    }));
}

#[test]
fn empty_compacted_v3_segment_expires() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    for i in 0..20 {
        execute_query(
            &engine,
            &Query::DeleteKey {
                stream_name: STREAM.to_string(),
                key: format!("k{i}"),
            },
        )
        .unwrap();
    }
    engine.compact().unwrap();

    let outputs = compacted_files(&data);
    assert_eq!(outputs.len(), 1);
    assert_eq!(header_version(&outputs[0]), 3);
    assert!(has_footer(&outputs[0]));

    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    let report = engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1, "{report:?}");
    assert!(
        !outputs[0].exists(),
        "empty compacted V3 segment was not reclaimed"
    );
    drop(engine);
    open_v3(&data, &key, 512);
}

#[test]
fn v3_segment_with_unexpired_record_is_preserved() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 12);
    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    // Keep this stream's retention window long enough that the record cannot
    // expire while the test runs, independent of machine load.
    engine.set_stream_retention("keep", Some(60_000));
    engine
        .append("keep", "fresh", DataValue::String("new".into()), false)
        .unwrap();
    // Roll the fresh record into an inactive V3 segment and seal it with one
    // large append.
    engine
        .append("keep", "pad", DataValue::String("p".repeat(400)), false)
        .unwrap();
    assert_ne!(
        engine.pointer("keep", "fresh").unwrap().segment_id,
        engine.active_segment_id()
    );
    let fresh_segment = engine.pointer("keep", "fresh").unwrap().segment_id;
    let fresh_path = data.join(format!("{fresh_segment:020}.liven"));
    assert_eq!(header_version(&fresh_path), 3);
    assert!(has_footer(&fresh_path));

    let report = engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1, "{report:?}");
    assert!(engine.get("keep", "fresh").unwrap().is_some());
    assert!(fresh_path.exists(), "unexpired V3 segment was deleted");
    assert!(engine.get(STREAM, "k0").unwrap().is_none());
}

#[test]
fn malformed_v3_footer_is_kept_fail_closed() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    let active = engine.active_segment_id();
    let sealed = segment_files(&data)
        .into_iter()
        .find(|p| segment_id(p) != active)
        .expect("sealed segment");
    let mut bytes = fs::read(&sealed).unwrap();
    let crc_byte = bytes.len() - 8 - 1;
    bytes[crc_byte] ^= 0xff;
    fs::write(&sealed, bytes).unwrap();

    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    let _report = engine.enforce_retention().unwrap();
    assert!(
        sealed.exists(),
        "segment with an invalid V3 footer must be kept fail-closed"
    );
}

#[test]
fn corrupted_v3_record_data_is_kept_fail_closed() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    let active = engine.active_segment_id();
    let sealed = segment_files(&data)
        .into_iter()
        .find(|p| segment_id(p) != active)
        .expect("sealed segment");
    let mut bytes = fs::read(&sealed).unwrap();
    bytes[64 + 18..64 + 22].copy_from_slice(&u32::MAX.to_be_bytes());
    fs::write(&sealed, bytes).unwrap();

    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    let _report = engine.enforce_retention().unwrap();
    assert!(
        sealed.exists(),
        "segment with corrupted record-data framing must be kept fail-closed"
    );
}

#[test]
fn corrupted_v3_payload_crc_is_kept_fail_closed() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    let active = engine.active_segment_id();
    let sealed = segment_files(&data)
        .into_iter()
        .find(|p| segment_id(p) != active)
        .expect("sealed segment");
    let mut bytes = fs::read(&sealed).unwrap();
    // Flip payload data without touching the frame header or footer.
    bytes[64 + 26 + 4] ^= 0xff;
    fs::write(&sealed, bytes).unwrap();

    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    let _report = engine.enforce_retention().unwrap();
    assert!(
        sealed.exists(),
        "segment with a corrupted V3 payload must be kept fail-closed"
    );
}

#[test]
fn encrypted_v2_cleartext_metadata_segment_expires() {
    let (_root, data, key) = fixture(512);
    {
        let engine = open_encrypted_v2(&data, &key, 512);
        write_keys(&engine, 20);
        let active = engine.active_segment_id();
        let sealed = segment_files(&data)
            .into_iter()
            .find(|p| segment_id(p) != active)
            .expect("sealed segment");
        assert_eq!(header_version(&sealed), 2);
        assert!(!has_footer(&sealed));

        std::thread::sleep(Duration::from_millis(20));
        engine.set_stream_retention(STREAM, Some(1));
        let report = engine.enforce_retention().unwrap();
        assert!(report.deleted_segments >= 1, "{report:?}");
        assert!(engine.get(STREAM, "k0").unwrap().is_none());
        assert!(engine.get(STREAM, "k19").unwrap().is_some());
    }
    let reopened = open_encrypted_v2(&data, &key, 512);
    assert!(reopened.get(STREAM, "k0").unwrap().is_none());
    assert!(reopened.get(STREAM, "k19").unwrap().is_some());
}

fn rewrite_footer_with(bytes: &mut [u8], mutate: impl FnOnce(&mut [u8])) {
    let trailer = bytes.len() - 8;
    let total = u32::from_be_bytes(bytes[trailer..trailer + 4].try_into().unwrap()) as usize;
    let footer_start = bytes.len() - total;
    let body_end = trailer - 4;
    mutate(&mut bytes[footer_start..body_end]);
    let crc = crc32fast::hash(&bytes[footer_start..body_end]);
    bytes[body_end..trailer].copy_from_slice(&crc.to_be_bytes());
}

#[test]
fn v3_footer_frame_count_and_hash_mismatch_are_kept_fail_closed() {
    for tamper in ["frame_count", "frames_hash"] {
        let (_root, data, key) = fixture(512);
        let engine = open_v3(&data, &key, 512);
        write_keys(&engine, 20);
        let active = engine.active_segment_id();
        let sealed = segment_files(&data)
            .into_iter()
            .find(|p| segment_id(p) != active)
            .expect("sealed segment");
        let mut bytes = fs::read(&sealed).unwrap();
        rewrite_footer_with(&mut bytes, |body| match tamper {
            "frame_count" => {
                let count = u64::from_be_bytes(body[24..32].try_into().unwrap());
                body[24..32].copy_from_slice(&(count + 1).to_be_bytes());
            }
            "frames_hash" => body[32] ^= 0xff,
            _ => unreachable!(),
        });
        fs::write(&sealed, bytes).unwrap();

        std::thread::sleep(Duration::from_millis(20));
        engine.set_stream_retention(STREAM, Some(1));
        let _report = engine.enforce_retention().unwrap();
        assert!(
            sealed.exists(),
            "segment with tampered V3 footer {tamper} was deleted"
        );
    }
}

#[test]
fn v3_segment_with_tombstone_is_kept_conservatively() {
    let (_root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    engine
        .append("keep", "k", DataValue::String("v".into()), false)
        .unwrap();
    engine
        .append("keep", "p0", DataValue::String("p".repeat(480)), false)
        .unwrap();
    assert_ne!(
        engine.pointer("keep", "k").unwrap().segment_id,
        engine.active_segment_id()
    );
    engine
        .append("exp", "x", DataValue::String("x".repeat(80)), false)
        .unwrap();
    execute_query(
        &engine,
        &Query::DeleteKey {
            stream_name: "keep".to_string(),
            key: "k".to_string(),
        },
    )
    .unwrap();
    engine
        .append("exp", "p1", DataValue::String("p".repeat(480)), false)
        .unwrap();
    let mixed_segment = engine.pointer("exp", "x").unwrap().segment_id;
    assert_ne!(mixed_segment, engine.active_segment_id());
    let mixed_path = data.join(format!("{mixed_segment:020}.liven"));

    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention("exp", Some(1));
    let report = engine.enforce_retention().unwrap();
    assert_eq!(report.deleted_segments, 0, "{report:?}");
    assert!(
        mixed_path.exists(),
        "segment carrying a tombstone must be kept"
    );
    assert!(engine.get("keep", "k").unwrap().is_none());
    drop(engine);
    let reopened = open_v3(&data, &key, 512);
    assert!(reopened.get("keep", "k").unwrap().is_none());
}

#[test]
fn legacy_v1_segment_still_expires() {
    let root = tempfile::tempdir().unwrap();
    {
        let engine = StorageOptions::new(root.path())
            .format_version(1)
            .segment_size(512)
            .open()
            .unwrap();
        write_keys(&engine, 20);
        assert!(segment_files(root.path()).len() >= 2);
        std::thread::sleep(Duration::from_millis(20));
        engine.set_stream_retention(STREAM, Some(1));
        let report = engine.enforce_retention().unwrap();
        assert!(report.deleted_segments >= 1, "{report:?}");
        assert!(engine.get(STREAM, "k0").unwrap().is_none());
        assert!(engine.get(STREAM, "k19").unwrap().is_some());
    }
    let reopened = StorageOptions::new(root.path())
        .format_version(1)
        .segment_size(512)
        .open()
        .unwrap();
    assert!(reopened.get(STREAM, "k0").unwrap().is_none());
    assert!(reopened.get(STREAM, "k19").unwrap().is_some());
}

fn prepare_concurrent_v3() -> (tempfile::TempDir, PathBuf, PathBuf, Arc<StorageEngine>) {
    let (root, data, key) = fixture(256);
    let engine = Arc::new(open_v3(&data, &key, 256));
    engine
        .append(STREAM, "k", DataValue::String("old".into()), false)
        .unwrap();
    let mut pad = 0;
    while engine.pointer(STREAM, "k").map(|p| p.segment_id) == Some(engine.active_segment_id()) {
        engine
            .append(
                STREAM,
                &format!("pad{pad}"),
                DataValue::String("p".repeat(24)),
                false,
            )
            .unwrap();
        pad += 1;
        assert!(pad < 100);
    }
    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    (root, data, key, engine)
}

#[test]
fn concurrent_update_and_upsert_during_v3_retention() {
    for kind in ["update", "upsert"] {
        let (_root, data, key, engine) = prepare_concurrent_v3();
        let (paused_tx, paused_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let retention_engine = engine.clone();
        let retention = std::thread::spawn(move || {
            liven::storage::set_retention_test_hook(move || {
                paused_tx.send(()).unwrap();
                resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            retention_engine.enforce_retention()
        });
        paused_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("retention did not pause");
        let query = match kind {
            "update" => Query::update(STREAM, "k", serde_json::json!("new")),
            "upsert" => Query::upsert(STREAM, "k", serde_json::json!("new")),
            _ => unreachable!(),
        };
        execute_query(&engine, &query).unwrap();
        resume_tx.send(()).unwrap();
        let report = retention.join().unwrap().unwrap();
        assert!(report.deleted_segments >= 1, "{kind}: {report:?}");
        let got = engine.get(STREAM, "k").unwrap().unwrap();
        assert_eq!(got.value, DataValue::String("new".into()), "{kind}");
        drop(engine);
        let reopened = open_v3(&data, &key, 256);
        let got = reopened.get(STREAM, "k").unwrap().unwrap();
        assert_eq!(got.value, DataValue::String("new".into()), "{kind}");
    }
}

fn setup_crash_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let (root, data, key) = fixture(512);
    let engine = open_v3(&data, &key, 512);
    write_keys(&engine, 20);
    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention(STREAM, Some(1));
    engine
        .append(STREAM, "fresh", DataValue::String("keep".into()), false)
        .unwrap();
    (root, data, key)
}

#[test]
fn v3_retention_crash_child() {
    let Ok(dir) = std::env::var("V3_RET_DIR") else {
        return;
    };
    let key = PathBuf::from(std::env::var("V3_RET_KEY").expect("V3_RET_KEY"));
    let engine = open_v3(Path::new(&dir), &key, 512);
    engine.set_stream_retention(STREAM, Some(1));
    engine.enforce_retention().unwrap();
    std::process::exit(0);
}

#[test]
fn recovery_after_interrupted_v3_retention() {
    let (_root, data, key) = setup_crash_fixture();
    let exe = std::env::current_exe().unwrap();
    let status = Command::new(exe)
        .arg("--exact")
        .arg("v3_retention_crash_child")
        .env("V3_RET_DIR", &data)
        .env("V3_RET_KEY", &key)
        .env("LIVEN_TEST_CRASH_POINT", "retention_after_dir_sync")
        .status()
        .unwrap();
    assert!(!status.success(), "retention crash point was not reached");

    let reopened = open_v3(&data, &key, 512);
    assert!(reopened.get(STREAM, "k0").unwrap().is_none());
    assert!(reopened.get(STREAM, "fresh").unwrap().is_some());
    let manifest = fs::read_to_string(data.join("integrity.log")).unwrap();
    assert!(manifest.contains("\"retention_deleted\""), "{manifest}");
}
