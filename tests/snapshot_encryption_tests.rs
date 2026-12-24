//! Encrypted index-snapshot tests (feature `crypto`).
#![cfg(feature = "crypto")]

use liven::cipher::EncryptionMode;
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn make_key(path: &Path) {
    MasterKey::generate().save(path).unwrap();
}

fn encrypted_options(dir: &Path, key: &Path) -> StorageOptions {
    let cipher = open(
        dir,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap();
    StorageOptions::new(dir)
        .format_version(2)
        .segment_size(512)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .max_fds(32)
        .encryption_mode(EncryptionMode::On)
        .encrypt_metadata(true)
        .cipher(Arc::new(cipher))
}

fn setup() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    make_key(&key);
    (root, data, key)
}

fn append_many(engine: &StorageEngine, prefix: &str, count: usize) {
    for i in 0..count {
        engine
            .append(
                "events",
                &format!("{prefix}-{i}"),
                DataValue::String(format!("value-{i}-{}", "x".repeat(100))),
                false,
            )
            .unwrap();
    }
}

fn snapshot_files(dir: &Path) -> Vec<PathBuf> {
    let snapshots = dir.join("snapshots");
    let Ok(entries) = fs::read_dir(snapshots) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("snap"))
        .collect();
    files.sort();
    files
}

#[test]
fn encrypted_snapshot_round_trip_and_skip_plan() {
    let (_root, data, key) = setup();
    {
        let engine = encrypted_options(&data, &key).open().unwrap();
        append_many(&engine, "before", 16);
        let path = engine
            .write_snapshot()
            .unwrap()
            .expect("encrypted snapshot");
        let bytes = fs::read(&path).unwrap();
        assert!(bytes[10] & 0x01 != 0, "snapshot flag ENCRYPTED must be set");
        append_many(&engine, "after", 4);
    }
    assert!(!snapshot_files(&data).is_empty());

    let engine = encrypted_options(&data, &key).open().unwrap();
    let watermark = engine
        .loaded_snapshot_watermark()
        .expect("encrypted snapshot must load");
    assert!(watermark > 0);
    for i in 0..16 {
        assert!(
            engine
                .get("events", &format!("before-{i}"))
                .unwrap()
                .is_some()
        );
    }
    for i in 0..4 {
        assert!(
            engine
                .get("events", &format!("after-{i}"))
                .unwrap()
                .is_some()
        );
    }
}

#[test]
fn encrypted_snapshot_falls_back_and_replays_the_tail() {
    let (_root, data, key) = setup();
    let newest = {
        let engine = encrypted_options(&data, &key)
            .segment_size(1 << 20)
            .open()
            .unwrap();
        append_many(&engine, "before", 4);
        engine.write_snapshot().unwrap().unwrap();
        append_many(&engine, "after", 1);
        engine.write_snapshot().unwrap().unwrap()
    };
    let mut bytes = fs::read(&newest).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(newest, bytes).unwrap();
    let engine = encrypted_options(&data, &key)
        .segment_size(1 << 20)
        .open()
        .unwrap();
    assert_eq!(engine.loaded_snapshot_watermark(), Some(4));
    assert!(engine.get("events", "after-0").unwrap().is_some());
}

#[test]
fn tampered_encrypted_snapshot_is_discarded_and_full_replay_opens() {
    let (_root, data, key) = setup();
    {
        let engine = encrypted_options(&data, &key).open().unwrap();
        append_many(&engine, "tamper", 16);
        engine.write_snapshot().unwrap().expect("snapshot");
    }
    for path in snapshot_files(&data) {
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x40;
        fs::write(&path, bytes).unwrap();
    }

    let engine = encrypted_options(&data, &key).open().unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_none(),
        "tampered encrypted snapshot must be rejected"
    );
    for i in 0..16 {
        assert!(
            engine
                .get("events", &format!("tamper-{i}"))
                .unwrap()
                .is_some(),
            "full replay must recover tamper-{i}"
        );
    }
}

#[test]
fn encrypted_snapshot_with_wrong_key_is_rejected() {
    let (root, data, key) = setup();
    {
        let engine = encrypted_options(&data, &key).open().unwrap();
        append_many(&engine, "wrong-key", 16);
        engine.write_snapshot().unwrap().expect("snapshot");
    }
    let other_key = root.path().join("other.key");
    make_key(&other_key);
    let err = match open(
        &data,
        &MasterKeyConfig {
            path: Some(other_key),
            ..Default::default()
        },
    ) {
        Ok(_) => panic!("wrong key must be rejected"),
        Err(e) => e,
    };
    let text = err.to_string();
    assert!(
        text.to_ascii_lowercase().contains("key"),
        "unexpected wrong-key error: {text}"
    );
}
