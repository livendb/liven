//! Power-loss tests for encrypted writes (Phase 1, features `crypto` + `test-hooks`).
//!
//! The child process performs one encrypted append and aborts at the named crash
//! point. The parent reopens with the key and verifies that acknowledged writes
//! survive, and that opening without the key fails closed without losing data.
#![cfg(all(feature = "crypto", feature = "test-hooks"))]

use liven::cipher::EncryptionMode;
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

const STREAM: &str = "s";

fn open_data_with_segment(dir: &Path, key: &Path, segment_size: u64) -> StorageEngine {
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
        .segment_size(segment_size)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher))
        .open()
        .expect("reopen encrypted database")
}

fn open_data(dir: &Path, key: &Path) -> StorageEngine {
    open_data_with_segment(dir, key, 16 * 1024 * 1024)
}

fn open_metadata_data(dir: &Path, key: &Path) -> StorageEngine {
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
        .encryption_mode(EncryptionMode::On)
        .encrypt_metadata(true)
        .cipher(Arc::new(cipher))
        .open()
        .expect("reopen metadata-encrypted database")
}

fn child() {
    let Ok(dir) = std::env::var("PL_DIR") else {
        return;
    };
    let key = std::env::var("PL_KEY").expect("PL_KEY");
    let engine = open_data(Path::new(&dir), Path::new(&key));
    engine
        .append(STREAM, "acked", DataValue::String("v".into()), false)
        .expect("encrypted append");
}

#[test]
fn encrypted_power_loss_child() {
    child();
}

fn metadata_child() {
    let Ok(dir) = std::env::var("PL_DIR") else {
        return;
    };
    let key = std::env::var("PL_KEY").expect("PL_KEY");
    let engine = open_metadata_data(Path::new(&dir), Path::new(&key));
    engine
        .append(STREAM, "acked", DataValue::String("v".into()), false)
        .expect("encrypted metadata append");
}

#[test]
fn encrypted_metadata_power_loss_child() {
    metadata_child();
}

fn shred_child() {
    let Ok(dir) = std::env::var("PL_DIR") else {
        return;
    };
    let key = std::env::var("PL_KEY").expect("PL_KEY");
    let engine = open_data(Path::new(&dir), Path::new(&key));
    engine.shred_tenant("acme").expect("shred tenant");
}

#[test]
fn encrypted_shred_child() {
    shred_child();
}

fn spawn_named(
    child: &str,
    dir: &Path,
    key: &Path,
    point: &str,
    seed: u64,
) -> std::process::ExitStatus {
    let exe = std::env::current_exe().unwrap();
    let output = Command::new(exe)
        .arg("--exact")
        .arg(child)
        .arg("--nocapture")
        .env("PL_DIR", dir)
        .env("PL_KEY", key)
        .env("LIVEN_POWER_LOSS", "1")
        .env("LIVEN_POWER_LOSS_SEED", seed.to_string())
        .env("LIVEN_TEST_CRASH_POINT", point)
        .output()
        .expect("spawn encrypted power-loss child");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("power-loss materialize seed="),
        "{child}/{point}/{seed}: tracker did not materialize; stderr:\n{stderr}"
    );
    output.status
}

fn spawn(dir: &Path, key: &Path, point: &str, seed: u64) -> std::process::ExitStatus {
    spawn_named("encrypted_power_loss_child", dir, key, point, seed)
}

#[test]
fn encrypted_ack_survives_power_loss_and_reopens_with_key() {
    for seed in 0..3u64 {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        fs::create_dir_all(&data).unwrap();
        let key = root.path().join("master.key");
        MasterKey::generate().save(&key).unwrap();

        let status = spawn(&data, &key, "flush_after_ack", seed);
        assert!(!status.success(), "seed {seed}: crash point not reached");

        // The key reopens the ciphertext and the acknowledged write is present.
        let engine = open_data(&data, &key);
        assert!(
            engine.get(STREAM, "acked").unwrap().is_some(),
            "seed {seed}: acknowledged encrypted write lost"
        );
        drop(engine);

        // Without the key, startup fails closed rather than misparsing ciphertext.
        let err = match StorageOptions::new(&data).format_version(2).open() {
            Ok(_) => panic!("seed {seed}: opened encrypted data without a key"),
            Err(e) => e,
        };
        assert!(matches!(
            err,
            liven::error::LivenError::EncryptedPayloadUnsupported { .. }
        ));

        // And the data is still there with the key: no loss from the failed open.
        let engine = open_data(&data, &key);
        assert!(
            engine.get(STREAM, "acked").unwrap().is_some(),
            "seed {seed}: data lost after a failed keyless open"
        );
    }
}

#[test]
fn encrypted_metadata_ack_survives_power_loss() {
    for seed in 0..3u64 {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        fs::create_dir_all(&data).unwrap();
        let key = root.path().join("master.key");
        MasterKey::generate().save(&key).unwrap();

        let status = spawn_named(
            "encrypted_metadata_power_loss_child",
            &data,
            &key,
            "flush_after_ack",
            seed,
        );
        assert!(!status.success(), "seed {seed}: crash point not reached");

        let engine = open_metadata_data(&data, &key);
        assert!(
            engine.get(STREAM, "acked").unwrap().is_some(),
            "seed {seed}: acknowledged metadata-encrypted write lost"
        );
    }
}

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

fn all_segment_bytes(dir: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    for path in segment_files(dir) {
        out.extend_from_slice(&fs::read(path).unwrap());
    }
    out
}

#[test]
fn shred_purge_resumes_after_crash() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    {
        let engine = open_data_with_segment(&data, &key, 256);
        // Other first, then acme last, so acme sits in the active segment at
        // shred time and only the forced rollover can remove it.
        for i in 0..200 {
            engine
                .namespace(&["other"])
                .insert(
                    "notes",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                )
                .unwrap();
        }
        for i in 0..20 {
            engine
                .namespace(&["acme"])
                .insert(
                    "notes",
                    &format!("secret-key-{i}"),
                    DataValue::String(format!("secret-value-{i}")),
                )
                .unwrap();
        }
    }

    // Crash after the key is destroyed but before the purge starts.
    let status = spawn_named(
        "encrypted_shred_child",
        &data,
        &key,
        "shred_after_key_destroyed",
        0,
    );
    assert!(!status.success(), "crash point not reached");

    let mk = MasterKeyConfig {
        path: Some(key.clone()),
        ..Default::default()
    };
    {
        let c = open(&data, &mk).unwrap();
        assert_eq!(
            c.registry.pending_purges(),
            vec!["acme".to_string()],
            "purge must be recorded as pending"
        );
    }

    // Reopening resumes the purge.
    let engine = open_data(&data, &key);
    assert!(
        !engine
            .namespace(&["acme"])
            .contains_key("notes", "secret-key-0")
    );
    assert!(engine.namespace(&["other"]).contains_key("notes", "k0"));
    drop(engine);

    {
        let c = open(&data, &mk).unwrap();
        assert!(
            c.registry.pending_purges().is_empty(),
            "purge should be cleared after resume"
        );
    }

    let bytes = all_segment_bytes(&data);
    assert!(
        !bytes.windows(b"acme".len()).any(|w| w == b"acme"),
        "tenant namespace still on disk after resumed purge"
    );
    assert!(
        !bytes
            .windows(b"secret-key-0".len())
            .any(|w| w == b"secret-key-0"),
        "tenant key still on disk after resumed purge"
    );
}
