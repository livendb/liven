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
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

const STREAM: &str = "s";

fn open_data(dir: &Path, key: &Path) -> StorageEngine {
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
        .cipher(Arc::new(cipher))
        .open()
        .expect("reopen encrypted database")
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

fn spawn(dir: &Path, key: &Path, point: &str, seed: u64) -> std::process::ExitStatus {
    let exe = std::env::current_exe().unwrap();
    let output = Command::new(exe)
        .arg("--exact")
        .arg("encrypted_power_loss_child")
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
        "{point}/{seed}: tracker did not materialize; stderr:\n{stderr}"
    );
    output.status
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
