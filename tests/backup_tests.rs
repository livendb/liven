//! Hot-backup tests (Phase 2, increment 4).
//!
//! Covered:
//! * a backup copies a live engine into a target that can be materialised and
//!   reopened with every key intact;
//! * the manifest and every copied file verify (lengths, BLAKE3 hashes);
//! * Ed25519 signing and tamper detection;
//! * writes continue while a backup runs;
//! * backups and compaction/retention do not deadlock (lock order backup →
//!   maintenance);
//! * the shred journal exists from day one and is copied;
//! * a crash at every durable backup step never damages the live data, and any
//!   manifest that survived verifies.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use liven::backup::{BackupOptions, verify_backup};
use liven::restore::{RestoreOptions, restore_backup};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

const STREAM: &str = "events";
const SEG: u64 = 240;
const KEYS: &[(&str, &str)] = &[
    ("k0", "v0"),
    ("k1", "v1"),
    ("k2", "v2"),
    ("k3", "v3"),
    ("k4", "v4"),
    ("k5", "v5"),
    ("k6", "v6"),
    ("k7", "v7"),
];

fn seed(engine: &StorageEngine) {
    for (key, value) in KEYS {
        engine
            .append(STREAM, key, DataValue::String(value.to_string()), false)
            .unwrap();
    }
}

fn assert_all_keys(engine: &StorageEngine) {
    for (key, value) in KEYS {
        let got = engine.get(STREAM, key).unwrap();
        assert!(got.is_some(), "key {key} missing");
        assert_eq!(got.unwrap().value, DataValue::String(value.to_string()));
    }
}

/// Restore the newest backup in `target` into `<dest>/db` with the real,
/// verified restore and return the restored directory.
fn materialize(target: &Path, dest: &Path) -> PathBuf {
    materialize_with(target, dest, &RestoreOptions::default())
}

fn materialize_with(target: &Path, dest: &Path, options: &RestoreOptions) -> PathBuf {
    let manifest_path = newest_manifest(target).expect("a manifest was written");
    let db = dest.join("db");
    let report = restore_backup(&manifest_path, &db, options).expect("restore");
    assert_eq!(report.destination.as_deref(), Some(db.as_path()));
    db
}

fn newest_manifest(target: &Path) -> Option<PathBuf> {
    let dir = target.join("backups");
    let mut manifests: Vec<PathBuf> = fs::read_dir(&dir)
        .ok()?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("manifest"))
        .collect();
    manifests.sort();
    manifests.pop()
}

#[test]
fn backup_is_openable_and_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), SEG).unwrap();
    seed(&engine);
    engine.compact().unwrap();
    seed(&engine); // live keys after a sealed segment exists

    assert!(
        dir.path().join("shred.log").exists(),
        "shred.log is created on open"
    );

    let report = engine
        .backup_to(target.path(), BackupOptions::default())
        .unwrap();
    assert!(report.sealed_segments >= 1, "expected a sealed segment");
    assert!(report.active_prefix_bytes > 0, "expected an active prefix");
    assert!(report.manifest_path.exists());

    let manifest = verify_backup(&report.manifest_path).unwrap();
    assert_eq!(manifest.body.cut_seq, report.cut_seq);
    assert!(manifest.body.shred.present);
    assert!(
        target
            .path()
            .join(liven::backup::object_path(&manifest.body.shred.hash))
            .exists(),
        "shred.log is copied into the backup"
    );
    let integrity = manifest.body.integrity.as_ref().expect("integrity section");
    assert!(
        target
            .path()
            .join(liven::backup::object_path(&integrity.log_hash))
            .exists(),
        "integrity log prefix is copied"
    );

    // Restore and reopen: every key must be present with its value.
    let restored = tempfile::tempdir().unwrap();
    let db = materialize(target.path(), restored.path());
    let reopened = StorageEngine::new(&db, SEG).unwrap();
    assert_all_keys(&reopened);

    // The live engine is untouched by the backup.
    assert_all_keys(&engine);
}

#[cfg(feature = "crypto")]
#[test]
fn backup_copies_wrapped_keys_and_not_the_master_key() {
    use liven::cipher::EncryptionMode;
    use liven::crypto::{MasterKeyConfig, open};

    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let key_dir = tempfile::tempdir().unwrap();
    let master = key_dir.path().join("master.key");

    let engine = {
        let cipher = open(
            dir.path(),
            &MasterKeyConfig {
                path: Some(master.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        StorageOptions::new(dir.path())
            .segment_size(SEG)
            .format_version(2)
            .encryption_mode(EncryptionMode::On)
            .cipher(Arc::new(cipher))
            .open()
            .unwrap()
    };
    seed(&engine);
    engine.compact().unwrap();
    seed(&engine);

    let report = engine
        .backup_to(target.path(), BackupOptions::default())
        .unwrap();
    verify_backup(&report.manifest_path).unwrap();

    let manifest = verify_backup(&report.manifest_path).unwrap();
    assert!(
        manifest
            .body
            .keys
            .files
            .iter()
            .any(|f| f.name == "manifest.log"),
        "the wrapped key registry manifest is copied"
    );
    let key_files = manifest
        .body
        .keys
        .files
        .iter()
        .filter(|f| f.name.ends_with(".key"))
        .count();
    assert!(key_files >= 1, "at least one wrapped DEK is copied");

    // The master key must not appear in the backup in any form.
    let master_bytes = fs::read(&master).unwrap();
    for entry in walk_files(target.path()) {
        let bytes = fs::read(&entry).unwrap();
        assert!(
            !bytes.windows(master_bytes.len()).any(|w| w == master_bytes),
            "master key material leaked into {} (backup copy)",
            entry.display()
        );
    }

    // Without the key provider, restore fails closed and installs nothing.
    let restored = tempfile::tempdir().unwrap();
    let manifest_path = newest_manifest(target.path()).unwrap();
    let err = restore_backup(
        &manifest_path,
        &restored.path().join("nokey"),
        &RestoreOptions::default(),
    )
    .unwrap_err();
    assert!(format!("{err}").contains("strict recovery"), "{err}");
    assert!(!restored.path().join("nokey").exists());

    // Restore with the same provider: encrypted values decrypt.
    let factory_master = master.clone();
    let options = RestoreOptions {
        cipher: Some(Arc::new(move |dir: &Path| {
            let cipher = open(
                dir,
                &MasterKeyConfig {
                    path: Some(factory_master.clone()),
                    ..Default::default()
                },
            )
            .map_err(|e| liven::error::LivenError::Config(e.to_string()))?;
            Ok(Arc::new(cipher) as Arc<dyn liven::cipher::Cipher>)
        })),
        ..Default::default()
    };
    let db = materialize_with(target.path(), restored.path(), &options);
    let cipher = open(
        &db,
        &MasterKeyConfig {
            path: Some(master.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    let reopened = StorageOptions::new(&db)
        .segment_size(SEG)
        .format_version(2)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(cipher))
        .open()
        .unwrap();
    assert_all_keys(&reopened);
}

#[cfg(feature = "crypto")]
fn walk_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(|e| e.ok()) {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

#[test]
fn backup_during_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), SEG).unwrap());
    seed(&engine);

    let stop = Arc::new(AtomicBool::new(false));
    let writer_engine = engine.clone();
    let writer_stop = stop.clone();
    let writer = std::thread::spawn(move || {
        let mut i = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            let key = format!("live{i}");
            writer_engine
                .append(STREAM, &key, DataValue::String(format!("value{i}")), false)
                .expect("append during backup");
            i += 1;
        }
        i
    });

    let mut last = None;
    for _ in 0..5 {
        let report = engine
            .backup_to(target.path(), BackupOptions::default())
            .expect("hot backup while writes continue");
        last = Some(report);
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().unwrap();
    assert!(written > 0, "the writer made progress");
    let report = last.unwrap();
    verify_backup(&report.manifest_path).expect("last backup verifies");
}

#[test]
fn backup_and_compaction_do_not_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), SEG).unwrap());
    // Enough data for several segments so compaction has work to do.
    for i in 0..40 {
        engine
            .append(
                STREAM,
                &format!("k{i}"),
                DataValue::String("x".repeat(64)),
                false,
            )
            .unwrap();
    }

    let (tx, rx) = std::sync::mpsc::channel();
    {
        let engine = engine.clone();
        let tx = tx.clone();
        std::thread::spawn(move || {
            for _ in 0..5 {
                engine.compact().expect("compaction");
            }
            let _ = tx.send("compaction");
        });
    }
    {
        let engine = engine.clone();
        let tx = tx.clone();
        let target = target.path().to_path_buf();
        std::thread::spawn(move || {
            for _ in 0..5 {
                let report = engine
                    .backup_to(&target, BackupOptions::default())
                    .expect("backup");
                verify_backup(&report.manifest_path).expect("backup verifies");
            }
            let _ = tx.send("backup");
        });
    }
    drop(tx);
    // A deadlock would hang forever; bound it so CI fails instead.
    for _ in 0..2 {
        rx.recv_timeout(Duration::from_secs(60))
            .expect("backup/compaction deadlocked or took too long");
    }
    // The engine still serves reads after the concurrent maintenance.
    assert!(engine.get(STREAM, "k39").unwrap().is_some());
}

fn compaction_outputs(dir: &Path) -> Vec<u64> {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let path = e.path();
            if path.extension().and_then(|s| s.to_str()) != Some("liven") {
                return None;
            }
            path.file_stem()?.to_str()?.parse::<u64>().ok()
        })
        .filter(|id| *id >= u64::MAX / 2)
        .collect()
}

/// The backup write lock is taken only around the unlink: compaction does its
/// work (writes and seals its output) while a backup is still copying, then
/// waits for the copy to finish before unlinking the inputs it may be reading.
#[test]
fn compaction_works_during_a_backup_copy_and_unlinks_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), SEG).unwrap());
    for i in 0..40 {
        engine
            .append(
                STREAM,
                &format!("k{i}"),
                DataValue::String("x".repeat(64)),
                false,
            )
            .unwrap();
    }
    assert!(compaction_outputs(dir.path()).is_empty());

    let backup_done = Arc::new(AtomicBool::new(false));
    let (cut_tx, cut_rx) = std::sync::mpsc::channel();
    let backup = {
        let engine = engine.clone();
        let target = target.path().to_path_buf();
        let backup_done = backup_done.clone();
        std::thread::spawn(move || {
            let options = BackupOptions {
                test_hold_after_cut: Some(Duration::from_millis(1500)),
                test_cut_signal: Some(cut_tx),
                ..Default::default()
            };
            let report = engine.backup_to(&target, options).expect("backup");
            backup_done.store(true, Ordering::SeqCst);
            report
        })
    };
    // Wait until the backup holds its cut and read lock ("copying").
    cut_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("backup never took its cut");

    let compaction = {
        let engine = engine.clone();
        let backup_done = backup_done.clone();
        std::thread::spawn(move || {
            engine.compact().expect("compaction");
            // The inputs are unlinked only after the backup released its lock.
            assert!(
                backup_done.load(Ordering::SeqCst),
                "compaction finished (and unlinked) while the backup was still copying"
            );
        })
    };

    // Compaction's output must appear while the backup is still copying.
    let deadline = std::time::Instant::now() + Duration::from_millis(1000);
    let mut saw_output_during_copy = false;
    while std::time::Instant::now() < deadline {
        if !compaction_outputs(dir.path()).is_empty() {
            saw_output_during_copy = !backup_done.load(Ordering::SeqCst);
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        saw_output_during_copy,
        "compaction did not make progress while a backup was copying"
    );

    let report = backup.join().unwrap();
    compaction.join().unwrap();
    // The backup taken before compaction still verifies and restores every key.
    verify_backup(&report.manifest_path).unwrap();
    let restored = tempfile::tempdir().unwrap();
    let db = materialize(target.path(), restored.path());
    let reopened = StorageEngine::new(&db, SEG).unwrap();
    for i in 0..40 {
        assert!(reopened.get(STREAM, &format!("k{i}")).unwrap().is_some());
    }
    for i in 0..40 {
        assert!(engine.get(STREAM, &format!("k{i}")).unwrap().is_some());
    }
}

#[cfg(feature = "integrity")]
mod signing {
    use super::*;
    use liven::integrity::{IntegrityLevel, IntegrityOptions, VerifyOnOpen, init_signing_key};

    fn tamper_options(anchor: &Path, signing: &Path) -> IntegrityOptions {
        IntegrityOptions {
            enabled: true,
            level: IntegrityLevel::TamperEvidence,
            anchor_interval: 100,
            external_anchor_path: Some(anchor.to_path_buf()),
            require_external_anchor: false,
            signing_key_path: Some(signing.to_path_buf()),
            signing_key_env: None,
            vault_signing: None,
            bootstrap: true,
            verify_on_open: VerifyOnOpen::Cheap,
            scrub: true,
            warn_only_read_only: true,
        }
    }

    #[test]
    fn backup_manifest_is_signed_and_detects_tampering() {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let keys_dir = tempfile::tempdir().unwrap();
        let signing = keys_dir.path().join("integrity.key");
        let anchor = keys_dir.path().join("integrity.anchor");
        init_signing_key(&signing, None).unwrap();

        let engine = StorageOptions::new(dir.path())
            .segment_size(SEG)
            .format_version(2)
            .integrity(tamper_options(&anchor, &signing))
            .open()
            .unwrap();
        seed(&engine);

        let report = engine
            .backup_to(target.path(), BackupOptions::default())
            .unwrap();
        assert!(report.signed, "tamper level signs the backup manifest");
        let manifest = verify_backup(&report.manifest_path).unwrap();
        assert_ne!(manifest.suite, 0);

        // Flip one byte in a copied segment; verification must reject it.
        let segment = manifest.body.segments.first().unwrap().file.clone();
        let path = target.path().join(&segment);
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&path, &bytes).unwrap();
        let err = verify_backup(&report.manifest_path).unwrap_err();
        let text = format!("{err}");
        assert!(
            text.contains("hash") || text.contains("integrity"),
            "unexpected error: {text}"
        );
    }
}

#[test]
fn crash_child_runs_backup() {
    let Some(dir) = std::env::var_os("LIVEN_CRASH_DIR") else {
        return;
    };
    let Some(target) = std::env::var_os("LIVEN_BACKUP_DIR") else {
        return;
    };
    let engine = StorageEngine::new(PathBuf::from(dir), SEG).unwrap();
    engine
        .backup_to(Path::new(&target), BackupOptions::default())
        .unwrap();
    std::process::exit(0);
}

#[test]
#[cfg(feature = "test-hooks")]
fn backup_crash_points_never_damage_live_data() {
    let points = [
        "backup_after_enumerate",
        "backup_mid_copy",
        "backup_after_manifest_sign",
        "backup_after_target_fsync",
    ];
    let exe = std::env::current_exe().expect("current test binary");
    for point in points {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        {
            let engine = StorageEngine::new(dir.path(), SEG).unwrap();
            seed(&engine);
            engine.compact().unwrap();
            seed(&engine);
        }

        let status = Command::new(&exe)
            .arg("--exact")
            .arg("crash_child_runs_backup")
            .env("LIVEN_CRASH_DIR", dir.path())
            .env("LIVEN_BACKUP_DIR", target.path())
            .env("LIVEN_TEST_CRASH_POINT", point)
            .status()
            .expect("spawn backup crash child");
        assert!(
            !status.success(),
            "crash point '{point}' was not reached (child exited successfully)"
        );

        // The live data directory still opens and every key is intact.
        let engine = StorageEngine::new(dir.path(), SEG).unwrap();
        assert_all_keys(&engine);

        // Any manifest that survived must verify completely.
        if let Some(manifest) = newest_manifest(target.path()) {
            verify_backup(&manifest)
                .unwrap_or_else(|e| panic!("manifest after crash at '{point}' failed: {e}"));
        }
    }
}
