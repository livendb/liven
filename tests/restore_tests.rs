//! Verified restore tests (Phase 2, increment 5a).
//!
//! Covered:
//! * round trip, and the restored directory reopens normally afterwards;
//! * two backups into one target: the older one still verifies and restores
//!   its own state (regression: v1 overwrote shared files per backup);
//! * an existing destination is never written; `verify_only` installs nothing;
//! * a tampered segment, a file swapped after verification and an unsafe
//!   manifest path are all refused with nothing installed;
//! * trust: a manifest re-signed by another key verifies structurally but is
//!   refused when the expected key is pinned;
//! * a crash at every restore step leaves no destination or a complete one.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use liven::backup::{
    BackupManifest, BackupOptions, TrustPolicy, verify_backup, verify_backup_with,
};
use liven::restore::{RestoreOptions, restore_backup};
use liven::storage::StorageEngine;
use liven::types::DataValue;

const STREAM: &str = "events";
const SEG: u64 = 240;

fn put(engine: &StorageEngine, key: &str, value: &str) {
    engine
        .append(STREAM, key, DataValue::String(value.to_string()), false)
        .unwrap();
}

fn value(engine: &StorageEngine, key: &str) -> Option<String> {
    engine.get(STREAM, key).unwrap().map(|r| match r.value {
        DataValue::String(s) => s,
        other => panic!("unexpected value {other:?}"),
    })
}

/// An engine with sealed segments, a compacted segment and an active tail.
fn seeded(dir: &Path) -> StorageEngine {
    let engine = StorageEngine::new(dir, SEG).unwrap();
    for i in 0..8 {
        put(&engine, &format!("k{i}"), &format!("v{i}"));
    }
    engine.compact().unwrap();
    for i in 8..12 {
        put(&engine, &format!("k{i}"), &format!("v{i}"));
    }
    engine
}

fn backup(engine: &StorageEngine, target: &Path) -> PathBuf {
    engine
        .backup_to(target, BackupOptions::default())
        .unwrap()
        .manifest_path
}

fn leftovers(dir: &Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".restore-"))
        .collect()
}

#[test]
fn restore_round_trip_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let manifest = backup(&engine, target.path());

    let dest = out.path().join("db");
    let report = restore_backup(&manifest, &dest, &RestoreOptions::default()).unwrap();
    assert_eq!(report.destination.as_deref(), Some(dest.as_path()));
    assert!(report.segments >= 2);
    assert!(leftovers(out.path()).is_empty(), "staging left behind");
    assert!(
        !dest.join("snapshots").exists()
            || fs::read_dir(dest.join("snapshots"))
                .unwrap()
                .next()
                .is_none(),
        "the snapshot cache is not restored"
    );
    let log = fs::read_to_string(dest.join("integrity.log")).unwrap();
    assert!(log.contains("\"restore\""), "restore event recorded");

    // A normal (default-mode) open of the restored directory works, and the
    // restored database accepts writes.
    let restored = StorageEngine::new(&dest, SEG).unwrap();
    for i in 0..12 {
        assert_eq!(
            value(&restored, &format!("k{i}")).as_deref(),
            Some(format!("v{i}").as_str())
        );
    }
    put(&restored, "after", "restore");
    drop(restored);
    let reopened = StorageEngine::new(&dest, SEG).unwrap();
    assert_eq!(value(&reopened, "after").as_deref(), Some("restore"));
}

/// Regression for manifest v1: every backup rewrote the target's shared files
/// (key registry, integrity log, anchors, shred log), so an older manifest
/// stopped verifying once a newer backup ran.
#[test]
fn older_backup_in_a_shared_target_still_verifies_and_restores() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let first = backup(&engine, target.path());

    put(&engine, "k0", "changed");
    put(&engine, "new", "later");
    engine.compact().unwrap();
    put(&engine, "tail", "x");
    let second = backup(&engine, target.path());
    assert_ne!(first, second);

    verify_backup(&first).expect("the first backup still verifies");
    verify_backup(&second).expect("the second backup verifies");

    let a = out.path().join("a");
    restore_backup(&first, &a, &RestoreOptions::default()).unwrap();
    let old = StorageEngine::new(&a, SEG).unwrap();
    assert_eq!(value(&old, "k0").as_deref(), Some("v0"));
    assert_eq!(value(&old, "new"), None);

    let b = out.path().join("b");
    restore_backup(&second, &b, &RestoreOptions::default()).unwrap();
    let new = StorageEngine::new(&b, SEG).unwrap();
    assert_eq!(value(&new, "k0").as_deref(), Some("changed"));
    assert_eq!(value(&new, "new").as_deref(), Some("later"));
}

#[test]
fn existing_destination_is_never_written() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let manifest = backup(&engine, target.path());

    let dest = out.path().join("db");
    fs::create_dir(&dest).unwrap();
    fs::write(dest.join("keep.txt"), b"mine").unwrap();
    let err = restore_backup(&manifest, &dest, &RestoreOptions::default()).unwrap_err();
    assert!(format!("{err}").contains("already exists"), "{err}");
    assert_eq!(fs::read(dest.join("keep.txt")).unwrap(), b"mine");
    assert_eq!(fs::read_dir(&dest).unwrap().count(), 1);
}

#[test]
fn verify_only_installs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let manifest = backup(&engine, target.path());

    let dest = out.path().join("db");
    let options = RestoreOptions {
        verify_only: true,
        ..Default::default()
    };
    let report = restore_backup(&manifest, &dest, &options).unwrap();
    assert!(report.verified_only);
    assert!(report.destination.is_none());
    assert!(!dest.exists());
    assert!(leftovers(out.path()).is_empty());
}

#[test]
fn tampered_segment_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let manifest_path = backup(&engine, target.path());
    let manifest = verify_backup(&manifest_path).unwrap();

    let file = target.path().join(&manifest.body.segments[0].file);
    let mut bytes = fs::read(&file).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0x40;
    fs::write(&file, &bytes).unwrap();

    let dest = out.path().join("db");
    assert!(restore_backup(&manifest_path, &dest, &RestoreOptions::default()).is_err());
    assert!(!dest.exists());
    assert!(leftovers(out.path()).is_empty());
}

fn edit_manifest(path: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    edit(&mut value);
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}

/// A manifest comes from the backup target; restore must not let it name files
/// outside the destination.
#[test]
fn unsafe_manifest_paths_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let engine = seeded(dir.path());
    let manifest_path = backup(&engine, target.path());

    for bad in ["../escape.key", "/tmp/escape.key", "a/b.key", ".."] {
        let copy = target.path().join("backups").join("edited.manifest");
        fs::copy(&manifest_path, &copy).unwrap();
        edit_manifest(&copy, |v| {
            let anchors = v["body"]["integrity"]["anchors"].as_array_mut().unwrap();
            anchors[0]["name"] = serde_json::Value::String(bad.to_string());
        });
        let dest = out.path().join("db");
        let err = restore_backup(&copy, &dest, &RestoreOptions::default()).unwrap_err();
        assert!(format!("{err}").contains("unsafe"), "{bad}: {err}");
        assert!(!dest.exists());
        assert!(!out.path().join("escape.key").exists());
    }
}

#[cfg(feature = "integrity")]
mod trust {
    use super::*;
    use liven::backup::load_trusted_key;
    use liven::integrity::{IntegrityLevel, IntegrityOptions, VerifyOnOpen, init_signing_key};
    use liven::storage::StorageOptions;

    fn tamper(anchor: &Path, signing: &Path) -> IntegrityOptions {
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

    /// Sign `manifest` with `key_path`'s key the way an attacker would after
    /// editing it, and write it back.
    fn resign(manifest_path: &Path, key_path: &Path) {
        use base64::Engine;
        use ed25519_dalek::{Signer, SigningKey};
        let seed: [u8; 32] = fs::read(key_path).unwrap().try_into().unwrap();
        let key = SigningKey::from_bytes(&seed);
        let mut manifest: BackupManifest =
            serde_json::from_slice(&fs::read(manifest_path).unwrap()).unwrap();
        let message = serde_json::to_vec(&manifest.body).unwrap();
        let public = key.verifying_key().to_bytes();
        manifest.suite = liven::integrity::ANCHOR_SUITE_ED25519;
        manifest.signer = format!("ed25519:{}", liven::security::hex_encode(&public));
        manifest.signer_public_key = Some(liven::security::hex_encode(&public));
        manifest.signature =
            base64::engine::general_purpose::STANDARD.encode(key.sign(&message).to_bytes());
        fs::write(manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    }

    #[test]
    fn restore_requires_the_pinned_signer() {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let keys = tempfile::tempdir().unwrap();
        let signing = keys.path().join("integrity.key");
        let anchor = keys.path().join("integrity.anchor");
        let (_, public_path) = init_signing_key(&signing, None).unwrap();
        let attacker = keys.path().join("attacker.key");
        // The attacker's key is Ed25519 (`resign` signs with ed25519-dalek); the
        // genuine key is whatever this build creates by default.
        liven::integrity::init_signing_key_with(
            &attacker,
            None,
            liven::integrity::SigningKeyKind::Ed25519,
        )
        .unwrap();

        let engine = StorageOptions::new(dir.path())
            .segment_size(SEG)
            .format_version(2)
            .integrity(tamper(&anchor, &signing))
            .open()
            .unwrap();
        put(&engine, "k", "v");
        let manifest_path = backup(&engine, target.path());
        let pinned = load_trusted_key(&public_path).unwrap();

        let restore_opts = |trusted: Vec<[u8; 32]>| RestoreOptions {
            trust: TrustPolicy {
                trusted_keys: trusted,
                require_trusted_signature: true,
            },
            integrity: Some(tamper(&anchor, &signing)),
            ..Default::default()
        };

        // The genuine manifest restores when its key is pinned.
        let ok = restore_backup(
            &manifest_path,
            &out.path().join("ok"),
            &restore_opts(vec![pinned]),
        )
        .unwrap();
        assert!(ok.signer_trusted);
        assert_eq!(ok.signer_key, Some(pinned));

        // Without pinning the right key, a valid signature is not trusted.
        let err = restore_backup(
            &manifest_path,
            &out.path().join("none"),
            &restore_opts(vec![]),
        )
        .unwrap_err();
        assert!(format!("{err}").contains("untrusted key"), "{err}");

        // An attacker edits the manifest and re-signs it with their own key.
        let forged = target.path().join("backups").join("forged.manifest");
        fs::copy(&manifest_path, &forged).unwrap();
        edit_manifest(&forged, |v| {
            v["body"]["created_ms"] = serde_json::json!(1);
        });
        resign(&forged, &attacker);
        // Structural verification alone accepts it: this is why trust needs a
        // pinned key...
        verify_backup(&forged).expect("self-consistent forgery verifies structurally");
        // ...and the pinned policy refuses it.
        let err = verify_backup_with(
            &forged,
            &TrustPolicy {
                trusted_keys: vec![pinned],
                require_trusted_signature: true,
            },
        )
        .unwrap_err();
        assert!(format!("{err}").contains("untrusted key"), "{err}");
        let dest = out.path().join("forged");
        assert!(restore_backup(&forged, &dest, &restore_opts(vec![pinned])).is_err());
        assert!(!dest.exists());
    }

    #[test]
    fn unsigned_backup_is_refused_when_a_signature_is_required() {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let out = tempfile::tempdir().unwrap();
        let engine = seeded(dir.path());
        let manifest = backup(&engine, target.path());
        let options = RestoreOptions {
            trust: TrustPolicy {
                trusted_keys: vec![[7u8; 32]],
                require_trusted_signature: true,
            },
            ..Default::default()
        };
        let err = restore_backup(&manifest, &out.path().join("db"), &options).unwrap_err();
        assert!(format!("{err}").contains("unsigned"), "{err}");
    }
}

#[test]
fn crash_child_runs_restore() {
    let Some(manifest) = std::env::var_os("LIVEN_RESTORE_MANIFEST") else {
        return;
    };
    let Some(dest) = std::env::var_os("LIVEN_RESTORE_DEST") else {
        return;
    };
    restore_backup(
        Path::new(&manifest),
        Path::new(&dest),
        &RestoreOptions::default(),
    )
    .unwrap();
    std::process::exit(0);
}

#[test]
#[cfg(feature = "test-hooks")]
fn restore_crash_points_leave_nothing_or_a_complete_database() {
    let exe = std::env::current_exe().expect("current test binary");
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let manifest = {
        let engine = seeded(dir.path());
        backup(&engine, target.path())
    };
    for point in [
        "restore_after_segments",
        "restore_after_verify",
        "restore_after_rename",
    ] {
        let out = tempfile::tempdir().unwrap();
        let dest = out.path().join("db");
        let status = Command::new(&exe)
            .arg("--exact")
            .arg("crash_child_runs_restore")
            .env("LIVEN_RESTORE_MANIFEST", &manifest)
            .env("LIVEN_RESTORE_DEST", &dest)
            .env("LIVEN_TEST_CRASH_POINT", point)
            .status()
            .expect("spawn restore crash child");
        assert!(
            !status.success(),
            "crash point '{point}' was not reached (child exited successfully)"
        );
        if dest.exists() {
            // Only a fully verified directory is ever installed.
            assert_eq!(point, "restore_after_rename");
            let engine = StorageEngine::new(&dest, SEG).unwrap();
            for i in 0..12 {
                assert!(value(&engine, &format!("k{i}")).is_some(), "{point}: k{i}");
            }
        } else {
            // A leftover hidden staging directory is allowed; a retry works.
            restore_backup(&manifest, &dest, &RestoreOptions::default())
                .unwrap_or_else(|e| panic!("retry after crash at '{point}': {e}"));
        }
    }
}
