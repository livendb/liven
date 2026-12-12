//! Hybrid Ed25519 + ML-DSA-65 integrity signing: anchors and backup manifests.
#![cfg(all(feature = "integrity", feature = "pqc"))]

use std::fs;
use std::path::PathBuf;

use liven::backup::{BackupOptions, TrustPolicy, load_trusted_key, verify_backup_with};
use liven::integrity::{
    IntegrityLevel, IntegrityOptions, SigningKeyKind, init_signing_key, init_signing_key_with,
};
use liven::restore::{RestoreOptions, restore_backup};
use liven::storage::StorageOptions;
use liven::types::DataValue;

fn tamper(anchor: &std::path::Path, key: &std::path::Path) -> IntegrityOptions {
    IntegrityOptions {
        level: IntegrityLevel::TamperEvidence,
        signing_key_path: Some(key.to_path_buf()),
        external_anchor_path: Some(anchor.to_path_buf()),
        ..Default::default()
    }
}

fn newest_manifest(target: &std::path::Path) -> PathBuf {
    let mut all: Vec<PathBuf> = fs::read_dir(target.join("backups"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("manifest"))
        .collect();
    all.sort();
    all.pop().unwrap()
}

#[test]
fn new_keys_are_hybrid_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let (key, public) = init_signing_key(&dir.path().join("i.key"), None).unwrap();
    assert_eq!(SigningKeyKind::default_for_build(), SigningKeyKind::Hybrid);
    assert_eq!(fs::read(&key).unwrap().len(), 64);
    assert_eq!(fs::read(&public).unwrap().len(), 1984);
}

/// A tamper-level database signs anchors and backups with a hybrid key; the
/// backup verifies against the pinned hybrid key and not against another one,
/// and restores with full verification.
#[test]
fn hybrid_signed_backup_verifies_pins_and_restores() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let keys = root.path().join("keys");
    fs::create_dir_all(&keys).unwrap();
    let (signing, public) = init_signing_key(&keys.join("integrity.key"), None).unwrap();
    let anchor = root.path().join("latest.anchor");
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .integrity(tamper(&anchor, &signing))
        .open()
        .unwrap();
    for i in 0..20 {
        engine
            .append(
                "s",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
                false,
            )
            .unwrap();
    }
    let target = root.path().join("backup");
    let report = engine.backup_to(&target, BackupOptions::default()).unwrap();
    assert!(report.signed);
    drop(engine);

    // Reopening re-verifies every hybrid anchor.
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .integrity(tamper(&anchor, &signing))
        .open()
        .unwrap();
    drop(engine);

    let manifest = newest_manifest(&target);
    let raw: serde_json::Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    assert_eq!(raw["suite"], 3, "manifest must use the hybrid suite");

    let pinned = load_trusted_key(&public).unwrap();
    let ok = verify_backup_with(
        &manifest,
        &TrustPolicy {
            trusted_keys: vec![pinned],
            require_trusted_signature: true,
        },
    )
    .unwrap();
    assert!(ok.trusted);
    assert_eq!(ok.signer_key, Some(pinned));

    let (_, other_public) =
        init_signing_key_with(&keys.join("other.key"), None, SigningKeyKind::Hybrid).unwrap();
    let wrong = verify_backup_with(
        &manifest,
        &TrustPolicy {
            trusted_keys: vec![load_trusted_key(&other_public).unwrap()],
            require_trusted_signature: true,
        },
    );
    assert!(wrong.is_err(), "a different hybrid key must not be trusted");

    let dest = root.path().join("restored");
    let report = restore_backup(
        &manifest,
        &dest,
        &RestoreOptions {
            trust: TrustPolicy {
                trusted_keys: vec![pinned],
                require_trusted_signature: true,
            },
            integrity: Some(tamper(&root.path().join("restored.anchor"), &signing)),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(report.signer_trusted);
}

/// Flipping one byte of the ML-DSA half of a manifest signature is caught even
/// though the Ed25519 half is still valid.
#[test]
fn tampered_post_quantum_half_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let keys = root.path().join("keys");
    fs::create_dir_all(&keys).unwrap();
    let (signing, public) = init_signing_key(&keys.join("integrity.key"), None).unwrap();
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .integrity(tamper(&root.path().join("a.anchor"), &signing))
        .open()
        .unwrap();
    engine
        .append("s", "k", DataValue::String("v".into()), false)
        .unwrap();
    let target = root.path().join("backup");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    drop(engine);

    use base64::Engine;
    let manifest = newest_manifest(&target);
    let mut doc: serde_json::Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    let mut sig = base64::engine::general_purpose::STANDARD
        .decode(doc["signature"].as_str().unwrap())
        .unwrap();
    let last = sig.len() - 1; // inside the ML-DSA-65 signature
    sig[last] ^= 0x01;
    doc["signature"] = base64::engine::general_purpose::STANDARD
        .encode(&sig)
        .into();
    fs::write(&manifest, serde_json::to_vec(&doc).unwrap()).unwrap();

    let err = verify_backup_with(
        &manifest,
        &TrustPolicy {
            trusted_keys: vec![load_trusted_key(&public).unwrap()],
            require_trusted_signature: true,
        },
    )
    .unwrap_err();
    assert!(format!("{err}").contains("verification failed"), "{err}");
}

/// Existing Ed25519 keys keep working.
#[test]
fn classical_keys_still_sign_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let keys = root.path().join("keys");
    fs::create_dir_all(&keys).unwrap();
    let (signing, public) =
        init_signing_key_with(&keys.join("ed.key"), None, SigningKeyKind::Ed25519).unwrap();
    assert_eq!(fs::read(&public).unwrap().len(), 32);
    let engine = StorageOptions::new(&data)
        .format_version(2)
        .integrity(tamper(&root.path().join("a.anchor"), &signing))
        .open()
        .unwrap();
    engine
        .append("s", "k", DataValue::String("v".into()), false)
        .unwrap();
    let target = root.path().join("backup");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    drop(engine);
    let manifest = newest_manifest(&target);
    let ok = verify_backup_with(
        &manifest,
        &TrustPolicy {
            trusted_keys: vec![load_trusted_key(&public).unwrap()],
            require_trusted_signature: true,
        },
    )
    .unwrap();
    assert!(ok.trusted);
}
