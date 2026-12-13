//! A restore must not bring back a tenant that was shredded after the backup
//! was taken (Phase 2, increment 5b).
#![cfg(feature = "crypto")]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use liven::backup::{BackupOptions, SHRED_LEDGER, read_shred_ledger};
use liven::cipher::{Cipher, EncryptionMode};
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::restore::{RestoreOptions, restore_backup};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

struct Env {
    _root: tempfile::TempDir,
    data: PathBuf,
    key: PathBuf,
    backups: PathBuf,
    out: PathBuf,
}

fn env() -> Env {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    let backups = root.path().join("backups");
    let out = root.path().join("out");
    for dir in [&data, &backups, &out] {
        fs::create_dir_all(dir).unwrap();
    }
    MasterKey::generate().save(&key).unwrap();
    Env {
        _root: root,
        data,
        key,
        backups,
        out,
    }
}

fn cipher_for(dir: &Path, key: &Path) -> Arc<dyn Cipher> {
    Arc::new(
        open(
            dir,
            &MasterKeyConfig {
                path: Some(key.to_path_buf()),
                ..Default::default()
            },
        )
        .unwrap(),
    )
}

fn open_engine(dir: &Path, key: &Path, backup_root: Option<&Path>) -> StorageEngine {
    let mut options = StorageOptions::new(dir)
        .format_version(2)
        .segment_size(4096)
        .encryption_mode(EncryptionMode::On)
        .cipher(cipher_for(dir, key));
    if let Some(root) = backup_root {
        options = options.backup_root(root);
    }
    options.open().unwrap()
}

fn restore_options(key: &Path) -> RestoreOptions {
    let key = key.to_path_buf();
    RestoreOptions {
        cipher: Some(Arc::new(move |dir: &Path| {
            let cipher = open(
                dir,
                &MasterKeyConfig {
                    path: Some(key.clone()),
                    ..Default::default()
                },
            )
            .map_err(|e| liven::error::LivenError::Config(e.to_string()))?;
            Ok(Arc::new(cipher) as Arc<dyn Cipher>)
        })),
        ..Default::default()
    }
}

fn seed(engine: &StorageEngine, tenant: &str, prefix: &str) {
    let ns = engine.namespace(&[tenant]);
    for i in 0..10 {
        ns.insert(
            "notes",
            &format!("{prefix}-{i}"),
            DataValue::String(format!("{tenant}-{prefix}-value-{i}")),
        )
        .unwrap();
    }
}

fn manifests(target: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = fs::read_dir(target.join("backups"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("manifest"))
        .collect();
    out.sort();
    out
}

fn all_bytes(dir: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("liven") {
            out.extend_from_slice(&fs::read(path).unwrap());
        }
    }
    out
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

/// Backup into `<root>/nightly`, shred, then restore that backup: the engine's
/// root ledger keeps the tenant shredded; the other tenant is untouched.
#[test]
fn restoring_a_backup_from_before_a_shred_keeps_the_tenant_shredded() {
    let e = env();
    let engine = open_engine(&e.data, &e.key, Some(&e.backups));
    seed(&engine, "acme", "secret");
    seed(&engine, "other", "keep");
    let target = e.backups.join("nightly");
    engine.backup_to(&target, BackupOptions::default()).unwrap();

    engine.shred_tenant("acme").unwrap();
    let ledger = read_shred_ledger(&e.backups.join(SHRED_LEDGER)).unwrap();
    assert!(
        ledger.iter().any(|entry| entry.tenant == "acme"),
        "shred must be recorded in the backup root ledger: {ledger:?}"
    );
    drop(engine);

    let manifest = manifests(&target).pop().unwrap();
    let dest = e.out.join("db");
    let report = restore_backup(&manifest, &dest, &restore_options(&e.key)).unwrap();
    assert_eq!(report.shredded_tenants, vec!["acme".to_string()]);
    assert!(!report.shred_ledgers.is_empty());

    let restored = open_engine(&dest, &e.key, None);
    assert!(
        !restored
            .namespace(&["acme"])
            .contains_key("notes", "secret-0")
    );
    assert!(
        restored
            .namespace(&["other"])
            .contains_key("notes", "keep-0")
    );
    drop(restored);
    let bytes = all_bytes(&dest);
    assert!(
        !contains(&bytes, "secret-0"),
        "shredded tenant's keys are still on disk"
    );
    assert!(
        !contains(&bytes, "acme"),
        "shredded tenant's namespace is still on disk"
    );
}

/// No backup root: the next backup into the same target syncs the shred into
/// the target's own ledger, which protects the older manifest there.
#[test]
fn a_later_backup_protects_older_manifests_in_its_target() {
    let e = env();
    let engine = open_engine(&e.data, &e.key, None);
    seed(&engine, "acme", "secret");
    seed(&engine, "other", "keep");
    let target = e.backups.join("repo");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    let first = manifests(&target).pop().unwrap();

    engine.shred_tenant("acme").unwrap();
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    drop(engine);
    assert!(target.join(SHRED_LEDGER).is_file());

    let dest = e.out.join("db");
    let report = restore_backup(&first, &dest, &restore_options(&e.key)).unwrap();
    assert_eq!(report.shredded_tenants, vec!["acme".to_string()]);
    let restored = open_engine(&dest, &e.key, None);
    assert!(
        !restored
            .namespace(&["acme"])
            .contains_key("notes", "secret-0")
    );
    assert!(
        restored
            .namespace(&["other"])
            .contains_key("notes", "keep-0")
    );
}

/// A tenant re-created after its shred gets a new key. A backup taken after
/// that keeps the new data: the ledger only lists the destroyed key.
#[test]
fn a_recreated_tenant_keeps_its_new_data() {
    let e = env();
    let engine = open_engine(&e.data, &e.key, Some(&e.backups));
    seed(&engine, "acme", "old");
    engine.shred_tenant("acme").unwrap();
    seed(&engine, "acme", "new");
    let target = e.backups.join("after");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    drop(engine);

    let manifest = manifests(&target).pop().unwrap();
    let dest = e.out.join("db");
    let report = restore_backup(&manifest, &dest, &restore_options(&e.key)).unwrap();
    assert!(
        report.shredded_tenants.is_empty(),
        "{:?}",
        report.shredded_tenants
    );
    let restored = open_engine(&dest, &e.key, None);
    assert!(restored.namespace(&["acme"]).contains_key("notes", "new-0"));
    assert!(!restored.namespace(&["acme"]).contains_key("notes", "old-0"));
}

/// An encrypted backup with a ledger that applies cannot be restored without
/// the key provider (the ledger could not be applied).
#[test]
fn ledger_without_key_provider_fails_closed() {
    let e = env();
    let engine = open_engine(&e.data, &e.key, Some(&e.backups));
    seed(&engine, "acme", "secret");
    let target = e.backups.join("nightly");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    engine.shred_tenant("acme").unwrap();
    drop(engine);

    let manifest = manifests(&target).pop().unwrap();
    let err = restore_backup(&manifest, &e.out.join("db"), &RestoreOptions::default()).unwrap_err();
    assert!(format!("{err}").contains("key provider"), "{err}");
    assert!(!e.out.join("db").exists());
}

/// An extra ledger (for example copied from the live server) is applied too.
#[test]
fn an_extra_ledger_is_applied() {
    let e = env();
    let engine = open_engine(&e.data, &e.key, None);
    seed(&engine, "acme", "secret");
    let target = e.backups.join("repo");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    engine.shred_tenant("acme").unwrap();
    // Write the ledger somewhere unrelated to the backup target.
    let elsewhere = e.out.join("ledger-copy");
    let other_target = elsewhere.join("t");
    engine
        .backup_to(&other_target, BackupOptions::default())
        .unwrap();
    drop(engine);
    assert!(!target.join(SHRED_LEDGER).exists());

    let manifest = manifests(&target).pop().unwrap();
    let mut options = restore_options(&e.key);
    options.shred_ledgers = vec![other_target.join(SHRED_LEDGER)];
    let report = restore_backup(&manifest, &e.out.join("db"), &options).unwrap();
    assert_eq!(report.shredded_tenants, vec!["acme".to_string()]);
}

#[test]
fn ledger_ignores_a_torn_final_line_but_rejects_a_corrupt_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(SHRED_LEDGER);
    fs::write(
        &path,
        "{\"tenant\":\"a\",\"index\":1,\"recorded_ms\":5}\n{\"tenant\":\"b\",\"ind",
    )
    .unwrap();
    let entries = read_shred_ledger(&path).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].tenant, "a");

    fs::write(
        &path,
        "garbage\n{\"tenant\":\"a\",\"index\":1,\"recorded_ms\":5}\n",
    )
    .unwrap();
    assert!(read_shred_ledger(&path).is_err());
}

/// The embedded API and the `shred_tenant("...")` query both shred, and the
/// shred reaches the backup root ledger.
#[test]
fn embedded_api_and_query_shred_a_tenant() {
    let e = env();
    let cfg = liven::embed::LivenConfig {
        encryption_mode: EncryptionMode::On,
        encryption_master_key_path: Some(e.key.clone()),
        backup_root: Some(e.backups.clone()),
        ..Default::default()
    };
    let db = liven::Liven::open_with_config(&e.data, cfg).unwrap();
    let acme = db.namespace(&["acme"]);
    let globex = db.namespace(&["globex"]);
    acme.insert("notes", "a", serde_json::json!({"v": 1}))
        .unwrap();
    globex
        .insert("notes", "g", serde_json::json!({"v": 2}))
        .unwrap();

    db.shred_tenant("acme").unwrap();
    assert!(acme.get("notes", "a").unwrap().is_empty());

    let records = db.query(r#"shred_tenant("globex")"#).unwrap();
    assert_eq!(records.len(), 1);
    assert!(globex.get("notes", "g").unwrap().is_empty());

    let ledger = read_shred_ledger(&e.backups.join(SHRED_LEDGER)).unwrap();
    let tenants: std::collections::BTreeSet<&str> =
        ledger.iter().map(|entry| entry.tenant.as_str()).collect();
    assert_eq!(tenants, ["acme", "globex"].into_iter().collect());
}

#[test]
fn shred_query_round_trips_and_explains() {
    use liven::parser::parse_query;
    use liven::types::Query;
    let q = parse_query(r#"shred_tenant("acme")"#).unwrap();
    assert!(matches!(&q, Query::ShredTenant { tenant } if tenant == "acme"));
    assert_eq!(
        parse_query(&q.to_dsl_string()).unwrap().to_dsl_string(),
        q.to_dsl_string()
    );
    // Trailing input is not silently accepted as a shred.
    assert!(!matches!(
        parse_query(r#"shred_tenant("acme") | limit(1)"#),
        Ok(Query::ShredTenant { .. })
    ));
}

#[cfg(feature = "server")]
#[test]
fn shred_query_requires_admin() {
    use liven::security::{CAP_DELETE, CAP_INSERT, CAP_READ, CAP_ROOT};
    use liven::server::check_query_capabilities;
    let q = r#"shred_tenant("acme")"#;
    assert!(check_query_capabilities(q, CAP_ROOT));
    for caps in [
        CAP_READ,
        CAP_READ | CAP_INSERT,
        CAP_READ | CAP_INSERT | CAP_DELETE,
    ] {
        assert!(!check_query_capabilities(q, caps), "caps {caps:#x}");
    }
}

/// At tamper level the ledger is signed; a trusted restore applies signed
/// entries and refuses a forged, unsigned one.
#[cfg(feature = "integrity")]
#[test]
fn signed_ledger_entries_are_required_under_a_trust_policy() {
    use liven::backup::{TrustPolicy, load_trusted_key};
    use liven::integrity::{IntegrityLevel, IntegrityOptions, init_signing_key};

    let e = env();
    let keys = e.out.join("keys");
    fs::create_dir_all(&keys).unwrap();
    let (signing, public) = init_signing_key(&keys.join("integrity.key"), None).unwrap();
    let tamper = |anchor: &Path| IntegrityOptions {
        level: IntegrityLevel::TamperEvidence,
        signing_key_path: Some(signing.clone()),
        external_anchor_path: Some(anchor.to_path_buf()),
        ..Default::default()
    };
    let engine = StorageOptions::new(&e.data)
        .format_version(2)
        .segment_size(4096)
        .encryption_mode(EncryptionMode::On)
        .cipher(cipher_for(&e.data, &e.key))
        .backup_root(&e.backups)
        .integrity(tamper(&e.out.join("live.anchor")))
        .open()
        .unwrap();
    seed(&engine, "acme", "secret");
    seed(&engine, "other", "keep");
    let target = e.backups.join("nightly");
    engine.backup_to(&target, BackupOptions::default()).unwrap();
    engine.shred_tenant("acme").unwrap();
    drop(engine);

    let ledger = read_shred_ledger(&e.backups.join(SHRED_LEDGER)).unwrap();
    assert!(
        ledger.iter().all(|entry| entry.signature.is_some()),
        "{ledger:?}"
    );

    let pinned = load_trusted_key(&public).unwrap();
    let trusted = |anchor: &str| {
        let mut options = restore_options(&e.key);
        options.trust = TrustPolicy {
            trusted_keys: vec![pinned],
            require_trusted_signature: true,
        };
        options.integrity = Some(tamper(&e.out.join(anchor)));
        options
    };
    let manifest = manifests(&target).pop().unwrap();
    let report = restore_backup(&manifest, &e.out.join("db1"), &trusted("r1.anchor")).unwrap();
    assert_eq!(report.shredded_tenants, vec!["acme".to_string()]);

    // Someone with write access to the backup root adds an unsigned entry
    // to erase "other".
    let mut text = fs::read_to_string(e.backups.join(SHRED_LEDGER)).unwrap();
    text.push_str("{\"tenant\":\"other\",\"index\":2,\"recorded_ms\":1}\n");
    fs::write(e.backups.join(SHRED_LEDGER), text).unwrap();
    let err = restore_backup(&manifest, &e.out.join("db2"), &trusted("r2.anchor")).unwrap_err();
    assert!(
        format!("{err}").contains("not signed by a pinned key"),
        "{err}"
    );
    assert!(!e.out.join("db2").exists());
}
