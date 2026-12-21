//! Tenant data-key rotation and master-key rotation.
#![cfg(feature = "crypto")]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use liven::cipher::{Cipher, EncryptionMode};
use liven::crypto::{MasterKey, MasterKeyConfig, open, rotate_master_key};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

fn cipher(dir: &Path, key: &Path) -> Arc<dyn Cipher> {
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

fn engine(dir: &Path, key: &Path) -> StorageEngine {
    StorageOptions::new(dir)
        .format_version(2)
        .encryption_mode(EncryptionMode::On)
        .encrypt_metadata(true)
        .cipher(cipher(dir, key))
        .open()
        .unwrap()
}

fn setup() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    MasterKey::generate().save(&key).unwrap();
    (root, data, key)
}

fn put(engine: &StorageEngine, tenant: &str, key: &str) {
    engine
        .namespace(&[tenant])
        .insert("notes", key, DataValue::String(format!("{tenant}-{key}")))
        .unwrap();
}

fn has(engine: &StorageEngine, tenant: &str, key: &str) -> bool {
    engine.namespace(&[tenant]).contains_key("notes", key)
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn tenant_rotation_keeps_old_data_readable_and_shreds_all_keys() {
    let (_root, data, key) = setup();
    let db = engine(&data, &key);
    put(&db, "acme", "before");
    let new_index = db.rotate_tenant_key("acme").unwrap();
    put(&db, "acme", "after");
    assert!(db.rotate_tenant_key("nobody").is_err());
    drop(db);

    // Both generations read back after a restart.
    let db = engine(&data, &key);
    assert!(has(&db, "acme", "before"));
    assert!(has(&db, "acme", "after"));
    // A shred destroys every generation.
    db.shred_tenant("acme").unwrap();
    assert!(!has(&db, "acme", "before"));
    assert!(!has(&db, "acme", "after"));
    drop(db);
    assert!(!data.join("keys").join(format!("{new_index}.key")).exists());
}

#[test]
fn master_rotation_rewraps_keys_and_retires_the_old_master() {
    let (root, data, key) = setup();
    let db = engine(&data, &key);
    put(&db, "acme", "a");
    put(&db, "globex", "g");
    drop(db);

    let old = MasterKey::from_file(&key).unwrap();
    let new = MasterKey::generate();
    let new_path = root.path().join("new.key");
    new.save(&new_path).unwrap();
    let report = rotate_master_key(&data, &old, &new).unwrap();
    // Two tenant keys plus the dedicated encrypted-snapshot key written on close.
    assert_eq!(report.rewrapped, 3);
    assert_ne!(report.old_fingerprint, report.new_fingerprint);
    assert!(!data.join("keys").join("rotate").exists());

    // The new key opens the data; the old one no longer does.
    let db = engine(&data, &new_path);
    assert!(has(&db, "acme", "a"));
    assert!(has(&db, "globex", "g"));
    put(&db, "acme", "b");
    drop(db);
    let stale = open(
        &data,
        &MasterKeyConfig {
            path: Some(key.clone()),
            ..Default::default()
        },
    );
    assert!(
        stale.is_err(),
        "the retired master key must not open the registry"
    );

    assert!(
        rotate_master_key(&data, &new, &new).is_err(),
        "same key is refused"
    );
}

/// Crash before the commit marker: the staging directory is discarded and the
/// old key still works. Crash after it: the next open completes the rotation
/// and needs the new key.
#[test]
fn interrupted_rotation_rolls_back_or_forward() {
    let (root, data, key) = setup();
    let db = engine(&data, &key);
    put(&db, "acme", "a");
    drop(db);
    let keys = data.join("keys");

    // Uncommitted staging: rolled back.
    fs::create_dir_all(keys.join("rotate")).unwrap();
    fs::write(keys.join("rotate").join("manifest.log"), b"garbage").unwrap();
    let db = engine(&data, &key);
    assert!(has(&db, "acme", "a"));
    drop(db);
    assert!(!keys.join("rotate").exists());

    // Build the state a crash right after COMMIT leaves: old files in keys/,
    // the rotated ones staged with the marker.
    let old_keys = root.path().join("old-keys");
    copy_dir(&keys, &old_keys);
    let old = MasterKey::from_file(&key).unwrap();
    let new = MasterKey::generate();
    let new_path = root.path().join("new.key");
    new.save(&new_path).unwrap();
    rotate_master_key(&data, &old, &new).unwrap();
    let rotated = root.path().join("rotated-keys");
    copy_dir(&keys, &rotated);
    fs::remove_dir_all(&keys).unwrap();
    copy_dir(&old_keys, &keys);
    copy_dir(&rotated, &keys.join("rotate"));
    fs::write(keys.join("rotate").join("COMMIT"), b"x").unwrap();

    let db = engine(&data, &new_path);
    assert!(has(&db, "acme", "a"));
    drop(db);
    assert!(!keys.join("rotate").exists());
}

#[test]
fn rotation_query_is_admin_only_and_round_trips() {
    use liven::parser::parse_query;
    use liven::types::Query;
    let q = parse_query(r#"rotate_tenant_key("acme")"#).unwrap();
    assert!(matches!(&q, Query::RotateTenantKey { tenant } if tenant == "acme"));
    assert_eq!(
        parse_query(&q.to_dsl_string()).unwrap().to_dsl_string(),
        q.to_dsl_string()
    );
    #[cfg(feature = "server")]
    {
        use liven::security::{CAP_DELETE, CAP_INSERT, CAP_READ, CAP_ROOT};
        use liven::server::check_query_capabilities;
        let q = r#"rotate_tenant_key("acme")"#;
        assert!(check_query_capabilities(q, CAP_ROOT));
        assert!(!check_query_capabilities(
            q,
            CAP_READ | CAP_INSERT | CAP_DELETE
        ));
    }
}

#[test]
fn rotating_before_any_key_exists_is_a_no_op() {
    let (_root, data, _key) = setup();
    let report = rotate_master_key(&data, &MasterKey::generate(), &MasterKey::generate()).unwrap();
    assert_eq!(report.rewrapped, 0);
}
