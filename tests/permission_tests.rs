//! Directories LIVEN creates must pass the production permission check
//! (`security::inspect_permissions`), or a production server refuses to start.
#![cfg(all(feature = "crypto", unix))]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use liven::backup::BackupOptions;
use liven::cipher::{Cipher, EncryptionMode};
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::restore::{RestoreOptions, restore_backup};
use liven::security::inspect_permissions;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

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

fn encrypted(dir: &Path, key: &Path) -> StorageEngine {
    StorageOptions::new(dir)
        .format_version(2)
        .encryption_mode(EncryptionMode::On)
        .cipher(cipher_for(dir, key))
        .open()
        .unwrap()
}

fn assert_clean(dir: &Path) {
    let issues = inspect_permissions(dir, &[]);
    assert!(
        issues.is_empty(),
        "{:?}",
        issues.iter().map(|i| &i.message).collect::<Vec<_>>()
    );
}

#[test]
fn a_new_encrypted_database_passes_the_permission_check() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    MasterKey::generate().save(&key).unwrap();

    let db = encrypted(&data, &key);
    db.namespace(&["acme"])
        .insert("notes", "n1", DataValue::String("v".into()))
        .unwrap();
    drop(db);

    assert_eq!(
        fs::metadata(data.join("keys"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_clean(&data);
}

#[test]
fn a_restored_encrypted_database_passes_the_permission_check() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    let target = root.path().join("backup");
    let dest = root.path().join("restored");
    MasterKey::generate().save(&key).unwrap();

    let db = encrypted(&data, &key);
    db.namespace(&["acme"])
        .insert("notes", "n1", DataValue::String("v".into()))
        .unwrap();
    let manifest = db.backup_to(&target, BackupOptions::default()).unwrap();
    drop(db);

    let key_for_restore = key.clone();
    let options = RestoreOptions {
        cipher: Some(Arc::new(move |dir: &Path| {
            Ok(cipher_for(dir, &key_for_restore))
        })),
        ..Default::default()
    };
    restore_backup(&manifest.manifest_path, &dest, &options).unwrap();
    assert_clean(&dest);
}
