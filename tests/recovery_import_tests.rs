//! `liven keys recovery-import`: lost master key -> recovery export -> master key.
#![cfg(feature = "pqc")]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

use liven::cipher::{Cipher, EncryptionMode};
use liven::crypto::{MasterKey, MasterKeyConfig, open};
use liven::pqc::{HybridRecoverySecret, export_master_key};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

fn engine(dir: &Path, key: &Path) -> StorageEngine {
    let cipher: Arc<dyn Cipher> = Arc::new(
        open(
            dir,
            &MasterKeyConfig {
                path: Some(key.to_path_buf()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    StorageOptions::new(dir)
        .format_version(2)
        .encryption_mode(EncryptionMode::On)
        .cipher(cipher)
        .open()
        .unwrap()
}

fn import(config: &Path, secret: &Path, export: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_liven"))
        .env_remove("LIVEN_MASTER_KEY")
        .args(["keys", "recovery-import", "--config"])
        .arg(config)
        .arg("--secret")
        .arg(secret)
        .arg("--in")
        .arg(export)
        .output()
        .unwrap()
}

#[test]
fn recovery_import_restores_a_lost_master_key() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    let master = MasterKey::generate();
    master.save(&key).unwrap();

    let db = engine(&data, &key);
    db.namespace(&["acme"])
        .insert("notes", "n1", DataValue::String("hello".into()))
        .unwrap();
    drop(db);

    // Offline recovery key pair and an export of the master key.
    let (secret, public) = HybridRecoverySecret::generate();
    let secret_path = root.path().join("recovery.key");
    fs::write(&secret_path, &secret.to_bytes()[..]).unwrap();
    let export_path = root.path().join("master.export");
    fs::write(
        &export_path,
        export_master_key(&master.to_bytes(), &public).unwrap(),
    )
    .unwrap();

    let config = root.path().join("liven.toml");
    fs::write(
        &config,
        format!(
            "[storage]\ndata_directory = \"{}\"\n\n[security.encryption]\nmode = \"on\"\nmaster_key_path = \"{}\"\n",
            data.display(),
            key.display()
        ),
    )
    .unwrap();

    // The master key is lost.
    fs::remove_file(&key).unwrap();

    // A different recovery secret cannot unseal the export; nothing is written.
    let (wrong, _) = HybridRecoverySecret::generate();
    let wrong_path = root.path().join("wrong.key");
    fs::write(&wrong_path, &wrong.to_bytes()[..]).unwrap();
    let out = import(&config, &wrong_path, &export_path);
    assert!(!out.status.success());
    assert!(!key.exists());

    // The right secret restores the key and verifies it against the registry.
    let out = import(&config, &secret_path, &export_path);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("verified"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&key).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    // Never overwrites an existing key.
    let out = import(&config, &secret_path, &export_path);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("refusing to overwrite"));

    // The data reads back with the recovered key.
    let db = engine(&data, &key);
    assert!(db.namespace(&["acme"]).contains_key("notes", "n1"));
}

#[test]
fn recovery_import_rejects_a_key_that_does_not_match_the_registry() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    MasterKey::generate().save(&key).unwrap();
    let db = engine(&data, &key);
    db.namespace(&["acme"])
        .insert("notes", "n1", DataValue::String("hello".into()))
        .unwrap();
    drop(db);
    fs::remove_file(&key).unwrap();

    // An export of some other master key.
    let (secret, public) = HybridRecoverySecret::generate();
    let secret_path = root.path().join("recovery.key");
    fs::write(&secret_path, &secret.to_bytes()[..]).unwrap();
    let export_path = root.path().join("other.export");
    let other = MasterKey::generate();
    fs::write(
        &export_path,
        export_master_key(&other.to_bytes(), &public).unwrap(),
    )
    .unwrap();

    let config = root.path().join("liven.toml");
    fs::write(
        &config,
        format!(
            "[storage]\ndata_directory = \"{}\"\n\n[security.encryption]\nmode = \"on\"\nmaster_key_path = \"{}\"\n",
            data.display(),
            key.display()
        ),
    )
    .unwrap();

    let out = import(&config, &secret_path, &export_path);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("does not open"));
    assert!(!key.exists());
}
