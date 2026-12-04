//! Key registry + KeyProvider tests (Phase 1, feature `crypto`).
#![cfg(feature = "crypto")]

use liven::crypto::{
    CryptoError, KeyProvider, KeyRegistry, KeyStatus, LocalKeyProvider, MasterKey, MasterKeyConfig,
    WRAP_SUITE_LOCAL_XCHACHA20, key_inside_data_dir, resolve_master_key,
};
use std::sync::Arc;

fn provider(master: &MasterKey) -> Arc<dyn KeyProvider> {
    Arc::new(LocalKeyProvider::from_master(master))
}

fn open(dir: &std::path::Path, master: &MasterKey) -> KeyRegistry {
    KeyRegistry::open(dir, provider(master)).unwrap()
}

#[test]
fn master_key_inside_data_dir_is_refused() {
    let data = tempfile::tempdir().unwrap();
    let inside = data.path().join("liven.key");
    std::fs::write(&inside, [0u8; 32]).unwrap();
    assert!(key_inside_data_dir(&inside, data.path()));

    let cfg = MasterKeyConfig {
        path: Some(inside.clone()),
        allow_master_key_in_data_dir: false,
    };
    let err = resolve_master_key(data.path(), &cfg).unwrap_err();
    assert!(matches!(err, CryptoError::MasterKeyInDataDir), "{err:?}");

    // Explicit override allows it.
    let cfg = MasterKeyConfig {
        path: Some(inside),
        allow_master_key_in_data_dir: true,
    };
    assert!(resolve_master_key(data.path(), &cfg).is_ok());
}

#[test]
fn create_and_read_dek_roundtrip() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    let reg = open(data.path(), &master);

    let i1 = reg.create_dek("acme").unwrap();
    let i2 = reg.create_dek("acme").unwrap();
    assert_eq!((i1, i2), (1, 2));

    let d1 = reg.dek(i1).unwrap();
    assert_eq!(d1.len(), 32);
    let d2 = reg.dek(i2).unwrap();
    assert_ne!(&d1[..], &d2[..], "each DEK must be distinct");
    assert_eq!(
        reg.entries()
            .iter()
            .find(|e| e.index == i1)
            .unwrap()
            .wrap_suite,
        WRAP_SUITE_LOCAL_XCHACHA20
    );
}

#[test]
fn registry_reopen_continues_indices_and_decrypts() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    let (i1, dek1) = {
        let reg = open(data.path(), &master);
        let i = reg.create_dek("acme").unwrap();
        let d = reg.dek(i).unwrap();
        reg.create_dek("globex").unwrap();
        (i, d)
    };

    let reg = open(data.path(), &master);
    assert_eq!(&reg.dek(i1).unwrap()[..], &dek1[..], "DEK survives reopen");
    assert_eq!(reg.create_dek("acme").unwrap(), 3, "index continues");
}

#[test]
fn wrong_master_key_fails_to_unwrap() {
    let data = tempfile::tempdir().unwrap();
    let (wrong, i) = {
        let good = MasterKey::generate();
        let reg = open(data.path(), &good);
        let i = reg.create_dek("acme").unwrap();
        (MasterKey::generate(), i)
    };
    let reg = open(data.path(), &wrong);
    let err = reg.dek(i).unwrap_err();
    assert!(matches!(err, CryptoError::UnwrapFailed), "{err:?}");
}

#[test]
fn shred_removes_dek_and_is_durable() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    let (i, other) = {
        let reg = open(data.path(), &master);
        let i = reg.create_dek("acme").unwrap();
        let other = reg.create_dek("globex").unwrap();
        let gone = reg.shred("acme").unwrap();
        assert_eq!(gone, vec![i]);
        (i, other)
    };

    // The shredded key no longer decrypts; the other tenant is unaffected.
    let reg = open(data.path(), &master);
    let err = reg.dek(i).unwrap_err();
    assert!(matches!(err, CryptoError::KeyShredded(_)), "{err:?}");
    assert!(reg.active_for_tenant("acme").is_none());
    assert!(reg.dek(other).is_ok(), "globex must still decrypt");
    assert!(!data.path().join("keys").join(format!("{i}.key")).exists());
    assert!(
        reg.entries()
            .iter()
            .any(|e| e.index == i && e.status == KeyStatus::Shredded)
    );
}

#[test]
fn partial_manifest_line_is_truncated_on_open() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    let i = {
        let reg = open(data.path(), &master);
        reg.create_dek("acme").unwrap()
    };
    // Simulate a crash mid-append: a partial JSON line without a newline.
    let manifest = data.path().join("keys").join("manifest.log");
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&manifest)
        .unwrap();
    f.write_all(br#"{"event":"create","index":"#).unwrap();
    f.sync_all().unwrap();

    let reg = open(data.path(), &master);
    assert!(reg.dek(i).is_ok(), "complete entries survive");
    assert_eq!(reg.create_dek("globex").unwrap(), 2);
}

#[test]
fn dek_for_tenant_reuses_active_key() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    let reg = open(data.path(), &master);
    let (i1, _) = reg.dek_for_tenant("acme").unwrap();
    let (i2, _) = reg.dek_for_tenant("acme").unwrap();
    assert_eq!(i1, i2, "active DEK is reused");

    reg.shred("acme").unwrap();
    let (i3, _) = reg.dek_for_tenant("acme").unwrap();
    assert_ne!(i3, i1, "a new DEK is created after shredding");
}
