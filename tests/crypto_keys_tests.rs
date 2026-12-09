//! Key registry + KeyProvider tests (Phase 1, feature `crypto`).
#![cfg(feature = "crypto")]

use liven::crypto::{
    CryptoError, KeyProvider, KeyRegistry, KeyStatus, LocalKeyProvider, MasterKey, MasterKeyConfig,
    WRAP_SUITE_LOCAL_XCHACHA20, init_master_key, key_inside_data_dir, resolve_master_key,
};
use std::sync::Arc;

fn provider(master: &MasterKey) -> Arc<dyn KeyProvider> {
    Arc::new(LocalKeyProvider::from_master(master))
}

fn open(dir: &std::path::Path, master: &MasterKey) -> KeyRegistry {
    KeyRegistry::open(dir, provider(master), "test").unwrap()
}

#[test]
fn master_key_inside_data_dir_is_refused() {
    if env_master_key_set() {
        return;
    }
    let data = tempfile::tempdir().unwrap();
    let inside = data.path().join("liven.key");
    std::fs::write(&inside, [0u8; 32]).unwrap();
    assert!(key_inside_data_dir(&inside, data.path()));

    let cfg = MasterKeyConfig {
        path: Some(inside.clone()),
        allow_master_key_in_data_dir: false,
        ..Default::default()
    };
    let err = resolve_master_key(data.path(), &cfg).unwrap_err();
    assert!(matches!(err, CryptoError::MasterKeyInDataDir), "{err:?}");

    // Explicit override allows it.
    let cfg = MasterKeyConfig {
        path: Some(inside),
        allow_master_key_in_data_dir: true,
        ..Default::default()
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
fn wrong_master_key_fails_closed_on_open() {
    let data = tempfile::tempdir().unwrap();
    let wrong = {
        let good = MasterKey::generate();
        let reg = open(data.path(), &good);
        reg.create_dek("acme").unwrap();
        MasterKey::generate()
    };
    // The manifest is MAC'd with a key derived from the master, so a wrong key
    // fails authentication before any DEK is read.
    let err = KeyRegistry::open(data.path(), provider(&wrong), "master-B").unwrap_err();
    assert!(matches!(err, CryptoError::CorruptManifest(_)), "{err:?}");
    assert!(
        err.to_string().contains("master-B"),
        "error must name the key source: {err}"
    );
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

fn env_master_key_set() -> bool {
    std::env::var("LIVEN_MASTER_KEY")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false)
}

#[test]
fn manifest_tamper_fails_closed() {
    let data = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    {
        let reg = open(data.path(), &master);
        reg.create_dek("acme").unwrap();
    }
    let manifest = data.path().join("keys").join("manifest.log");
    let mut bytes = std::fs::read(&manifest).unwrap();
    // Flip a byte inside the JSON payload (after the "<hex> " prefix).
    let space = bytes.iter().position(|&b| b == b' ').unwrap();
    bytes[space + 5] ^= 0x01;
    std::fs::write(&manifest, &bytes).unwrap();

    let err = KeyRegistry::open(data.path(), provider(&master), "test").unwrap_err();
    assert!(matches!(err, CryptoError::CorruptManifest(_)), "{err:?}");
}

#[test]
fn missing_key_with_existing_registry_fails_closed() {
    if env_master_key_set() {
        return;
    }
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let key_path = keydir.path().join("master.key");
    let master = MasterKey::generate();
    master.save(&key_path).unwrap();
    {
        let reg = open(data.path(), &master);
        reg.create_dek("acme").unwrap();
    }
    std::fs::remove_file(&key_path).unwrap();

    let cfg = MasterKeyConfig {
        path: Some(key_path),
        ..Default::default()
    };
    let err = resolve_master_key(data.path(), &cfg).unwrap_err();
    match err {
        CryptoError::MasterKeyMissing { path } => assert!(path.contains("master.key")),
        other => panic!("expected MasterKeyMissing, got {other:?}"),
    }
}

#[test]
fn brand_new_dir_generates_key_only_once() {
    if env_master_key_set() {
        return;
    }
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let key_path = keydir.path().join("master.key");
    let cfg = MasterKeyConfig {
        path: Some(key_path.clone()),
        ..Default::default()
    };
    let (_, src) = resolve_master_key(data.path(), &cfg).unwrap();
    assert!(src.contains("generated"));
    assert!(key_path.exists());
    // Second call reloads the existing key (no regeneration).
    let (_, src) = resolve_master_key(data.path(), &cfg).unwrap();
    assert!(!src.contains("generated"));
}

/// Several processes opening a brand-new directory at once must all end up
/// with the *same* master key. Before the fix, `save` used `rename` with a
/// fixed temp name, so a racing writer could silently replace the key another
/// process had already started encrypting under.
#[test]
fn concurrent_generation_converges_on_one_master_key() {
    if env_master_key_set() {
        return;
    }
    for _round in 0..20 {
        let data = tempfile::tempdir().unwrap();
        let keydir = tempfile::tempdir().unwrap();
        let key_path = keydir.path().join("master.key");
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let data = data.path().to_path_buf();
                let cfg = MasterKeyConfig {
                    path: Some(key_path.clone()),
                    ..Default::default()
                };
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let (key, _) = resolve_master_key(&data, &cfg).unwrap();
                    *key.to_bytes()
                })
            })
            .collect();
        let keys: Vec<[u8; 32]> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let on_disk = *MasterKey::from_file(&key_path).unwrap().to_bytes();
        for k in &keys {
            assert_eq!(
                k, &on_disk,
                "a thread used a key that is not the one on disk"
            );
        }
        let leftovers = std::fs::read_dir(keydir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .count();
        assert_eq!(leftovers, 0, "temp key files left behind");
    }
}

#[test]
fn master_key_save_never_overwrites() {
    let keydir = tempfile::tempdir().unwrap();
    let key_path = keydir.path().join("master.key");
    let first = MasterKey::generate();
    first.save(&key_path).unwrap();
    let err = MasterKey::generate().save(&key_path).unwrap_err();
    assert!(
        matches!(&err, CryptoError::Io(e) if e.kind() == std::io::ErrorKind::AlreadyExists),
        "{err:?}"
    );
    assert_eq!(
        *MasterKey::from_file(&key_path).unwrap().to_bytes(),
        *first.to_bytes(),
        "existing master key was replaced"
    );
}

#[test]
fn init_refuses_existing_key_or_registry() {
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let key_path = keydir.path().join("master.key");
    let cfg = MasterKeyConfig {
        path: Some(key_path.clone()),
        ..Default::default()
    };
    assert_eq!(init_master_key(data.path(), &cfg).unwrap(), key_path);
    assert!(init_master_key(data.path(), &cfg).is_err(), "no overwrite");

    // A data dir that already has a registry refuses a fresh key.
    let data2 = tempfile::tempdir().unwrap();
    let master = MasterKey::generate();
    {
        let reg = open(data2.path(), &master);
        reg.create_dek("acme").unwrap();
    }
    let key2dir = tempfile::tempdir().unwrap();
    let cfg2 = MasterKeyConfig {
        path: Some(key2dir.path().join("new.key")),
        ..Default::default()
    };
    assert!(init_master_key(data2.path(), &cfg2).is_err());
}

#[test]
fn provider_fingerprint_mismatch_fails_closed() {
    let data = tempfile::tempdir().unwrap();
    let a = MasterKey::generate();
    {
        let reg = open(data.path(), &a);
        reg.create_dek("acme").unwrap();
    }
    let b = MasterKey::generate();
    let err = KeyRegistry::open(data.path(), provider(&b), "/keys/master.key").unwrap_err();
    // A wrong master fails manifest authentication; the error names the source.
    assert!(matches!(err, CryptoError::CorruptManifest(_)), "{err:?}");
    assert!(err.to_string().contains("/keys/master.key"), "{err}");
}

#[test]
fn server_requires_explicit_source() {
    if env_master_key_set() {
        return;
    }
    let data = tempfile::tempdir().unwrap();
    let cfg = MasterKeyConfig {
        require_explicit_source: true,
        ..Default::default()
    };
    let err = resolve_master_key(data.path(), &cfg).unwrap_err();
    assert!(
        matches!(err, CryptoError::ExplicitKeySourceRequired),
        "{err:?}"
    );
}
