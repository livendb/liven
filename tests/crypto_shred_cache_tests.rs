//! F8: crypto-shredding must invalidate every cached DEK for the tenant.
#![cfg(feature = "crypto")]

use liven::cipher::{AEAD_TAG_LEN, AadContext, Cipher, ENVELOPE_PREFIX_LEN, EncryptionMode};
use liven::crypto::{MasterKey, MasterKeyConfig, OpenedCrypto, open};
use liven::storage::StorageOptions;
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Env {
    _root: tempfile::TempDir,
    data: PathBuf,
    key: PathBuf,
}

fn env() -> Env {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key = root.path().join("master.key");
    fs::create_dir_all(&data).unwrap();
    MasterKey::generate().save(&key).unwrap();
    Env {
        _root: root,
        data,
        key,
    }
}

fn open_crypto(data: &Path, key: &Path) -> OpenedCrypto {
    open(
        data,
        &MasterKeyConfig {
            path: Some(key.to_path_buf()),
            ..Default::default()
        },
    )
    .unwrap()
}

fn aad(metadata: &[u8], plaintext_len: usize) -> AadContext<'_> {
    let payload_len = (metadata.len() + ENVELOPE_PREFIX_LEN + plaintext_len + AEAD_TAG_LEN) as u32;
    AadContext {
        seq_id: 7,
        timestamp: 1_700_000_000_000,
        type_tag: 5,
        flags: 0x19,
        payload_len,
        metadata,
    }
}

#[test]
fn shred_invalidates_rotated_and_decrypt_cached_tenant_keys() {
    let e = env();
    let c = open_crypto(&e.data, &e.key);
    let a = aad(b"meta", 3);

    let env1 = c.encrypt("acme", &a, b"one").unwrap();
    let idx1 = c.key_index(&env1).unwrap();
    let env_other = c.encrypt("globex", &a, b"one").unwrap();

    // Rotate so acme has multiple active generations in the registry.
    let idx2 = c.rotate_tenant_key("acme").unwrap();
    assert_ne!(idx1, idx2);
    let env2 = c.encrypt("acme", &a, b"two").unwrap();
    assert_eq!(c.key_index(&env2), Some(idx2));

    // Populate both generations in the DEK cache (including idx1 via decrypt,
    // which does not add a tenant -> key mapping).
    assert_eq!(c.decrypt(&a, &env1).unwrap(), b"one");
    assert_eq!(c.decrypt(&a, &env2).unwrap(), b"two");
    assert!(c.footer_token(idx1, b"key").is_some());
    assert!(c.footer_token(idx2, b"key").is_some());

    c.shred_tenant("acme").unwrap();
    assert!(c.key_shredded(&env1));
    assert!(c.key_shredded(&env2));
    assert!(
        c.decrypt(&a, &env1).is_err(),
        "destroyed key 1 still usable"
    );
    assert!(
        c.decrypt(&a, &env2).is_err(),
        "destroyed key 2 still usable"
    );
    assert!(c.footer_token(idx1, b"key").is_none());
    assert!(c.footer_token(idx2, b"key").is_none());

    // Unaffected tenant remains fully operational.
    assert_eq!(c.decrypt(&a, &env_other).unwrap(), b"one");
    let again = c.encrypt("globex", &a, b"new").unwrap();
    assert_eq!(c.decrypt(&a, &again).unwrap(), b"new");

    // Repeated shred is safe and still leaves the destroyed keys unusable.
    c.shred_tenant("acme").unwrap();
    assert!(c.decrypt(&a, &env1).is_err());
    assert!(c.decrypt(&a, &env2).is_err());

    // Recreating the tenant allocates a fresh key index, never reusing old
    // material, and the new generation works.
    let env3 = c.encrypt("acme", &a, b"new").unwrap();
    let idx3 = c.key_index(&env3).unwrap();
    assert_ne!(idx3, idx1);
    assert_ne!(idx3, idx2);
    assert_eq!(c.decrypt(&a, &env3).unwrap(), b"new");
    drop(c);

    // Reopening the database preserves shredded state.
    let reopened = open_crypto(&e.data, &e.key);
    assert!(reopened.decrypt(&a, &env1).is_err());
    assert!(reopened.decrypt(&a, &env2).is_err());
    assert_eq!(reopened.decrypt(&a, &env3).unwrap(), b"new");
    assert_eq!(reopened.decrypt(&a, &env_other).unwrap(), b"one");
}

#[test]
fn partial_shred_invalidates_only_destroyed_generation() {
    let e = env();
    let c = open_crypto(&e.data, &e.key);
    let a = aad(b"m", 3);
    let env1 = c.encrypt("acme", &a, b"one").unwrap();
    let idx1 = c.key_index(&env1).unwrap();
    let idx2 = c.rotate_tenant_key("acme").unwrap();
    let env2 = c.encrypt("acme", &a, b"two").unwrap();
    assert_eq!(c.decrypt(&a, &env1).unwrap(), b"one");
    assert_eq!(c.decrypt(&a, &env2).unwrap(), b"two");

    let (destroyed, still_active) = c.shred_key_indices("acme", &[idx1]).unwrap();
    assert_eq!(destroyed, vec![idx1]);
    assert!(still_active);
    assert!(c.decrypt(&a, &env1).is_err());
    assert_eq!(c.decrypt(&a, &env2).unwrap(), b"two");
    let env3 = c.encrypt("acme", &a, b"new").unwrap();
    assert_eq!(c.key_index(&env3), Some(idx2));
    assert_eq!(c.decrypt(&a, &env3).unwrap(), b"new");

    c.shred_tenant("acme").unwrap();
    assert!(c.decrypt(&a, &env2).is_err());
    assert!(c.decrypt(&a, &env3).is_err());
    assert!(c.decrypt(&a, &env1).is_err());
}

#[test]
fn partial_shred_failure_respects_durable_intent_and_recovers() {
    let e = env();
    let c = open_crypto(&e.data, &e.key);
    let a = aad(b"m", 3);
    let env = c.encrypt("acme", &a, b"one").unwrap();
    let env_other = c.encrypt("globex", &a, b"one").unwrap();
    let index = c.key_index(&env).unwrap();

    // Make key-file deletion fail after the durable ShredIntent is written.
    let key_path = e.data.join("keys").join(format!("{index}.key"));
    fs::remove_file(&key_path).unwrap();
    fs::create_dir(&key_path).unwrap();
    assert!(c.shred_tenant("acme").is_err());
    assert!(c.key_shredded(&env));
    assert!(
        c.decrypt(&a, &env).is_err(),
        "partial shred left the destroyed key usable"
    );
    assert_eq!(c.decrypt(&a, &env_other).unwrap(), b"one");
    drop(c);

    // Recovery finishes the durable intent and marks the tenant for purge.
    fs::remove_dir(&key_path).unwrap();
    let reopened = open_crypto(&e.data, &e.key);
    assert!(reopened.decrypt(&a, &env).is_err());
    assert!(
        reopened
            .registry
            .pending_purges()
            .contains(&"acme".to_string())
    );
    assert_eq!(reopened.decrypt(&a, &env_other).unwrap(), b"one");
}

#[test]
fn registry_shred_then_forget_evicts_all_generations() {
    let e = env();
    let a = aad(b"m", 3);
    let c = open_crypto(&e.data, &e.key);
    let env1 = c.encrypt("acme", &a, b"one").unwrap();
    c.rotate_tenant_key("acme").unwrap();
    let env2 = c.encrypt("acme", &a, b"two").unwrap();
    assert_eq!(c.decrypt(&a, &env1).unwrap(), b"one");
    assert_eq!(c.decrypt(&a, &env2).unwrap(), b"two");

    c.registry.shred("acme").unwrap();
    c.forget_tenant("acme");
    assert!(c.decrypt(&a, &env1).is_err());
    assert!(c.decrypt(&a, &env2).is_err());
}

#[test]
fn shred_invalidates_decrypt_only_cache_after_reopen() {
    let e = env();
    let a = aad(b"m", 3);
    let env = {
        let c = open_crypto(&e.data, &e.key);
        c.encrypt("acme", &a, b"one").unwrap()
    };
    // Fresh instance: cache is populated only through decryption, so there is
    // no tenant -> active key mapping to rely on for eviction.
    let c = open_crypto(&e.data, &e.key);
    assert_eq!(c.decrypt(&a, &env).unwrap(), b"one");
    c.shred_tenant("acme").unwrap();
    assert!(
        c.decrypt(&a, &env).is_err(),
        "decryption-only cached DEK survived shred"
    );
    drop(c);
    let reopened = open_crypto(&e.data, &e.key);
    assert!(reopened.decrypt(&a, &env).is_err());
}

#[cfg(feature = "test-hooks")]
fn spawn_paused_lookup<F, T>(op: F) -> (std::thread::JoinHandle<T>, std::sync::mpsc::Sender<()>)
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        liven::crypto::set_crypto_lookup_test_hook(move || {
            paused_tx.send(()).unwrap();
            resume_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        });
        op()
    });
    paused_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("lookup did not pause before cache publication");
    (handle, resume_tx)
}

#[cfg(feature = "test-hooks")]
#[test]
fn concurrent_decrypt_lookup_cannot_repopulate_cache_after_shred() {
    let e = env();
    let a = aad(b"m", 3);
    let env = {
        let c = open_crypto(&e.data, &e.key);
        c.encrypt("acme", &a, b"one").unwrap()
    };
    let c = Arc::new(open_crypto(&e.data, &e.key));
    let reader = c.clone();
    let reader_env = env.clone();
    let (handle, resume) = spawn_paused_lookup(move || reader.decrypt(&a, &reader_env));

    c.shred_tenant("acme").unwrap();
    resume.send(()).unwrap();
    let result = handle.join().unwrap();
    assert!(
        result.is_err(),
        "concurrent decrypt published a shredded key into the cache"
    );
    assert!(c.decrypt(&a, &env).is_err());
}

#[cfg(feature = "test-hooks")]
#[test]
fn concurrent_tenant_lookup_cannot_repopulate_cache_after_shred() {
    let e = env();
    let c = Arc::new(open_crypto(&e.data, &e.key));
    let writer = c.clone();
    let (handle, resume) = spawn_paused_lookup(move || {
        let a = aad(b"m", 3);
        writer.encrypt("acme", &a, b"one")
    });

    c.shred_tenant("acme").unwrap();
    resume.send(()).unwrap();
    let result = handle.join().unwrap();
    assert!(
        result.is_err(),
        "concurrent tenant lookup published a shredded key into the cache"
    );
}

#[test]
fn storage_shred_evicts_shared_cipher_cache_and_keeps_other_tenants() {
    let e = env();
    let opened = Arc::new(open_crypto(&e.data, &e.key));
    let as_cipher: Arc<dyn Cipher> = opened.clone();
    let engine = StorageOptions::new(&e.data)
        .format_version(2)
        .segment_size(512)
        .encryption_mode(EncryptionMode::On)
        .cipher(as_cipher)
        .open()
        .unwrap();

    let a = aad(b"meta", 3);
    let env_acme_old = opened.encrypt("acme", &a, b"one").unwrap();
    let env_globex = opened.encrypt("globex", &a, b"one").unwrap();
    engine
        .namespace(&["acme"])
        .insert("notes", "old", DataValue::String("old".into()))
        .unwrap();
    engine
        .namespace(&["globex"])
        .insert("notes", "keep", DataValue::String("keep".into()))
        .unwrap();
    engine.rotate_tenant_key("acme").unwrap();
    engine
        .namespace(&["acme"])
        .insert("notes", "new", DataValue::String("new".into()))
        .unwrap();
    let env_acme_new = opened.encrypt("acme", &a, b"two").unwrap();

    assert_eq!(opened.decrypt(&a, &env_acme_old).unwrap(), b"one");
    assert_eq!(opened.decrypt(&a, &env_acme_new).unwrap(), b"two");
    assert_eq!(
        engine
            .namespace(&["acme"])
            .get("notes", "old")
            .unwrap()
            .unwrap()
            .value,
        DataValue::String("old".into())
    );

    engine.shred_tenant("acme").unwrap();
    assert!(
        engine
            .namespace(&["acme"])
            .get("notes", "old")
            .unwrap()
            .is_none()
    );
    assert!(opened.decrypt(&a, &env_acme_old).is_err());
    assert!(opened.decrypt(&a, &env_acme_new).is_err());
    assert_eq!(opened.decrypt(&a, &env_globex).unwrap(), b"one");
    assert_eq!(
        engine
            .namespace(&["globex"])
            .get("notes", "keep")
            .unwrap()
            .unwrap()
            .value,
        DataValue::String("keep".into())
    );
    drop(engine);

    let reopened = StorageOptions::new(&e.data)
        .format_version(2)
        .segment_size(512)
        .encryption_mode(EncryptionMode::On)
        .cipher(Arc::new(open_crypto(&e.data, &e.key)))
        .open()
        .unwrap();
    assert!(
        reopened
            .namespace(&["acme"])
            .get("notes", "old")
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .namespace(&["acme"])
            .get("notes", "new")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reopened
            .namespace(&["globex"])
            .get("notes", "keep")
            .unwrap()
            .unwrap()
            .value,
        DataValue::String("keep".into())
    );
}
