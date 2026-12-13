//! Frame-envelope encryption tests (Phase 1, feature `crypto`).
#![cfg(feature = "crypto")]

use liven::cipher::{AEAD_TAG_LEN, AadContext, Cipher, ENVELOPE_PREFIX_LEN, EncryptionMode};
use liven::crypto::{MasterKeyConfig, open};
use std::path::Path;

fn ctx(data: &Path, key: &Path) -> liven::crypto::OpenedCrypto {
    let cfg = MasterKeyConfig {
        path: Some(key.to_path_buf()),
        ..Default::default()
    };
    open(data, &cfg).unwrap()
}

/// Build an AAD/payload-length pair for a given metadata prefix + plaintext.
fn aad<'a>(metadata: &'a [u8], plaintext_len: usize) -> AadContext<'a> {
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
fn envelope_roundtrip_and_key_index() {
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let c = ctx(data.path(), &keydir.path().join("master.key"));

    let metadata = b"stream-key-ns";
    let plaintext = b"the value bytes";
    let a = aad(metadata, plaintext.len());
    let env = c.encrypt("acme", &a, plaintext).unwrap();

    // Layout: suite(1) | key_index(4) | nonce(24) | ct.
    assert_eq!(
        env.len(),
        ENVELOPE_PREFIX_LEN + plaintext.len() + AEAD_TAG_LEN
    );
    let idx = c.key_index(&env).expect("key index");
    assert!(idx >= 1);
    assert!(!c.key_shredded(&env));

    assert_eq!(c.decrypt(&a, &env).unwrap(), plaintext);
}

#[test]
fn aad_tamper_fails() {
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let c = ctx(data.path(), &keydir.path().join("master.key"));

    let metadata = b"meta";
    let plaintext = b"value";
    let a = aad(metadata, plaintext.len());
    let env = c.encrypt("acme", &a, plaintext).unwrap();

    // Change one authenticated header field.
    let mut bad = a;
    bad.seq_id += 1;
    assert!(c.decrypt(&bad, &env).is_err(), "tampered seq_id must fail");

    // Change the cleartext metadata.
    let mut bad = a;
    bad.metadata = b"metb";
    assert!(
        c.decrypt(&bad, &env).is_err(),
        "tampered metadata must fail"
    );
}

#[test]
fn nonces_are_unique() {
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let c = ctx(data.path(), &keydir.path().join("master.key"));

    let metadata = b"m";
    let plaintext = b"same plaintext";
    let a = aad(metadata, plaintext.len());
    let mut nonces = std::collections::HashSet::new();
    for _ in 0..1000 {
        let env = c.encrypt("acme", &a, plaintext).unwrap();
        // nonce is bytes [5, 29)
        let nonce = env[5..5 + 24].to_vec();
        assert!(nonces.insert(nonce), "nonce reused within one key");
    }
}

#[test]
fn shredded_key_is_detectable() {
    let data = tempfile::tempdir().unwrap();
    let keydir = tempfile::tempdir().unwrap();
    let c = ctx(data.path(), &keydir.path().join("master.key"));

    let metadata = b"m";
    let plaintext = b"v";
    let a = aad(metadata, plaintext.len());
    let env = c.encrypt("acme", &a, plaintext).unwrap();

    c.registry.shred("acme").unwrap();
    c.forget_tenant("acme");
    assert!(c.key_shredded(&env), "shredded key must be detectable");
    assert!(
        c.decrypt(&a, &env).is_err(),
        "shredded ciphertext must not decrypt"
    );
}

#[test]
fn encryption_mode_parsing() {
    assert_eq!(EncryptionMode::parse("off"), Some(EncryptionMode::Off));
    assert_eq!(EncryptionMode::parse("on"), Some(EncryptionMode::On));
    assert_eq!(
        EncryptionMode::parse("required"),
        Some(EncryptionMode::Required)
    );
    assert_eq!(EncryptionMode::parse("nope"), None);
    assert!(!EncryptionMode::Off.encrypts_writes());
    assert!(EncryptionMode::On.encrypts_writes());
    assert!(EncryptionMode::Required.encrypts_writes());
}
