//! Vault Transit provider tests (feature `crypto`).
//!
//! The HTTP client is exercised against a mock `VaultTransit`; the `#[ignore]`
//! integration test at the end talks to a real Vault dev server.
#![cfg(feature = "crypto")]

use base64::Engine as _;
use liven::crypto::{
    CryptoError, KeyProvider, KeyRegistry, VaultConfig, VaultHttpClient, VaultKeyProvider,
    VaultTransit, init_manifest_mac_key, open_vault, resolve_manifest_mac_key,
};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;

/// Deterministic in-memory Transit replacement: ciphertext = keyed tag || XOR.
struct MockVault {
    key: [u8; 32],
}

impl VaultTransit for MockVault {
    fn encrypt(&self, plaintext: &[u8], context: &[u8]) -> liven::crypto::Result<Vec<u8>> {
        let tag = blake3::keyed_hash(&self.key, context);
        let mut out = Vec::with_capacity(32 + plaintext.len());
        out.extend_from_slice(tag.as_bytes());
        for (i, b) in plaintext.iter().enumerate() {
            out.push(b ^ self.key[i % 32] ^ tag.as_bytes()[i % 32]);
        }
        Ok(out)
    }

    fn decrypt(&self, ciphertext: &[u8], context: &[u8]) -> liven::crypto::Result<Vec<u8>> {
        if ciphertext.len() < 32 {
            return Err(CryptoError::UnwrapFailed);
        }
        let tag = blake3::keyed_hash(&self.key, context);
        if &ciphertext[..32] != tag.as_bytes() {
            return Err(CryptoError::UnwrapFailed);
        }
        let mut out = Vec::with_capacity(ciphertext.len() - 32);
        for (i, b) in ciphertext[32..].iter().enumerate() {
            out.push(b ^ self.key[i % 32] ^ tag.as_bytes()[i % 32]);
        }
        Ok(out)
    }

    fn provider_id(&self) -> String {
        "vault:mock".to_string()
    }
}

fn mock(mac_key: [u8; 32]) -> Arc<VaultKeyProvider> {
    Arc::new(VaultKeyProvider::new(
        Arc::new(MockVault { key: [9u8; 32] }),
        mac_key,
    ))
}

#[test]
fn vault_provider_wraps_and_unwraps_binding_the_context() {
    let provider = mock([7u8; 32]);
    let dek = [42u8; 32];
    let aad = b"liven/dek/v1\x00\x00\x00\x00\x01acme";
    let wrapped = provider.wrap(&dek, aad).unwrap();
    assert_eq!(provider.unwrap(&wrapped, aad).unwrap()[..], dek);

    // A different context must fail (the tag is bound to the AAD).
    assert!(provider.unwrap(&wrapped, b"other").is_err());
    assert_eq!(provider.wrap_suite(), 2);
}

#[test]
fn vault_provider_backs_the_key_registry() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();

    let provider = mock([7u8; 32]);
    let registry = KeyRegistry::open(&data, provider.clone(), "vault:mock").unwrap();
    let index = registry.create_dek("acme").unwrap();
    assert_eq!(registry.dek(index).unwrap().len(), 32);
    drop(registry);

    let reopened = KeyRegistry::open(&data, provider, "vault:mock").unwrap();
    assert_eq!(
        reopened.status(index),
        Some(liven::crypto::KeyStatus::Active)
    );
}

#[test]
fn vault_registry_rejects_a_wrong_manifest_mac_key() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();

    {
        let registry = KeyRegistry::open(&data, mock([7u8; 32]), "vault:mock").unwrap();
        registry.create_dek("acme").unwrap();
    }

    let err = KeyRegistry::open(&data, mock([8u8; 32]), "vault:mock").unwrap_err();
    assert!(matches!(err, CryptoError::CorruptManifest(_)), "{err:?}");
}

#[test]
fn vault_address_must_be_loopback_or_unix() {
    for address in ["https://vault.example.com:8200", "http://10.0.0.5:8200"] {
        let cfg = VaultConfig {
            address: address.to_string(),
            ..Default::default()
        };
        assert!(matches!(
            VaultHttpClient::new(&cfg),
            Err(CryptoError::NonLoopbackVault(_))
        ));
    }

    for address in ["http://127.0.0.1:8200", "http://localhost:8200"] {
        let cfg = VaultConfig {
            address: address.to_string(),
            ..Default::default()
        };
        assert!(VaultHttpClient::new(&cfg).is_ok());
    }

    #[cfg(unix)]
    {
        let cfg = VaultConfig {
            address: "unix:///tmp/vault-agent.sock".to_string(),
            ..Default::default()
        };
        assert!(VaultHttpClient::new(&cfg).is_ok());
    }
}

#[test]
fn manifest_mac_key_is_created_and_required_for_existing_registries() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let key_path = root.path().join("manifest-mac.key");
    std::fs::create_dir_all(&data).unwrap();

    // Brand-new directory: generated on demand.
    let key = resolve_manifest_mac_key(&data, Some(&key_path), false).unwrap();
    assert_eq!(key.len(), 32);

    // Explicit init refuses to overwrite.
    assert!(init_manifest_mac_key(&data, Some(&key_path), false).is_err());

    // Existing registry + missing key fails closed.
    std::fs::create_dir_all(data.join("keys")).unwrap();
    std::fs::write(data.join("keys").join("manifest.log"), b"").unwrap();
    let missing = root.path().join("missing-manifest-mac.key");
    let err = resolve_manifest_mac_key(&data, Some(&missing), false).unwrap_err();
    assert!(matches!(err, CryptoError::ManifestMacKeyMissing { .. }));
}

fn mock_http_server(responses: Vec<(u16, String)>) -> (u16, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = stream.read(&mut tmp).unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(header_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_len = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if buf.len() >= header_end + 4 + content_len {
                        break;
                    }
                }
            }
            requests.push(String::from_utf8_lossy(&buf).to_string());
            let response = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        }
        requests
    });
    (port, handle)
}

#[test]
fn vault_http_client_roundtrips_and_retries_after_auth_failure() {
    let plaintext = [3u8; 32];
    let encoded = base64::engine::general_purpose::STANDARD.encode(plaintext);
    let responses = vec![
        (403, "{}".to_string()),
        (
            200,
            r#"{"data":{"ciphertext":"vault:v1:test"}}"#.to_string(),
        ),
        (200, format!(r#"{{"data":{{"plaintext":"{encoded}"}}}}"#)),
    ];
    let (port, server) = mock_http_server(responses);
    let token_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token_file.path(), "test-token\n").unwrap();
    let cfg = VaultConfig {
        address: format!("http://127.0.0.1:{port}"),
        token_file: Some(token_file.path().to_path_buf()),
        ..Default::default()
    };
    let client = VaultHttpClient::new(&cfg).unwrap();

    let ciphertext = VaultTransit::encrypt(&client, &plaintext, b"ctx").unwrap();
    assert_eq!(ciphertext, b"vault:v1:test");
    let decrypted = VaultTransit::decrypt(&client, &ciphertext, b"ctx").unwrap();
    assert_eq!(decrypted, plaintext);

    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].contains("POST /v1/transit/encrypt/liven-dek HTTP/1.1"));
    assert!(requests[0].contains("X-Vault-Token: test-token"));
    assert!(requests[1].contains("X-Vault-Token: test-token"));
    assert!(requests[2].contains("POST /v1/transit/decrypt/liven-dek HTTP/1.1"));
}

#[test]
fn vault_transit_signs_and_verifies() {
    let responses = vec![
        (
            200,
            r#"{"data":{"signature":"vault:v1:test-signature"}}"#.to_string(),
        ),
        (200, r#"{"data":{"valid":true}}"#.to_string()),
    ];
    let (port, server) = mock_http_server(responses);
    let cfg = VaultConfig {
        address: format!("http://127.0.0.1:{port}"),
        token: Some("test-token".to_string()),
        key_name: "liven-integrity".to_string(),
        ..Default::default()
    };
    let client = VaultHttpClient::new(&cfg).unwrap();
    let signature = client.transit_sign(b"anchor").unwrap();
    assert_eq!(signature, b"vault:v1:test-signature");
    assert!(client.transit_verify(b"anchor", &signature).unwrap());

    let requests = server.join().unwrap();
    assert!(requests[0].contains("POST /v1/transit/sign/liven-integrity HTTP/1.1"));
    assert!(requests[1].contains("POST /v1/transit/verify/liven-integrity HTTP/1.1"));
}

#[test]
fn vault_transit_public_key_is_fetched_per_version() {
    let public = [9u8; 32];
    let b64 = base64::engine::general_purpose::STANDARD.encode(public);
    let responses = vec![(
        200,
        format!(
            r#"{{"data":{{"latest_version":2,"keys":{{"1":{{"public_key":"AAAA"}},"2":{{"public_key":"{b64}"}}}}}}}}"#
        ),
    )];
    let (port, server) = mock_http_server(responses);
    let cfg = VaultConfig {
        address: format!("http://127.0.0.1:{port}"),
        token: Some("test-token".to_string()),
        key_name: "liven-integrity".to_string(),
        ..Default::default()
    };
    let client = VaultHttpClient::new(&cfg).unwrap();
    assert_eq!(client.transit_public_key(2).unwrap(), public);
    let requests = server.join().unwrap();
    assert!(
        requests[0].starts_with("GET /v1/transit/keys/liven-integrity HTTP/1.1"),
        "{}",
        requests[0]
    );
}

/// A minimal Transit `ed25519` signer over HTTP: signs real inputs with a
/// local key and serves its public key, so a backup signed "by Vault" can be
/// verified offline afterwards. Runs until the process exits.
#[cfg(feature = "integrity")]
fn signing_vault_server(seed: [u8; 32]) -> u16 {
    use ed25519_dalek::{Signer, SigningKey, Verifier};
    let key = SigningKey::from_bytes(&seed);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let b64 = base64::engine::general_purpose::STANDARD;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = Vec::new();
            let mut tmp = [0u8; 8192];
            let (head, body) = loop {
                let n = stream.read(&mut tmp).unwrap_or(0);
                if n == 0 {
                    break (String::new(), Vec::new());
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..end]).to_string();
                    let len = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if buf.len() >= end + 4 + len {
                        break (head, buf[end + 4..end + 4 + len].to_vec());
                    }
                }
            };
            let json: serde_json::Value =
                serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
            let input = json["input"]
                .as_str()
                .and_then(|s| b64.decode(s).ok())
                .unwrap_or_default();
            let reply = if head.starts_with("GET /v1/transit/keys/") {
                let public = b64.encode(key.verifying_key().to_bytes());
                format!(
                    r#"{{"data":{{"latest_version":1,"keys":{{"1":{{"public_key":"{public}"}}}}}}}}"#
                )
            } else if head.starts_with("POST /v1/transit/sign/") {
                let sig = b64.encode(key.sign(&input).to_bytes());
                format!(r#"{{"data":{{"signature":"vault:v1:{sig}"}}}}"#)
            } else if head.starts_with("POST /v1/transit/verify/") {
                let sig = json["signature"]
                    .as_str()
                    .and_then(|s| s.strip_prefix("vault:v1:"))
                    .and_then(|s| b64.decode(s).ok())
                    .and_then(|v| <[u8; 64]>::try_from(v).ok());
                let valid = sig.is_some_and(|s| {
                    key.verifying_key()
                        .verify(&input, &ed25519_dalek::Signature::from_bytes(&s))
                        .is_ok()
                });
                format!(r#"{{"data":{{"valid":{valid}}}}}"#)
            } else {
                "{}".to_string()
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    port
}

/// End to end: a tamper-level engine signs through Vault Transit, the backup
/// manifest records the Transit public key, and the backup then verifies
/// *offline* (no Vault) against a pinned copy of that key, and is refused
/// against any other pinned key.
#[cfg(feature = "integrity")]
#[test]
fn vault_signed_backup_verifies_offline_against_a_pinned_key() {
    use liven::backup::{BackupOptions, TrustPolicy, verify_backup_with};
    use liven::integrity::{IntegrityLevel, IntegrityOptions, VaultSigningConfig, VerifyOnOpen};
    use liven::storage::StorageOptions;
    use liven::types::DataValue;

    let seed = [42u8; 32];
    let public = ed25519_dalek::SigningKey::from_bytes(&seed)
        .verifying_key()
        .to_bytes();
    let port = signing_vault_server(seed);
    let dir = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let integrity = IntegrityOptions {
        enabled: true,
        level: IntegrityLevel::TamperEvidence,
        anchor_interval: 100,
        external_anchor_path: Some(keys.path().join("anchor")),
        require_external_anchor: false,
        signing_key_path: None,
        signing_key_env: None,
        vault_signing: Some(VaultSigningConfig {
            address: format!("http://127.0.0.1:{port}"),
            token: Some("test-token".to_string()),
            token_file: None,
            namespace: None,
            mount: "transit".to_string(),
            key_name: "liven-integrity".to_string(),
        }),
        bootstrap: true,
        verify_on_open: VerifyOnOpen::Cheap,
        scrub: false,
        warn_only_read_only: true,
    };
    let engine = StorageOptions::new(dir.path())
        .segment_size(240)
        .format_version(2)
        .integrity(integrity)
        .open()
        .unwrap();
    engine
        .append("events", "k", DataValue::String("v".into()), false)
        .unwrap();
    let report = engine
        .backup_to(target.path(), BackupOptions::default())
        .unwrap();
    assert!(report.signed);

    let pinned = TrustPolicy {
        trusted_keys: vec![public],
        require_trusted_signature: true,
    };
    let verified = verify_backup_with(&report.manifest_path, &pinned).unwrap();
    assert!(verified.trusted);
    assert_eq!(verified.signer_key, Some(public));
    assert_eq!(
        verified.manifest.suite,
        liven::integrity::ANCHOR_SUITE_VAULT_ED25519
    );

    let other = TrustPolicy {
        trusted_keys: vec![[1u8; 32]],
        require_trusted_signature: true,
    };
    let err = verify_backup_with(&report.manifest_path, &other).unwrap_err();
    assert!(format!("{err}").contains("untrusted key"), "{err}");

    // Tampering with the signed body breaks the offline signature check.
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&report.manifest_path).unwrap()).unwrap();
    manifest["body"]["cut_seq"] = serde_json::json!(999_999);
    std::fs::write(
        &report.manifest_path,
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    assert!(verify_backup_with(&report.manifest_path, &pinned).is_err());
}

#[test]
fn open_vault_builds_a_provider_with_a_local_mac_key() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let mac = root.path().join("manifest-mac.key");
    init_manifest_mac_key(&data, Some(&mac), false).unwrap();

    let cfg = VaultConfig {
        address: "http://127.0.0.1:8200".to_string(),
        token: Some("test-token".to_string()),
        manifest_mac_key_path: Some(mac),
        ..Default::default()
    };
    // No server is contacted until a DEK is wrapped.
    let opened = open_vault(&data, &cfg).unwrap();
    assert!(opened.fingerprint.starts_with("vault:"));
}

/// Talk to a real Vault dev server:
/// `VAULT_ADDR=http://127.0.0.1:8200 VAULT_TOKEN=root VAULT_TRANSIT_KEY=liven-dek
///  cargo test --all-features --test vault_provider_tests -- --ignored`
#[test]
#[ignore]
fn vault_dev_server_roundtrip() {
    let addr = std::env::var("VAULT_ADDR").unwrap_or_else(|_| "http://127.0.0.1:8200".into());
    let key_name = std::env::var("VAULT_TRANSIT_KEY").unwrap_or_else(|_| "liven-dek".into());
    let cfg = VaultConfig {
        address: addr,
        token: std::env::var("VAULT_TOKEN").ok(),
        token_file: None,
        namespace: std::env::var("VAULT_NAMESPACE").ok(),
        mount: "transit".to_string(),
        key_name,
        manifest_mac_key_path: None,
        allow_manifest_mac_key_in_data_dir: false,
    };
    let client = VaultHttpClient::new(&cfg).expect("client");
    let plaintext = [7u8; 32];
    let context = b"liven/dek/v1\x00\x00\x00\x00\x01acme";
    let ct = client.encrypt(&plaintext, context).expect("encrypt");
    let pt = client.decrypt(&ct, context).expect("decrypt");
    assert_eq!(pt, plaintext);

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let mac = root.path().join("manifest-mac.key");
    init_manifest_mac_key(&data, Some(&mac), false).unwrap();
    let cfg = VaultConfig {
        manifest_mac_key_path: Some(mac),
        ..cfg
    };
    let opened = open_vault(Path::new(&data), &cfg).expect("open vault");
    let idx = opened.registry.create_dek("acme").expect("create DEK");
    assert_eq!(opened.registry.dek(idx).expect("unwrap").len(), 32);
}
