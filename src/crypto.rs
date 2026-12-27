//! At-rest encryption keys (Phase 1, feature `crypto`).
//!
//! This module is pure Rust: `chacha20poly1305`, `hkdf`, `sha2`, `zeroize`.
//!
//! Layering:
//! * [`MasterKey`] — the root of trust. Loaded from `LIVEN_MASTER_KEY` (base64),
//!   or a key file that must live **outside** the data directory.
//! * [`KeyProvider`] — wraps/unwraps 32-byte data-encryption keys (DEKs) under a
//!   key-encryption key (KEK) derived from the master key. Vault and post-
//!   quantum providers implement the same trait in later increments.
//! * [`KeyRegistry`] — the authoritative on-disk registry of per-tenant DEKs
//!   (wrapped), backed by an append-only manifest and per-key files.

use base64::Engine as _;
use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use rand::RngCore;
use rand::SeedableRng;
use rand_chacha::ChaCha20Rng;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

use crate::cipher::{AEAD_TAG_LEN, AadContext, Cipher, ENVELOPE_PREFIX_LEN};
use crate::error::LivenError;

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

/// Wrap-suite id: XChaCha20-Poly1305 under a locally-derived KEK.
pub const WRAP_SUITE_LOCAL_XCHACHA20: u16 = 1;
/// Data-AEAD suite id (in the frame envelope): XChaCha20-Poly1305.
pub const DATA_SUITE_XCHACHA20_POLY1305: u8 = 1;

/// Reseed the per-frame nonce CSPRNG from the OS after this many nonces.
const NONCE_RESEED_INTERVAL: u64 = 1 << 20;

/// Per-frame nonce generator: a ChaCha20 CSPRNG seeded and periodically
/// reseeded from the OS. This avoids a syscall per frame while never reusing a
/// nonce (a fresh random 24-byte nonce per encryption).
struct NonceRng {
    rng: ChaCha20Rng,
    used: u64,
}

impl NonceRng {
    fn new() -> Self {
        Self {
            rng: ChaCha20Rng::from_entropy(),
            used: 0,
        }
    }

    fn next(&mut self) -> [u8; 24] {
        if self.used >= NONCE_RESEED_INTERVAL {
            self.rng = ChaCha20Rng::from_entropy();
            self.used = 0;
        }
        self.used += 1;
        let mut nonce = [0u8; 24];
        self.rng.fill_bytes(&mut nonce);
        nonce
    }
}
/// Manifest / key-file format version.
const KEY_FORMAT_VERSION: u8 = 1;
const KEY_FILE_MAGIC: &[u8; 4] = b"LDEK";
const MASTER_KEY_ENV: &str = "LIVEN_MASTER_KEY";

/// Errors from the key layer.
#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error(
        "the master key must live outside the data directory (set allow_master_key_in_data_dir to override)"
    )]
    MasterKeyInDataDir,
    #[error(
        "server mode requires an explicit key source (LIVEN_MASTER_KEY or a configured key path); no default path is used"
    )]
    ExplicitKeySourceRequired,
    #[error(
        "no master key at '{path}'; run `liven keys init` to create one, or point at an existing key"
    )]
    MasterKeyMissing { path: String },
    #[error(
        "master key fingerprint mismatch: registry expects {expected}, found {found} (key source: {path})"
    )]
    ProviderMismatch {
        expected: String,
        found: String,
        path: String,
    },
    #[error("invalid master key: {0}")]
    InvalidMasterKey(String),
    #[error("base64 error: {0}")]
    Base64(String),
    #[error("unknown key index {0}")]
    UnknownKey(u32),
    #[error("key {0} has been shredded")]
    KeyShredded(u32),
    #[error("tenant '{0}' has no active key to rotate")]
    UnknownTenant(String),
    #[error("key file is corrupt: {0}")]
    CorruptKeyFile(String),
    #[error("key unwrap failed (wrong master key or tampered key file)")]
    UnwrapFailed,
    #[error("manifest is corrupt: {0}")]
    CorruptManifest(String),
    #[error("Vault error: {0}")]
    Vault(String),
    #[error(
        "refusing non-loopback Vault address '{0}': only loopback http:// or unix:// is supported in this build"
    )]
    NonLoopbackVault(String),
    #[error(
        "no manifest MAC key at '{path}'; run `liven keys init --vault` to create one (a local key authenticates the registry even when the KEK lives in Vault)"
    )]
    ManifestMacKeyMissing { path: String },
    #[error("Vault authentication failed: {0}")]
    VaultAuth(String),
}

pub type Result<T> = std::result::Result<T, CryptoError>;

// ───────────────────────────── master key ─────────────────────────────

/// A 32-byte root key. Zeroized on drop.
pub struct MasterKey(Zeroizing<[u8; 32]>);

impl std::fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MasterKey(<redacted>)")
    }
}

impl MasterKey {
    pub fn generate() -> Self {
        let mut bytes = Zeroizing::new([0u8; 32]);
        rand::rngs::OsRng.fill_bytes(&mut bytes[..]);
        Self(bytes)
    }

    pub fn from_base64(s: &str) -> Result<Self> {
        let raw = base64::engine::general_purpose::STANDARD
            .decode(s.trim())
            .map_err(|e| CryptoError::Base64(e.to_string()))?;
        Self::from_bytes(&raw)
    }

    pub fn from_bytes(raw: &[u8]) -> Result<Self> {
        if raw.len() != 32 {
            return Err(CryptoError::InvalidMasterKey(format!(
                "expected 32 bytes, got {}",
                raw.len()
            )));
        }
        let mut bytes = Zeroizing::new([0u8; 32]);
        bytes.copy_from_slice(raw);
        Ok(Self(bytes))
    }

    /// Read a raw 32-byte file or a base64-encoded file.
    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = fs::read(path)?;
        if raw.len() == 32 {
            Self::from_bytes(&raw)
        } else {
            let text = String::from_utf8_lossy(&raw);
            Self::from_base64(&text)
        }
    }

    /// Persist the raw 32 bytes with 0600 permissions (atomic write + fsync).
    ///
    /// Create-only: fails with an `AlreadyExists` I/O error if a key is already
    /// present at `path`, even when another process created it a moment ago.
    /// Replacing a master key would make everything encrypted under the old
    /// one permanently unreadable, so this never overwrites.
    pub fn save(&self, path: &Path) -> Result<()> {
        write_new_private(path, &self.0[..])
    }

    fn as_bytes(&self) -> &[u8] {
        &self.0[..]
    }

    /// Copy the key bytes (zeroized on drop). Used for recovery export.
    pub fn to_bytes(&self) -> Zeroizing<[u8; 32]> {
        master_key_bytes(self)
    }
}

/// Where the master key comes from and whether it may live inside `data_dir`.
#[derive(Debug, Clone, Default)]
pub struct MasterKeyConfig {
    /// Explicit key file path. `None` uses [`default_master_key_path`] (embedded)
    /// or is refused (server, when `require_explicit_source` is set).
    pub path: Option<PathBuf>,
    /// Allow the key file inside the data directory (discouraged; threat model).
    pub allow_master_key_in_data_dir: bool,
    /// Server mode: require `LIVEN_MASTER_KEY` or an explicit `path`; never fall
    /// back to the default path.
    pub require_explicit_source: bool,
}

/// Default master-key location: `$XDG_CONFIG_HOME/liven/master.key`, else
/// `$HOME/.config/liven/master.key`. Never inside the data directory.
pub fn default_master_key_path() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(xdg).join("liven").join("master.key")
    } else if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home)
            .join(".config")
            .join("liven")
            .join("master.key")
    } else {
        PathBuf::from("liven-master.key")
    }
}

fn canonical(p: &Path) -> PathBuf {
    fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// True when `key_path` resolves under `data_dir`.
pub fn key_inside_data_dir(key_path: &Path, data_dir: &Path) -> bool {
    canonical(key_path).starts_with(canonical(data_dir))
}

/// True when `data_dir` has no key registry and no segment files (a fresh
/// install). Only then may a missing master key be generated implicitly.
pub fn data_dir_is_brand_new(data_dir: &Path) -> bool {
    if data_dir.join("keys").is_dir() {
        return false;
    }
    if data_dir.join("keys").join("manifest.log").exists() {
        return false;
    }
    match fs::read_dir(data_dir) {
        Ok(entries) => !entries
            .filter_map(|e| e.ok())
            .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("liven")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

/// Resolve the master key: `LIVEN_MASTER_KEY` first, then the configured file.
///
/// Generation rules: a missing key is **only** generated when the data directory
/// is brand new (no registry, no segments). If a registry exists and the key is
/// missing, this fails closed naming the expected path. Server mode
/// (`require_explicit_source`) never uses the default path.
pub fn resolve_master_key(data_dir: &Path, cfg: &MasterKeyConfig) -> Result<(MasterKey, String)> {
    if let Ok(value) = std::env::var(MASTER_KEY_ENV)
        && !value.trim().is_empty()
    {
        return Ok((
            MasterKey::from_base64(&value)?,
            "env:LIVEN_MASTER_KEY".to_string(),
        ));
    }

    if cfg.require_explicit_source && cfg.path.is_none() {
        return Err(CryptoError::ExplicitKeySourceRequired);
    }

    let path = cfg.path.clone().unwrap_or_else(default_master_key_path);
    if key_inside_data_dir(&path, data_dir) && !cfg.allow_master_key_in_data_dir {
        return Err(CryptoError::MasterKeyInDataDir);
    }

    if path.exists() {
        return Ok((MasterKey::from_file(&path)?, path.display().to_string()));
    }

    // Missing key: generate only for a brand-new directory.
    if data_dir_is_brand_new(data_dir) {
        let key = MasterKey::generate();
        match key.save(&path) {
            Ok(()) => return Ok((key, format!("{} (generated)", path.display()))),
            // Another process created the key between our `exists()` check and
            // the save: use theirs rather than failing or replacing it.
            Err(e) if is_already_exists(&e) => {
                return Ok((MasterKey::from_file(&path)?, path.display().to_string()));
            }
            Err(e) => return Err(e),
        }
    }

    Err(CryptoError::MasterKeyMissing {
        path: path.display().to_string(),
    })
}

/// Explicitly create a master key (`liven keys init`). Refuses to overwrite an
/// existing key or to create one for a directory that already has a registry.
pub fn init_master_key(data_dir: &Path, cfg: &MasterKeyConfig) -> Result<PathBuf> {
    let path = cfg.path.clone().unwrap_or_else(default_master_key_path);
    if key_inside_data_dir(&path, data_dir) && !cfg.allow_master_key_in_data_dir {
        return Err(CryptoError::MasterKeyInDataDir);
    }
    if path.exists() {
        return Err(CryptoError::InvalidMasterKey(format!(
            "refusing to overwrite an existing master key at {}",
            path.display()
        )));
    }
    if data_dir.join("keys").join("manifest.log").exists() {
        return Err(CryptoError::InvalidMasterKey(format!(
            "refusing to create a new master key: {} already has a key registry",
            data_dir.display()
        )));
    }
    let key = MasterKey::generate();
    key.save(&path)?;
    Ok(path)
}

// ───────────────────────────── key provider ─────────────────────────────

/// Wraps/unwraps DEKs under a KEK. AAD binds the wrapped blob to its context.
pub trait KeyProvider: Send + Sync {
    fn wrap(&self, dek: &[u8; 32], aad: &[u8]) -> Result<Vec<u8>>;
    fn unwrap(&self, wrapped: &[u8], aad: &[u8]) -> Result<Zeroizing<[u8; 32]>>;
    /// Stable identifier of this KEK generation (recorded in the manifest).
    fn provider_id(&self) -> &str;
    /// Wrap-suite id stored in the DEK file.
    fn wrap_suite(&self) -> u16;
    /// MAC for one manifest line, using a key derived from the same root.
    fn manifest_mac(&self, data: &[u8]) -> [u8; 32];
}

/// KEK derived from a [`MasterKey`] with HKDF-SHA256; wraps DEKs with
/// XChaCha20-Poly1305 and a fresh random 24-byte nonce.
pub struct LocalKeyProvider {
    kek: Zeroizing<[u8; 32]>,
    mac_key: Zeroizing<[u8; 32]>,
    id: String,
}

impl LocalKeyProvider {
    pub fn from_master(master: &MasterKey) -> Self {
        let mut kek = Zeroizing::new([0u8; 32]);
        Hkdf::<Sha256>::new(Some(b"liven/kek/v1"), master.as_bytes())
            .expand(b"liven/kek/v1/dek-wrap", &mut kek[..])
            .expect("32-byte HKDF output");
        let mut mac_key = Zeroizing::new([0u8; 32]);
        Hkdf::<Sha256>::new(Some(b"liven/manifest-mac/v1"), master.as_bytes())
            .expand(b"manifest-mac", &mut mac_key[..])
            .expect("32-byte HKDF output");
        // Provider id is derived with its own label, not read out of the KEK.
        let mut fp = [0u8; 16];
        Hkdf::<Sha256>::new(Some(b"liven/kek-fingerprint/v1"), master.as_bytes())
            .expand(b"fingerprint", &mut fp)
            .expect("16-byte HKDF output");
        let id = format!("local:{}", hex(&fp));
        Self { kek, mac_key, id }
    }

    /// Resolve the master key per [`MasterKeyConfig`] and build the provider.
    pub fn open(data_dir: &Path, cfg: &MasterKeyConfig) -> Result<(Self, String)> {
        let (master, source) = resolve_master_key(data_dir, cfg)?;
        Ok((Self::from_master(&master), source))
    }

    fn aead(&self) -> XChaCha20Poly1305 {
        XChaCha20Poly1305::new_from_slice(&self.kek[..]).expect("32-byte key")
    }
}

impl KeyProvider for LocalKeyProvider {
    fn wrap(&self, dek: &[u8; 32], aad: &[u8]) -> Result<Vec<u8>> {
        let mut nonce = [0u8; 24];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let ct = self
            .aead()
            .encrypt(XNonce::from_slice(&nonce), Payload { msg: dek, aad })
            .map_err(|_| CryptoError::UnwrapFailed)?;
        let mut out = Vec::with_capacity(1 + 24 + ct.len());
        out.push(KEY_FORMAT_VERSION);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    fn unwrap(&self, wrapped: &[u8], aad: &[u8]) -> Result<Zeroizing<[u8; 32]>> {
        if wrapped.len() < 1 + 24 + 16 {
            return Err(CryptoError::CorruptKeyFile("short wrapped key".into()));
        }
        if wrapped[0] != KEY_FORMAT_VERSION {
            return Err(CryptoError::CorruptKeyFile(format!(
                "unsupported wrapped-key version {}",
                wrapped[0]
            )));
        }
        let pt = self
            .aead()
            .decrypt(
                XNonce::from_slice(&wrapped[1..25]),
                Payload {
                    msg: &wrapped[25..],
                    aad,
                },
            )
            .map_err(|_| CryptoError::UnwrapFailed)?;
        if pt.len() != 32 {
            return Err(CryptoError::CorruptKeyFile("bad DEK length".into()));
        }
        let mut dek = Zeroizing::new([0u8; 32]);
        dek.copy_from_slice(&pt);
        Ok(dek)
    }

    fn provider_id(&self) -> &str {
        &self.id
    }

    fn wrap_suite(&self) -> u16 {
        WRAP_SUITE_LOCAL_XCHACHA20
    }

    fn manifest_mac(&self, data: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&self.mac_key, data).as_bytes()
    }
}

// ───────────────────────────── Vault Transit ─────────────────────────────

/// Wrap-suite id: DEK wrapped by HashiCorp Vault Transit.
pub const WRAP_SUITE_VAULT_TRANSIT: u16 = 2;
const VAULT_MANIFEST_MAC_ENV: &str = "LIVEN_MANIFEST_MAC_KEY";
const VAULT_MANIFEST_MAC_FILE_ENV: &str = "LIVEN_MANIFEST_MAC_KEY_FILE";

/// Runtime configuration for the Vault Transit provider.
#[derive(Debug, Clone)]
pub struct VaultConfig {
    /// `http://127.0.0.1:8200`, `http://localhost:8200`, `http://[::1]:8200`
    /// or `unix:///path/to/vault-agent.sock`.
    pub address: String,
    pub token: Option<String>,
    /// Vault Agent sink file; re-read when a request returns 401/403.
    pub token_file: Option<PathBuf>,
    pub namespace: Option<String>,
    /// Transit mount, default `transit`.
    pub mount: String,
    pub key_name: String,
    pub manifest_mac_key_path: Option<PathBuf>,
    pub allow_manifest_mac_key_in_data_dir: bool,
}

impl Default for VaultConfig {
    fn default() -> Self {
        Self {
            address: "http://127.0.0.1:8200".to_string(),
            token: None,
            token_file: None,
            namespace: None,
            mount: "transit".to_string(),
            key_name: "liven-dek".to_string(),
            manifest_mac_key_path: None,
            allow_manifest_mac_key_in_data_dir: false,
        }
    }
}

/// Minimal Vault Transit surface. Implemented by [`VaultHttpClient`] and by
/// embedders that supply their own transport.
pub trait VaultTransit: Send + Sync {
    /// Encrypt `plaintext` under the configured Transit key with `context`
    /// bound as AAD. Returns the Vault ciphertext string bytes.
    fn encrypt(&self, plaintext: &[u8], context: &[u8]) -> Result<Vec<u8>>;
    /// Decrypt a Vault ciphertext previously returned by [`Self::encrypt`].
    fn decrypt(&self, ciphertext: &[u8], context: &[u8]) -> Result<Vec<u8>>;
    /// Stable identifier of (mount, key, namespace).
    fn provider_id(&self) -> String;
}

/// [`KeyProvider`] backed by Vault Transit. The manifest MAC uses a separate
/// local key so registry authentication does not require a network call.
pub struct VaultKeyProvider {
    transit: Arc<dyn VaultTransit>,
    mac_key: Zeroizing<[u8; 32]>,
    id: String,
}

impl VaultKeyProvider {
    pub fn new(transit: Arc<dyn VaultTransit>, mac_key: [u8; 32]) -> Self {
        let id = transit.provider_id();
        Self {
            transit,
            mac_key: Zeroizing::new(mac_key),
            id,
        }
    }
}

impl KeyProvider for VaultKeyProvider {
    fn wrap(&self, dek: &[u8; 32], aad: &[u8]) -> Result<Vec<u8>> {
        self.transit.encrypt(dek, aad)
    }

    fn unwrap(&self, wrapped: &[u8], aad: &[u8]) -> Result<Zeroizing<[u8; 32]>> {
        let pt = self.transit.decrypt(wrapped, aad)?;
        if pt.len() != 32 {
            return Err(CryptoError::CorruptKeyFile(
                "Vault returned a non-32-byte DEK".into(),
            ));
        }
        let mut dek = Zeroizing::new([0u8; 32]);
        dek.copy_from_slice(&pt);
        Ok(dek)
    }

    fn provider_id(&self) -> &str {
        &self.id
    }

    fn wrap_suite(&self) -> u16 {
        WRAP_SUITE_VAULT_TRANSIT
    }

    fn manifest_mac(&self, data: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&self.mac_key, data).as_bytes()
    }
}

enum VaultEndpoint {
    Tcp {
        host: String,
        addr: String,
    },
    #[cfg(unix)]
    Unix(PathBuf),
}

/// Built-in Vault Transit client. Supports **loopback http only** and Unix
/// sockets (Vault Agent); TLS is deliberately out of scope for this build.
pub struct VaultHttpClient {
    endpoint: VaultEndpoint,
    mount: String,
    key_name: String,
    namespace: Option<String>,
    token: Mutex<Option<String>>,
    token_file: Option<PathBuf>,
    id: String,
}

fn parse_vault_address(address: &str) -> Result<(VaultEndpoint, String)> {
    let address = address.trim();
    if let Some(rest) = address.strip_prefix("http://") {
        let authority = rest.split('/').next().unwrap_or(rest);
        let (host_raw, port) = if let Some(stripped) = authority.strip_prefix('[') {
            let end = stripped
                .find(']')
                .ok_or_else(|| CryptoError::Vault(format!("bad IPv6 address '{authority}'")))?;
            let host = &stripped[..end];
            let port = stripped[end + 1..]
                .strip_prefix(':')
                .unwrap_or("8200")
                .to_string();
            (host.to_string(), port)
        } else if let Some((host, port)) = authority.rsplit_once(':') {
            (host.to_string(), port.to_string())
        } else {
            (authority.to_string(), "8200".to_string())
        };
        let loopback = host_raw == "localhost" || host_raw == "127.0.0.1" || host_raw == "::1";
        if !loopback {
            return Err(CryptoError::NonLoopbackVault(address.to_string()));
        }
        let addr = if host_raw.contains(':') {
            format!("[{host_raw}]:{port}")
        } else {
            format!("{host_raw}:{port}")
        };
        Ok((
            VaultEndpoint::Tcp {
                host: authority.to_string(),
                addr,
            },
            authority.to_string(),
        ))
    } else if let Some(path) = address.strip_prefix("unix://") {
        #[cfg(unix)]
        {
            Ok((VaultEndpoint::Unix(PathBuf::from(path)), "unix".to_string()))
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Err(CryptoError::Vault(
                "unix:// Vault addresses are not supported on this platform".into(),
            ))
        }
    } else {
        Err(CryptoError::NonLoopbackVault(address.to_string()))
    }
}

fn vault_provider_id(mount: &str, key: &str, namespace: Option<&str>) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"liven/vault-provider/v1\0");
    h.update(mount.as_bytes());
    h.update(b"\0");
    h.update(key.as_bytes());
    h.update(b"\0");
    h.update(namespace.unwrap_or("").as_bytes());
    format!("vault:{}", hex(&h.finalize().as_bytes()[..16]))
}

impl VaultHttpClient {
    pub fn new(cfg: &VaultConfig) -> Result<Self> {
        let (endpoint, _) = parse_vault_address(&cfg.address)?;
        let mount = if cfg.mount.trim().is_empty() {
            "transit".to_string()
        } else {
            cfg.mount.trim().to_string()
        };
        if cfg.key_name.trim().is_empty() {
            return Err(CryptoError::Vault("Vault key_name is empty".into()));
        }
        let id = vault_provider_id(&mount, cfg.key_name.trim(), cfg.namespace.as_deref());
        Ok(Self {
            endpoint,
            mount,
            key_name: cfg.key_name.trim().to_string(),
            namespace: cfg.namespace.clone(),
            token: Mutex::new(cfg.token.clone().filter(|t| !t.trim().is_empty())),
            token_file: cfg.token_file.clone(),
            id,
        })
    }

    fn read_token(&self) -> Result<String> {
        if let Some(token) = self.token.lock().unwrap().as_ref() {
            return Ok(token.clone());
        }
        let token = std::env::var("VAULT_TOKEN")
            .ok()
            .or_else(|| {
                self.token_file
                    .as_ref()
                    .and_then(|p| fs::read_to_string(p).ok())
            })
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                CryptoError::VaultAuth(
                    "no Vault token (VAULT_TOKEN or token_file); set one or configure a Vault Agent sink"
                        .into(),
                )
            })?;
        *self.token.lock().unwrap() = Some(token.clone());
        Ok(token)
    }

    fn invalidate_token(&self) {
        *self.token.lock().unwrap() = None;
    }

    fn send_method(&self, method: &str, path: &str, body: &[u8]) -> Result<(u16, Vec<u8>)> {
        let token = self.read_token()?;
        let mut req = Vec::with_capacity(256 + body.len());
        req.extend_from_slice(
            format!("{method} {path} HTTP/1.1\r\nHost: {}\r\n", self.host()).as_bytes(),
        );
        req.extend_from_slice(format!("X-Vault-Token: {token}\r\n").as_bytes());
        if let Some(ns) = &self.namespace
            && !ns.is_empty()
        {
            req.extend_from_slice(format!("X-Vault-Namespace: {ns}\r\n").as_bytes());
        }
        req.extend_from_slice(b"Content-Type: application/json\r\n");
        req.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
        req.extend_from_slice(b"Connection: close\r\n\r\n");
        req.extend_from_slice(body);
        self.exchange(&req)
    }

    fn host(&self) -> &str {
        match &self.endpoint {
            VaultEndpoint::Tcp { host, .. } => host,
            #[cfg(unix)]
            VaultEndpoint::Unix(_) => "localhost",
        }
    }

    fn exchange(&self, req: &[u8]) -> Result<(u16, Vec<u8>)> {
        let mut response = Vec::new();
        match &self.endpoint {
            VaultEndpoint::Tcp { addr, .. } => {
                let mut stream = std::net::TcpStream::connect(addr)
                    .map_err(|e| CryptoError::Vault(format!("connect {addr}: {e}")))?;
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
                let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(10)));
                stream.write_all(req)?;
                std::io::Read::read_to_end(&mut stream, &mut response)?;
            }
            #[cfg(unix)]
            VaultEndpoint::Unix(path) => {
                let mut stream = std::os::unix::net::UnixStream::connect(path)
                    .map_err(|e| CryptoError::Vault(format!("connect {}: {e}", path.display())))?;
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
                let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(10)));
                stream.write_all(req)?;
                std::io::Read::read_to_end(&mut stream, &mut response)?;
            }
        }
        parse_http_response(&response)
    }

    fn request(&self, path: &str, body: &[u8]) -> Result<Vec<u8>> {
        self.request_method("POST", path, body)
    }

    fn request_method(&self, method: &str, path: &str, body: &[u8]) -> Result<Vec<u8>> {
        let (status, response) = self.send_method(method, path, body)?;
        let (status, response) = if matches!(status, 401 | 403) {
            // Vault Agent rotates the sink file; re-read it once.
            self.invalidate_token();
            self.send_method(method, path, body)?
        } else {
            (status, response)
        };
        if status != 200 {
            return Err(CryptoError::Vault(format!(
                "HTTP {status}: {}",
                String::from_utf8_lossy(&response)
            )));
        }
        Ok(response)
    }

    /// Sign `input` with a Transit key of type `ed25519`. The key is selected by
    /// the `VaultConfig::key_name` this client was built with.
    pub fn transit_sign(&self, input: &[u8]) -> Result<Vec<u8>> {
        let body = serde_json::json!({
            "input": base64::engine::general_purpose::STANDARD.encode(input),
        });
        let path = format!("/v1/{}/sign/{}", self.mount, self.key_name);
        let response = self.request(&path, body.to_string().as_bytes())?;
        let value: serde_json::Value = serde_json::from_slice(&response)
            .map_err(|e| CryptoError::Vault(format!("bad sign response: {e}")))?;
        value["data"]["signature"]
            .as_str()
            .map(|s| s.as_bytes().to_vec())
            .ok_or_else(|| CryptoError::Vault("sign response has no signature".into()))
    }

    /// Verify a Transit signature for `input` with the same key.
    pub fn transit_verify(&self, input: &[u8], signature: &[u8]) -> Result<bool> {
        let signature = std::str::from_utf8(signature)
            .map_err(|_| CryptoError::Vault("signature is not UTF-8".into()))?;
        let body = serde_json::json!({
            "input": base64::engine::general_purpose::STANDARD.encode(input),
            "signature": signature,
        });
        let path = format!("/v1/{}/verify/{}", self.mount, self.key_name);
        let response = self.request(&path, body.to_string().as_bytes())?;
        let value: serde_json::Value = serde_json::from_slice(&response)
            .map_err(|e| CryptoError::Vault(format!("bad verify response: {e}")))?;
        value["data"]["valid"]
            .as_bool()
            .ok_or_else(|| CryptoError::Vault("verify response has no valid field".into()))
    }

    /// Fetch the raw Ed25519 public key of Transit key version `version`
    /// (`GET /v1/<mount>/keys/<name>`), so signatures can be verified offline.
    pub fn transit_public_key(&self, version: u32) -> Result<[u8; 32]> {
        let path = format!("/v1/{}/keys/{}", self.mount, self.key_name);
        let response = self.request_method("GET", &path, b"")?;
        let value: serde_json::Value = serde_json::from_slice(&response)
            .map_err(|e| CryptoError::Vault(format!("bad key response: {e}")))?;
        let b64 = value["data"]["keys"][version.to_string()]["public_key"]
            .as_str()
            .ok_or_else(|| {
                CryptoError::Vault(format!(
                    "Transit key {} has no public key for version {version} \
                     (is it an ed25519 key?)",
                    self.key_name
                ))
            })?;
        let raw = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| CryptoError::Vault(format!("public key base64: {e}")))?;
        raw.try_into()
            .map_err(|_| CryptoError::Vault("Transit public key is not 32 bytes".into()))
    }

    /// Stable id for this signing key (mount + key + namespace).
    pub fn signing_id(&self) -> String {
        format!("{}:{}", self.id, self.key_name)
    }
}

fn parse_http_response(buf: &[u8]) -> Result<(u16, Vec<u8>)> {
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| CryptoError::Vault("malformed HTTP response".into()))?;
    let head = &buf[..split];
    let raw_body = &buf[split + 4..];
    let chunked = String::from_utf8_lossy(head)
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let body = if chunked {
        decode_chunked(raw_body)?
    } else {
        raw_body.to_vec()
    };
    let status_line = head
        .split(|&b| b == b'\n')
        .next()
        .and_then(|l| std::str::from_utf8(l).ok())
        .ok_or_else(|| CryptoError::Vault("malformed HTTP status line".into()))?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| CryptoError::Vault(format!("malformed HTTP status '{status_line}'")))?;
    Ok((status, body))
}

fn decode_chunked(mut data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| CryptoError::Vault("truncated chunk header".into()))?;
        let size_str = std::str::from_utf8(&data[..line_end])
            .map_err(|_| CryptoError::Vault("non-UTF-8 chunk size".into()))?;
        let size = usize::from_str_radix(size_str.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| CryptoError::Vault(format!("bad chunk size '{size_str}'")))?;
        data = &data[line_end + 2..];
        if size == 0 {
            break;
        }
        if data.len() < size + 2 {
            return Err(CryptoError::Vault("truncated chunk body".into()));
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..];
    }
    Ok(out)
}

impl VaultTransit for VaultHttpClient {
    fn encrypt(&self, plaintext: &[u8], context: &[u8]) -> Result<Vec<u8>> {
        let body = serde_json::json!({
            "plaintext": base64::engine::general_purpose::STANDARD.encode(plaintext),
            "context": base64::engine::general_purpose::STANDARD.encode(context),
        });
        let path = format!("/v1/{}/encrypt/{}", self.mount, self.key_name);
        let response = self.request(&path, body.to_string().as_bytes())?;
        let value: serde_json::Value = serde_json::from_slice(&response)
            .map_err(|e| CryptoError::Vault(format!("bad encrypt response: {e}")))?;
        value["data"]["ciphertext"]
            .as_str()
            .map(|s| s.as_bytes().to_vec())
            .ok_or_else(|| CryptoError::Vault("encrypt response has no ciphertext".into()))
    }

    fn decrypt(&self, ciphertext: &[u8], context: &[u8]) -> Result<Vec<u8>> {
        let ciphertext = std::str::from_utf8(ciphertext)
            .map_err(|_| CryptoError::Vault("ciphertext is not UTF-8".into()))?;
        let body = serde_json::json!({
            "ciphertext": ciphertext,
            "context": base64::engine::general_purpose::STANDARD.encode(context),
        });
        let path = format!("/v1/{}/decrypt/{}", self.mount, self.key_name);
        let response = self.request(&path, body.to_string().as_bytes())?;
        let value: serde_json::Value = serde_json::from_slice(&response)
            .map_err(|e| CryptoError::Vault(format!("bad decrypt response: {e}")))?;
        let plaintext = value["data"]["plaintext"]
            .as_str()
            .ok_or_else(|| CryptoError::Vault("decrypt response has no plaintext".into()))?;
        base64::engine::general_purpose::STANDARD
            .decode(plaintext)
            .map_err(|e| CryptoError::Vault(format!("bad plaintext base64: {e}")))
    }

    fn provider_id(&self) -> String {
        self.id.clone()
    }
}

/// Default manifest-MAC key location (outside the data directory).
pub fn default_manifest_mac_key_path() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(xdg).join("liven").join("manifest-mac.key")
    } else if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home)
            .join(".config")
            .join("liven")
            .join("manifest-mac.key")
    } else {
        PathBuf::from("liven-manifest-mac.key")
    }
}

fn master_key_bytes(key: &MasterKey) -> Zeroizing<[u8; 32]> {
    let mut out = Zeroizing::new([0u8; 32]);
    out.copy_from_slice(key.as_bytes());
    out
}

fn manifest_mac_path(_data_dir: &Path, configured: Option<&Path>) -> PathBuf {
    configured.map(Path::to_path_buf).unwrap_or_else(|| {
        std::env::var_os(VAULT_MANIFEST_MAC_FILE_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(default_manifest_mac_key_path)
    })
}

/// Resolve the local manifest-MAC key. It is never generated when a registry
/// already exists: an operator must run `liven keys init --vault`.
pub fn resolve_manifest_mac_key(
    data_dir: &Path,
    configured: Option<&Path>,
    allow_in_data_dir: bool,
) -> Result<Zeroizing<[u8; 32]>> {
    if let Ok(value) = std::env::var(VAULT_MANIFEST_MAC_ENV)
        && !value.trim().is_empty()
    {
        let key = MasterKey::from_base64(&value)?;
        return Ok(master_key_bytes(&key));
    }
    let path = manifest_mac_path(data_dir, configured);
    if key_inside_data_dir(&path, data_dir) && !allow_in_data_dir {
        return Err(CryptoError::ManifestMacKeyMissing {
            path: path.display().to_string(),
        });
    }
    if path.exists() {
        let key = MasterKey::from_file(&path)?;
        return Ok(master_key_bytes(&key));
    }
    if data_dir.join("keys").join("manifest.log").exists() {
        return Err(CryptoError::ManifestMacKeyMissing {
            path: path.display().to_string(),
        });
    }
    let key = MasterKey::generate();
    match key.save(&path) {
        Ok(()) => Ok(master_key_bytes(&key)),
        // Lost a creation race: load the key the other process wrote.
        Err(e) if is_already_exists(&e) => Ok(master_key_bytes(&MasterKey::from_file(&path)?)),
        Err(e) => Err(e),
    }
}

/// Create a manifest-MAC key explicitly (`liven keys init --vault`).
pub fn init_manifest_mac_key(
    data_dir: &Path,
    configured: Option<&Path>,
    allow_in_data_dir: bool,
) -> Result<PathBuf> {
    let path = manifest_mac_path(data_dir, configured);
    if key_inside_data_dir(&path, data_dir) && !allow_in_data_dir {
        return Err(CryptoError::ManifestMacKeyMissing {
            path: path.display().to_string(),
        });
    }
    if path.exists() {
        return Err(CryptoError::InvalidMasterKey(format!(
            "refusing to overwrite an existing manifest MAC key at {}",
            path.display()
        )));
    }
    MasterKey::generate().save(&path)?;
    Ok(path)
}

// ───────────────────────────── key registry ─────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyStatus {
    Active,
    ShredIntent,
    Shredded,
}

/// One registry entry (a per-tenant DEK).
#[derive(Debug, Clone)]
pub struct KeyEntry {
    pub index: u32,
    pub tenant: String,
    pub wrap_suite: u16,
    pub provider_id: String,
    pub created_ms: i64,
    pub status: KeyStatus,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum ManifestEvent {
    Create {
        index: u32,
        tenant: String,
        wrap_suite: u16,
        provider_id: String,
        created_ms: i64,
    },
    ShredIntent {
        index: u32,
        tenant: String,
        at_ms: i64,
    },
    Shredded {
        index: u32,
        tenant: String,
        at_ms: i64,
    },
    /// The tenant's key is gone; its frames must still be physically purged
    /// from segments. Cleared by `PurgeComplete`.
    PurgePending {
        tenant: String,
        at_ms: i64,
    },
    PurgeComplete {
        tenant: String,
        at_ms: i64,
    },
}

struct RegistryState {
    entries: Vec<KeyEntry>,
    next_index: u32,
    pending_purges: HashSet<String>,
}

/// Authoritative registry of wrapped per-tenant DEKs.
///
/// Layout: `keys/manifest.log` (JSON lines, append + fsync) and
/// `keys/<index>.key` (self-describing wrapped DEK). Crash ordering is
/// part of the contract:
///
/// * **Create**: write+fsync the key file, then append the manifest `Create`.
/// * **Shred**: append `ShredIntent`, delete the key file, fsync the dir, then
///   append `Shredded`. A crash mid-shred leaves an intent that [`Self::open`]
///   finishes idempotently.
pub struct KeyRegistry {
    keys_dir: PathBuf,
    manifest_path: PathBuf,
    provider: Arc<dyn KeyProvider>,
    state: Mutex<RegistryState>,
}

impl std::fmt::Debug for KeyRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let entries = self
            .state
            .lock()
            .map(|s| s.entries.len())
            .unwrap_or_default();
        f.debug_struct("KeyRegistry")
            .field("entries", &entries)
            .finish()
    }
}

impl KeyRegistry {
    /// Open the registry. `key_source` is the master-key path/source, used only
    /// to make a fingerprint-mismatch error actionable.
    pub fn open(data_dir: &Path, provider: Arc<dyn KeyProvider>, key_source: &str) -> Result<Self> {
        let keys_dir = data_dir.join("keys");
        create_private_dir(&keys_dir)?;
        sync_dir(data_dir)?;
        // Finish (or discard) an interrupted master-key rotation first.
        recover_rotation(&keys_dir)?;
        let manifest_path = keys_dir.join("manifest.log");

        let events = read_manifest(&manifest_path, provider.as_ref(), key_source)?;
        let mut state = RegistryState {
            entries: Vec::new(),
            next_index: 1,
            pending_purges: HashSet::new(),
        };
        let mut unpurged_shreds: HashSet<String> = HashSet::new();
        for ev in events {
            match ev {
                ManifestEvent::Create {
                    index,
                    tenant,
                    wrap_suite,
                    provider_id,
                    created_ms,
                } => {
                    state.entries.push(KeyEntry {
                        index,
                        tenant,
                        wrap_suite,
                        provider_id,
                        created_ms,
                        status: KeyStatus::Active,
                    });
                    state.next_index = state.next_index.max(index + 1);
                }
                ManifestEvent::ShredIntent { index, tenant, .. } => {
                    if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                        e.status = KeyStatus::ShredIntent;
                    }
                    unpurged_shreds.insert(tenant);
                }
                ManifestEvent::Shredded { index, tenant, .. } => {
                    if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                        e.status = KeyStatus::Shredded;
                    }
                    unpurged_shreds.insert(tenant);
                }
                ManifestEvent::PurgePending { tenant, .. } => {
                    state.pending_purges.insert(tenant);
                }
                ManifestEvent::PurgeComplete { tenant, .. } => {
                    state.pending_purges.remove(&tenant);
                    unpurged_shreds.remove(&tenant);
                }
            }
        }

        // The master key must match the registry. A mismatch means the wrong key
        // was supplied (or the key file was replaced): fail closed.
        let current = provider.provider_id().to_string();
        if let Some(expected) = state
            .entries
            .iter()
            .filter(|e| e.status != KeyStatus::Shredded)
            .map(|e| e.provider_id.clone())
            .find(|id| id != &current)
        {
            return Err(CryptoError::ProviderMismatch {
                expected,
                found: current,
                path: key_source.to_string(),
            });
        }

        let registry = Self {
            keys_dir,
            manifest_path,
            provider,
            state: Mutex::new(state),
        };

        // Finish any interrupted shreds (intent without done).
        registry.finish_pending_shreds()?;
        // A crash between key destruction and the PurgePending/complete events
        // must still resume physical frame purge once the tenant has no active
        // key left. Tenants recreated with a new active key are left alone.
        let to_purge: Vec<String> = unpurged_shreds
            .into_iter()
            .filter(|tenant| {
                let state = registry.state.lock().unwrap();
                !state.pending_purges.contains(tenant)
                    && !state
                        .entries
                        .iter()
                        .any(|e| e.tenant == *tenant && e.status == KeyStatus::Active)
            })
            .collect();
        for tenant in to_purge {
            let mut state = registry.state.lock().unwrap();
            registry.mark_purge_pending_locked(&mut state, &tenant, true)?;
        }
        Ok(registry)
    }

    fn key_path(&self, index: u32) -> PathBuf {
        self.keys_dir.join(format!("{index}.key"))
    }

    fn aad(index: u32, tenant: &str) -> Vec<u8> {
        let mut aad = Vec::with_capacity(16 + tenant.len());
        aad.extend_from_slice(b"liven/dek/v1");
        aad.extend_from_slice(&index.to_be_bytes());
        aad.extend_from_slice(tenant.as_bytes());
        aad
    }

    fn append_event(&self, event: &ManifestEvent) -> Result<()> {
        let json =
            serde_json::to_vec(event).map_err(|e| CryptoError::CorruptManifest(e.to_string()))?;
        let mac = self.provider.manifest_mac(&json);
        let mut opts = OpenOptions::new();
        opts.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&self.manifest_path)?;
        f.write_all(hex(&mac).as_bytes())?;
        f.write_all(b" ")?;
        f.write_all(&json)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        if let Some(parent) = self.manifest_path.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    }

    fn write_key_file(
        &self,
        index: u32,
        wrap_suite: u16,
        provider_id: &str,
        blob: &[u8],
    ) -> Result<()> {
        let mut out = Vec::with_capacity(12 + provider_id.len() + blob.len());
        out.extend_from_slice(KEY_FILE_MAGIC);
        out.push(KEY_FORMAT_VERSION);
        out.extend_from_slice(&wrap_suite.to_be_bytes());
        out.extend_from_slice(&(provider_id.len() as u16).to_be_bytes());
        out.extend_from_slice(provider_id.as_bytes());
        out.extend_from_slice(&(blob.len() as u32).to_be_bytes());
        out.extend_from_slice(blob);
        write_atomic_private(&self.key_path(index), &out)
    }

    fn read_key_file(&self, index: u32) -> Result<(u16, String, Vec<u8>)> {
        let raw = fs::read(self.key_path(index))?;
        decode_key_file(&raw)
    }

    /// Create (or return) a new DEK for `tenant`. Returns the key index.
    pub fn create_dek(&self, tenant: &str) -> Result<u32> {
        let mut state = self.state.lock().unwrap();
        self.create_locked(&mut state, tenant)
    }

    fn create_locked(&self, state: &mut RegistryState, tenant: &str) -> Result<u32> {
        let index = state.next_index;
        let mut dek = Zeroizing::new([0u8; 32]);
        rand::rngs::OsRng.fill_bytes(&mut dek[..]);
        let aad = Self::aad(index, tenant);
        let blob = self.provider.wrap(&dek, &aad)?;

        // 1) key file durable, 2) manifest durable, 3) use.
        self.write_key_file(
            index,
            self.provider.wrap_suite(),
            self.provider.provider_id(),
            &blob,
        )?;
        let created_ms = now_ms();
        self.append_event(&ManifestEvent::Create {
            index,
            tenant: tenant.to_string(),
            wrap_suite: self.provider.wrap_suite(),
            provider_id: self.provider.provider_id().to_string(),
            created_ms,
        })?;

        state.entries.push(KeyEntry {
            index,
            tenant: tenant.to_string(),
            wrap_suite: self.provider.wrap_suite(),
            provider_id: self.provider.provider_id().to_string(),
            created_ms,
            status: KeyStatus::Active,
        });
        state.next_index = index + 1;
        Ok(index)
    }

    /// Unwrap and return the DEK at `index`.
    pub fn dek(&self, index: u32) -> Result<Zeroizing<[u8; 32]>> {
        let state = self.state.lock().unwrap();
        let entry = state
            .entries
            .iter()
            .find(|e| e.index == index)
            .ok_or(CryptoError::UnknownKey(index))?
            .clone();
        if entry.status != KeyStatus::Active {
            return Err(CryptoError::KeyShredded(index));
        }
        drop(state);
        let (_suite, _provider, blob) = self.read_key_file(index)?;
        let aad = Self::aad(index, &entry.tenant);
        self.provider.unwrap(&blob, &aad)
    }

    /// The active DEK index for `tenant`, if any.
    pub fn active_for_tenant(&self, tenant: &str) -> Option<u32> {
        let state = self.state.lock().unwrap();
        state
            .entries
            .iter()
            .rev()
            .find(|e| e.tenant == tenant && e.status == KeyStatus::Active)
            .map(|e| e.index)
    }

    /// Return the active DEK for `tenant`, creating one if none exists.
    pub fn dek_for_tenant(&self, tenant: &str) -> Result<(u32, Zeroizing<[u8; 32]>)> {
        let index = {
            let mut state = self.state.lock().unwrap();
            match state
                .entries
                .iter()
                .rev()
                .find(|e| e.tenant == tenant && e.status == KeyStatus::Active)
                .map(|e| e.index)
            {
                Some(i) => i,
                None => self.create_locked(&mut state, tenant)?,
            }
        };
        Ok((index, self.dek(index)?))
    }

    /// Shred every DEK for `tenant`. Returns the affected indices.
    pub fn shred(&self, tenant: &str) -> Result<Vec<u32>> {
        let mut state = self.state.lock().unwrap();
        let indices: Vec<u32> = state
            .entries
            .iter()
            .filter(|e| e.tenant == tenant && e.status == KeyStatus::Active)
            .map(|e| e.index)
            .collect();
        self.shred_locked(&mut state, tenant, &indices)?;
        // The key is gone, so the data is already unreadable. Record that the
        // frames still need to be physically purged; `open` resumes this.
        self.mark_purge_pending_locked(&mut state, tenant, !indices.is_empty())?;
        Ok(indices)
    }

    /// Shred only the listed DEKs of `tenant` (used by restore to apply the
    /// backup shred ledger). An index that is unknown, belongs to another
    /// tenant or is already shredded is ignored. Returns the indices shredded
    /// now and whether `tenant` still has an active key afterwards. When it has
    /// none, the tenant's frames are marked for purge exactly as [`Self::shred`]
    /// does.
    pub fn shred_indices(&self, tenant: &str, indices: &[u32]) -> Result<(Vec<u32>, bool)> {
        let mut state = self.state.lock().unwrap();
        let targets: Vec<u32> = state
            .entries
            .iter()
            .filter(|e| {
                e.tenant == tenant && e.status == KeyStatus::Active && indices.contains(&e.index)
            })
            .map(|e| e.index)
            .collect();
        self.shred_locked(&mut state, tenant, &targets)?;
        let still_active = state
            .entries
            .iter()
            .any(|e| e.tenant == tenant && e.status == KeyStatus::Active);
        self.mark_purge_pending_locked(&mut state, tenant, !targets.is_empty() && !still_active)?;
        Ok((targets, still_active))
    }

    /// Create a new data key for `tenant` and make it the active one for new
    /// writes. Older keys stay readable (and are shredded with the tenant).
    /// Fails if the tenant has no key yet. Returns the new key index.
    pub fn rotate_tenant(&self, tenant: &str) -> Result<u32> {
        let mut state = self.state.lock().unwrap();
        if !state
            .entries
            .iter()
            .any(|e| e.tenant == tenant && e.status == KeyStatus::Active)
        {
            return Err(CryptoError::UnknownTenant(tenant.to_string()));
        }
        self.create_locked(&mut state, tenant)
    }

    /// Every `(tenant, index)` whose key is destroyed or being destroyed.
    pub fn shredded_keys(&self) -> Vec<(String, u32)> {
        let mut out: Vec<(String, u32)> = self
            .state
            .lock()
            .unwrap()
            .entries
            .iter()
            .filter(|e| e.status != KeyStatus::Active)
            .map(|e| (e.tenant.clone(), e.index))
            .collect();
        out.sort();
        out
    }

    fn shred_locked(&self, state: &mut RegistryState, tenant: &str, indices: &[u32]) -> Result<()> {
        for &index in indices {
            let at_ms = now_ms();
            // 1) intent durable, 2) delete key, 3) done durable.
            self.append_event(&ManifestEvent::ShredIntent {
                index,
                tenant: tenant.to_string(),
                at_ms,
            })?;
            // The intent is durable: never let this generation look Active
            // if a later step in this shred fails before the process exits.
            if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                e.status = KeyStatus::ShredIntent;
            }
            let path = self.key_path(index);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            sync_dir(&self.keys_dir)?;
            self.append_event(&ManifestEvent::Shredded {
                index,
                tenant: tenant.to_string(),
                at_ms,
            })?;
            if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                e.status = KeyStatus::Shredded;
            }
        }
        Ok(())
    }

    fn mark_purge_pending_locked(
        &self,
        state: &mut RegistryState,
        tenant: &str,
        needed: bool,
    ) -> Result<()> {
        if needed && !state.pending_purges.contains(tenant) {
            self.append_event(&ManifestEvent::PurgePending {
                tenant: tenant.to_string(),
                at_ms: now_ms(),
            })?;
            state.pending_purges.insert(tenant.to_string());
        }
        Ok(())
    }

    /// Tenants whose key is destroyed but whose frames may still be on disk.
    pub fn pending_purges(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .state
            .lock()
            .unwrap()
            .pending_purges
            .iter()
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// Mark a tenant's on-disk purge as complete.
    pub fn mark_purge_complete(&self, tenant: &str) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if !state.pending_purges.contains(tenant) {
            return Ok(());
        }
        self.append_event(&ManifestEvent::PurgeComplete {
            tenant: tenant.to_string(),
            at_ms: now_ms(),
        })?;
        state.pending_purges.remove(tenant);
        Ok(())
    }

    /// All entries (a snapshot).
    pub fn entries(&self) -> Vec<KeyEntry> {
        self.state.lock().unwrap().entries.clone()
    }

    /// Status of a key index (`None` if unknown).
    pub fn status(&self, index: u32) -> Option<KeyStatus> {
        self.state
            .lock()
            .unwrap()
            .entries
            .iter()
            .find(|e| e.index == index)
            .map(|e| e.status)
    }

    fn finish_pending_shreds(&self) -> Result<()> {
        let pending: Vec<(u32, String)> = {
            let state = self.state.lock().unwrap();
            state
                .entries
                .iter()
                .filter(|e| e.status == KeyStatus::ShredIntent)
                .map(|e| (e.index, e.tenant.clone()))
                .collect()
        };
        if pending.is_empty() {
            return Ok(());
        }
        let mut state = self.state.lock().unwrap();
        for (index, tenant) in pending {
            let path = self.key_path(index);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            sync_dir(&self.keys_dir)?;
            self.append_event(&ManifestEvent::Shredded {
                index,
                tenant,
                at_ms: now_ms(),
            })?;
            if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                e.status = KeyStatus::Shredded;
            }
        }
        Ok(())
    }
}

/// Open the crypto stack: resolve the master key, build the local provider, open
/// the key registry, and log the source + fingerprint. This is the entry point
/// the write/read path uses in increment 2.
///
/// A key registry/data directory must have a single owning `OpenedCrypto`
/// instance per process/store, shared through `Arc<dyn Cipher>` (for example by
/// `StorageEngine`). `StorageEngine` holds the exclusive data-directory lock,
/// and each `OpenedCrypto` keeps its own DEK cache and revocation state;
/// independent `OpenedCrypto` instances opened concurrently against the same
/// registry are not supported and do not share crypto-shredding invalidation.
pub struct OpenedCrypto {
    pub provider: Arc<dyn KeyProvider>,
    pub registry: KeyRegistry,
    /// Master-key source (path, `env:LIVEN_MASTER_KEY`, or `… (generated)`).
    pub source: String,
    /// KEK fingerprint (also the manifest `provider_id`).
    pub fingerprint: String,
    /// Unwrapped DEKs and their keyed AEAD instances, by key index, plus the
    /// tenant -> active key index cache and shredded-key revocations. One lock
    /// makes cache eviction and repopulation atomic with respect to shredding.
    cache: Mutex<KeyCache>,
    /// Per-frame nonce CSPRNG.
    rng: Mutex<NonceRng>,
}

/// Open the crypto stack for `data_dir`. A data directory should be owned by a
/// single `OpenedCrypto` instance (shared via `Arc`); see [`OpenedCrypto`].
pub fn open(data_dir: &Path, cfg: &MasterKeyConfig) -> Result<OpenedCrypto> {
    let (master, source) = resolve_master_key(data_dir, cfg)?;
    let provider: Arc<dyn KeyProvider> = Arc::new(LocalKeyProvider::from_master(&master));
    open_with_provider(data_dir, provider, source)
}

/// Open with an arbitrary [`KeyProvider`] (local, Vault, or an embedder's).
/// The returned instance is the single owner of this registry's cache and
/// revocation state; see [`OpenedCrypto`].
pub fn open_with_provider(
    data_dir: &Path,
    provider: Arc<dyn KeyProvider>,
    source: String,
) -> Result<OpenedCrypto> {
    let fingerprint = provider.provider_id().to_string();
    let registry = KeyRegistry::open(data_dir, provider.clone(), &source)?;
    tracing::debug!(
        key_source = %source,
        key_fingerprint = %fingerprint,
        "at-rest encryption key source resolved"
    );
    Ok(OpenedCrypto {
        provider,
        registry,
        source,
        fingerprint,
        cache: Mutex::new(KeyCache::default()),
        rng: Mutex::new(NonceRng::new()),
    })
}

/// Open the key stack with HashiCorp Vault Transit as the KEK provider. A local
/// manifest-MAC key is still required (see [`resolve_manifest_mac_key`]).
/// The returned instance is the single owner of this registry's cache and
/// revocation state; see [`OpenedCrypto`].
pub fn open_vault(data_dir: &Path, cfg: &VaultConfig) -> Result<OpenedCrypto> {
    let transit: Arc<dyn VaultTransit> = Arc::new(VaultHttpClient::new(cfg)?);
    let mac_key = resolve_manifest_mac_key(
        data_dir,
        cfg.manifest_mac_key_path.as_deref(),
        cfg.allow_manifest_mac_key_in_data_dir,
    )?;
    let provider: Arc<dyn KeyProvider> = Arc::new(VaultKeyProvider::new(transit, *mac_key));
    open_with_provider(data_dir, provider, format!("vault:{}", cfg.address))
}

/// A DEK plus the AEAD instance keyed by it. Keeping the keyed cipher avoids
/// re-running the XChaCha20 key schedule on every frame.
struct CachedKey {
    #[allow(dead_code)]
    dek: Zeroizing<[u8; 32]>,
    cipher: XChaCha20Poly1305,
}

#[derive(Default)]
struct KeyCache {
    by_index: HashMap<u32, Arc<CachedKey>>,
    tenant_key: HashMap<String, u32>,
    /// Key indices destroyed in this process; prevents an in-flight lookup
    /// from re-inserting key material after cache invalidation.
    revoked: HashSet<u32>,
    /// Incremented on every tenant cache eviction/rotation so a racing
    /// lookup does not publish a stale tenant -> key mapping.
    epoch: u64,
}

impl CachedKey {
    fn new(dek: Zeroizing<[u8; 32]>) -> Result<Self> {
        let cipher = XChaCha20Poly1305::new_from_slice(&dek[..])
            .map_err(|_| CryptoError::InvalidMasterKey("bad DEK length".to_string()))?;
        Ok(Self { dek, cipher })
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static CRYPTO_LOOKUP_TEST_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

/// Test-only hook invoked after key material is loaded but before it is
/// published into the DEK cache, allowing a deterministic shred race test.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_crypto_lookup_test_hook<F>(hook: F)
where
    F: FnOnce() + 'static,
{
    CRYPTO_LOOKUP_TEST_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[inline]
fn run_crypto_lookup_test_hook() {
    #[cfg(feature = "test-hooks")]
    {
        let hook = CRYPTO_LOOKUP_TEST_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl OpenedCrypto {
    fn dek_by_index(&self, index: u32) -> Result<Arc<CachedKey>> {
        {
            let cache = self.cache.lock().unwrap();
            if let Some(d) = cache.by_index.get(&index) {
                return Ok(d.clone());
            }
            if cache.revoked.contains(&index) {
                return Err(CryptoError::KeyShredded(index));
            }
        }
        let dek = self.registry.dek(index)?;
        let cached = Arc::new(CachedKey::new(dek)?);
        run_crypto_lookup_test_hook();
        let mut cache = self.cache.lock().unwrap();
        if cache.revoked.contains(&index) {
            return Err(CryptoError::KeyShredded(index));
        }
        if let Some(existing) = cache.by_index.get(&index) {
            return Ok(existing.clone());
        }
        cache.by_index.insert(index, cached.clone());
        Ok(cached)
    }

    fn dek_for_tenant(&self, tenant: &str) -> Result<(u32, Arc<CachedKey>)> {
        let start_epoch = {
            let cache = self.cache.lock().unwrap();
            if let Some(index) = cache.tenant_key.get(tenant).copied() {
                if let Some(dek) = cache.by_index.get(&index) {
                    return Ok((index, dek.clone()));
                }
                if cache.revoked.contains(&index) {
                    return Err(CryptoError::KeyShredded(index));
                }
            }
            cache.epoch
        };
        let (index, dek) = self.registry.dek_for_tenant(tenant)?;
        let cached = Arc::new(CachedKey::new(dek)?);
        run_crypto_lookup_test_hook();
        let mut cache = self.cache.lock().unwrap();
        if cache.revoked.contains(&index) {
            return Err(CryptoError::KeyShredded(index));
        }
        cache.by_index.insert(index, cached.clone());
        if cache.epoch == start_epoch {
            cache.tenant_key.insert(tenant.to_string(), index);
        }
        Ok((index, cached))
    }

    fn next_nonce(&self) -> [u8; 24] {
        self.rng.lock().unwrap().next()
    }

    fn evict_tenant_cache(&self, tenant: &str) {
        let indices: Vec<u32> = self
            .registry
            .entries()
            .into_iter()
            .filter(|entry| entry.tenant == tenant)
            .map(|entry| entry.index)
            .collect();
        let mut cache = self.cache.lock().unwrap();
        for index in indices {
            cache.by_index.remove(&index);
        }
        cache.tenant_key.remove(tenant);
        cache.epoch = cache.epoch.wrapping_add(1);
    }

    /// Drop every cached DEK for a tenant and revoke its destroyed key
    /// indices. Also clears the tenant -> active-key mapping.
    pub fn forget_tenant(&self, tenant: &str) {
        let entries = self.registry.entries();
        let indices: Vec<u32> = entries
            .iter()
            .filter(|entry| entry.tenant == tenant)
            .map(|entry| entry.index)
            .collect();
        let revoked: Vec<u32> = entries
            .iter()
            .filter(|entry| entry.tenant == tenant && entry.status != KeyStatus::Active)
            .map(|entry| entry.index)
            .collect();
        let mut cache = self.cache.lock().unwrap();
        for index in indices {
            cache.by_index.remove(&index);
        }
        for index in revoked {
            cache.revoked.insert(index);
        }
        cache.tenant_key.remove(tenant);
        cache.epoch = cache.epoch.wrapping_add(1);
    }
}

fn data_aad(aad: &AadContext<'_>, suite: u8, key_index: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(22 + 5 + aad.metadata.len());
    out.extend_from_slice(&aad.header_bytes());
    out.push(suite);
    out.extend_from_slice(&key_index.to_be_bytes());
    out.extend_from_slice(aad.metadata);
    out
}

impl crate::cipher::sealed::Sealed for OpenedCrypto {}

impl Cipher for OpenedCrypto {
    fn encrypt(
        &self,
        tenant: &str,
        aad: &AadContext<'_>,
        plaintext: &[u8],
    ) -> crate::error::Result<Vec<u8>> {
        let (index, dek) = self
            .dek_for_tenant(tenant)
            .map_err(|e| LivenError::Encryption(e.to_string()))?;
        let suite = DATA_SUITE_XCHACHA20_POLY1305;
        let envelope_len = ENVELOPE_PREFIX_LEN + plaintext.len() + AEAD_TAG_LEN;
        let expected = aad.metadata.len() + envelope_len;
        if aad.payload_len as usize != expected {
            return Err(LivenError::Encryption(format!(
                "payload_len {} disagrees with envelope {}",
                aad.payload_len, expected
            )));
        }
        let aad_bytes = data_aad(aad, suite, index);
        let nonce = self.next_nonce();
        let ct = dek
            .cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad: &aad_bytes,
                },
            )
            .map_err(|_| LivenError::Encryption("AEAD encrypt failed".into()))?;
        let mut env = Vec::with_capacity(envelope_len);
        env.push(suite);
        env.extend_from_slice(&index.to_be_bytes());
        env.extend_from_slice(&nonce);
        env.extend_from_slice(&ct);
        Ok(env)
    }

    fn decrypt(&self, aad: &AadContext<'_>, envelope: &[u8]) -> crate::error::Result<Vec<u8>> {
        if envelope.len() < ENVELOPE_PREFIX_LEN + AEAD_TAG_LEN {
            return Err(LivenError::Encryption("short envelope".into()));
        }
        let suite = envelope[0];
        if suite != DATA_SUITE_XCHACHA20_POLY1305 {
            return Err(LivenError::Encryption(format!("unsupported suite {suite}")));
        }
        let index = u32::from_be_bytes([envelope[1], envelope[2], envelope[3], envelope[4]]);
        let aad_bytes = data_aad(aad, suite, index);
        let dek = self
            .dek_by_index(index)
            .map_err(|e| LivenError::Encryption(e.to_string()))?;
        let pt = dek
            .cipher
            .decrypt(
                XNonce::from_slice(&envelope[5..5 + 24]),
                Payload {
                    msg: &envelope[ENVELOPE_PREFIX_LEN..],
                    aad: &aad_bytes,
                },
            )
            .map_err(|_| {
                LivenError::Encryption("AEAD decrypt failed (wrong key or tampered)".into())
            })?;
        Ok(pt)
    }

    fn key_index(&self, envelope: &[u8]) -> Option<u32> {
        if envelope.len() >= 5 {
            Some(u32::from_be_bytes([
                envelope[1],
                envelope[2],
                envelope[3],
                envelope[4],
            ]))
        } else {
            None
        }
    }

    fn key_shredded(&self, envelope: &[u8]) -> bool {
        match self.key_index(envelope) {
            Some(index) => !matches!(self.registry.status(index), Some(KeyStatus::Active)),
            None => true,
        }
    }

    fn footer_token(&self, key_index: u32, index_key: &[u8]) -> Option<[u8; 16]> {
        let dek = self.dek_by_index(key_index).ok()?;
        let mut okm = [0u8; 32];
        hkdf::Hkdf::<sha2::Sha256>::new(None, dek.dek.as_ref())
            .expand(b"liven/footer/v1", &mut okm)
            .ok()?;
        let hash = blake3::keyed_hash(&okm, index_key);
        let mut token = [0u8; 16];
        token.copy_from_slice(&hash.as_bytes()[..16]);
        Some(token)
    }

    fn shred_tenant(&self, tenant: &str) -> crate::error::Result<()> {
        let result = self.registry.shred(tenant);
        // Even a failed shred may have deleted key files or left a durable
        // shred intent; never leave a stale DEK cached in that state.
        self.forget_tenant(tenant);
        result.map_err(|e| LivenError::Encryption(e.to_string()))?;
        Ok(())
    }

    fn shred_key_indices(
        &self,
        tenant: &str,
        indices: &[u32],
    ) -> crate::error::Result<(Vec<u32>, bool)> {
        let out = match self.registry.shred_indices(tenant, indices) {
            Ok(out) => out,
            Err(e) => {
                self.forget_tenant(tenant);
                return Err(LivenError::Encryption(e.to_string()));
            }
        };
        let (destroyed, still_active) = &out;
        if !destroyed.is_empty() {
            if !still_active {
                self.forget_tenant(tenant);
            } else {
                let mut cache = self.cache.lock().unwrap();
                for &index in destroyed {
                    cache.by_index.remove(&index);
                    cache.revoked.insert(index);
                }
                if cache
                    .tenant_key
                    .get(tenant)
                    .is_some_and(|index| destroyed.contains(index))
                {
                    cache.tenant_key.remove(tenant);
                }
                cache.epoch = cache.epoch.wrapping_add(1);
            }
        }
        Ok(out)
    }

    fn shredded_keys(&self) -> Vec<(String, u32)> {
        self.registry.shredded_keys()
    }

    fn rotate_tenant_key(&self, tenant: &str) -> crate::error::Result<u32> {
        let index = self
            .registry
            .rotate_tenant(tenant)
            .map_err(|e| LivenError::Encryption(e.to_string()))?;
        // The cached tenant -> key mapping must move to the new key. Old keys
        // stay active/readable, so this evicts caches without revoking them.
        self.evict_tenant_cache(tenant);
        Ok(index)
    }

    fn pending_purges(&self) -> Vec<String> {
        self.registry.pending_purges()
    }

    fn mark_purge_complete(&self, tenant: &str) -> crate::error::Result<()> {
        self.registry
            .mark_purge_complete(tenant)
            .map_err(|e| LivenError::Encryption(e.to_string()))
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn decode_hex(bytes: &[u8]) -> Option<[u8; 32]> {
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = (bytes[2 * i] as char).to_digit(16)?;
        let lo = (bytes[2 * i + 1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

fn decode_key_file(raw: &[u8]) -> Result<(u16, String, Vec<u8>)> {
    if raw.len() < 4 + 1 + 2 + 2 + 4 || &raw[..4] != KEY_FILE_MAGIC {
        return Err(CryptoError::CorruptKeyFile("bad magic or short".into()));
    }
    let version = raw[4];
    if version != KEY_FORMAT_VERSION {
        return Err(CryptoError::CorruptKeyFile(format!(
            "unsupported key-file version {version}"
        )));
    }
    let wrap_suite = u16::from_be_bytes([raw[5], raw[6]]);
    let id_len = u16::from_be_bytes([raw[7], raw[8]]) as usize;
    let mut pos = 9;
    if pos + id_len + 4 > raw.len() {
        return Err(CryptoError::CorruptKeyFile("truncated provider id".into()));
    }
    let provider_id = String::from_utf8_lossy(&raw[pos..pos + id_len]).into_owned();
    pos += id_len;
    let blob_len =
        u32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
    pos += 4;
    if pos + blob_len > raw.len() {
        return Err(CryptoError::CorruptKeyFile("truncated blob".into()));
    }
    Ok((wrap_suite, provider_id, raw[pos..pos + blob_len].to_vec()))
}

// ───────────────────────────── fs helpers ─────────────────────────────

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Create a directory (and missing parents) with mode 0700 on Unix. An existing
/// directory keeps its mode; the production permission check reports it.
fn create_private_dir(path: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn sync_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Whether `e` is the I/O `AlreadyExists` error raised by [`write_new_private`].
fn is_already_exists(e: &CryptoError) -> bool {
    matches!(e, CryptoError::Io(io) if io.kind() == std::io::ErrorKind::AlreadyExists)
}

/// Write `bytes` to a fresh, uniquely named 0600 temp file beside `path` and
/// fsync it. The caller publishes it at `path` and removes the temp file.
fn write_private_temp(path: &Path, bytes: &[u8]) -> Result<PathBuf> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        crate::security::create_private_dir_all(parent)?;
    }
    // Unique per process *and* per call: a fixed `<name>.tmp` let two
    // concurrent writers truncate and interleave the same temp file.
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("key");
    let tmp = path.with_file_name(format!(
        ".{file_name}.tmp.{}.{:016x}",
        std::process::id(),
        rand::rngs::OsRng.next_u64()
    ));
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let written = (|| -> std::io::Result<()> {
        let mut f = opts.open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()
    })();
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    Ok(tmp)
}

/// Atomically create a new private file. Never replaces an existing file:
/// publishing uses `hard_link`, which fails with `AlreadyExists` if `path`
/// exists (unlike `rename`, which silently replaces its target).
fn write_new_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = write_private_temp(path, bytes)?;
    let linked = fs::hard_link(&tmp, path);
    let _ = fs::remove_file(&tmp);
    linked?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Atomically create or replace a private file (used for wrapped-DEK files,
/// which `rewrap` legitimately replaces in place).
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = write_private_temp(path, bytes)?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

// ───────────────────────── master-key rotation ─────────────────────────

/// Staging directory (inside `keys/`) for a master-key rotation.
const ROTATE_DIR: &str = "rotate";
/// Written last in [`ROTATE_DIR`]: once it exists the rotation is committed and
/// is rolled forward on the next open.
const ROTATE_COMMIT: &str = "COMMIT";

/// Summary of [`rotate_master_key`].
#[derive(Debug, Clone)]
pub struct MasterRotationReport {
    /// Data keys re-wrapped under the new master key.
    pub rewrapped: usize,
    pub old_fingerprint: String,
    pub new_fingerprint: String,
}

/// Re-wrap every active data key under `new_master` and re-authenticate the
/// key manifest with it. The data itself is not rewritten (it is encrypted
/// with the data keys, which do not change). Run it with the database closed.
///
/// Crash-safe: the new key files and manifest are written and fsynced in
/// `keys/rotate/`, then `keys/rotate/COMMIT` is written; only then are they
/// renamed into place. A crash before `COMMIT` leaves the old state (the staging
/// directory is discarded on the next open); a crash after it is rolled forward
/// on the next open, which then needs the **new** master key.
///
/// Backups taken before the rotation still need the old master key.
pub fn rotate_master_key(
    data_dir: &Path,
    old_master: &MasterKey,
    new_master: &MasterKey,
) -> Result<MasterRotationReport> {
    let old = LocalKeyProvider::from_master(old_master);
    let new = LocalKeyProvider::from_master(new_master);
    let keys_dir = data_dir.join("keys");
    if old.provider_id() == new.provider_id() {
        return Err(CryptoError::InvalidMasterKey(
            "the new master key is the same as the current one".to_string(),
        ));
    }
    if keys_dir.is_dir() {
        recover_rotation(&keys_dir)?;
    }
    if !keys_dir.join("manifest.log").exists() {
        // No data key exists yet: nothing is wrapped by the old key.
        return Ok(MasterRotationReport {
            rewrapped: 0,
            old_fingerprint: old.provider_id().to_string(),
            new_fingerprint: new.provider_id().to_string(),
        });
    }

    // Opening with the old key verifies every manifest line and the key ids.
    let old_provider: Arc<dyn KeyProvider> = Arc::new(old);
    let registry = KeyRegistry::open(data_dir, old_provider.clone(), "current master key")?;
    let events = read_manifest(
        &keys_dir.join("manifest.log"),
        old_provider.as_ref(),
        "current master key",
    )?;
    let entries = registry.entries();
    drop(registry);

    let staging = keys_dir.join(ROTATE_DIR);
    fs::create_dir(&staging)?;
    let mut rewrapped = 0usize;
    for entry in entries.iter().filter(|e| e.status == KeyStatus::Active) {
        let raw = fs::read(keys_dir.join(format!("{}.key", entry.index)))?;
        let (_suite, _id, blob) = decode_key_file(&raw)?;
        let aad = KeyRegistry::aad(entry.index, &entry.tenant);
        let dek = old_provider.unwrap(&blob, &aad)?;
        let wrapped = new.wrap(&dek, &aad)?;
        let mut out = Vec::with_capacity(12 + new.provider_id().len() + wrapped.len());
        out.extend_from_slice(KEY_FILE_MAGIC);
        out.push(KEY_FORMAT_VERSION);
        out.extend_from_slice(&new.wrap_suite().to_be_bytes());
        out.extend_from_slice(&(new.provider_id().len() as u16).to_be_bytes());
        out.extend_from_slice(new.provider_id().as_bytes());
        out.extend_from_slice(&(wrapped.len() as u32).to_be_bytes());
        out.extend_from_slice(&wrapped);
        write_atomic_private(&staging.join(format!("{}.key", entry.index)), &out)?;
        rewrapped += 1;
    }

    // Same events, the key id updated to the new master, MACed with it.
    let mut manifest = Vec::new();
    for mut event in events {
        if let ManifestEvent::Create { provider_id, .. } = &mut event {
            *provider_id = new.provider_id().to_string();
        }
        let json =
            serde_json::to_vec(&event).map_err(|e| CryptoError::CorruptManifest(e.to_string()))?;
        manifest.extend_from_slice(hex(&new.manifest_mac(&json)).as_bytes());
        manifest.push(b' ');
        manifest.extend_from_slice(&json);
        manifest.push(b'\n');
    }
    write_atomic_private(&staging.join("manifest.log"), &manifest)?;
    sync_dir(&staging)?;

    // Commit point.
    write_atomic_private(&staging.join(ROTATE_COMMIT), b"liven master-key rotation\n")?;
    sync_dir(&staging)?;
    roll_forward_rotation(&keys_dir)?;

    Ok(MasterRotationReport {
        rewrapped,
        old_fingerprint: old_provider.provider_id().to_string(),
        new_fingerprint: new.provider_id().to_string(),
    })
}

/// Complete a committed rotation, or discard an uncommitted one.
fn recover_rotation(keys_dir: &Path) -> Result<()> {
    let staging = keys_dir.join(ROTATE_DIR);
    if !staging.is_dir() {
        return Ok(());
    }
    if staging.join(ROTATE_COMMIT).exists() {
        tracing::warn!(
            "completing an interrupted master-key rotation; the new master key is required"
        );
        roll_forward_rotation(keys_dir)
    } else {
        tracing::warn!("discarding an uncommitted master-key rotation");
        fs::remove_dir_all(&staging)?;
        sync_dir(keys_dir)?;
        Ok(())
    }
}

/// Rename every staged file over its live counterpart (each rename is
/// atomic), then remove the staging directory. Idempotent.
fn roll_forward_rotation(keys_dir: &Path) -> Result<()> {
    let staging = keys_dir.join(ROTATE_DIR);
    for entry in fs::read_dir(&staging)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == ROTATE_COMMIT || name.to_string_lossy().starts_with('.') {
            continue;
        }
        fs::rename(entry.path(), keys_dir.join(&name))?;
    }
    sync_dir(keys_dir)?;
    fs::remove_file(staging.join(ROTATE_COMMIT))?;
    fs::remove_dir_all(&staging)?;
    sync_dir(keys_dir)?;
    Ok(())
}

fn read_manifest(
    path: &Path,
    provider: &dyn KeyProvider,
    key_source: &str,
) -> Result<Vec<ManifestEvent>> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    // Drop a partial trailing line (a crash during append); the manifest is
    // authoritative only for complete, fsynced lines.
    let complete_len = data
        .iter()
        .rposition(|&b| b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0);
    if complete_len != data.len() {
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(complete_len as u64)?;
        f.sync_all()?;
    }
    let mut events = Vec::new();
    for (n, line) in data[..complete_len].split(|&b| b == b'\n').enumerate() {
        if line.is_empty() {
            continue;
        }
        // Format: `<hex mac> <json>`. A missing or wrong MAC is tampering.
        let Some(space) = line.iter().position(|&b| b == b' ') else {
            return Err(CryptoError::CorruptManifest(format!(
                "line {} has no MAC",
                n + 1
            )));
        };
        let expected = decode_hex(&line[..space]).ok_or_else(|| {
            CryptoError::CorruptManifest(format!("line {} has a malformed MAC", n + 1))
        })?;
        let json = &line[space + 1..];
        if provider.manifest_mac(json) != expected {
            return Err(CryptoError::CorruptManifest(format!(
                "line {} authentication failed (wrong master key at '{key_source}' or tampered manifest)",
                n + 1
            )));
        }
        let ev: ManifestEvent = serde_json::from_slice(json)
            .map_err(|e| CryptoError::CorruptManifest(e.to_string()))?;
        events.push(ev);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_file_roundtrip() {
        let raw = {
            let mut v = Vec::new();
            v.extend_from_slice(KEY_FILE_MAGIC);
            v.push(KEY_FORMAT_VERSION);
            v.extend_from_slice(&7u16.to_be_bytes());
            v.extend_from_slice(&3u16.to_be_bytes());
            v.extend_from_slice(b"abc");
            v.extend_from_slice(&4u32.to_be_bytes());
            v.extend_from_slice(b"wxyz");
            v
        };
        let (suite, id, blob) = decode_key_file(&raw).unwrap();
        assert_eq!(suite, 7);
        assert_eq!(id, "abc");
        assert_eq!(blob.as_slice(), b"wxyz");
    }
}
