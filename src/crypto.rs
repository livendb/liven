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
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

/// Wrap-suite id: XChaCha20-Poly1305 under a locally-derived KEK.
pub const WRAP_SUITE_LOCAL_XCHACHA20: u16 = 1;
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
    #[error("invalid master key: {0}")]
    InvalidMasterKey(String),
    #[error("base64 error: {0}")]
    Base64(String),
    #[error("unknown key index {0}")]
    UnknownKey(u32),
    #[error("key {0} has been shredded")]
    KeyShredded(u32),
    #[error("key file is corrupt: {0}")]
    CorruptKeyFile(String),
    #[error("key unwrap failed (wrong master key or tampered key file)")]
    UnwrapFailed,
    #[error("manifest is corrupt: {0}")]
    CorruptManifest(String),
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
    pub fn save(&self, path: &Path) -> Result<()> {
        write_atomic_private(path, &self.0[..])
    }

    fn as_bytes(&self) -> &[u8] {
        &self.0[..]
    }
}

/// Where the master key comes from and whether it may live inside `data_dir`.
#[derive(Debug, Clone, Default)]
pub struct MasterKeyConfig {
    /// Explicit key file path. `None` uses [`default_master_key_path`].
    pub path: Option<PathBuf>,
    /// Allow the key file inside the data directory (discouraged; threat model).
    pub allow_master_key_in_data_dir: bool,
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

/// Resolve the master key: `LIVEN_MASTER_KEY` first, then the configured file
/// (created if missing). Enforces the "not inside the data directory" policy.
///
/// Returns the key and a human-readable source description.
pub fn resolve_master_key(data_dir: &Path, cfg: &MasterKeyConfig) -> Result<(MasterKey, String)> {
    if let Ok(value) = std::env::var(MASTER_KEY_ENV)
        && !value.trim().is_empty()
    {
        return Ok((
            MasterKey::from_base64(&value)?,
            "env:LIVEN_MASTER_KEY".to_string(),
        ));
    }

    let path = cfg.path.clone().unwrap_or_else(default_master_key_path);
    if key_inside_data_dir(&path, data_dir) && !cfg.allow_master_key_in_data_dir {
        return Err(CryptoError::MasterKeyInDataDir);
    }

    if path.exists() {
        Ok((MasterKey::from_file(&path)?, path.display().to_string()))
    } else {
        let key = MasterKey::generate();
        key.save(&path)?;
        Ok((key, format!("{} (generated)", path.display())))
    }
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
}

/// KEK derived from a [`MasterKey`] with HKDF-SHA256; wraps DEKs with
/// XChaCha20-Poly1305 and a fresh random 24-byte nonce.
pub struct LocalKeyProvider {
    kek: Zeroizing<[u8; 32]>,
    id: String,
}

impl LocalKeyProvider {
    pub fn from_master(master: &MasterKey) -> Self {
        let hk = Hkdf::<Sha256>::new(Some(b"liven/kek/v1"), master.as_bytes());
        let mut kek = Zeroizing::new([0u8; 32]);
        hk.expand(b"liven/kek/v1/dek-wrap", &mut kek[..])
            .expect("32-byte HKDF output");
        let fingerprint = blake3::hash(&kek[..]);
        let id = format!("local:{}", &fingerprint.to_hex().as_str()[..16]);
        Self { kek, id }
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
}

struct RegistryState {
    entries: Vec<KeyEntry>,
    next_index: u32,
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

impl KeyRegistry {
    pub fn open(data_dir: &Path, provider: Arc<dyn KeyProvider>) -> Result<Self> {
        let keys_dir = data_dir.join("keys");
        fs::create_dir_all(&keys_dir)?;
        sync_dir(data_dir)?;
        let manifest_path = keys_dir.join("manifest.log");

        let events = read_manifest(&manifest_path)?;
        let mut state = RegistryState {
            entries: Vec::new(),
            next_index: 1,
        };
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
                ManifestEvent::ShredIntent { index, .. } => {
                    if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                        e.status = KeyStatus::ShredIntent;
                    }
                }
                ManifestEvent::Shredded { index, .. } => {
                    if let Some(e) = state.entries.iter_mut().find(|e| e.index == index) {
                        e.status = KeyStatus::Shredded;
                    }
                }
            }
        }

        let registry = Self {
            keys_dir,
            manifest_path,
            provider,
            state: Mutex::new(state),
        };

        // Finish any interrupted shreds (intent without done).
        registry.finish_pending_shreds()?;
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
        let line =
            serde_json::to_vec(event).map_err(|e| CryptoError::CorruptManifest(e.to_string()))?;
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.manifest_path)?;
        f.write_all(&line)?;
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
        for &index in &indices {
            let at_ms = now_ms();
            // 1) intent durable, 2) delete key, 3) done durable.
            self.append_event(&ManifestEvent::ShredIntent {
                index,
                tenant: tenant.to_string(),
                at_ms,
            })?;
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
        Ok(indices)
    }

    /// All entries (a snapshot).
    pub fn entries(&self) -> Vec<KeyEntry> {
        self.state.lock().unwrap().entries.clone()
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

fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let mut opts = OpenOptions::new();
        opts.create(true).write(true).truncate(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut f = opts.open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

fn read_manifest(path: &Path) -> Result<Vec<ManifestEvent>> {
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
    for line in data[..complete_len].split(|&b| b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let ev: ManifestEvent = serde_json::from_slice(line)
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
