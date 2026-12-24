//! Hot backup (Phase 2, increment 4).
//!
//! A backup takes a brief write barrier to fix a **cut** (a durable sequence
//! number, the active segment prefix length, the set of sealed segments and a
//! manifest prefix), then copies everything while ordinary writes continue.
//! Compaction and retention take the backup write lock before they unlink, so a
//! segment the backup enumerated can never disappear underneath it.
//!
//! Target layout (manifest version 2):
//!
//! ```text
//! target/
//!   segments/<id>-<content-hash>.liven   sealed segments
//!   segments/<id>-prefix-<hash>.liven    active segment prefix [0, cut_offset)
//!   objects/<content-hash>               everything else, content-addressed:
//!                                        wrapped key files, key manifest,
//!                                        integrity.log prefix, anchors,
//!                                        snapshot, shred.log
//!   backups/<backup_id>.manifest         signed; maps names to objects
//!   shred-ledger.log                     destroyed tenant keys (see restore)
//! ```
//!
//! Every file is content-addressed, so a later backup into the same target
//! never changes a file an earlier manifest refers to: every manifest in a
//! target stays verifiable and restorable. (Version 1 wrote the auxiliary
//! files at fixed paths, so each backup overwrote the previous one's.)
//!
//! The manifest is signed with the integrity signer (Ed25519 by default). A
//! valid signature only proves the manifest is internally consistent; it
//! establishes *who* signed it only when the public key matches one the
//! verifier pinned ([`TrustPolicy`]). Every copied file is re-hashed and the
//! target directory is fsynced before success is reported.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::error::LivenError;
use crate::integrity::{ANCHOR_SUITE_ED25519, ANCHOR_SUITE_NONE, ANCHOR_SUITE_VAULT_ED25519};
use crate::storage::{SEGMENT_MAGIC, SHRED_LOG, StorageEngine, sync_data_dir, test_crash_point};

/// Default manifest magic and format version.
pub const BACKUP_MANIFEST_MAGIC: &str = "LIVBAK1";
/// Version 2: auxiliary files are content-addressed under `objects/`.
pub const BACKUP_MANIFEST_VERSION: u32 = 2;
/// Directory (relative to the target) holding content-addressed objects.
pub const OBJECTS_DIR: &str = "objects";

/// Options for [`StorageEngine::backup_to`].
#[derive(Debug, Clone)]
pub struct BackupOptions {
    /// Re-hash every copied file against the manifest and fsync the target
    /// before declaring success. Default: `true`.
    pub verify: bool,
    /// Test hook: sleep this long right after the cut, while holding the
    /// backup read lock, to simulate a long copy. Per call (not an environment
    /// variable) so parallel tests cannot affect each other.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub test_hold_after_cut: Option<std::time::Duration>,
    /// Test hook: signalled once the cut is taken and the read lock is held.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub test_cut_signal: Option<std::sync::mpsc::Sender<()>>,
}

impl Default for BackupOptions {
    fn default() -> Self {
        Self {
            verify: true,
            #[cfg(feature = "test-hooks")]
            test_hold_after_cut: None,
            #[cfg(feature = "test-hooks")]
            test_cut_signal: None,
        }
    }
}

/// Summary of a completed hot backup.
#[derive(Debug, Clone)]
pub struct BackupReport {
    pub backup_id: String,
    pub target: PathBuf,
    pub cut_seq: u64,
    pub sealed_segments: usize,
    pub active_prefix_bytes: u64,
    pub bytes_copied: u64,
    pub manifest_path: PathBuf,
    pub manifest_hash: [u8; 32],
    pub signed: bool,
    /// How long the cut barrier held `maintenance_lock` and the active-file
    /// mutex (the only part of a backup that can delay writes directly).
    pub barrier_micros: u64,
    /// Wall-clock time of the whole backup, including copy and verification.
    pub total_micros: u64,
}

/// Summary of one manifest found under the configured backup root.
#[derive(Debug, Clone, Serialize)]
pub struct BackupListEntry {
    /// Backup target name (the directory name under the backup root).
    pub name: String,
    pub backup_id: String,
    pub created_ms: i64,
    pub cut_seq: u64,
    pub sealed_segments: usize,
    pub active_prefix_bytes: u64,
    pub manifest: String,
    pub signed: bool,
}

/// List valid backup manifests under `<root>/<name>/backups/`, newest first.
/// Missing roots and unreadable or malformed manifests are skipped rather than
/// failing the whole listing.
pub fn list_backups(root: &Path) -> crate::error::Result<Vec<BackupListEntry>> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    for root_entry in fs::read_dir(root).map_err(LivenError::Io)? {
        let root_entry = match root_entry {
            Ok(entry) => entry,
            Err(e) => {
                warn!("backup list: skipping unreadable entry: {e}");
                continue;
            }
        };
        let target = root_entry.path();
        if !target.is_dir() {
            continue;
        }
        let Some(name) = root_entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let backups_dir = target.join("backups");
        let manifest_entries = match fs::read_dir(&backups_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                warn!("backup list: cannot read {}: {e}", backups_dir.display());
                continue;
            }
        };
        for manifest_entry in manifest_entries {
            let manifest_entry = match manifest_entry {
                Ok(entry) => entry,
                Err(e) => {
                    warn!("backup list: skipping unreadable manifest entry: {e}");
                    continue;
                }
            };
            let path = manifest_entry.path();
            if !path.is_file() || path.extension().and_then(|s| s.to_str()) != Some("manifest") {
                continue;
            }
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(e) => {
                    warn!("backup list: cannot read {}: {e}", path.display());
                    continue;
                }
            };
            let manifest: BackupManifest = match serde_json::from_slice(&bytes) {
                Ok(manifest) => manifest,
                Err(e) => {
                    warn!("backup list: skipping invalid {}: {e}", path.display());
                    continue;
                }
            };
            if manifest.magic != BACKUP_MANIFEST_MAGIC
                || manifest.version != BACKUP_MANIFEST_VERSION
            {
                continue;
            }
            entries.push(BackupListEntry {
                name: name.clone(),
                backup_id: manifest.body.backup_id,
                created_ms: manifest.body.created_ms,
                cut_seq: manifest.body.cut_seq,
                sealed_segments: manifest
                    .body
                    .segments
                    .iter()
                    .filter(|segment| !segment.active)
                    .count(),
                active_prefix_bytes: manifest.body.active_prefix_len,
                manifest: path.display().to_string(),
                signed: manifest.suite != ANCHOR_SUITE_NONE,
            });
        }
    }
    entries.sort_by(|a, b| {
        b.created_ms
            .cmp(&a.created_ms)
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.backup_id.cmp(&b.backup_id))
    });
    Ok(entries)
}

/// A cut captured under the backup barrier. Held only for the barrier itself;
/// the caller keeps the backup read lock while the copy runs.
pub(crate) struct BackupCut {
    pub cut_seq: u64,
    pub active_segment_id: u64,
    pub active_offset: u64,
    /// `(segment_id, file_len)` for every sealed `.liven` segment at the cut.
    pub sealed: Vec<(u64, u64)>,
    /// `(file_name, len)` for every file in `keys/` at the cut.
    pub key_files: Vec<(String, u64)>,
    pub integrity: Option<crate::integrity::IntegrityCut>,
    /// `(watermark, path)` of the newest snapshot with `watermark <= cut_seq`.
    pub snapshot: Option<(u64, PathBuf)>,
    /// `(file_name, len)` for anchors with `seq <= integrity.seq`.
    pub anchors: Vec<(String, u64)>,
    /// The engine's configured on-disk format for new segments.
    pub format_version: u8,
}

/// Per-segment description in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupSegment {
    pub id: u64,
    pub file_len: u64,
    pub content_hash: String,
    pub first_seq: u64,
    pub last_seq: u64,
    pub frame_count: u64,
    pub format_version: u8,
    /// True for the active segment prefix (not a complete segment).
    pub active: bool,
    /// Path relative to the backup target.
    pub file: String,
}

/// A copied auxiliary file (key file, anchor). `name` is the file's name in
/// the data directory; its bytes are stored at `objects/<hash>`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFile {
    pub name: String,
    pub len: u64,
    pub hash: String,
}

/// Path of a content-addressed object, relative to the target.
pub fn object_path(hash: &str) -> String {
    format!("{OBJECTS_DIR}/{hash}")
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupKeyRegistry {
    pub manifest_hash: String,
    pub files: Vec<BackupFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupIntegrity {
    pub seq: u64,
    pub head: String,
    pub log_len: u64,
    pub log_hash: String,
    pub anchors: Vec<BackupFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupSnapshot {
    pub watermark: u64,
    pub file: String,
    pub len: u64,
    pub hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupSidecar {
    pub present: bool,
    pub len: u64,
    pub hash: String,
}

/// The signed payload. Serialized deterministically (no maps) and signed as-is;
/// verification re-serializes it identically.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupManifestBody {
    pub backup_id: String,
    pub created_ms: i64,
    pub cut_seq: u64,
    pub active_segment_id: u64,
    pub active_prefix_len: u64,
    pub format_version: u8,
    pub segments: Vec<BackupSegment>,
    pub keys: BackupKeyRegistry,
    pub integrity: Option<BackupIntegrity>,
    pub snapshot: Option<BackupSnapshot>,
    pub shred: BackupSidecar,
}

/// The on-disk manifest. `signature` is base64 over
/// `serde_json::to_vec(&body)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupManifest {
    pub magic: String,
    pub version: u32,
    pub suite: u8,
    pub signer: String,
    pub signature: String,
    /// Hex Ed25519 public key that verifies `signature`, recorded at backup
    /// time (for Vault Transit keys, fetched from Vault) so the manifest can be
    /// verified offline. Trusted only if it matches a pinned key.
    #[serde(default)]
    pub signer_public_key: Option<String>,
    pub body: BackupManifestBody,
}

/// Who a verifier trusts to have signed a backup.
#[derive(Debug, Clone, Default)]
pub struct TrustPolicy {
    /// Pinned Ed25519 public keys (e.g. the `.pub` file written by
    /// `liven keys integrity-init`, or a Vault Transit key's public key).
    pub trusted_keys: Vec<[u8; 32]>,
    /// Refuse unsigned manifests and manifests signed by any key not in
    /// `trusted_keys`. Required for tamper evidence.
    pub require_trusted_signature: bool,
}

/// The result of verifying a backup.
#[derive(Debug, Clone)]
pub struct VerifiedBackup {
    pub manifest: BackupManifest,
    /// Backup target root.
    pub target: PathBuf,
    /// Id of the key that validly signed the manifest, if signed: the Ed25519
    /// public key, or the BLAKE3 fingerprint of a hybrid key.
    pub signer_key: Option<[u8; 32]>,
    /// Whether `signer_key` is one of the policy's pinned keys.
    pub trusted: bool,
}

/// Read a pinned public key (the `.pub` file written by `liven keys
/// integrity-init`) and return the 32-byte id a [`TrustPolicy`] holds: an
/// Ed25519 key as is (32 raw bytes, hex or `ed25519:<hex>`), or the BLAKE3
/// fingerprint of a hybrid Ed25519 + ML-DSA-65 key (1984 raw bytes or hex, or
/// `hybrid:<hex fingerprint>`).
pub fn load_trusted_key(path: &Path) -> crate::error::Result<[u8; 32]> {
    let raw = fs::read(path)
        .map_err(|e| LivenError::Config(format!("trusted key {}: {e}", path.display())))?;
    parse_trusted_key(&raw).ok_or_else(|| {
        LivenError::Config(format!(
            "trusted key {} is not an Ed25519 or hybrid public key",
            path.display()
        ))
    })
}

const HYBRID_PUBLIC_KEY_LEN: usize = 32 + 1952;

fn parse_trusted_key(raw: &[u8]) -> Option<[u8; 32]> {
    if raw.len() == 32 || raw.len() == HYBRID_PUBLIC_KEY_LEN {
        return Some(crate::integrity::public_key_id(raw));
    }
    let text = std::str::from_utf8(raw).ok()?.trim();
    let text = text
        .strip_prefix("ed25519:")
        .or_else(|| text.strip_prefix("hybrid:"))
        .unwrap_or(text);
    let bytes = crate::security::hex_decode(text).ok()?;
    match bytes.len() {
        32 => bytes.try_into().ok(),
        HYBRID_PUBLIC_KEY_LEN => Some(crate::integrity::public_key_id(&bytes)),
        _ => None,
    }
}

impl BackupManifest {
    fn unsigned(body: BackupManifestBody) -> Self {
        Self {
            magic: BACKUP_MANIFEST_MAGIC.to_string(),
            version: BACKUP_MANIFEST_VERSION,
            suite: ANCHOR_SUITE_NONE,
            signer: "none".to_string(),
            signature: String::new(),
            signer_public_key: None,
            body,
        }
    }

    /// The exact bytes covered by the signature.
    fn signed_bytes(&self) -> crate::error::Result<Vec<u8>> {
        serde_json::to_vec(&self.body)
            .map_err(|e| LivenError::Integrity(format!("backup manifest encoding: {e}")))
    }

    pub fn hash(&self) -> crate::error::Result<[u8; 32]> {
        let bytes = serde_json::to_vec(self)
            .map_err(|e| LivenError::Integrity(format!("backup manifest encoding: {e}")))?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}

/// Run a hot backup of `engine` into `target`.
pub(crate) fn backup_engine(
    engine: &StorageEngine,
    target: &Path,
    options: &BackupOptions,
) -> crate::error::Result<BackupReport> {
    // The barrier returns the backup read lock, held for the whole copy.
    // Compaction/retention take the write side only to unlink, after their
    // maintenance lock (lock order maintenance → backup; see `backup_lock`).
    // Record every destroyed key in the target's shred ledger first, so this
    // target can never restore a key that was shredded before (or during) it.
    if let Some(cipher) = engine.cipher_ref() {
        sync_shred_ledger(
            target,
            &cipher.shredded_keys(),
            engine.integrity_ref().map(|i| i.as_ref()),
        )?;
    }
    let started = std::time::Instant::now();
    let (_read, cut) = engine.backup_barrier()?;
    let barrier_micros = started.elapsed().as_micros() as u64;
    test_crash_point("backup_after_enumerate");
    #[cfg(feature = "test-hooks")]
    {
        if let Some(signal) = &options.test_cut_signal {
            let _ = signal.send(());
        }
        if let Some(hold) = options.test_hold_after_cut {
            std::thread::sleep(hold);
        }
    }

    let data_dir = engine.data_dir_ref().to_path_buf();
    let segments_dir = target.join("segments");
    let objects_dir = target.join(OBJECTS_DIR);
    let backups_dir = target.join("backups");
    for dir in [&segments_dir, &objects_dir, &backups_dir] {
        fs::create_dir_all(dir).map_err(LivenError::Io)?;
    }

    let created_ms = now_ms();
    let created_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let backup_id = format!("{}-{}-{:08x}", cut.cut_seq, created_ns, std::process::id());

    let mut segments: Vec<BackupSegment> = Vec::with_capacity(cut.sealed.len() + 1);
    let mut bytes_copied = 0u64;

    // Sealed segments are immutable; compaction cannot unlink them while we hold
    // the read lock.
    let mut first_segment = true;
    for (id, expected_len) in &cut.sealed {
        let source = data_dir.join(format!("{id:020}.liven"));
        let meta = fs::metadata(&source).map_err(|e| {
            LivenError::Storage(format!(
                "backup: sealed segment {} disappeared during the copy: {e}",
                id
            ))
        })?;
        if meta.len() != *expected_len {
            return Err(LivenError::Storage(format!(
                "backup: sealed segment {} changed length during the copy (was {expected_len}, now {})",
                id,
                meta.len()
            )));
        }
        let sealed = crate::integrity::hash_segment_file(&source, *id)?;
        let file = format!("segments/{id}-{}.liven", hex(&sealed.content_hash));
        let dest = target.join(&file);
        copy_file_if_absent(&source, &dest)?;
        bytes_copied += sealed.file_len;
        segments.push(BackupSegment {
            id: *id,
            file_len: sealed.file_len,
            content_hash: hex(&sealed.content_hash),
            first_seq: sealed.first_seq,
            last_seq: sealed.last_seq,
            frame_count: sealed.frame_count,
            format_version: sealed.format_version,
            active: false,
            file,
        });
        if first_segment {
            first_segment = false;
            test_crash_point("backup_mid_copy");
        }
    }

    // Active segment prefix `[0, cut_offset)`. Append-only, so a prefix read is
    // stable while the flusher keeps writing past it.
    let active_source = data_dir.join(format!("{:020}.liven", cut.active_segment_id));
    let (prefix_hash, first_seq, last_seq, frame_count, active_format) = copy_prefix(
        &active_source,
        &segments_dir,
        cut.active_segment_id,
        cut.active_offset,
    )?;
    let active_file = format!(
        "segments/{}-prefix-{}.liven",
        cut.active_segment_id,
        hex(&prefix_hash)
    );
    bytes_copied += cut.active_offset;
    segments.push(BackupSegment {
        id: cut.active_segment_id,
        file_len: cut.active_offset,
        content_hash: hex(&prefix_hash),
        first_seq,
        last_seq,
        frame_count,
        format_version: active_format,
        active: true,
        file: active_file,
    });

    // Key registry: wrapped DEKs only. Never the master key, KEK or Vault token.
    let mut key_files: Vec<BackupFile> = Vec::with_capacity(cut.key_files.len());
    let mut key_manifest_hash = String::new();
    for (name, len) in &cut.key_files {
        let source = data_dir.join("keys").join(name);
        let bytes = read_prefix(&source, *len)?;
        let hash = put_object(target, &bytes)?;
        if name == "manifest.log" {
            key_manifest_hash = hash.clone();
        }
        key_files.push(BackupFile {
            name: name.clone(),
            len: *len,
            hash,
        });
    }

    // Integrity manifest prefix and matching anchors.
    let integrity = if let Some(cut_integrity) = cut.integrity {
        let log_source = data_dir.join(crate::integrity::INTEGRITY_LOG);
        let log_bytes = read_prefix(&log_source, cut_integrity.log_len)?;
        let log_hash = put_object(target, &log_bytes)?;

        let mut anchors: Vec<BackupFile> = Vec::with_capacity(cut.anchors.len());
        for (name, len) in &cut.anchors {
            let source = data_dir.join(crate::integrity::ANCHORS_DIR).join(name);
            let bytes = read_prefix(&source, *len)?;
            anchors.push(BackupFile {
                name: name.clone(),
                len: *len,
                hash: put_object(target, &bytes)?,
            });
        }
        Some(BackupIntegrity {
            seq: cut_integrity.seq,
            head: hex(&cut_integrity.head),
            log_len: cut_integrity.log_len,
            log_hash,
            anchors,
        })
    } else {
        None
    };

    // Newest snapshot at or below the cut, if it still exists. A snapshot is
    // optional: losing it only makes a future restore replay more segments.
    let snapshot = if let Some((watermark, path)) = &cut.snapshot {
        match fs::read(path) {
            Ok(bytes) => {
                let hash = put_object(target, &bytes)?;
                Some(BackupSnapshot {
                    watermark: *watermark,
                    file: object_path(&hash),
                    len: bytes.len() as u64,
                    hash,
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                warn!(
                    "backup: selected snapshot disappeared during the copy; continuing without it"
                );
                None
            }
            Err(e) => return Err(LivenError::Io(e)),
        }
    } else {
        None
    };

    // Shred journal (empty until increment 5, but always present and copied).
    let shred_source = data_dir.join(SHRED_LOG);
    let shred_bytes = match fs::read(&shred_source) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(LivenError::Io(e)),
    };
    let shred = if shred_source.exists() {
        BackupSidecar {
            present: true,
            len: shred_bytes.len() as u64,
            hash: put_object(target, &shred_bytes)?,
        }
    } else {
        BackupSidecar {
            present: false,
            len: 0,
            hash: hex(&[0u8; 32]),
        }
    };

    let body = BackupManifestBody {
        backup_id: backup_id.clone(),
        created_ms,
        cut_seq: cut.cut_seq,
        active_segment_id: cut.active_segment_id,
        active_prefix_len: cut.active_offset,
        format_version: cut.format_version,
        segments,
        keys: BackupKeyRegistry {
            manifest_hash: key_manifest_hash,
            files: key_files,
        },
        integrity,
        snapshot,
        shred,
    };

    let mut manifest = BackupManifest::unsigned(body);
    let signed_bytes = manifest.signed_bytes()?;
    if let Some(integrity) = engine.integrity_ref()
        && let Some(signed) = integrity.sign_message(&signed_bytes)?
    {
        manifest.suite = signed.suite;
        manifest.signer = signed.signer;
        manifest.signature = base64_encode(&signed.signature);
        manifest.signer_public_key = signed.public_key.map(|k| hex(&k));
    }
    let manifest_path = backups_dir.join(format!("{backup_id}.manifest"));
    let manifest_bytes = serde_json::to_vec(&manifest)
        .map_err(|e| LivenError::Integrity(format!("backup manifest encoding: {e}")))?;
    write_atomic(&manifest_path, &manifest_bytes)?;
    sync_data_dir(&backups_dir).map_err(LivenError::Io)?;
    let manifest_hash = *blake3::hash(&manifest_bytes).as_bytes();
    test_crash_point("backup_after_manifest_sign");

    if options.verify {
        verify_manifest(&manifest, target)?;
    }
    // Make every copied directory entry durable before reporting success.
    for dir in [&segments_dir, &objects_dir, &backups_dir, target] {
        sync_data_dir(dir).map_err(LivenError::Io)?;
    }
    test_crash_point("backup_after_target_fsync");

    if let Some(integrity) = engine.integrity_ref() {
        integrity.append_backup(&backup_id, cut.cut_seq, manifest_hash)?;
    }

    Ok(BackupReport {
        backup_id,
        target: target.to_path_buf(),
        cut_seq: cut.cut_seq,
        sealed_segments: cut.sealed.len(),
        active_prefix_bytes: cut.active_offset,
        bytes_copied,
        manifest_path,
        manifest_hash,
        signed: manifest.suite != ANCHOR_SUITE_NONE,
        barrier_micros,
        total_micros: started.elapsed().as_micros() as u64,
    })
}

/// Read a backup manifest and verify its signature (if any) and every copied
/// file.
///
/// **This does not establish who signed the backup**: a valid signature only
/// proves the manifest is consistent with the public key it names, and anyone
/// who can write the target can re-sign it with their own key. Use
/// [`verify_backup_with`] and a [`TrustPolicy`] with pinned keys for tamper
/// evidence (restore does).
pub fn verify_backup(manifest_path: &Path) -> crate::error::Result<BackupManifest> {
    verify_backup_with(manifest_path, &TrustPolicy::default()).map(|v| v.manifest)
}

/// Verify a backup manifest, its signature against `policy`, and every file it
/// lists. Fails closed on any mismatch.
pub fn verify_backup_with(
    manifest_path: &Path,
    policy: &TrustPolicy,
) -> crate::error::Result<VerifiedBackup> {
    let bytes = fs::read(manifest_path).map_err(LivenError::Io)?;
    let manifest: BackupManifest = serde_json::from_slice(&bytes)
        .map_err(|e| LivenError::Integrity(format!("backup manifest decode: {e}")))?;
    if manifest.magic != BACKUP_MANIFEST_MAGIC {
        return Err(LivenError::Integrity(format!(
            "not a backup manifest (magic {:?})",
            manifest.magic
        )));
    }
    if manifest.version != BACKUP_MANIFEST_VERSION {
        return Err(LivenError::Integrity(format!(
            "unsupported backup manifest version {} (this build reads version {}); \
             version 1 backups wrote shared files that later backups overwrote, \
             so take a new backup",
            manifest.version, BACKUP_MANIFEST_VERSION
        )));
    }
    // backups/<id>.manifest -> backup target root.
    let target = manifest_path
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| LivenError::Storage("backup manifest has no target".to_string()))?
        .to_path_buf();
    let signer_key = verify_signature(&manifest)?;
    let trusted = signer_key.is_some_and(|k| policy.trusted_keys.contains(&k));
    if policy.require_trusted_signature {
        match signer_key {
            None => {
                return Err(LivenError::Integrity(
                    "backup manifest is unsigned, but a trusted signature is required".to_string(),
                ));
            }
            Some(key) if !trusted => {
                return Err(LivenError::Integrity(format!(
                    "backup manifest is signed by an untrusted key ed25519:{}; \
                     pin the expected public key (e.g. --trusted-key <file.pub>)",
                    hex(&key)
                )));
            }
            Some(_) => {}
        }
    }
    verify_manifest(&manifest, &target)?;
    Ok(VerifiedBackup {
        manifest,
        target,
        signer_key,
        trusted,
    })
}

/// Check the signature and return the public key that produced it (`None` for
/// unsigned manifests). Verification is fully offline for every suite.
fn verify_signature(manifest: &BackupManifest) -> crate::error::Result<Option<[u8; 32]>> {
    let recorded_raw: Option<Vec<u8>> = manifest
        .signer_public_key
        .as_deref()
        .map(|h| {
            crate::security::hex_decode(h.trim()).map_err(|_| {
                LivenError::Integrity("manifest signer_public_key is malformed".to_string())
            })
        })
        .transpose()?;
    let recorded: Option<[u8; 32]> = match &recorded_raw {
        Some(raw) if raw.len() == 32 => Some(raw.as_slice().try_into().expect("32 bytes")),
        Some(raw) if raw.len() == HYBRID_PUBLIC_KEY_LEN => None,
        Some(_) => {
            return Err(LivenError::Integrity(
                "manifest signer_public_key has an unexpected length".to_string(),
            ));
        }
        None => None,
    };
    match manifest.suite {
        ANCHOR_SUITE_NONE => {
            if !manifest.signature.is_empty() {
                return Err(LivenError::Integrity(
                    "unsigned backup manifest carries a signature".to_string(),
                ));
            }
            Ok(None)
        }
        ANCHOR_SUITE_ED25519 => {
            let pub_hex = manifest.signer.strip_prefix("ed25519:").ok_or_else(|| {
                LivenError::Integrity(format!(
                    "Ed25519 manifest has a malformed signer id {:?}",
                    manifest.signer
                ))
            })?;
            let key = parse_trusted_key(pub_hex.as_bytes()).ok_or_else(|| {
                LivenError::Integrity("manifest Ed25519 public key is malformed".into())
            })?;
            if recorded.is_some_and(|r| r != key) {
                return Err(LivenError::Integrity(
                    "manifest signer and signer_public_key disagree".to_string(),
                ));
            }
            let signature = base64_decode(&manifest.signature)?;
            verify_ed25519(&key, &manifest.signed_bytes()?, &signature)?;
            Ok(Some(key))
        }
        ANCHOR_SUITE_VAULT_ED25519 => {
            let key = recorded.ok_or_else(|| {
                LivenError::Integrity(
                    "Vault-signed manifest does not record its public key and cannot be \
                     verified offline; take a new backup with this version"
                        .to_string(),
                )
            })?;
            // The stored signature is Vault's `vault:v<N>:<base64>` string.
            let vault_sig = base64_decode(&manifest.signature)?;
            let (_version, raw) = crate::integrity::parse_vault_signature(&vault_sig)?;
            verify_ed25519(&key, &manifest.signed_bytes()?, &raw)?;
            Ok(Some(key))
        }
        crate::integrity::ANCHOR_SUITE_HYBRID_ED25519_MLDSA65 => {
            let Some(public) = recorded_raw.filter(|k| k.len() == HYBRID_PUBLIC_KEY_LEN) else {
                return Err(LivenError::Integrity(
                    "hybrid-signed manifest does not record its public key".to_string(),
                ));
            };
            let id = crate::integrity::public_key_id(&public);
            let expected_signer = format!("hybrid:{}", hex(&id));
            if manifest.signer != expected_signer {
                return Err(LivenError::Integrity(
                    "manifest signer and signer_public_key disagree".to_string(),
                ));
            }
            let signature = base64_decode(&manifest.signature)?;
            crate::integrity::verify_with_public_key(
                manifest.suite,
                &public,
                &manifest.signed_bytes()?,
                &signature,
            )?;
            Ok(Some(id))
        }
        other => Err(LivenError::Integrity(format!(
            "unknown backup manifest signature suite {other}"
        ))),
    }
}

#[cfg(feature = "integrity")]
fn verify_ed25519(key: &[u8; 32], message: &[u8], signature: &[u8]) -> crate::error::Result<()> {
    use ed25519_dalek::{Signature, VerifyingKey};
    let key = VerifyingKey::from_bytes(key)
        .map_err(|e| LivenError::Integrity(format!("manifest Ed25519 public key: {e}")))?;
    let sig: [u8; 64] = signature.try_into().map_err(|_| {
        LivenError::Integrity("manifest Ed25519 signature has the wrong length".into())
    })?;
    key.verify_strict(message, &Signature::from_bytes(&sig))
        .map_err(|_| LivenError::Integrity("backup manifest signature verification failed".into()))
}

#[cfg(not(feature = "integrity"))]
fn verify_ed25519(_key: &[u8; 32], _message: &[u8], _signature: &[u8]) -> crate::error::Result<()> {
    Err(LivenError::Config(
        "backup manifest is signed but this build lacks the 'integrity' feature".to_string(),
    ))
}

/// A manifest-supplied path must be a plain relative path inside the target
/// (no `..`, no root, no drive prefix): manifests come from the backup target,
/// which restore must not trust to name files outside it.
pub(crate) fn safe_relative(path: &str) -> crate::error::Result<&Path> {
    use std::path::Component;
    let p = Path::new(path);
    let ok = !path.is_empty() && p.components().all(|c| matches!(c, Component::Normal(_)));
    if ok {
        Ok(p)
    } else {
        Err(LivenError::Integrity(format!(
            "backup manifest contains an unsafe path {path:?}"
        )))
    }
}

/// A manifest-supplied file *name* must be a single plain component.
pub(crate) fn safe_name(name: &str) -> crate::error::Result<&str> {
    let p = safe_relative(name)?;
    if p.components().count() == 1 {
        Ok(name)
    } else {
        Err(LivenError::Integrity(format!(
            "backup manifest contains an unsafe file name {name:?}"
        )))
    }
}

fn safe_hash(hash: &str) -> crate::error::Result<&str> {
    if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(hash)
    } else {
        Err(LivenError::Integrity(format!(
            "backup manifest contains a malformed hash {hash:?}"
        )))
    }
}

/// Check every file listed in the manifest against its recorded length and
/// hash, and every manifest-supplied path and name for safety.
pub fn verify_manifest(manifest: &BackupManifest, target: &Path) -> crate::error::Result<()> {
    let body = &manifest.body;
    for segment in &body.segments {
        let path = target.join(safe_relative(&segment.file)?);
        verify_file(&path, segment.file_len, safe_hash(&segment.content_hash)?)?;
    }
    for key in &body.keys.files {
        safe_name(&key.name)?;
        let path = target.join(object_path(safe_hash(&key.hash)?));
        verify_file(&path, key.len, &key.hash)?;
    }
    if let Some(integrity) = &body.integrity {
        verify_file(
            &target.join(object_path(safe_hash(&integrity.log_hash)?)),
            integrity.log_len,
            &integrity.log_hash,
        )?;
        for anchor in &integrity.anchors {
            safe_name(&anchor.name)?;
            let path = target.join(object_path(safe_hash(&anchor.hash)?));
            verify_file(&path, anchor.len, &anchor.hash)?;
        }
    }
    if let Some(snapshot) = &body.snapshot {
        let path = target.join(safe_relative(&snapshot.file)?);
        verify_file(&path, snapshot.len, safe_hash(&snapshot.hash)?)?;
    }
    if body.shred.present {
        verify_file(
            &target.join(object_path(safe_hash(&body.shred.hash)?)),
            body.shred.len,
            &body.shred.hash,
        )?;
    }
    Ok(())
}

pub(crate) fn verify_file(
    path: &Path,
    expected_len: u64,
    expected_hash: &str,
) -> crate::error::Result<()> {
    let bytes = fs::read(path).map_err(|e| {
        LivenError::Integrity(format!(
            "backup file {} is missing or unreadable: {e}",
            path.display()
        ))
    })?;
    if bytes.len() as u64 != expected_len {
        return Err(LivenError::Integrity(format!(
            "backup file {} has {} bytes but the manifest recorded {expected_len}",
            path.display(),
            bytes.len()
        )));
    }
    let actual = hex(blake3::hash(&bytes).as_bytes());
    if actual != expected_hash {
        return Err(LivenError::Integrity(format!(
            "backup file {} failed its content hash",
            path.display()
        )));
    }
    Ok(())
}

/// Store `bytes` at `objects/<blake3>` (if not already present) and return the
/// hex hash. Objects are immutable once written.
fn put_object(target: &Path, bytes: &[u8]) -> crate::error::Result<String> {
    let hash = hex(blake3::hash(bytes).as_bytes());
    let dest = target.join(object_path(&hash));
    if !dest.exists() {
        write_atomic(&dest, bytes)?;
    }
    Ok(hash)
}

/// Copy a file to `dest` if it is not already present. Sealed segments are
/// content-addressed, so an existing destination with the same name is already
/// the same bytes.
fn copy_file_if_absent(source: &Path, dest: &Path) -> crate::error::Result<()> {
    if dest.exists() {
        return Ok(());
    }
    let bytes = fs::read(source).map_err(LivenError::Io)?;
    write_atomic(dest, &bytes)
}

/// Copy `[0, len)` of `source` into `dir` as `<id>-prefix-<hash>.liven`,
/// returning the BLAKE3 hash of the copied prefix, its frame statistics and the
/// detected on-disk format version.
fn copy_prefix(
    source: &Path,
    dir: &Path,
    id: u64,
    len: u64,
) -> crate::error::Result<([u8; 32], u64, u64, u64, u8)> {
    let mut file = File::open(source).map_err(LivenError::Io)?;
    let mut bytes = vec![0u8; len as usize];
    file.read_exact(&mut bytes).map_err(|e| {
        LivenError::Storage(format!(
            "backup: could not read active prefix of segment {id} ({len} bytes): {e}"
        ))
    })?;
    let hash = *blake3::hash(&bytes).as_bytes();
    let (first_seq, last_seq, frame_count, format_version) = scan_prefix_frames(&bytes);
    let dest = dir.join(format!("{id}-prefix-{}.liven", hex(&hash)));
    write_atomic(&dest, &bytes)?;
    Ok((hash, first_seq, last_seq, frame_count, format_version))
}

/// Determine the on-disk format version from a segment's leading bytes.
fn detect_version(bytes: &[u8]) -> u8 {
    if bytes.len() >= 10 && bytes[..8] == SEGMENT_MAGIC {
        match u16::from_be_bytes([bytes[8], bytes[9]]) {
            3 => 3,
            _ => 2,
        }
    } else {
        1
    }
}

/// Parse frame headers in an active-segment prefix. The prefix ends on a frame
/// boundary (`active_size` only advances after a complete frame is fsynced).
fn scan_prefix_frames(bytes: &[u8]) -> (u64, u64, u64, u8) {
    let format_version = detect_version(bytes);
    let header_len = if format_version >= 2 { 64 } else { 0 };
    let mut offset = header_len;
    let mut first_seq: Option<u64> = None;
    let mut last_seq = 0u64;
    let mut frame_count = 0u64;
    while offset + 26 <= bytes.len() {
        let h = &bytes[offset..offset + 26];
        let seq = u64::from_be_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]]);
        let payload_len = u32::from_be_bytes([h[18], h[19], h[20], h[21]]) as usize;
        let frame_len = 26usize.saturating_add(payload_len);
        if offset + frame_len > bytes.len() {
            break;
        }
        first_seq = Some(first_seq.map_or(seq, |v| v.min(seq)));
        last_seq = last_seq.max(seq);
        frame_count += 1;
        offset += frame_len;
    }
    (
        first_seq.unwrap_or(0),
        last_seq,
        frame_count,
        format_version,
    )
}

fn read_prefix(path: &Path, len: u64) -> crate::error::Result<Vec<u8>> {
    let mut file = File::open(path).map_err(LivenError::Io)?;
    let mut bytes = vec![0u8; len as usize];
    file.read_exact(&mut bytes).map_err(LivenError::Io)?;
    Ok(bytes)
}

/// Write `bytes` to a temporary file, fsync it, then rename into place and fsync
/// the containing directory.
fn write_atomic(path: &Path, bytes: &[u8]) -> crate::error::Result<()> {
    let dir = path
        .parent()
        .ok_or_else(|| LivenError::Storage("backup destination has no parent".to_string()))?;
    fs::create_dir_all(dir).map_err(LivenError::Io)?;
    // Unique per process *and* per call: two backups running at once into the
    // same target must never share (and truncate) a temp file.
    let tmp = dir.join(format!(
        ".{}.tmp.{}.{:016x}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("backup"),
        std::process::id(),
        rand::random::<u64>()
    ));
    let written = (|| -> std::io::Result<()> {
        let mut out = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        out.write_all(bytes)?;
        out.sync_all()
    })();
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        return Err(LivenError::Io(e));
    }
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(LivenError::Io(e));
    }
    sync_data_dir(dir).map_err(LivenError::Io)?;
    Ok(())
}

/// File name of the shred ledger, kept in a backup target and in the backup
/// root. It lists every destroyed tenant key, so restoring a backup taken
/// before a shred cannot bring that key (and the tenant's data) back.
pub const SHRED_LEDGER: &str = "shred-ledger.log";

/// One destroyed key in the shred ledger (one JSON object per line). Entries
/// are signed with the integrity signing key when the database has one
/// (tamper-evidence level); restore checks them against its [`TrustPolicy`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShredLedgerEntry {
    pub tenant: String,
    pub index: u32,
    pub recorded_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite: Option<u8>,
    /// Hex public key of the signer (Ed25519 or hybrid).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    /// Base64 signature over [`ShredLedgerEntry::signed_bytes`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

impl ShredLedgerEntry {
    /// The bytes a ledger signature covers.
    pub fn signed_bytes(&self) -> Vec<u8> {
        format!(
            "liven/shred-ledger/v1\n{}\n{}\n{}",
            self.tenant, self.index, self.recorded_ms
        )
        .into_bytes()
    }

    /// Id of the key that validly signed this entry (see
    /// [`crate::integrity::public_key_id`]), or `None` if it is unsigned.
    pub fn verified_signer(&self) -> crate::error::Result<Option<[u8; 32]>> {
        let (Some(suite), Some(public), Some(signature)) = (
            self.suite,
            self.public_key.as_deref(),
            self.signature.as_deref(),
        ) else {
            return Ok(None);
        };
        let public = crate::security::hex_decode(public).map_err(|_| {
            LivenError::Integrity("shred ledger entry has a malformed public key".to_string())
        })?;
        let signature = base64_decode(signature)?;
        crate::integrity::verify_with_public_key(suite, &public, &self.signed_bytes(), &signature)?;
        Ok(Some(crate::integrity::public_key_id(&public)))
    }
}

/// Read a shred ledger. A missing file is an empty ledger. A torn final line
/// (a crash mid-append) is ignored; any other unreadable line fails closed.
pub fn read_shred_ledger(path: &Path) -> crate::error::Result<Vec<ShredLedgerEntry>> {
    let raw = match fs::read(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(LivenError::Io(e)),
    };
    let text = String::from_utf8_lossy(&raw);
    let complete = text.ends_with('\n');
    let lines: Vec<&str> = text.lines().collect();
    let mut out = Vec::with_capacity(lines.len());
    for (i, line) in lines.iter().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<ShredLedgerEntry>(line) {
            Ok(entry) => out.push(entry),
            Err(_) if i + 1 == lines.len() && !complete => {
                warn!(
                    "ignoring torn final line in shred ledger {}",
                    path.display()
                );
            }
            Err(e) => {
                return Err(LivenError::Integrity(format!(
                    "shred ledger {} line {} is unreadable: {e}",
                    path.display(),
                    i + 1
                )));
            }
        }
    }
    Ok(out)
}

/// Append to `<dir>/shred-ledger.log` every `(tenant, index)` it does not list
/// yet. Idempotent. Returns how many entries were added.
pub(crate) fn sync_shred_ledger(
    dir: &Path,
    keys: &[(String, u32)],
    signer: Option<&crate::integrity::Integrity>,
) -> crate::error::Result<usize> {
    if keys.is_empty() {
        return Ok(0);
    }
    let path = dir.join(SHRED_LEDGER);
    let known: std::collections::HashSet<(String, u32)> = read_shred_ledger(&path)?
        .into_iter()
        .map(|e| (e.tenant, e.index))
        .collect();
    let recorded_ms = now_ms();
    let mut lines = String::new();
    let mut added = 0usize;
    for (tenant, index) in keys {
        if known.contains(&(tenant.clone(), *index)) {
            continue;
        }
        let mut entry = ShredLedgerEntry {
            tenant: tenant.clone(),
            index: *index,
            recorded_ms,
            suite: None,
            public_key: None,
            signature: None,
        };
        if let Some(integrity) = signer
            && let Some(signed) = integrity.sign_message(&entry.signed_bytes())?
            && let Some(public) = signed.public_key
        {
            entry.suite = Some(signed.suite);
            entry.public_key = Some(hex(&public));
            entry.signature = Some(base64_encode(&signed.signature));
        }
        lines.push_str(
            &serde_json::to_string(&entry)
                .map_err(|e| LivenError::Storage(format!("shred ledger encoding: {e}")))?,
        );
        lines.push('\n');
        added += 1;
    }
    if added == 0 {
        return Ok(0);
    }
    fs::create_dir_all(dir).map_err(LivenError::Io)?;
    let existed = path.exists();
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(LivenError::Io)?;
    // A previous crash may have left a torn line without a newline: start on a
    // fresh line so the new entries parse.
    if existed && file.metadata().map_err(LivenError::Io)?.len() > 0 {
        let raw = fs::read(&path).map_err(LivenError::Io)?;
        if raw.last() != Some(&b'\n') {
            file.write_all(b"\n").map_err(LivenError::Io)?;
        }
    }
    file.write_all(lines.as_bytes()).map_err(LivenError::Io)?;
    file.sync_all().map_err(LivenError::Io)?;
    if !existed {
        sync_data_dir(dir).map_err(LivenError::Io)?;
    }
    Ok(added)
}

fn hex(bytes: &[u8]) -> String {
    crate::security::hex_encode(bytes)
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn base64_decode(value: &str) -> crate::error::Result<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(value)
        .map_err(|e| LivenError::Integrity(format!("backup signature base64: {e}")))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
