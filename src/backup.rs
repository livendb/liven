//! Hot backup (Phase 2, increment 4).
//!
//! A backup takes a brief write barrier to fix a **cut** (a durable sequence
//! number, the active segment prefix length, the set of sealed segments and a
//! manifest prefix), then copies everything while ordinary writes continue.
//! Compaction and retention take the backup write lock before they unlink, so a
//! segment the backup enumerated can never disappear underneath it.
//!
//! Target layout:
//!
//! ```text
//! target/
//!   segments/<id>-<content-hash>.liven   sealed segments
//!   segments/<id>-prefix-<hash>.liven    active segment prefix [0, cut_offset)
//!   snapshots/<watermark>.snap
//!   backups/<backup_id>.manifest         signed
//!   integrity.log
//!   anchors/<seq>.anchor
//!   keys/manifest.log
//!   keys/<index>.key                     wrapped DEKs only
//!   shred.log
//! ```
//!
//! The manifest is signed with the integrity signer (Ed25519 by default). Every
//! copied file is re-hashed and the target directory is fsynced before success
//! is reported.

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
pub const BACKUP_MANIFEST_VERSION: u32 = 1;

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

/// A copied auxiliary file (key file, anchor, snapshot).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFile {
    pub name: String,
    pub len: u64,
    pub hash: String,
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
    pub body: BackupManifestBody,
}

impl BackupManifest {
    fn unsigned(body: BackupManifestBody) -> Self {
        Self {
            magic: BACKUP_MANIFEST_MAGIC.to_string(),
            version: BACKUP_MANIFEST_VERSION,
            suite: ANCHOR_SUITE_NONE,
            signer: "none".to_string(),
            signature: String::new(),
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
    let (_read, cut) = engine.backup_barrier()?;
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
    let snapshots_dir = target.join("snapshots");
    let backups_dir = target.join("backups");
    let anchors_dir = target.join("anchors");
    let keys_dir = target.join("keys");
    for dir in [
        &segments_dir,
        &snapshots_dir,
        &backups_dir,
        &anchors_dir,
        &keys_dir,
    ] {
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
        let hash = blake3::hash(&bytes);
        let dest = keys_dir.join(name);
        write_atomic(&dest, &bytes)?;
        if name == "manifest.log" {
            key_manifest_hash = hex(hash.as_bytes());
        }
        key_files.push(BackupFile {
            name: name.clone(),
            len: *len,
            hash: hex(hash.as_bytes()),
        });
    }

    // Integrity manifest prefix and matching anchors.
    let integrity = if let Some(cut_integrity) = cut.integrity {
        let log_source = data_dir.join(crate::integrity::INTEGRITY_LOG);
        let log_bytes = read_prefix(&log_source, cut_integrity.log_len)?;
        let log_hash = *blake3::hash(&log_bytes).as_bytes();
        write_atomic(&target.join(crate::integrity::INTEGRITY_LOG), &log_bytes)?;

        let mut anchors: Vec<BackupFile> = Vec::with_capacity(cut.anchors.len());
        for (name, len) in &cut.anchors {
            let source = data_dir.join(crate::integrity::ANCHORS_DIR).join(name);
            let bytes = read_prefix(&source, *len)?;
            write_atomic(&anchors_dir.join(name), &bytes)?;
            anchors.push(BackupFile {
                name: name.clone(),
                len: *len,
                hash: hex(blake3::hash(&bytes).as_bytes()),
            });
        }
        Some(BackupIntegrity {
            seq: cut_integrity.seq,
            head: hex(&cut_integrity.head),
            log_len: cut_integrity.log_len,
            log_hash: hex(&log_hash),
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
                let file = format!("snapshots/{watermark:020}.snap");
                write_atomic(&target.join(&file), &bytes)?;
                Some(BackupSnapshot {
                    watermark: *watermark,
                    file,
                    len: bytes.len() as u64,
                    hash: hex(blake3::hash(&bytes).as_bytes()),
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
        write_atomic(&target.join(SHRED_LOG), &shred_bytes)?;
        BackupSidecar {
            present: true,
            len: shred_bytes.len() as u64,
            hash: hex(blake3::hash(&shred_bytes).as_bytes()),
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
        && let Some((suite, signer, signature)) = integrity.sign_message(&signed_bytes)?
    {
        manifest.suite = suite;
        manifest.signer = signer;
        manifest.signature = base64_encode(&signature);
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
    for dir in [
        &target.join("segments"),
        &target.join("snapshots"),
        &target.join("keys"),
        &target.join("anchors"),
        &backups_dir,
        target,
    ] {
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
    })
}

/// Read a backup manifest and verify the signature plus every copied file.
///
/// Verification is self-contained for unsigned manifests and Ed25519 ones (the
/// public key is carried in `signer`). Vault-signed manifests cannot be verified
/// offline and are rejected with an explicit error.
pub fn verify_backup(manifest_path: &Path) -> crate::error::Result<BackupManifest> {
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
            "unsupported backup manifest version {}",
            manifest.version
        )));
    }
    // backups/<id>.manifest -> backup target root.
    let target = manifest_path
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| LivenError::Storage("backup manifest has no target".to_string()))?;
    verify_signature(&manifest)?;
    verify_manifest(&manifest, target)?;
    Ok(manifest)
}

fn verify_signature(manifest: &BackupManifest) -> crate::error::Result<()> {
    match manifest.suite {
        ANCHOR_SUITE_NONE => Ok(()),
        ANCHOR_SUITE_ED25519 => {
            #[cfg(feature = "integrity")]
            {
                use ed25519_dalek::{Signature, VerifyingKey};
                let message = manifest.signed_bytes()?;
                let pub_hex = manifest.signer.strip_prefix("ed25519:").ok_or_else(|| {
                    LivenError::Integrity(format!(
                        "Ed25519 manifest has a malformed signer id {:?}",
                        manifest.signer
                    ))
                })?;
                let pub_bytes = crate::security::hex_decode(pub_hex)
                    .map_err(|e| LivenError::Integrity(format!("manifest signer id: {e}")))?;
                let pub_arr: [u8; 32] = pub_bytes.try_into().map_err(|_| {
                    LivenError::Integrity("manifest Ed25519 public key has the wrong length".into())
                })?;
                let key = VerifyingKey::from_bytes(&pub_arr).map_err(|e| {
                    LivenError::Integrity(format!("manifest Ed25519 public key: {e}"))
                })?;
                let sig_bytes = base64_decode(&manifest.signature)?;
                let sig_arr: [u8; 64] = sig_bytes.try_into().map_err(|_| {
                    LivenError::Integrity("manifest Ed25519 signature has the wrong length".into())
                })?;
                key.verify_strict(&message, &Signature::from_bytes(&sig_arr))
                    .map_err(|_| {
                        LivenError::Integrity(
                            "backup manifest signature verification failed".into(),
                        )
                    })
            }
            #[cfg(not(feature = "integrity"))]
            {
                Err(LivenError::Config(
                    "backup manifest is signed but this build lacks the 'integrity' feature"
                        .to_string(),
                ))
            }
        }
        ANCHOR_SUITE_VAULT_ED25519 => Err(LivenError::Config(
            "Vault-signed backup manifests require a Vault provider to verify".to_string(),
        )),
        other => Err(LivenError::Integrity(format!(
            "unknown backup manifest signature suite {other}"
        ))),
    }
}

/// Check every file listed in the manifest against its recorded length and hash.
pub fn verify_manifest(manifest: &BackupManifest, target: &Path) -> crate::error::Result<()> {
    let body = &manifest.body;
    for segment in &body.segments {
        let path = target.join(&segment.file);
        verify_file(&path, segment.file_len, &segment.content_hash)?;
    }
    for key in &body.keys.files {
        let path = target.join("keys").join(&key.name);
        verify_file(&path, key.len, &key.hash)?;
    }
    if let Some(integrity) = &body.integrity {
        verify_file(
            &target.join(crate::integrity::INTEGRITY_LOG),
            integrity.log_len,
            &integrity.log_hash,
        )?;
        for anchor in &integrity.anchors {
            let path = target
                .join(crate::integrity::ANCHORS_DIR)
                .join(&anchor.name);
            verify_file(&path, anchor.len, &anchor.hash)?;
        }
    }
    if let Some(snapshot) = &body.snapshot {
        verify_file(&target.join(&snapshot.file), snapshot.len, &snapshot.hash)?;
    }
    if body.shred.present {
        verify_file(&target.join(SHRED_LOG), body.shred.len, &body.shred.hash)?;
    }
    Ok(())
}

fn verify_file(path: &Path, expected_len: u64, expected_hash: &str) -> crate::error::Result<()> {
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
    let tmp = dir.join(format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("backup"),
        std::process::id()
    ));
    {
        let mut out = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(LivenError::Io)?;
        out.write_all(bytes).map_err(LivenError::Io)?;
        out.sync_all().map_err(LivenError::Io)?;
    }
    fs::rename(&tmp, path).map_err(LivenError::Io)?;
    sync_data_dir(dir).map_err(LivenError::Io)?;
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    crate::security::hex_encode(bytes)
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[cfg(feature = "integrity")]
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
