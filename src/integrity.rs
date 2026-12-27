//! Integrity manifest, segment content hashes and signed anchors (Phase 2).
//!
//! Two levels are supported:
//!
//! * **Corruption detection** — an append-only BLAKE3 hash chain plus external
//!   anchors. This detects accidental corruption and truncation, but is not
//!   tamper-proof: an attacker who can write the data directory can rewrite the
//!   chain.
//! * **Tamper evidence** — the same chain, with anchors signed by a key stored
//!   outside the data directory (or a Vault Transit signing key). Verification
//!   fails closed on a bad signature or a rollback relative to the external
//!   anchor.
//!
//! The manifest records *segment-set changes*, never segment contents. Each
//! sealed segment's BLAKE3 content hash is recorded once.

use crate::error::LivenError;
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Manifest file name under the data directory.
pub const INTEGRITY_LOG: &str = "integrity.log";
/// Per-anchor files live here.
pub const ANCHORS_DIR: &str = "anchors";
/// Anchor file magic.
pub const ANCHOR_MAGIC: &str = "LIVANCH1";
/// Anchor signature suites.
pub const ANCHOR_SUITE_NONE: u8 = 0;
pub const ANCHOR_SUITE_ED25519: u8 = 1;
pub const ANCHOR_SUITE_VAULT_ED25519: u8 = 2;
/// Hybrid Ed25519 + ML-DSA-65: both signatures must verify.
pub const ANCHOR_SUITE_HYBRID_ED25519_MLDSA65: u8 = 3;

/// The 32-byte identity a verifier pins for a public key: the Ed25519 key
/// itself, or the BLAKE3 hash of a hybrid verify key (1984 bytes).
pub fn public_key_id(public_key: &[u8]) -> [u8; 32] {
    match <[u8; 32]>::try_from(public_key) {
        Ok(ed25519) => ed25519,
        Err(_) => *blake3::hash(public_key).as_bytes(),
    }
}

const ANCHOR_DOMAIN: &[u8] = b"liven/integrity-anchor/v1\0";
const ZERO_HASH: [u8; 32] = [0u8; 32];

/// Selected integrity strength.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegrityLevel {
    Corruption,
    TamperEvidence,
}

impl IntegrityLevel {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "corruption" | "corruption-detection" | "hash" => Some(Self::Corruption),
            "tamper" | "tamper-evidence" | "signed" => Some(Self::TamperEvidence),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Corruption => "corruption",
            Self::TamperEvidence => "tamper",
        }
    }
}

/// When sealed segment content hashes are verified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyOnOpen {
    /// Verify the manifest chain, anchors, segment existence and recorded
    /// length. Content hashes are checked by the background scrub.
    Cheap,
    /// Verify every sealed segment's content hash synchronously during open.
    Full,
    /// Do not inspect sealed segments during open.
    Off,
}

impl VerifyOnOpen {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cheap" | "length" | "true" => Some(Self::Cheap),
            "full" | "hash" => Some(Self::Full),
            "off" | "none" | "false" => Some(Self::Off),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cheap => "cheap",
            Self::Full => "full",
            Self::Off => "off",
        }
    }
}

/// Runtime integrity state, exposed for status reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntegrityStatus {
    Disabled,
    Bootstrapping,
    Ready,
    Degraded(String),
}

impl IntegrityStatus {
    pub fn label(&self) -> &str {
        match self {
            Self::Disabled => "disabled",
            Self::Bootstrapping => "bootstrapping",
            Self::Ready => "ready",
            Self::Degraded(_) => "degraded",
        }
    }
}

/// Vault Transit signing settings for tamper-evidence anchors. The signing key
/// must be an `ed25519` Transit key and is addressed through the existing
/// loopback/unix Vault client.
#[derive(Debug, Clone)]
pub struct VaultSigningConfig {
    pub address: String,
    pub token: Option<String>,
    pub token_file: Option<PathBuf>,
    pub namespace: Option<String>,
    pub mount: String,
    pub key_name: String,
}

/// Runtime configuration for the integrity layer.
#[derive(Debug, Clone)]
pub struct IntegrityOptions {
    pub enabled: bool,
    pub level: IntegrityLevel,
    pub anchor_interval: u64,
    pub external_anchor_path: Option<PathBuf>,
    pub require_external_anchor: bool,
    pub signing_key_path: Option<PathBuf>,
    pub signing_key_env: Option<String>,
    pub vault_signing: Option<VaultSigningConfig>,
    pub bootstrap: bool,
    pub verify_on_open: VerifyOnOpen,
    pub scrub: bool,
    pub warn_only_read_only: bool,
}

impl Default for IntegrityOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            level: IntegrityLevel::Corruption,
            anchor_interval: 1024,
            external_anchor_path: None,
            require_external_anchor: false,
            signing_key_path: None,
            signing_key_env: None,
            vault_signing: None,
            bootstrap: true,
            verify_on_open: VerifyOnOpen::Cheap,
            scrub: true,
            warn_only_read_only: true,
        }
    }
}

impl IntegrityOptions {
    pub fn level(mut self, level: IntegrityLevel) -> Self {
        self.level = level;
        self
    }

    pub fn external_anchor_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.external_anchor_path = Some(path.into());
        self
    }

    pub fn require_external_anchor(mut self, required: bool) -> Self {
        self.require_external_anchor = required;
        self
    }

    pub fn signing_key_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.signing_key_path = Some(path.into());
        self
    }

    pub fn bootstrap(mut self, bootstrap: bool) -> Self {
        self.bootstrap = bootstrap;
        self
    }

    pub fn verify_on_open(mut self, verify: VerifyOnOpen) -> Self {
        self.verify_on_open = verify;
        self
    }

    pub fn scrub(mut self, scrub: bool) -> Self {
        self.scrub = scrub;
        self
    }
}

/// A sealed segment's content summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedSegment {
    pub segment_id: u64,
    pub file_len: u64,
    pub content_hash: [u8; 32],
    pub first_seq: u64,
    pub last_seq: u64,
    pub frame_count: u64,
    pub format_version: u8,
}

/// The manifest event set. JSON is deliberately extensible so later Phase 2
/// increments can add snapshot/backup/restore records without breaking readers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IntegrityEvent {
    SegmentSealed {
        segment_id: u64,
        file_len: u64,
        content_hash: String,
        first_seq: u64,
        last_seq: u64,
        frame_count: u64,
        format_version: u8,
        reason: String,
    },
    /// Offline repair changed a segment. The event records both sides so an
    /// operator can audit exactly what repair rewrote.
    RepairRebaseline {
        segment_id: u64,
        old_file_len: u64,
        old_content_hash: String,
        new_file_len: u64,
        new_content_hash: String,
        reason: String,
    },
    Compacted {
        inputs: Vec<u64>,
        outputs: Vec<u64>,
        reason: String,
    },
    RetentionDeleted {
        ids: Vec<u64>,
        as_of_seq: u64,
        reason: String,
    },
    ShredPurged {
        tenant: String,
        key_indices: Vec<u32>,
        segments: Vec<u64>,
        at_seq: u64,
    },
    Snapshot {
        watermark: u64,
        snapshot_hash: String,
    },
    Backup {
        backup_id: String,
        cut_seq: u64,
        manifest_hash: String,
    },
    Restore {
        backup_id: String,
        to_seq: u64,
        operator: String,
    },
}

impl IntegrityEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::SegmentSealed { .. } => "segment_sealed",
            Self::RepairRebaseline { .. } => "repair_rebaseline",
            Self::Compacted { .. } => "compacted",
            Self::RetentionDeleted { .. } => "retention_deleted",
            Self::ShredPurged { .. } => "shred_purged",
            Self::Snapshot { .. } => "snapshot",
            Self::Backup { .. } => "backup",
            Self::Restore { .. } => "restore",
        }
    }
}

/// One parsed manifest entry.
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub seq: u64,
    pub hash: [u8; 32],
    pub event: IntegrityEvent,
}

/// Outcome of opening the integrity layer. `manager` is `None` when integrity is
/// disabled or a read-only directory was explicitly tolerated.
pub struct IntegrityOpen {
    pub manager: Option<Arc<Integrity>>,
    pub status: IntegrityStatus,
}

/// Incremental BLAKE3 hasher for the active or compaction-output segment.
/// All calls are serialized by the caller under `active_file` or a local
/// compaction loop; the hasher never reads or decrypts a segment.
#[derive(Debug, Clone)]
pub struct SegmentHashState {
    segment_id: u64,
    format_version: u8,
    hasher: Option<blake3::Hasher>,
    file_len: u64,
    first_seq: Option<u64>,
    last_seq: u64,
    frame_count: u64,
}

impl SegmentHashState {
    pub fn empty(format_version: u8) -> Self {
        Self {
            segment_id: 0,
            format_version,
            hasher: None,
            file_len: 0,
            first_seq: None,
            last_seq: 0,
            frame_count: 0,
        }
    }

    pub fn new(segment_id: u64, format_version: u8, header: &[u8]) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(header);
        Self {
            segment_id,
            format_version,
            hasher: Some(hasher),
            file_len: header.len() as u64,
            first_seq: None,
            last_seq: 0,
            frame_count: 0,
        }
    }

    /// Reconstruct the hasher for an existing segment. Used during recovery and
    /// bootstrap, never on the append hot path.
    pub fn from_file(path: &Path, segment_id: u64) -> crate::error::Result<Self> {
        let bytes = fs::read(path).map_err(LivenError::Io)?;
        let header_version = if bytes.len() >= 10 && bytes[..8] == crate::storage::SEGMENT_MAGIC {
            u16::from_be_bytes([bytes[8], bytes[9]])
        } else {
            0
        };
        let footer = crate::storage::footer::Footer::find(&bytes);
        let format_version = if footer.is_some() || header_version == 3 {
            3
        } else if header_version == 2 {
            2
        } else {
            1
        };
        let header_len = if format_version >= 2 && bytes.len() >= 64 {
            64
        } else {
            0
        };
        // The manifest hash covers the whole file, including the footer.
        let mut hasher = blake3::Hasher::new();
        hasher.update(&bytes);
        let frame_end = footer
            .as_ref()
            .map_or(bytes.len(), |(_, start)| *start as usize);
        let mut offset = header_len;
        let mut first_seq: Option<u64> = None;
        let mut last_seq = 0u64;
        let mut frame_count = 0u64;
        while offset + 26 <= frame_end {
            let h = &bytes[offset..offset + 26];
            let seq = u64::from_be_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]]);
            let payload_len = u32::from_be_bytes([h[18], h[19], h[20], h[21]]) as usize;
            let frame_len = 26usize.saturating_add(payload_len);
            if offset + frame_len > frame_end {
                break;
            }
            first_seq = Some(first_seq.map_or(seq, |v| v.min(seq)));
            last_seq = last_seq.max(seq);
            frame_count += 1;
            offset += frame_len;
        }
        Ok(Self {
            segment_id,
            format_version,
            hasher: Some(hasher),
            file_len: bytes.len() as u64,
            first_seq,
            last_seq,
            frame_count,
        })
    }

    pub fn update_frames(&mut self, bytes: &[u8], first_seq: u64, last_seq: u64, frame_count: u64) {
        if let Some(hasher) = &mut self.hasher {
            hasher.update(bytes);
        }
        self.file_len += bytes.len() as u64;
        if frame_count > 0 {
            self.first_seq = Some(self.first_seq.map_or(first_seq, |v| v.min(first_seq)));
            self.last_seq = self.last_seq.max(last_seq);
            self.frame_count += frame_count;
        }
    }

    /// Hash of the bytes fed so far (header + frames), without consuming the
    /// state. Used to build the footer before the footer bytes are hashed in.
    pub fn content_hash_so_far(&self) -> Option<[u8; 32]> {
        self.hasher
            .as_ref()
            .map(|hasher| *hasher.clone().finalize().as_bytes())
    }

    /// Append bytes to the content hash without extracting frame metadata.
    /// Used for the footer, so the manifest hash covers it.
    pub fn update_bytes(&mut self, bytes: &[u8]) {
        if let Some(hasher) = &mut self.hasher {
            hasher.update(bytes);
        }
        self.file_len += bytes.len() as u64;
    }

    pub fn frame_count(&self) -> u64 {
        self.frame_count
    }

    pub fn seal(&mut self) -> Option<SealedSegment> {
        let hasher = self.hasher.take()?;
        Some(SealedSegment {
            segment_id: self.segment_id,
            file_len: self.file_len,
            content_hash: *hasher.finalize().as_bytes(),
            first_seq: self.first_seq.unwrap_or(0),
            last_seq: self.last_seq,
            frame_count: self.frame_count,
            format_version: self.format_version,
        })
    }

    pub fn segment_id(&self) -> u64 {
        self.segment_id
    }

    pub fn file_len(&self) -> u64 {
        self.file_len
    }
}

/// Hash an existing segment without decrypting or re-encoding it.
pub fn hash_segment_file(path: &Path, segment_id: u64) -> crate::error::Result<SealedSegment> {
    let mut state = SegmentHashState::from_file(path, segment_id)?;
    state.seal().ok_or_else(|| {
        LivenError::Integrity(format!(
            "could not finalize content hash for segment {segment_id}"
        ))
    })
}

/// Signing surface for tamper-evidence anchors.
pub trait IntegritySigner: Send + Sync {
    fn suite(&self) -> u8;
    fn signer_id(&self) -> String;
    fn sign(&self, message: &[u8]) -> crate::error::Result<Vec<u8>>;
    fn verify(&self, message: &[u8], signature: &[u8]) -> crate::error::Result<()>;
    /// The public key that verifies `signature` (32 bytes for Ed25519, 1984 for
    /// hybrid), so a verifier can check it offline against a pinned copy.
    /// `None` when unknown.
    fn public_key_for(&self, _signature: &[u8]) -> crate::error::Result<Option<Vec<u8>>> {
        Ok(None)
    }
}

/// A message signed by the integrity signer, with the public key needed to
/// verify it offline (see [`Integrity::sign_message`]).
#[derive(Debug, Clone)]
pub struct SignedMessage {
    pub suite: u8,
    pub signer: String,
    pub signature: Vec<u8>,
    pub public_key: Option<Vec<u8>>,
}

#[cfg(feature = "integrity")]
struct Ed25519Signer {
    key: ed25519_dalek::SigningKey,
    id: String,
}

#[cfg(feature = "integrity")]
impl Ed25519Signer {
    fn from_seed(seed: [u8; 32]) -> Self {
        use ed25519_dalek::SigningKey;
        let key = SigningKey::from_bytes(&seed);
        let id = format!("ed25519:{}", hex(&key.verifying_key().to_bytes()));
        Self { key, id }
    }
}

#[cfg(feature = "integrity")]
impl IntegritySigner for Ed25519Signer {
    fn suite(&self) -> u8 {
        ANCHOR_SUITE_ED25519
    }

    fn signer_id(&self) -> String {
        self.id.clone()
    }

    fn sign(&self, message: &[u8]) -> crate::error::Result<Vec<u8>> {
        use ed25519_dalek::Signer as _;
        Ok(self.key.sign(message).to_bytes().to_vec())
    }

    fn verify(&self, message: &[u8], signature: &[u8]) -> crate::error::Result<()> {
        use ed25519_dalek::Signature;
        let bytes: [u8; 64] = signature.try_into().map_err(|_| {
            LivenError::Integrity("invalid Ed25519 anchor signature length".to_string())
        })?;
        let sig = Signature::from_bytes(&bytes);
        self.key
            .verifying_key()
            .verify_strict(message, &sig)
            .map_err(|_| LivenError::Integrity("anchor signature verification failed".to_string()))
    }

    fn public_key_for(&self, _signature: &[u8]) -> crate::error::Result<Option<Vec<u8>>> {
        Ok(Some(self.key.verifying_key().to_bytes().to_vec()))
    }
}

/// Hybrid Ed25519 + ML-DSA-65 signer: anchors and manifests stay unforgeable
/// unless *both* schemes are broken.
#[cfg(all(feature = "integrity", feature = "pqc"))]
struct HybridSigner {
    key: crate::pqc::HybridSigningKey,
    public: crate::pqc::HybridVerifyKey,
    id: String,
}

#[cfg(all(feature = "integrity", feature = "pqc"))]
impl HybridSigner {
    fn from_bytes(bytes: &[u8]) -> crate::error::Result<Self> {
        let key = crate::pqc::HybridSigningKey::from_bytes(bytes)
            .map_err(|e| LivenError::Config(format!("hybrid integrity signing key: {e}")))?;
        let public = key.public();
        let id = format!("hybrid:{}", hex(&public_key_id(public.as_bytes())));
        Ok(Self { key, public, id })
    }
}

#[cfg(all(feature = "integrity", feature = "pqc"))]
impl IntegritySigner for HybridSigner {
    fn suite(&self) -> u8 {
        ANCHOR_SUITE_HYBRID_ED25519_MLDSA65
    }

    fn signer_id(&self) -> String {
        self.id.clone()
    }

    fn sign(&self, message: &[u8]) -> crate::error::Result<Vec<u8>> {
        Ok(self.key.sign(message))
    }

    fn verify(&self, message: &[u8], signature: &[u8]) -> crate::error::Result<()> {
        self.public
            .verify(message, signature)
            .map_err(|_| LivenError::Integrity("anchor signature verification failed".to_string()))
    }

    fn public_key_for(&self, _signature: &[u8]) -> crate::error::Result<Option<Vec<u8>>> {
        Ok(Some(self.public.as_bytes().to_vec()))
    }
}

/// Verify `signature` over `message` against `public_key` for `suite`
/// (offline: no configured signer needed). Vault signatures are passed as the
/// raw `vault:v<N>:<base64>` bytes.
pub fn verify_with_public_key(
    suite: u8,
    public_key: &[u8],
    message: &[u8],
    signature: &[u8],
) -> crate::error::Result<()> {
    let bad = || LivenError::Integrity("signature verification failed".to_string());
    match suite {
        ANCHOR_SUITE_ED25519 | ANCHOR_SUITE_VAULT_ED25519 => {
            #[cfg(feature = "integrity")]
            {
                use ed25519_dalek::{Signature, VerifyingKey};
                let raw;
                let signature = if suite == ANCHOR_SUITE_VAULT_ED25519 {
                    raw = parse_vault_signature(signature)?.1;
                    raw.as_slice()
                } else {
                    signature
                };
                let key: [u8; 32] = public_key.try_into().map_err(|_| bad())?;
                let sig: [u8; 64] = signature.try_into().map_err(|_| bad())?;
                VerifyingKey::from_bytes(&key)
                    .map_err(|_| bad())?
                    .verify_strict(message, &Signature::from_bytes(&sig))
                    .map_err(|_| bad())
            }
            #[cfg(not(feature = "integrity"))]
            {
                let _ = (public_key, message, signature);
                Err(LivenError::Config(
                    "verifying Ed25519 signatures requires the 'integrity' feature".to_string(),
                ))
            }
        }
        ANCHOR_SUITE_HYBRID_ED25519_MLDSA65 => {
            #[cfg(feature = "pqc")]
            {
                crate::pqc::HybridVerifyKey::from_bytes(public_key)
                    .map_err(|_| bad())?
                    .verify(message, signature)
                    .map_err(|_| bad())
            }
            #[cfg(not(feature = "pqc"))]
            {
                let _ = (public_key, message, signature);
                Err(LivenError::Config(
                    "verifying hybrid post-quantum signatures requires the 'pqc' feature"
                        .to_string(),
                ))
            }
        }
        other => Err(LivenError::Integrity(format!(
            "unknown signature suite {other}"
        ))),
    }
}

#[cfg(all(feature = "crypto", feature = "integrity"))]
struct VaultEd25519Signer {
    client: crate::crypto::VaultHttpClient,
    id: String,
}

#[cfg(all(feature = "crypto", feature = "integrity"))]
impl IntegritySigner for VaultEd25519Signer {
    fn suite(&self) -> u8 {
        ANCHOR_SUITE_VAULT_ED25519
    }

    fn signer_id(&self) -> String {
        self.id.clone()
    }

    fn sign(&self, message: &[u8]) -> crate::error::Result<Vec<u8>> {
        self.client
            .transit_sign(message)
            .map_err(|e| LivenError::Integrity(format!("Vault Transit sign failed: {e}")))
    }

    fn verify(&self, message: &[u8], signature: &[u8]) -> crate::error::Result<()> {
        let valid = self
            .client
            .transit_verify(message, signature)
            .map_err(|e| LivenError::Integrity(format!("Vault Transit verify failed: {e}")))?;
        if valid {
            Ok(())
        } else {
            Err(LivenError::Integrity(
                "Vault Transit rejected the anchor signature".to_string(),
            ))
        }
    }

    /// Look up the public key of the Transit key version that produced
    /// `signature` (`vault:v<N>:...`), so the signature can be verified offline.
    fn public_key_for(&self, signature: &[u8]) -> crate::error::Result<Option<Vec<u8>>> {
        let (version, _) = parse_vault_signature(signature)?;
        let key = self
            .client
            .transit_public_key(version)
            .map_err(|e| LivenError::Integrity(format!("Vault Transit key lookup failed: {e}")))?;
        Ok(Some(key.to_vec()))
    }
}

/// Split a Vault Transit signature `vault:v<N>:<base64>` into the key version
/// and the raw signature bytes (64 bytes for an `ed25519` key).
pub fn parse_vault_signature(signature: &[u8]) -> crate::error::Result<(u32, Vec<u8>)> {
    use base64::Engine;
    let text = std::str::from_utf8(signature)
        .map_err(|_| LivenError::Integrity("Vault signature is not UTF-8".to_string()))?;
    let malformed = || LivenError::Integrity(format!("malformed Vault signature {text:?}"));
    let rest = text.strip_prefix("vault:v").ok_or_else(malformed)?;
    let (version, b64) = rest.split_once(':').ok_or_else(malformed)?;
    let version: u32 = version.parse().map_err(|_| malformed())?;
    let raw = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|_| malformed())?;
    Ok((version, raw))
}

#[derive(Debug, Serialize, Deserialize)]
struct ManifestLine {
    prev: String,
    seq: u64,
    event: IntegrityEvent,
    crc: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct Anchor {
    magic: String,
    anchor_seq: u64,
    head: String,
    suite: u8,
    signer: String,
    #[serde(default)]
    signature: String,
}

struct LogState {
    file: File,
    head: [u8; 32],
    next_seq: u64,
    events: Vec<LogEntry>,
    since_anchor: u64,
}

/// The integrity manager. All mutating calls are serialized on `state`.
pub struct Integrity {
    data_dir: PathBuf,
    options: IntegrityOptions,
    state: Mutex<LogState>,
    signer: Option<Arc<dyn IntegritySigner>>,
    status: RwLock<IntegrityStatus>,
    /// True when the manifest file existed before this open. A brand-new
    /// manifest may bootstrap pre-existing segments; an established signed
    /// manifest may not adopt unknown segments.
    manifest_existed: bool,
}

/// A consistent prefix of the integrity manifest, captured under the manifest
/// lock. Used to copy an exact prefix into a backup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntegrityCut {
    /// Last manifest event sequence number included in the prefix.
    pub seq: u64,
    /// Byte length of `integrity.log` covered by `seq`.
    pub log_len: u64,
    /// Hash-chain head after event `seq`.
    pub head: [u8; 32],
}

impl Integrity {
    /// Open or create the manifest. This validates the hash chain and all
    /// anchors, including the external anchor when configured.
    pub fn open(
        data_dir: &Path,
        options: &IntegrityOptions,
    ) -> crate::error::Result<IntegrityOpen> {
        if !options.enabled {
            return Ok(IntegrityOpen {
                manager: None,
                status: IntegrityStatus::Disabled,
            });
        }
        if options.anchor_interval == 0 {
            return Err(LivenError::Config(
                "integrity.anchor_interval must be greater than zero".to_string(),
            ));
        }
        let signer = load_signer(data_dir, options)?;

        let log_path = data_dir.join(INTEGRITY_LOG);
        let manifest_existed = log_path.exists();
        let anchors_dir = data_dir.join(ANCHORS_DIR);
        let anchors_existed = anchors_dir.exists();
        let state = match open_log(&log_path) {
            Ok(state) => state,
            Err(e) if is_read_only_error(&e) && options.warn_only_read_only => {
                warn!(
                    "integrity: data directory is read-only; integrity is disabled for this open ({e})"
                );
                return Ok(IntegrityOpen {
                    manager: None,
                    status: IntegrityStatus::Degraded(format!("read-only data directory: {e}")),
                });
            }
            Err(e) => return Err(e),
        };
        if !anchors_existed {
            match crate::security::create_private_dir_all(&anchors_dir) {
                Ok(()) => {
                    pl_create(&anchors_dir);
                    let dir = File::open(data_dir).map_err(LivenError::Io)?;
                    dir.sync_all().map_err(LivenError::Io)?;
                    pl_dir_sync(data_dir);
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::PermissionDenied
                        && options.warn_only_read_only =>
                {
                    warn!(
                        "integrity: cannot create {}; integrity is disabled for this open ({e})",
                        anchors_dir.display()
                    );
                    return Ok(IntegrityOpen {
                        manager: None,
                        status: IntegrityStatus::Degraded(format!("read-only data directory: {e}")),
                    });
                }
                Err(e) => return Err(LivenError::Io(e)),
            }
        }

        let empty = state.events.is_empty();
        let integrity = Arc::new(Self {
            data_dir: data_dir.to_path_buf(),
            options: options.clone(),
            state: Mutex::new(state),
            signer,
            status: RwLock::new(IntegrityStatus::Ready),
            manifest_existed,
        });

        {
            let guard = integrity.state.lock().unwrap();
            integrity.verify_anchors(&guard)?;
            if empty {
                drop(guard);
                // Write the internal genesis anchor first; the external anchor is
                // written only after it has been checked, so a missing manifest
                // can never overwrite a newer trusted external anchor.
                integrity.write_anchor_now(0, ZERO_HASH, false)?;
            }
        }

        // Verify the external anchor (if configured) before accepting writes.
        integrity.verify_external_anchor()?;

        Ok(IntegrityOpen {
            manager: Some(integrity),
            status: IntegrityStatus::Ready,
        })
    }

    pub fn status(&self) -> IntegrityStatus {
        self.status.read().unwrap().clone()
    }

    fn update_status(&self, status: IntegrityStatus) {
        *self.status.write().unwrap() = status;
    }

    pub(crate) fn set_status(&self, status: IntegrityStatus) {
        self.update_status(status);
    }

    pub fn head(&self) -> (u64, [u8; 32]) {
        let guard = self.state.lock().unwrap();
        (guard.events.last().map_or(0, |entry| entry.seq), guard.head)
    }

    /// A consistent prefix of the manifest for a backup: the last event sequence
    /// number, the exact byte length of `integrity.log`, and the chain head. The
    /// length is captured under the same lock that serializes appends, so the
    /// bytes `[0, log_len)` are exactly the events up to (and including) `seq`.
    pub fn cut(&self) -> IntegrityCut {
        let guard = self.state.lock().unwrap();
        IntegrityCut {
            seq: guard.events.last().map_or(0, |entry| entry.seq),
            log_len: guard.file.metadata().map(|m| m.len()).unwrap_or(0),
            head: guard.head,
        }
    }

    /// Sign arbitrary bytes with the configured integrity signer, if any, and
    /// return the public key that verifies the signature offline. `None` at
    /// corruption level or when integrity is disabled.
    pub fn sign_message(&self, message: &[u8]) -> crate::error::Result<Option<SignedMessage>> {
        match &self.signer {
            Some(signer) => {
                let signature = signer.sign(message)?;
                let public_key = signer.public_key_for(&signature)?;
                Ok(Some(SignedMessage {
                    suite: signer.suite(),
                    signer: signer.signer_id(),
                    signature,
                    public_key,
                }))
            }
            None => Ok(None),
        }
    }

    /// Record a hot backup in the manifest (increment 4). `manifest_hash` is the
    /// BLAKE3 hash of the signed backup manifest file.
    pub fn append_backup(
        &self,
        backup_id: &str,
        cut_seq: u64,
        manifest_hash: [u8; 32],
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::Backup {
            backup_id: backup_id.to_string(),
            cut_seq,
            manifest_hash: hex(&manifest_hash),
        })
    }

    pub fn level(&self) -> IntegrityLevel {
        self.options.level
    }

    pub fn events(&self) -> Vec<LogEntry> {
        self.state.lock().unwrap().events.clone()
    }

    /// Latest sealed summary for a segment, if the manifest has one.
    pub fn latest_sealed(&self, segment_id: u64) -> Option<(u64, [u8; 32])> {
        let guard = self.state.lock().unwrap();
        guard
            .events
            .iter()
            .rev()
            .find_map(|entry| match &entry.event {
                IntegrityEvent::SegmentSealed {
                    segment_id: id,
                    file_len,
                    content_hash,
                    ..
                }
                | IntegrityEvent::RepairRebaseline {
                    segment_id: id,
                    new_file_len: file_len,
                    new_content_hash: content_hash,
                    ..
                } if *id == segment_id => decode_hash(content_hash).ok().map(|h| (*file_len, h)),
                _ => None,
            })
    }

    /// Sealed segments and the highest sequence id each contains, excluding
    /// segments later removed by compaction or retention. A segment that only
    /// has a `RepairRebaseline` event (its original seal is not in this log)
    /// maps to `None`, meaning its sequence range is unknown and callers must
    /// replay it rather than assume it is covered by a snapshot.
    pub fn sealed_ranges(&self) -> std::collections::HashMap<u64, Option<u64>> {
        let events = self.events();
        let mut ranges: std::collections::HashMap<u64, Option<u64>> =
            std::collections::HashMap::new();
        let mut deleted: std::collections::HashSet<u64> = std::collections::HashSet::new();
        for entry in &events {
            match &entry.event {
                IntegrityEvent::SegmentSealed {
                    segment_id,
                    last_seq,
                    ..
                } => {
                    ranges.insert(*segment_id, Some(*last_seq));
                }
                IntegrityEvent::RepairRebaseline { segment_id, .. } => {
                    ranges.entry(*segment_id).or_insert(None);
                }
                IntegrityEvent::Compacted { inputs, .. } => {
                    deleted.extend(inputs.iter().copied());
                }
                IntegrityEvent::RetentionDeleted { ids, .. } => {
                    deleted.extend(ids.iter().copied());
                }
                _ => {}
            }
        }
        ranges.retain(|id, _| !deleted.contains(id));
        ranges
    }

    fn has_sealed(&self, segment_id: u64) -> bool {
        self.state.lock().unwrap().events.iter().any(|entry| {
            matches!(
                entry.event,
                IntegrityEvent::SegmentSealed { segment_id: id, .. }
                    | IntegrityEvent::RepairRebaseline { segment_id: id, .. }
                    if id == segment_id
            )
        })
    }

    pub fn append_event(&self, event: IntegrityEvent) -> crate::error::Result<()> {
        let mut guard = self.state.lock().unwrap();
        self.append_locked(&mut guard, event)?;
        if guard.since_anchor >= self.options.anchor_interval {
            let (seq, head) = (guard.events.last().unwrap().seq, guard.head);
            self.write_anchor_locked(&mut guard, seq, head, true)?;
        }
        Ok(())
    }

    fn append_locked(
        &self,
        guard: &mut LogState,
        event: IntegrityEvent,
    ) -> crate::error::Result<()> {
        let event_bytes = serde_json::to_vec(&event)
            .map_err(|e| LivenError::Integrity(format!("manifest event encoding: {e}")))?;
        let seq = guard.next_seq;
        let prev = guard.head;
        let crc = line_crc(&prev, seq, &event_bytes);
        let line = ManifestLine {
            prev: hex(&prev),
            seq,
            event,
            crc,
        };
        let mut bytes = serde_json::to_vec(&line)
            .map_err(|e| LivenError::Integrity(format!("manifest line encoding: {e}")))?;
        bytes.push(b'\n');
        let path = self.data_dir.join(INTEGRITY_LOG);
        let start = guard.file.metadata().map(|m| m.len()).unwrap_or(0);
        guard.file.write_all(&bytes).map_err(LivenError::Io)?;
        let end = start + bytes.len() as u64;
        pl_write(&path, start, end);
        guard.file.sync_data().map_err(LivenError::Io)?;
        pl_sync(&path, end);
        guard.head = line_hash(&prev, seq, &event_bytes);
        guard.next_seq += 1;
        guard.since_anchor += 1;
        guard.events.push(LogEntry {
            seq,
            hash: guard.head,
            event: line.event,
        });
        Ok(())
    }

    pub fn append_segment_sealed(
        &self,
        sealed: &SealedSegment,
        reason: &str,
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::SegmentSealed {
            segment_id: sealed.segment_id,
            file_len: sealed.file_len,
            content_hash: hex(&sealed.content_hash),
            first_seq: sealed.first_seq,
            last_seq: sealed.last_seq,
            frame_count: sealed.frame_count,
            format_version: sealed.format_version,
            reason: reason.to_string(),
        })?;
        // Every seal gets an anchor, independently of the event interval.
        self.anchor_now()
    }

    pub fn append_repair_rebaseline(
        &self,
        segment_id: u64,
        old_file_len: u64,
        old_content_hash: [u8; 32],
        new: &SealedSegment,
        reason: &str,
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::RepairRebaseline {
            segment_id,
            old_file_len,
            old_content_hash: hex(&old_content_hash),
            new_file_len: new.file_len,
            new_content_hash: hex(&new.content_hash),
            reason: reason.to_string(),
        })?;
        self.anchor_now()
    }

    pub fn append_snapshot(
        &self,
        watermark: u64,
        snapshot_hash: [u8; 32],
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::Snapshot {
            watermark,
            snapshot_hash: hex(&snapshot_hash),
        })
    }

    pub fn append_compacted(
        &self,
        inputs: &[u64],
        outputs: &[u64],
        reason: &str,
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::Compacted {
            inputs: inputs.to_vec(),
            outputs: outputs.to_vec(),
            reason: reason.to_string(),
        })
    }

    pub fn append_retention_deleted(
        &self,
        ids: &[u64],
        as_of_seq: u64,
        reason: &str,
    ) -> crate::error::Result<()> {
        self.append_event(IntegrityEvent::RetentionDeleted {
            ids: ids.to_vec(),
            as_of_seq,
            reason: reason.to_string(),
        })
    }

    pub fn anchor_now(&self) -> crate::error::Result<()> {
        let mut guard = self.state.lock().unwrap();
        let (seq, head) = (guard.events.last().map_or(0, |e| e.seq), guard.head);
        self.write_anchor_locked(&mut guard, seq, head, true)
    }

    fn write_anchor_now(
        &self,
        seq: u64,
        head: [u8; 32],
        write_external: bool,
    ) -> crate::error::Result<()> {
        let mut guard = self.state.lock().unwrap();
        self.write_anchor_locked(&mut guard, seq, head, write_external)
    }

    fn write_anchor_locked(
        &self,
        guard: &mut LogState,
        seq: u64,
        head: [u8; 32],
        write_external: bool,
    ) -> crate::error::Result<()> {
        let suite = self
            .signer
            .as_ref()
            .map_or(ANCHOR_SUITE_NONE, |s| s.suite());
        let signer_id = self
            .signer
            .as_ref()
            .map_or_else(|| "none".to_string(), |s| s.signer_id());
        let message = anchor_message(seq, &head, suite);
        let signature = match &self.signer {
            Some(signer) => signer.sign(&message)?,
            None => Vec::new(),
        };
        let anchor = Anchor {
            magic: ANCHOR_MAGIC.to_string(),
            anchor_seq: seq,
            head: hex(&head),
            suite,
            signer: signer_id,
            signature: base64_encode(&signature),
        };
        let bytes = serde_json::to_vec(&anchor)
            .map_err(|e| LivenError::Integrity(format!("anchor encoding: {e}")))?;

        let anchors = self.data_dir.join(ANCHORS_DIR);
        crate::security::create_private_dir_all(&anchors).map_err(LivenError::Io)?;
        let path = anchors.join(format!("{seq:020}.anchor"));
        write_atomic(&path, &bytes)?;
        if write_external {
            if let Some(external) = &self.options.external_anchor_path {
                write_atomic(external, &bytes)?;
            } else if self.options.require_external_anchor {
                return Err(LivenError::Config(
                    "integrity.require_external_anchor is set but integrity.external_anchor_path is empty"
                        .to_string(),
                ));
            }
        }
        guard.since_anchor = 0;
        Ok(())
    }

    fn verify_anchors(&self, guard: &LogState) -> crate::error::Result<()> {
        let anchors_dir = self.data_dir.join(ANCHORS_DIR);
        let mut saw_anchor = false;
        let mut latest_seq = 0u64;
        if anchors_dir.exists() {
            for entry in fs::read_dir(&anchors_dir).map_err(LivenError::Io)? {
                let entry = entry.map_err(LivenError::Io)?;
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("anchor") {
                    continue;
                }
                saw_anchor = true;
                let anchor = read_anchor(&path)?;
                latest_seq = latest_seq.max(anchor.anchor_seq);
                self.verify_anchor(guard, &anchor)?;
            }
        }
        if !saw_anchor && !guard.events.is_empty() {
            return Err(LivenError::Integrity(
                "integrity manifest has events but no anchors; refusing to open".to_string(),
            ));
        }
        let _ = latest_seq;
        Ok(())
    }

    fn verify_anchor(&self, guard: &LogState, anchor: &Anchor) -> crate::error::Result<()> {
        let head = decode_hash(&anchor.head)?;
        if anchor.anchor_seq == 0 {
            if head != ZERO_HASH {
                return Err(LivenError::Integrity(
                    "genesis anchor has a non-zero head".to_string(),
                ));
            }
        } else {
            let Some(entry) = guard.events.iter().find(|e| e.seq == anchor.anchor_seq) else {
                return Err(LivenError::Integrity(format!(
                    "anchor {} refers to an event that is not in the manifest",
                    anchor.anchor_seq
                )));
            };
            if entry.hash != head {
                return Err(LivenError::Integrity(format!(
                    "anchor {} does not match the manifest chain",
                    anchor.anchor_seq
                )));
            }
        }
        if let Some(signer) = &self.signer {
            if anchor.suite != signer.suite() {
                return Err(LivenError::Integrity(format!(
                    "anchor suite {} does not match the configured signer suite {}",
                    anchor.suite,
                    signer.suite()
                )));
            }
            if anchor.signer != signer.signer_id() {
                return Err(LivenError::Integrity(
                    "anchor signer does not match the configured signing key".to_string(),
                ));
            }
            let signature = base64_decode(&anchor.signature)?;
            signer.verify(
                &anchor_message(anchor.anchor_seq, &head, anchor.suite),
                &signature,
            )?;
        } else if anchor.suite != ANCHOR_SUITE_NONE {
            return Err(LivenError::Integrity(
                "signed anchor found but no integrity signing key is configured".to_string(),
            ));
        }
        Ok(())
    }

    fn verify_external_anchor(&self) -> crate::error::Result<()> {
        let Some(path) = &self.options.external_anchor_path else {
            if self.options.require_external_anchor {
                return Err(LivenError::Config(
                    "server mode requires integrity.external_anchor_path".to_string(),
                ));
            }
            return Ok(());
        };
        if !path.exists() {
            let (seq, head) = self.head();
            // A brand-new directory may create its first external anchor. An
            // existing manifest without its external anchor is a deletion or a
            // rollback and must fail closed when the anchor is mandatory.
            if self.options.require_external_anchor && (seq > 0 || self.manifest_existed) {
                return Err(LivenError::Integrity(format!(
                    "external integrity anchor {} does not exist",
                    path.display()
                )));
            }
            let mut guard = self.state.lock().unwrap();
            return self.write_anchor_locked(&mut guard, seq, head, true);
        }
        let anchor = read_anchor(path)?;
        let head = decode_hash(&anchor.head)?;
        let (local_seq, local_head) = self.head();
        if anchor.anchor_seq > local_seq {
            return Err(LivenError::Integrity(format!(
                "integrity rollback detected: external anchor is at event {}, manifest is at {}",
                anchor.anchor_seq, local_seq
            )));
        }
        if anchor.anchor_seq == local_seq && head != local_head {
            return Err(LivenError::Integrity(
                "external anchor head does not match the manifest head".to_string(),
            ));
        }
        self.verify_anchor(&self.state.lock().unwrap(), &anchor)?;
        Ok(())
    }

    /// Verify sealed segment presence and content hashes. Returns segment ids
    /// that exist on disk but have no manifest event, for background bootstrap.
    pub fn verify_segments(
        &self,
        data_dir: &Path,
        active_id: u64,
    ) -> crate::error::Result<Vec<u64>> {
        if self.options.verify_on_open == VerifyOnOpen::Off {
            return Ok(Vec::new());
        }
        let events = self.events();
        let mut sealed: std::collections::HashMap<u64, (u64, [u8; 32])> =
            std::collections::HashMap::new();
        let mut deleted: std::collections::HashSet<u64> = std::collections::HashSet::new();
        let mut compacted_inputs: std::collections::HashMap<u64, Vec<u64>> =
            std::collections::HashMap::new();
        for entry in &events {
            match &entry.event {
                IntegrityEvent::SegmentSealed {
                    segment_id,
                    file_len,
                    content_hash,
                    ..
                }
                | IntegrityEvent::RepairRebaseline {
                    segment_id,
                    new_file_len: file_len,
                    new_content_hash: content_hash,
                    ..
                } => {
                    sealed.insert(*segment_id, (*file_len, decode_hash(content_hash)?));
                }
                IntegrityEvent::Compacted {
                    inputs, outputs, ..
                } => {
                    deleted.extend(inputs.iter().copied());
                    for output in outputs {
                        compacted_inputs.insert(*output, inputs.clone());
                    }
                }
                IntegrityEvent::RetentionDeleted { ids, .. } => {
                    deleted.extend(ids.iter().copied());
                }
                _ => {}
            }
        }

        let mut files: std::collections::HashMap<u64, PathBuf> = std::collections::HashMap::new();
        for entry in fs::read_dir(data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(id) = stem.parse::<u64>()
            {
                files.insert(id, path);
            }
        }

        let mut missing = Vec::new();
        for (id, path) in &files {
            if *id == active_id || deleted.contains(id) {
                continue;
            }
            match sealed.get(id) {
                Some((len, hash)) => {
                    let actual_len = fs::metadata(path).map_err(LivenError::Io)?.len();
                    if actual_len != *len {
                        return Err(LivenError::Integrity(format!(
                            "segment {id} length changed: manifest has {len}, file has {actual_len}"
                        )));
                    }
                    if self.options.verify_on_open == VerifyOnOpen::Full {
                        let bytes = fs::read(path).map_err(LivenError::Io)?;
                        if blake3::hash(&bytes).as_bytes() != hash {
                            return Err(LivenError::Integrity(format!(
                                "segment {id} content hash does not match the integrity manifest"
                            )));
                        }
                    }
                }
                None => missing.push(*id),
            }
        }
        for id in sealed.keys() {
            if *id == active_id || files.contains_key(id) || deleted.contains(id) {
                continue;
            }
            // A crash between a compaction output's creation and its directory
            // fsync can remove the output while leaving every input in place.
            // That is recoverable from the inputs, not a missing-segment attack.
            if compacted_inputs
                .get(id)
                .is_some_and(|inputs| inputs.iter().all(|input| files.contains_key(input)))
            {
                continue;
            }
            return Err(LivenError::Integrity(format!(
                "segment {id} is recorded in the integrity manifest but is missing"
            )));
        }
        missing.sort_unstable();
        Ok(missing)
    }

    pub fn bootstrap_enabled(&self) -> bool {
        self.options.bootstrap
    }

    pub fn scrub_enabled(&self) -> bool {
        self.options.scrub
    }

    pub fn verify_on_open(&self) -> VerifyOnOpen {
        self.options.verify_on_open
    }

    pub fn has_signer(&self) -> bool {
        self.signer.is_some()
    }

    /// Signed manifests may adopt pre-existing segments only on their very
    /// first bootstrap. Once a signed manifest exists, an unknown segment is a
    /// fail-closed condition rather than something to bless and sign.
    pub fn allows_bootstrap(&self) -> bool {
        self.options.level == IntegrityLevel::Corruption || !self.manifest_existed
    }

    /// Verify every sealed segment's content hash without failing the open.
    /// Mismatches are recorded in `bad_segments` and switch the status to
    /// `degraded`; the engine refuses reads/writes that touch those segments.
    pub fn scrub_segments(
        &self,
        data_dir: &Path,
        active_id: u64,
        bad_segments: &Arc<RwLock<std::collections::HashSet<u64>>>,
    ) -> crate::error::Result<Vec<(u64, String)>> {
        let events = self.events();
        let mut sealed: std::collections::HashMap<u64, (u64, [u8; 32])> =
            std::collections::HashMap::new();
        let mut deleted: std::collections::HashSet<u64> = std::collections::HashSet::new();
        for entry in &events {
            match &entry.event {
                IntegrityEvent::SegmentSealed {
                    segment_id,
                    file_len,
                    content_hash,
                    ..
                }
                | IntegrityEvent::RepairRebaseline {
                    segment_id,
                    new_file_len: file_len,
                    new_content_hash: content_hash,
                    ..
                } => {
                    sealed.insert(*segment_id, (*file_len, decode_hash(content_hash)?));
                }
                IntegrityEvent::Compacted { inputs, .. } => {
                    deleted.extend(inputs.iter().copied());
                }
                IntegrityEvent::RetentionDeleted { ids, .. } => {
                    deleted.extend(ids.iter().copied());
                }
                _ => {}
            }
        }

        let mut mismatches = Vec::new();
        for entry in fs::read_dir(data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if !path.is_file() || path.extension().and_then(|s| s.to_str()) != Some("liven") {
                continue;
            }
            let Some(id) = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
            else {
                continue;
            };
            if id == active_id || deleted.contains(&id) {
                continue;
            }
            let Some((len, expected)) = sealed.get(&id) else {
                continue;
            };
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(e) => {
                    mismatches.push((id, format!("read failed: {e}")));
                    bad_segments.write().unwrap().insert(id);
                    continue;
                }
            };
            let actual = *blake3::hash(&bytes).as_bytes();
            if bytes.len() as u64 != *len || actual != *expected {
                mismatches.push((
                    id,
                    format!(
                        "content mismatch: manifest len {len}, file len {}; expected {}, got {}",
                        bytes.len(),
                        hex(expected),
                        hex(&actual)
                    ),
                ));
                bad_segments.write().unwrap().insert(id);
            }
        }
        if !mismatches.is_empty() {
            let summary = format!(
                "integrity scrub found {} mismatched segment(s)",
                mismatches.len()
            );
            for (id, detail) in &mismatches {
                tracing::error!("integrity scrub: segment {id}: {detail}");
            }
            self.update_status(IntegrityStatus::Degraded(summary));
        }
        Ok(mismatches)
    }

    /// Wait for any bootstrap pass, then scrub in the background.
    pub fn spawn_scrub(
        self: &Arc<Self>,
        data_dir: PathBuf,
        active_id: u64,
        bad_segments: Arc<RwLock<std::collections::HashSet<u64>>>,
    ) -> std::thread::JoinHandle<()> {
        let integrity = Arc::clone(self);
        std::thread::spawn(move || {
            while integrity.status() == IntegrityStatus::Bootstrapping {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            if let Err(e) = integrity.scrub_segments(&data_dir, active_id, &bad_segments) {
                tracing::error!("integrity scrub failed: {e}");
                integrity.update_status(IntegrityStatus::Degraded(e.to_string()));
            }
        })
    }

    /// Start the background bootstrap pass for segments that existed before the
    /// manifest was created. The engine remains open; status is `bootstrapping`.
    pub fn spawn_bootstrap(
        self: &Arc<Self>,
        data_dir: PathBuf,
        segment_ids: Vec<u64>,
    ) -> std::thread::JoinHandle<()> {
        let integrity = Arc::clone(self);
        self.update_status(IntegrityStatus::Bootstrapping);
        std::thread::spawn(move || {
            let mut degraded = None;
            for id in segment_ids {
                #[cfg(feature = "test-hooks")]
                if let Ok(ms) = std::env::var("LIVEN_TEST_BOOTSTRAP_DELAY_MS")
                    && let Ok(ms) = ms.parse::<u64>()
                {
                    std::thread::sleep(std::time::Duration::from_millis(ms));
                }
                if integrity.has_sealed(id) {
                    continue;
                }
                let path = data_dir.join(format!("{id:020}.liven"));
                if !path.exists() {
                    continue;
                }
                match hash_segment_file(&path, id) {
                    Ok(sealed) => {
                        if let Err(e) = integrity.append_segment_sealed(&sealed, "bootstrap") {
                            degraded = Some(format!("segment {id}: {e}"));
                            break;
                        }
                    }
                    Err(LivenError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                        // Compaction or retention removed the segment while the
                        // bootstrap pass was running. Its deletion event covers it.
                        continue;
                    }
                    Err(e) => {
                        degraded = Some(format!("segment {id}: {e}"));
                        break;
                    }
                }
            }
            match degraded {
                Some(reason) => {
                    warn!("integrity bootstrap incomplete: {reason}");
                    integrity.update_status(IntegrityStatus::Degraded(reason));
                }
                None => {
                    if let Err(e) = integrity.anchor_now() {
                        warn!("integrity bootstrap anchor failed: {e}");
                        integrity.update_status(IntegrityStatus::Degraded(e.to_string()));
                    } else {
                        info!("integrity bootstrap complete");
                        integrity.update_status(IntegrityStatus::Ready);
                    }
                }
            }
        })
    }
}

fn open_log(path: &Path) -> crate::error::Result<LogState> {
    let existed = path.exists();
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)
        .map_err(LivenError::Io)?;
    if !existed {
        pl_create(path);
        if let Some(parent) = path.parent() {
            let dir = File::open(parent).map_err(LivenError::Io)?;
            dir.sync_all().map_err(LivenError::Io)?;
            pl_dir_sync(parent);
        }
    }
    let mut data = Vec::new();
    file.read_to_end(&mut data).map_err(LivenError::Io)?;
    let trunc = data
        .iter()
        .rposition(|b| *b == b'\n')
        .map_or(0, |idx| idx + 1);
    if trunc < data.len() {
        warn!("integrity manifest has a partial trailing line; truncating it");
        file.set_len(trunc as u64).map_err(LivenError::Io)?;
        file.sync_data().map_err(LivenError::Io)?;
        pl_truncate_sync(path, trunc as u64);
        data.truncate(trunc);
    }

    let mut head = ZERO_HASH;
    let mut next_seq = 1;
    let mut events = Vec::new();
    for line in data.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let parsed: ManifestLine = serde_json::from_slice(line)
            .map_err(|e| LivenError::Integrity(format!("corrupt manifest line: {e}")))?;
        if parsed.seq != next_seq {
            return Err(LivenError::Integrity(format!(
                "integrity manifest event sequence gap: expected {next_seq}, found {}",
                parsed.seq
            )));
        }
        let prev = decode_hash(&parsed.prev)?;
        if prev != head {
            return Err(LivenError::Integrity(format!(
                "integrity manifest chain break at event {}",
                parsed.seq
            )));
        }
        let event_bytes = serde_json::to_vec(&parsed.event)
            .map_err(|e| LivenError::Integrity(format!("manifest event encoding: {e}")))?;
        let expected_crc = line_crc(&prev, parsed.seq, &event_bytes);
        if parsed.crc != expected_crc {
            return Err(LivenError::Integrity(format!(
                "integrity manifest CRC mismatch at event {}",
                parsed.seq
            )));
        }
        head = line_hash(&prev, parsed.seq, &event_bytes);
        events.push(LogEntry {
            seq: parsed.seq,
            hash: head,
            event: parsed.event,
        });
        next_seq += 1;
    }
    Ok(LogState {
        file,
        head,
        next_seq,
        events,
        since_anchor: 0,
    })
}

fn line_crc(prev: &[u8; 32], seq: u64, event: &[u8]) -> u32 {
    let mut buf = Vec::with_capacity(32 + 8 + event.len());
    buf.extend_from_slice(prev);
    buf.extend_from_slice(&seq.to_be_bytes());
    buf.extend_from_slice(event);
    crc32fast::hash(&buf)
}

fn line_hash(prev: &[u8; 32], seq: u64, event: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(prev);
    hasher.update(&seq.to_be_bytes());
    hasher.update(event);
    *hasher.finalize().as_bytes()
}

fn anchor_message(seq: u64, head: &[u8; 32], suite: u8) -> Vec<u8> {
    let mut msg = Vec::with_capacity(ANCHOR_DOMAIN.len() + 8 + 32 + 1);
    msg.extend_from_slice(ANCHOR_DOMAIN);
    msg.extend_from_slice(&seq.to_be_bytes());
    msg.extend_from_slice(head);
    msg.push(suite);
    msg
}

fn read_anchor(path: &Path) -> crate::error::Result<Anchor> {
    let bytes = fs::read(path).map_err(LivenError::Io)?;
    let anchor: Anchor = serde_json::from_slice(&bytes)
        .map_err(|e| LivenError::Integrity(format!("corrupt anchor {}: {e}", path.display())))?;
    if anchor.magic != ANCHOR_MAGIC {
        return Err(LivenError::Integrity(format!(
            "anchor {} has a bad magic",
            path.display()
        )));
    }
    Ok(anchor)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> crate::error::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            crate::security::create_private_dir_all(parent).map_err(LivenError::Io)?;
            pl_create(parent);
        }
    }
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(LivenError::Io)?;
        pl_create(&tmp);
        file.write_all(bytes).map_err(LivenError::Io)?;
        file.sync_all().map_err(LivenError::Io)?;
        pl_write(&tmp, 0, bytes.len() as u64);
        pl_sync(&tmp, bytes.len() as u64);
    }
    fs::rename(&tmp, path).map_err(LivenError::Io)?;
    pl_rename(&tmp, path);
    if let Some(parent) = path.parent() {
        let dir = File::open(parent).map_err(LivenError::Io)?;
        dir.sync_all().map_err(LivenError::Io)?;
        pl_dir_sync(parent);
    }
    Ok(())
}

#[cfg(feature = "integrity")]
fn local_signer(material: Vec<u8>) -> crate::error::Result<Option<Arc<dyn IntegritySigner>>> {
    match material.len() {
        32 => {
            let seed: [u8; 32] = material.try_into().expect("length checked");
            Ok(Some(Arc::new(Ed25519Signer::from_seed(seed))))
        }
        64 => {
            #[cfg(feature = "pqc")]
            {
                Ok(Some(Arc::new(HybridSigner::from_bytes(&material)?)))
            }
            #[cfg(not(feature = "pqc"))]
            {
                Err(LivenError::Config(
                    "this integrity signing key is a hybrid post-quantum key; it needs a build \
                     with the 'pqc' feature"
                        .to_string(),
                ))
            }
        }
        n => Err(LivenError::Config(format!(
            "integrity signing key must be 32 bytes (Ed25519) or 64 bytes (hybrid), got {n}"
        ))),
    }
}

#[cfg(feature = "integrity")]
fn load_signer(
    data_dir: &Path,
    options: &IntegrityOptions,
) -> crate::error::Result<Option<Arc<dyn IntegritySigner>>> {
    if options.level != IntegrityLevel::TamperEvidence {
        if options.signing_key_path.is_some() || options.signing_key_env.is_some() {
            warn!("integrity signing key configured at corruption level; ignoring it");
        }
        return Ok(None);
    }

    if let Some(env_name) = &options.signing_key_env {
        let value = std::env::var(env_name).map_err(|_| {
            LivenError::Config(format!(
                "integrity.signing_key_env = {env_name} is set but the variable is missing"
            ))
        })?;
        return local_signer(decode_key_material(value.trim().as_bytes())?);
    }
    if let Some(path) = &options.signing_key_path {
        ensure_outside_data_dir(data_dir, path, "integrity signing key")?;
        check_key_permissions(path);
        return local_signer(decode_key_material(
            &fs::read(path).map_err(LivenError::Io)?,
        )?);
    }
    if let Some(vault) = &options.vault_signing {
        #[cfg(feature = "crypto")]
        {
            let cfg = crate::crypto::VaultConfig {
                address: vault.address.clone(),
                token: vault.token.clone(),
                token_file: vault.token_file.clone(),
                namespace: vault.namespace.clone(),
                mount: vault.mount.clone(),
                key_name: vault.key_name.clone(),
                ..Default::default()
            };
            let client = crate::crypto::VaultHttpClient::new(&cfg)
                .map_err(|e| LivenError::Config(format!("Vault Transit signer: {e}")))?;
            let id = format!("vault:{}", client.signing_id());
            return Ok(Some(Arc::new(VaultEd25519Signer { client, id })));
        }
        #[cfg(not(feature = "crypto"))]
        {
            let _ = vault;
            return Err(LivenError::Config(
                "Vault Transit signing requires a build with the 'crypto' feature".to_string(),
            ));
        }
    }
    Err(LivenError::Config(
        "integrity.level = tamper requires a signing_key_path, signing_key_env or vault_signing config"
            .to_string(),
    ))
}

#[cfg(not(feature = "integrity"))]
fn load_signer(
    _data_dir: &Path,
    options: &IntegrityOptions,
) -> crate::error::Result<Option<Arc<dyn IntegritySigner>>> {
    if options.level == IntegrityLevel::TamperEvidence {
        return Err(LivenError::Config(
            "integrity.level = tamper requires a build with the 'integrity' feature".to_string(),
        ));
    }
    Ok(None)
}

#[cfg(feature = "integrity")]
fn decode_key_material(raw: &[u8]) -> crate::error::Result<Vec<u8>> {
    // The canonical format written by `init_signing_key` is a raw 32-byte seed.
    // Check that *before* stripping a trailing newline: a seed may legitimately
    // end in `0x0A`, and trimming it would shorten a valid key to 31 bytes (and
    // then fail the UTF-8/text parse).
    if raw.len() == 32 {
        return Ok(raw.to_vec());
    }
    // 64 raw bytes is a hybrid key (two seeds), unless it is the hex text of an
    // Ed25519 seed (all 64 bytes are hex digits; for random seeds that has a
    // probability far below 2^-200).
    if raw.len() == 64 && !raw.iter().all(u8::is_ascii_hexdigit) {
        return Ok(raw.to_vec());
    }
    let trimmed = raw
        .strip_suffix(b"\n")
        .and_then(|v| v.strip_suffix(b"\r").or(Some(v)))
        .unwrap_or(raw);
    if trimmed.len() == 32 {
        return Ok(trimmed.to_vec());
    }
    let text = std::str::from_utf8(trimmed).map_err(|_| {
        LivenError::Config(format!(
            "integrity signing key is not UTF-8 ({} bytes, starts with {})",
            trimmed.len(),
            trimmed
                .iter()
                .take(8)
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ))
    })?;
    if (text.len() == 64 || text.len() == 128) && text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return decode_hex(text);
    }
    base64_decode(text).map_err(|_| {
        LivenError::Config(
            "integrity signing key is neither 32 raw bytes nor hex/base64".to_string(),
        )
    })
}

#[cfg(feature = "integrity")]
fn ensure_outside_data_dir(data_dir: &Path, path: &Path, label: &str) -> crate::error::Result<()> {
    let data = data_dir
        .canonicalize()
        .unwrap_or_else(|_| data_dir.to_path_buf());
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    if key.starts_with(&data) {
        return Err(LivenError::Config(format!(
            "{label} {} must be outside the data directory {}",
            path.display(),
            data_dir.display()
        )));
    }
    Ok(())
}

#[cfg(feature = "integrity")]
fn check_key_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = fs::metadata(path)
            && meta.permissions().mode() & 0o077 != 0
        {
            warn!(
                "integrity signing key {} is group/world accessible; use chmod 600",
                path.display()
            );
        }
    }
}

fn is_read_only_error(error: &LivenError) -> bool {
    match error {
        LivenError::Io(e) => e.kind() == std::io::ErrorKind::PermissionDenied,
        _ => false,
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn base64_decode(value: &str) -> crate::error::Result<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(|e| LivenError::Integrity(format!("invalid base64: {e}")))
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn decode_hex(value: &str) -> crate::error::Result<Vec<u8>> {
    if !value.len().is_multiple_of(2) {
        return Err(LivenError::Integrity("odd-length hex string".to_string()));
    }
    let mut out = Vec::with_capacity(value.len() / 2);
    for i in (0..value.len()).step_by(2) {
        let byte = u8::from_str_radix(&value[i..i + 2], 16)
            .map_err(|_| LivenError::Integrity("invalid hex string".to_string()))?;
        out.push(byte);
    }
    Ok(out)
}

fn decode_hash(value: &str) -> crate::error::Result<[u8; 32]> {
    let bytes = decode_hex(value)?;
    bytes
        .try_into()
        .map_err(|_| LivenError::Integrity("hash must be 32 bytes".to_string()))
}

#[inline]
fn pl_create(path: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_create(path);
    #[cfg(not(feature = "test-hooks"))]
    let _ = path;
}

#[inline]
fn pl_rename(from: &Path, to: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_rename(from, to);
    #[cfg(not(feature = "test-hooks"))]
    let _ = (from, to);
}

#[inline]
fn pl_write(path: &Path, start: u64, end: u64) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_write(path, start, end);
    #[cfg(not(feature = "test-hooks"))]
    let _ = (path, start, end);
}

#[inline]
fn pl_sync(path: &Path, offset: u64) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_sync(path, offset);
    #[cfg(not(feature = "test-hooks"))]
    let _ = (path, offset);
}

#[inline]
fn pl_truncate_sync(path: &Path, len: u64) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_truncate_sync(path, len);
    #[cfg(not(feature = "test-hooks"))]
    let _ = (path, len);
}

#[inline]
fn pl_dir_sync(dir: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_dir_sync(dir);
    #[cfg(not(feature = "test-hooks"))]
    let _ = dir;
}

#[cfg(feature = "integrity")]
pub fn default_signing_key_path() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
        PathBuf::from(xdg).join("liven").join("integrity.key")
    } else if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home)
            .join(".config")
            .join("liven")
            .join("integrity.key")
    } else {
        PathBuf::from("liven-integrity.key")
    }
}

/// Kind of integrity signing key to create.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SigningKeyKind {
    /// Ed25519 (32-byte seed, 32-byte public key, 64-byte signatures).
    Ed25519,
    /// Hybrid Ed25519 + ML-DSA-65 (64-byte seeds, 1984-byte public key,
    /// ~3.4 KB signatures). Needs the `pqc` feature.
    Hybrid,
}

impl SigningKeyKind {
    /// Hybrid when the build has the `pqc` feature, Ed25519 otherwise.
    pub fn default_for_build() -> Self {
        if cfg!(feature = "pqc") {
            SigningKeyKind::Hybrid
        } else {
            SigningKeyKind::Ed25519
        }
    }
}

/// Create a new integrity signing key (hybrid post-quantum when the build has
/// `pqc`, Ed25519 otherwise) and its public-key sidecar. See
/// [`init_signing_key_with`].
#[cfg(feature = "integrity")]
pub fn init_signing_key(
    path: &Path,
    public_path: Option<&Path>,
) -> crate::error::Result<(PathBuf, PathBuf)> {
    init_signing_key_with(path, public_path, SigningKeyKind::default_for_build())
}

/// Create a new signing key of `kind` and its public-key sidecar (the file a
/// verifier pins). The key file is written with 0600 permissions, never
/// overwrites an existing file and is never placed in the data directory.
#[cfg(feature = "integrity")]
pub fn init_signing_key_with(
    path: &Path,
    public_path: Option<&Path>,
    kind: SigningKeyKind,
) -> crate::error::Result<(PathBuf, PathBuf)> {
    use rand::RngCore;
    if path.exists() {
        return Err(LivenError::Config(format!(
            "integrity signing key {} already exists; refusing to overwrite it",
            path.display()
        )));
    }
    let public = public_path
        .map(Path::to_path_buf)
        .unwrap_or_else(|| path.with_extension("pub"));
    match kind {
        SigningKeyKind::Ed25519 => {
            let mut seed = [0u8; 32];
            rand::thread_rng().fill_bytes(&mut seed);
            let signer = Ed25519Signer::from_seed(seed);
            write_private_file(path, &seed)?;
            write_atomic(&public, &signer.key.verifying_key().to_bytes())?;
        }
        SigningKeyKind::Hybrid => {
            #[cfg(feature = "pqc")]
            {
                let (key, verify) = crate::pqc::HybridSigningKey::generate();
                write_private_file(path, key.to_bytes().as_ref())?;
                write_atomic(&public, verify.as_bytes())?;
            }
            #[cfg(not(feature = "pqc"))]
            {
                return Err(LivenError::Config(
                    "hybrid signing keys need a build with the 'pqc' feature".to_string(),
                ));
            }
        }
    }
    Ok((path.to_path_buf(), public))
}

#[cfg(feature = "integrity")]
fn write_private_file(path: &Path, bytes: &[u8]) -> crate::error::Result<()> {
    if let Some(parent) = path.parent() {
        crate::security::create_private_dir_all(parent).map_err(LivenError::Io)?;
    }
    // Write a sibling temp file with 0600 and fsync it, then publish it at the
    // final path with a hard link and fsync the directory. A crash never exposes
    // a partially written key at the final path, and — unlike `rename`, which
    // silently replaces its target — `hard_link` fails if the path already
    // exists, so a concurrent writer can never overwrite an existing key.
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("signing.key");
    let nonce: u64 = {
        use rand::RngCore;
        rand::thread_rng().next_u64()
    };
    let tmp = path.with_file_name(format!(
        ".{file_name}.tmp.{}.{nonce:016x}",
        std::process::id()
    ));
    {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp).map_err(LivenError::Io)?;
        let written = file
            .write_all(bytes)
            .and_then(|()| file.sync_all())
            .map_err(LivenError::Io);
        if let Err(e) = written {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
    }
    let linked = fs::hard_link(&tmp, path);
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(LivenError::Config(format!(
                "key file {} already exists; refusing to overwrite it",
                path.display()
            )));
        }
        Err(e) => return Err(LivenError::Io(e)),
    }
    if let Some(parent) = path.parent() {
        let dir = File::open(parent).map_err(LivenError::Io)?;
        dir.sync_all().map_err(LivenError::Io)?;
        pl_dir_sync(parent);
    }
    Ok(())
}

/// Current Unix milliseconds, used by callers that stamp events.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(all(test, feature = "integrity"))]
mod tests {
    use super::*;

    /// Regression: a raw 32-byte seed may legitimately end in `0x0A`. Trimming
    /// it as a text newline silently shortened the key to 31 bytes and made a
    /// valid key unreadable (~1 in 256 generated seeds).
    #[test]
    fn raw_seed_ending_in_newline_is_not_trimmed() {
        let mut seed = [0x11u8; 32];
        seed[31] = b'\n';
        let decoded = decode_key_material(&seed).expect("raw seed");
        assert_eq!(decoded, seed.to_vec());
    }

    #[test]
    fn raw_seed_is_returned_verbatim() {
        let mut seed = [0u8; 32];
        for (i, byte) in seed.iter_mut().enumerate() {
            *byte = (i as u8).wrapping_mul(7).wrapping_add(1);
        }
        assert_eq!(decode_key_material(&seed).unwrap(), seed.to_vec());
    }

    #[test]
    fn hex_key_with_trailing_newline_is_trimmed() {
        let hex = "ab".repeat(32);
        let mut text = hex.into_bytes();
        text.push(b'\n');
        let decoded = decode_key_material(&text).expect("hex key");
        assert_eq!(decoded.len(), 32);
        assert!(decoded.iter().all(|b| *b == 0xab));
    }

    #[test]
    fn key_files_are_written_atomically_with_0600() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signing.key");
        let seed = [0x5au8; 32];
        write_private_file(&path, &seed).unwrap();
        assert_eq!(fs::read(&path).unwrap(), seed.to_vec());
        // No temp file is left behind.
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "temp key file was left behind");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "private key permissions");
        }
    }

    /// Publishing a key must never replace an existing one, even when the
    /// caller's own `exists()` check raced with another writer.
    #[test]
    fn key_files_are_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("signing.key");
        write_private_file(&path, &[0x11u8; 32]).unwrap();
        let err = write_private_file(&path, &[0x22u8; 32]).expect_err("must refuse");
        assert!(err.to_string().contains("already exists"), "{err}");
        assert_eq!(fs::read(&path).unwrap(), vec![0x11u8; 32], "key replaced");
        let leftovers = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .count();
        assert_eq!(leftovers, 0, "temp key file was left behind");
    }

    /// End to end: every generated key must load, including the ~1/256 seeds
    /// whose last byte is 0x0A (the original flake).
    #[test]
    fn generated_keys_always_load() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..512 {
            let path = dir.path().join(format!("k{i}.key"));
            let kind = if i % 2 == 0 {
                SigningKeyKind::Ed25519
            } else {
                SigningKeyKind::default_for_build()
            };
            init_signing_key_with(&path, None, kind).unwrap();
            let raw = fs::read(&path).unwrap();
            let material = decode_key_material(&raw)
                .unwrap_or_else(|e| panic!("key {i} ({:02x?}) failed to load: {e}", raw));
            let expected = if kind == SigningKeyKind::Ed25519 {
                32
            } else {
                64
            };
            assert_eq!(material.len(), expected);
            assert!(local_signer(material).is_ok());
        }
    }
}
