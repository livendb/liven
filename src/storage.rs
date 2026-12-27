use crate::cipher::{AEAD_TAG_LEN, AadContext, Cipher, ENVELOPE_PREFIX_LEN, EncryptionMode};
use crate::error::LivenError;
use crate::integrity::{
    Integrity, IntegrityOptions, IntegrityStatus, SealedSegment, SegmentHashState,
    hash_segment_file,
};
use crate::types::{DataValue, LogPointer, Record};
use crossbeam_skiplist::SkipMap;
use fs2::FileExt;
use rayon::prelude::*;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::broadcast;
use tracing::{error, info, warn};

use self::derived_index::{DerivedIndex, TimestampIndexAdapter};
use self::key::IndexKey;

/// Frame flag: the record is live (not a tombstone).
pub const FLAG_ACTIVE: u8 = 0x01;
/// Frame flag: the frame is a tombstone.
pub const FLAG_TOMBSTONE: u8 = 0x02;
/// In-memory only: `PipelineStage::Trash` marker. Never written to disk.
pub const FLAG_TRASH_MARKER: u8 = 0x04;
/// Stream-drop marker frame (also carries `FLAG_TOMBSTONE`). Recovery removes
/// the stream from the stream registry without changing historical frames.
pub const FLAG_STREAM_DROP: u8 = 0x40;
/// Frame flag: payload is AEAD-encrypted (reserved for Phase 1; not written).
pub const FLAG_ENCRYPTED_PAYLOAD: u8 = 0x08;
/// Frame flag: payload uses the v2 layout (namespace after stream/key).
/// Bit 0x04 is intentionally skipped: the executor uses it as a transient
/// `Trash` marker and this bit must never appear on disk.
pub const FLAG_PAYLOAD_V2: u8 = 0x10;
/// Frame flag: the cleartext metadata prefix (stream/key/namespace) is itself
/// inside the AEAD envelope. Implies `FLAG_ENCRYPTED_PAYLOAD`. The AAD then
/// omits the metadata.
pub const FLAG_ENCRYPTED_METADATA: u8 = 0x20;

/// Bits that describe a record's logical state and are surfaced to clients.
/// Storage-internal bits (payload layout, future encryption) must never leak
/// into `Record.flags`: clients compare `flags` directly, so the wire value
/// stays `0x01` (active) or `0x02` (tombstone) exactly as before.
const LOGICAL_FLAGS_MASK: u8 = FLAG_ACTIVE | FLAG_TOMBSTONE;

/// Controls how `recover()` handles corrupted or truncated segment files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryMode {
    /// Safe default: finds a torn tail, copies the tail to a sidecar backup,
    /// and physically truncates it to the last known-good frame boundary. If
    /// valid frames are stranded after the tear, it refuses to truncate and
    /// returns `RecoveryRequired` so the operator can run `--repair`.
    Default,
    /// Like Default for torn-tail detection, but a CRC or parse failure without
    /// stranded frames aborts recovery instead of skipping/truncating.
    Strict,
    /// Write a full backup copy to
    /// `{segment_id:020}.liven.repair-{unix_timestamp}` before modifying a
    /// corrupt segment, salvage valid frames stranded after a tear into a new
    /// normal-range segment, then truncate the source. Prints a summary report
    /// of exactly what was salvaged or discarded.
    Repair,
}

/// Summary of what recovery discarded or skipped, produced after a successful
/// (non-Strict) recovery that encountered corruption.
#[derive(Debug, Clone, Default)]
pub struct RecoveryReport {
    /// Segments that had a torn write at the end and were truncated to the
    /// last valid frame boundary.  (segment_id, offset_truncated_to, bytes_discarded).
    pub truncated_segments: Vec<(u64, u64, u64)>,
    /// Segments that were skipped entirely because of mid-file corruption.
    /// (segment_id, offset_of_first_bad_frame, approximate_keys_lost).
    pub skipped_segments: Vec<(u64, u64, usize)>,
    /// Backup files created in Repair mode.
    pub repair_backups: Vec<PathBuf>,
    /// Sidecar copies of torn regions, created before every truncation in all
    /// recovery modes. Each path is `<segment>.torn-<offset>.bak`.
    pub torn_backups: Vec<PathBuf>,
    /// Frames salvaged from stranded regions by `RecoveryMode::Repair`.
    pub salvaged_frames: usize,
    /// New normal-range segments written to hold salvaged frames.
    pub salvage_segments: Vec<(u64, PathBuf)>,
    /// Keys whose newest frame was discarded with a truncated tail. Each entry
    /// is `(label, segment_id, offset)`. An older version of the key (if any)
    /// is removed from the index so a stale value or a deleted key cannot be
    /// resurrected.
    pub dropped_keys: Vec<(String, u64, u64)>,
    /// Number of unencrypted frames seen while replaying the log. Only
    /// reported meaningfully under `EncryptionMode::Required`, where it flags
    /// data that was written before encryption was enabled.
    pub plaintext_frames: usize,
    /// Frames `--repair --accept-stale-risk` truncated whose metadata was
    /// encrypted, so their key could not be identified. Each entry is
    /// `(segment_id, offset)`.
    pub stale_risk_frames: Vec<(u64, u64)>,
    /// Whether any recovery action was taken (false for clean startups).
    pub had_issues: bool,
}

/// Options for an offline repair pass.
#[derive(Clone)]
pub struct RepairOptions {
    pub recovery_mode: RecoveryMode,
    pub cipher: Option<Arc<dyn Cipher>>,
    pub accept_stale_risk: bool,
    /// Encrypt metadata in salvaged/rewritten segments, matching the data.
    pub encrypt_metadata: bool,
    pub integrity: IntegrityOptions,
}

pub(crate) mod derived_index;
pub(crate) mod footer;
#[allow(unsafe_code)]
pub mod key;
mod log_reader;
pub mod ring_buffer;
pub(crate) mod snapshot;
mod summary;
pub mod timestamp_index;

/// # Safety
/// This module contains unsafe blocks for pointer reinterpretation when handling
/// vector data types. The unsafe operations are sound because:
/// - i8 and u8 have identical size, alignment, and bit layout
/// - Unsafe slices are immediately copied into owned allocations and do not escape
/// - All pointer arithmetic is bounds-checked against the original buffer length
/// - The resulting DataValue variants do not borrow from the original payload
pub trait PositionalReader {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()>;
    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize>;
}

#[cfg(unix)]
impl PositionalReader for File {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(self, buf, offset)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
        std::os::unix::fs::FileExt::read_at(self, buf, offset)
    }
}

#[cfg(windows)]
impl PositionalReader for File {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        use std::os::windows::fs::FileExt;
        let mut total_read = 0;
        while total_read < buf.len() {
            let read = self.seek_read(&mut buf[total_read..], offset + total_read as u64)?;
            if read == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer (positional EOF)",
                ));
            }
            total_read += read;
        }
        Ok(())
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
        use std::os::windows::fs::FileExt;
        self.seek_read(buf, offset)
    }
}

/// First segment ID reserved for compaction output. Normal segment rollovers must
/// stay strictly below this value; compaction output must be at or above it.
/// This makes the two ID spaces structurally disjoint instead of relying on
/// counter seeding.
const COMPACTION_ID_BASE: u64 = u64::MAX / 2;

fn inactive_at(segment_id: u64, active_id: u64) -> bool {
    // Rollover can create higher normal IDs after the active ID was captured.
    segment_id < active_id || segment_id >= COMPACTION_ID_BASE
}

/// Magic at the start of a v2 segment file.
pub const SEGMENT_MAGIC: [u8; 8] = *b"LIVENv2\0";
/// Fixed v2 segment header length.
pub const SEGMENT_HEADER_LEN: u64 = 64;
/// On-disk segment format version written by this build.
pub const SEGMENT_VERSION: u16 = 2;
/// Version used for footer-bearing segments (encrypted metadata).
pub const SEGMENT_VERSION_V3: u16 = 3;
/// Header flag: this segment will carry a footer when it seals.
pub const SEGMENT_FLAG_FOOTER_PLANNED: u32 = 0x0000_0001;

/// Append-only shred journal in the data directory. It is created on open (empty
/// until the first shred) and copied into every backup from increment 4 onward.
/// Journal semantics land in increment 5.
pub const SHRED_LOG: &str = "shred.log";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegmentFormat {
    /// Headerless 0.1.x file; frames start at offset 0.
    V1,
    /// Versioned file; frames start after the 64-byte header.
    V2,
    /// Versioned file that carries a sealed-segment footer at the end.
    V3,
    /// A v2 file whose header was torn by a crash before any frame could be
    /// written. Safe to reset: no frame can exist before the fixed header.
    V2TornHeader,
}

/// The v2 segment header. Layout (big-endian, 64 bytes):
/// `magic[8] | version[u16] | header_len[u16] | flags[u32] | segment_id[u64]
///  | created_ms[i64] | key_id[16] | suite_id[u16] | reserved[u16]
///  | header_crc32[u32] | pad[8]`.
#[derive(Debug, Clone, Copy)]
struct SegmentHeaderV2 {
    version: u16,
    flags: u32,
    segment_id: u64,
    created_ms: i64,
    key_id: [u8; 16],
    suite_id: u16,
}

impl SegmentHeaderV2 {
    fn new(segment_id: u64) -> Self {
        Self::versioned(segment_id, SEGMENT_VERSION, 0)
    }

    fn versioned(segment_id: u64, version: u16, flags: u32) -> Self {
        let created_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        Self {
            version,
            flags,
            segment_id,
            created_ms,
            key_id: [0u8; 16],
            suite_id: 0,
        }
    }

    fn encode(&self) -> [u8; 64] {
        let mut buf = [0u8; 64];
        buf[0..8].copy_from_slice(&SEGMENT_MAGIC);
        buf[8..10].copy_from_slice(&self.version.to_be_bytes());
        buf[10..12].copy_from_slice(&(SEGMENT_HEADER_LEN as u16).to_be_bytes());
        buf[12..16].copy_from_slice(&self.flags.to_be_bytes());
        buf[16..24].copy_from_slice(&self.segment_id.to_be_bytes());
        buf[24..32].copy_from_slice(&self.created_ms.to_be_bytes());
        buf[32..48].copy_from_slice(&self.key_id);
        buf[48..50].copy_from_slice(&self.suite_id.to_be_bytes());
        // 50..52 reserved (zero)
        let crc = crc32fast::hash(&buf[..52]);
        buf[52..56].copy_from_slice(&crc.to_be_bytes());
        // 56..64 padding (zero)
        buf
    }
}

/// Detect a segment's format and the first frame offset.
///
/// A file beginning with the v2 magic is **never** treated as v1. If its
/// header is incomplete, corrupt, or an unsupported version, this fails closed
/// so recovery cannot mistake it for a torn v1 tail and truncate it.
fn detect_segment_format(
    file: &File,
    segment_id: u64,
) -> crate::error::Result<(SegmentFormat, u64)> {
    let len = file.metadata().map_err(LivenError::Io)?.len();
    if len < SEGMENT_MAGIC.len() as u64 {
        // A crash during header creation can leave a prefix of the magic. Only
        // bytes that match the magic prefix are candidates for a torn v2
        // header; anything else is an ordinary (short) v1 file.
        let n = len as usize;
        if n > 0 {
            let mut buf = [0u8; 8];
            file.read_exact_at(&mut buf[..n], 0)
                .map_err(LivenError::Io)?;
            if buf[..n] == SEGMENT_MAGIC[..n] {
                return Ok((SegmentFormat::V2TornHeader, 0));
            }
        }
        return Ok((SegmentFormat::V1, 0));
    }
    let mut magic = [0u8; 8];
    file.read_exact_at(&mut magic, 0).map_err(LivenError::Io)?;
    if magic != SEGMENT_MAGIC {
        return Ok((SegmentFormat::V1, 0));
    }
    if len < SEGMENT_HEADER_LEN {
        // A crash during header creation leaves a prefix of the magic. No
        // frame can exist yet, so the *newest* segment is recoverable (reset).
        return Ok((SegmentFormat::V2TornHeader, 0));
    }
    let mut buf = [0u8; 64];
    file.read_exact_at(&mut buf, 0).map_err(LivenError::Io)?;
    let version = u16::from_be_bytes([buf[8], buf[9]]);
    if version != SEGMENT_VERSION && version != SEGMENT_VERSION_V3 {
        return Err(LivenError::UnsupportedFormatVersion {
            segment_id,
            detail: format!("version {version}"),
        });
    }
    let header_len = u16::from_be_bytes([buf[10], buf[11]]) as u64;
    if header_len != SEGMENT_HEADER_LEN {
        return Err(LivenError::UnsupportedFormatVersion {
            segment_id,
            detail: format!("header_len {header_len}"),
        });
    }
    let declared_crc = u32::from_be_bytes([buf[52], buf[53], buf[54], buf[55]]);
    if crc32fast::hash(&buf[..52]) != declared_crc {
        if len == SEGMENT_HEADER_LEN {
            // Header-sized file with a torn CRC: no frames exist yet.
            return Ok((SegmentFormat::V2TornHeader, 0));
        }
        return Err(LivenError::CorruptSegmentHeader { segment_id });
    }
    if buf[56..64] != [0u8; 8] {
        return Err(LivenError::CorruptSegmentHeader { segment_id });
    }
    let declared_id = u64::from_be_bytes([
        buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22], buf[23],
    ]);
    if declared_id != segment_id {
        return Err(LivenError::SegmentIdMismatch {
            segment_id,
            declared_id,
        });
    }
    let format = if version == SEGMENT_VERSION_V3 {
        SegmentFormat::V3
    } else {
        SegmentFormat::V2
    };
    Ok((format, SEGMENT_HEADER_LEN))
}

/// Read a sealed-segment footer from the end of a file. `Ok(None)` means the
/// last bytes are not a footer trailer (an active segment before seal, or a
/// file that never had a footer).
fn read_segment_footer(
    file: &File,
    file_len: u64,
) -> crate::error::Result<Option<(footer::Footer, u64)>> {
    if file_len < footer::TRAILER_LEN as u64 {
        return Ok(None);
    }
    let mut trailer = [0u8; footer::TRAILER_LEN];
    file.read_exact_at(&mut trailer, file_len - footer::TRAILER_LEN as u64)
        .map_err(LivenError::Io)?;
    if trailer[4..8] != footer::TRAILER_MAGIC {
        return Ok(None);
    }
    let total = u32::from_be_bytes(trailer[..4].try_into().unwrap()) as u64;
    if total <= footer::TRAILER_LEN as u64 || total > file_len {
        return Err(LivenError::Serialization(
            "segment footer length is invalid".to_string(),
        ));
    }
    let start = file_len - total;
    let mut body = vec![0u8; (total - footer::TRAILER_LEN as u64) as usize];
    file.read_exact_at(&mut body, start)
        .map_err(LivenError::Io)?;
    let parsed = footer::Footer::decode(&body)?;
    Ok(Some((parsed, start)))
}

#[derive(Debug, Clone, Default)]
pub struct RetentionPolicy {
    pub default_max_age_ms: u64,
    pub streams: HashMap<String, u64>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RetentionReport {
    pub checked_segments: usize,
    pub deleted_segments: usize,
    pub deleted_keys: usize,
    pub freed_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct IndexUsage {
    pub used_bytes: u64,
    pub limit_bytes: u64,
    pub high_water_bytes: u64,
    pub high_water_reached: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FlushMetrics {
    pub fsyncs: u64,
    pub batches: u64,
    pub entries: u64,
}

impl FlushMetrics {
    pub fn average_batch_size(&self) -> f64 {
        if self.batches == 0 {
            0.0
        } else {
            self.entries as f64 / self.batches as f64
        }
    }
}

/// Fixed-stripe table of write locks keyed by `(namespace, stream)`.
///
/// One stream maps to one stripe, so same-stream operations serialize.
/// Different streams normally map to different stripes; a hash collision only
/// adds contention and never changes correctness. A fixed array keeps
/// acquisition allocation-free and lets whole-namespace operations take every
/// stripe in ascending index order (a single documented lock order).
const WRITE_LOCK_STRIPES: usize = 1024;

struct WriteLockTable {
    stripes: Vec<Mutex<()>>,
}

impl WriteLockTable {
    fn new() -> Self {
        Self {
            stripes: (0..WRITE_LOCK_STRIPES).map(|_| Mutex::new(())).collect(),
        }
    }

    fn stripe(&self, namespace: &[String], stream: &str) -> usize {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        namespace.hash(&mut hasher);
        stream.hash(&mut hasher);
        (hasher.finish() as usize) % self.stripes.len()
    }

    fn lock_stream(&self, namespace: &[String], stream: &str) -> std::sync::MutexGuard<'_, ()> {
        self.stripes[self.stripe(namespace, stream)].lock().unwrap()
    }

    fn lock_all(&self) -> Vec<std::sync::MutexGuard<'_, ()>> {
        self.stripes
            .iter()
            .map(|stripe| stripe.lock().unwrap())
            .collect()
    }
}

/// Derived in-memory lookup index for the protected authentication stream.
///
/// Estimated per-entry overhead for `HashMap<Arc<str>, AuthKeySet>` entries
/// (hash table slot/control plus inline `One` variant).
const AUTH_INDEX_MAP_ENTRY_BYTES: u64 = 80;
/// Estimated overhead for each additional storage-key candidate in a duplicate
/// BTreeSet beyond the first inline reference.
const AUTH_INDEX_EXTRA_REF_BYTES: u64 = 48;
/// Estimated overhead for `HashMap<Arc<str>, AuthIndexFields>` entries.
const AUTH_INDEX_RECORD_ENTRY_BYTES: u64 = 64;
/// Estimated `Arc<str>` allocation header charged once per unique string.
const AUTH_INDEX_ARC_OVERHEAD_BYTES: u64 = 16;

fn auth_string_charge(s: &str) -> u64 {
    s.len() as u64 + AUTH_INDEX_ARC_OVERHEAD_BYTES
}

fn auth_extra_refs(len: usize) -> u64 {
    if len > 1 {
        (len - 1) as u64 * AUTH_INDEX_EXTRA_REF_BYTES
    } else {
        0
    }
}

/// Maps the durable credential hash and the record's `key_id` field to the
/// storage key holding the current record. The primary index and the stored
/// record remain authoritative; lookups still read the record through the
/// normal primary-index path and validate the decoded fields.
///
/// Its estimated allocation cost is included in `index_ram_bytes` and charged
/// to the record's namespace, matching the primary/timestamp indexes.
#[derive(Default)]
struct AuthLookupIndex {
    by_hash: HashMap<Arc<str>, AuthKeySet>,
    by_key_id: HashMap<Arc<str>, AuthKeySet>,
    by_storage_key: HashMap<Arc<str>, AuthIndexFields>,
    charged_bytes: u64,
}

#[derive(Default)]
struct AuthIndexFields {
    hash: Option<Arc<str>>,
    key_id: Option<Arc<str>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum AuthFieldKind {
    Hash,
    KeyId,
}

enum AuthKeySet {
    One(Arc<str>),
    Many(BTreeSet<Arc<str>>),
}

impl AuthKeySet {
    fn insert(&mut self, key: Arc<str>) {
        match self {
            Self::One(existing) => {
                if *existing != key {
                    let mut set = BTreeSet::new();
                    set.insert(std::mem::take(existing));
                    set.insert(key);
                    *self = Self::Many(set);
                }
            }
            Self::Many(set) => {
                set.insert(key);
            }
        }
    }

    /// Returns true when the set became empty.
    fn remove(&mut self, key: &str) -> bool {
        match self {
            Self::One(existing) => existing.as_ref() == key,
            Self::Many(set) => {
                set.remove(key);
                if set.is_empty() {
                    true
                } else {
                    if set.len() == 1 {
                        let only = set.iter().next().cloned();
                        if let Some(only) = only {
                            *self = Self::One(only);
                        }
                    }
                    false
                }
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Many(set) => set.len(),
        }
    }

    #[cfg(feature = "server")]
    fn first(&self) -> Option<&str> {
        match self {
            Self::One(key) => Some(key.as_ref()),
            Self::Many(set) => set.iter().next().map(|key| key.as_ref()),
        }
    }
}

type AuthFields = (Option<Arc<str>>, Option<Arc<str>>);

impl AuthLookupIndex {
    fn charged_bytes(&self) -> u64 {
        self.charged_bytes
    }

    fn adjust_charge(&mut self, delta: i64) {
        if delta >= 0 {
            self.charged_bytes = self.charged_bytes.saturating_add(delta as u64);
        } else {
            self.charged_bytes = self.charged_bytes.saturating_sub((-delta) as u64);
        }
    }

    fn extract_fields(value: &DataValue) -> Option<AuthFields> {
        let DataValue::String(json) = value else {
            return None;
        };
        let Ok(parsed) = serde_json::from_str::<serde_json::Value>(json) else {
            return None;
        };
        let hash: Option<Arc<str>> = parsed
            .get("auth_key")
            .and_then(serde_json::Value::as_str)
            .map(Arc::from);
        let key_id: Option<Arc<str>> = parsed
            .get("key_id")
            .and_then(serde_json::Value::as_str)
            .map(Arc::from);
        if hash.is_none() && key_id.is_none() {
            None
        } else {
            Some((hash, key_id))
        }
    }

    fn clear(&mut self) -> i64 {
        let delta = -(self.charged_bytes as i64);
        self.by_hash.clear();
        self.by_key_id.clear();
        self.by_storage_key.clear();
        self.charged_bytes = 0;
        delta
    }

    fn remove_mapping(
        map: &mut HashMap<Arc<str>, AuthKeySet>,
        field: &str,
        storage_key: &str,
    ) -> i64 {
        let Some(set) = map.get_mut(field) else {
            return 0;
        };
        let before = set.len();
        let became_empty = set.remove(storage_key);
        let after = set.len();
        let mut delta = auth_extra_refs(after) as i64 - auth_extra_refs(before) as i64;
        if became_empty {
            map.remove(field);
            delta -= (AUTH_INDEX_MAP_ENTRY_BYTES + auth_string_charge(field)) as i64;
        }
        delta
    }

    fn insert_mapping(
        map: &mut HashMap<Arc<str>, AuthKeySet>,
        field: Arc<str>,
        storage_key: Arc<str>,
    ) -> (Arc<str>, i64) {
        if let Some((existing_key, _)) = map.get_key_value(field.as_ref()) {
            let canonical = existing_key.clone();
            let set = map
                .get_mut(field.as_ref())
                .expect("auth field mapping exists");
            let before = set.len();
            set.insert(storage_key);
            let after = set.len();
            (
                canonical,
                auth_extra_refs(after) as i64 - auth_extra_refs(before) as i64,
            )
        } else {
            let delta = (AUTH_INDEX_MAP_ENTRY_BYTES + auth_string_charge(&field)) as i64;
            map.insert(field.clone(), AuthKeySet::One(storage_key));
            (field, delta)
        }
    }

    fn remove_storage_key_no_charge(&mut self, storage_key: &str) -> i64 {
        let mut delta = 0i64;
        if let Some(old) = self.by_storage_key.remove(storage_key) {
            delta -= (AUTH_INDEX_RECORD_ENTRY_BYTES + auth_string_charge(storage_key)) as i64;
            if let Some(hash) = old.hash {
                delta += Self::remove_mapping(&mut self.by_hash, &hash, storage_key);
            }
            if let Some(key_id) = old.key_id {
                delta += Self::remove_mapping(&mut self.by_key_id, &key_id, storage_key);
            }
        }
        delta
    }

    fn remove_storage_key(&mut self, storage_key: &str) -> i64 {
        let delta = self.remove_storage_key_no_charge(storage_key);
        self.adjust_charge(delta);
        delta
    }

    fn apply_record(&mut self, storage_key: &str, value: &DataValue, is_tombstone: bool) -> i64 {
        let mut delta = self.remove_storage_key_no_charge(storage_key);
        if !is_tombstone && let Some((hash, key_id)) = Self::extract_fields(value) {
            let storage_key_arc: Arc<str> = Arc::from(storage_key);
            let mut canonical_hash = None;
            if let Some(hash) = hash {
                let (canonical, mapping_delta) =
                    Self::insert_mapping(&mut self.by_hash, hash, storage_key_arc.clone());
                canonical_hash = Some(canonical);
                delta += mapping_delta;
            }
            let mut canonical_key_id = None;
            if let Some(key_id) = key_id {
                let (canonical, mapping_delta) =
                    Self::insert_mapping(&mut self.by_key_id, key_id, storage_key_arc.clone());
                canonical_key_id = Some(canonical);
                delta += mapping_delta;
            }
            delta += (AUTH_INDEX_RECORD_ENTRY_BYTES + auth_string_charge(storage_key)) as i64;
            self.by_storage_key.insert(
                storage_key_arc,
                AuthIndexFields {
                    hash: canonical_hash,
                    key_id: canonical_key_id,
                },
            );
        }
        self.adjust_charge(delta);
        delta
    }
}

/// Projected auth-index charge for one flusher batch. Base facts are cached
/// lazily; the flusher is the only writer, so they stay stable for the batch.
#[derive(Clone)]
struct AuthChargeOverlay {
    base_charged: u64,
    cleared: bool,
    cumulative_delta: i64,
    base_records: HashMap<Arc<str>, Option<AuthFields>>,
    records: HashMap<Arc<str>, Option<AuthFields>>,
    base_lens: HashMap<(AuthFieldKind, Arc<str>), usize>,
    field_delta: HashMap<(AuthFieldKind, Arc<str>), AuthFieldChanges>,
}

#[derive(Clone, Default)]
struct AuthFieldChanges {
    added: HashSet<Arc<str>>,
    removed: HashSet<Arc<str>>,
}

impl AuthChargeOverlay {
    fn new(base_charged: u64) -> Self {
        Self {
            base_charged,
            cleared: false,
            cumulative_delta: 0,
            base_records: HashMap::new(),
            records: HashMap::new(),
            base_lens: HashMap::new(),
            field_delta: HashMap::new(),
        }
    }

    fn ensure_record(&mut self, index: &AuthLookupIndex, storage_key: &str) {
        let sk: Arc<str> = Arc::from(storage_key);
        if self.records.contains_key(&sk) {
            return;
        }
        let base = if self.cleared {
            None
        } else {
            index
                .by_storage_key
                .get(storage_key)
                .map(|fields| (fields.hash.clone(), fields.key_id.clone()))
        };
        self.base_records.insert(sk.clone(), base.clone());
        self.records.insert(sk, base);
    }

    fn base_len(
        &mut self,
        index: &AuthLookupIndex,
        kind: AuthFieldKind,
        field: &Arc<str>,
    ) -> usize {
        let key = (kind, field.clone());
        if let Some(&len) = self.base_lens.get(&key) {
            return len;
        }
        let len = if self.cleared {
            0
        } else {
            match kind {
                AuthFieldKind::Hash => index
                    .by_hash
                    .get(field.as_ref())
                    .map(AuthKeySet::len)
                    .unwrap_or(0),
                AuthFieldKind::KeyId => index
                    .by_key_id
                    .get(field.as_ref())
                    .map(AuthKeySet::len)
                    .unwrap_or(0),
            }
        };
        self.base_lens.insert(key, len);
        len
    }

    fn base_contains(&self, storage_key: &Arc<str>, kind: AuthFieldKind, field: &Arc<str>) -> bool {
        if self.cleared {
            return false;
        }
        self.base_records
            .get(storage_key)
            .and_then(|record| record.as_ref())
            .is_some_and(|(hash, key_id)| match kind {
                AuthFieldKind::Hash => hash
                    .as_ref()
                    .is_some_and(|existing| existing.as_ref() == field.as_ref()),
                AuthFieldKind::KeyId => key_id
                    .as_ref()
                    .is_some_and(|existing| existing.as_ref() == field.as_ref()),
            })
    }

    fn current_len(
        &mut self,
        index: &AuthLookupIndex,
        kind: AuthFieldKind,
        field: &Arc<str>,
    ) -> usize {
        let base = self.base_len(index, kind, field);
        let key = (kind, field.clone());
        let changes = self.field_delta.get(&key);
        let added = changes.map(|c| c.added.len()).unwrap_or(0);
        let removed = changes.map(|c| c.removed.len()).unwrap_or(0);
        base.saturating_add(added).saturating_sub(removed)
    }

    fn current_contains(
        &self,
        storage_key: &Arc<str>,
        kind: AuthFieldKind,
        field: &Arc<str>,
    ) -> bool {
        let base = self.base_contains(storage_key, kind, field);
        if let Some(changes) = self.field_delta.get(&(kind, field.clone())) {
            if changes.added.contains(storage_key) {
                return true;
            }
            if changes.removed.contains(storage_key) {
                return false;
            }
        }
        base
    }

    fn removal_field_delta(current_len: usize, field: &str) -> i64 {
        if current_len == 0 {
            0
        } else if current_len == 1 {
            -((AUTH_INDEX_MAP_ENTRY_BYTES + auth_string_charge(field)) as i64)
        } else {
            -(AUTH_INDEX_EXTRA_REF_BYTES as i64)
        }
    }

    fn addition_field_delta(current_len: usize, field: &str) -> i64 {
        if current_len == 0 {
            (AUTH_INDEX_MAP_ENTRY_BYTES + auth_string_charge(field)) as i64
        } else {
            AUTH_INDEX_EXTRA_REF_BYTES as i64
        }
    }

    fn compute_delta(
        &mut self,
        index: &AuthLookupIndex,
        storage_key: &str,
        new_fields: Option<AuthFields>,
    ) -> i64 {
        self.ensure_record(index, storage_key);
        let sk: Arc<str> = Arc::from(storage_key);
        let old_fields = self.records.get(&sk).cloned().unwrap_or(None);
        let mut delta = 0i64;
        let mut old_hash = None;
        let mut old_key_id = None;
        if let Some((old_hash_value, old_key_id_value)) = old_fields {
            delta -= (AUTH_INDEX_RECORD_ENTRY_BYTES + auth_string_charge(storage_key)) as i64;
            if let Some(hash) = old_hash_value {
                let len = self.current_len(index, AuthFieldKind::Hash, &hash);
                delta += Self::removal_field_delta(len, &hash);
                old_hash = Some(hash);
            }
            if let Some(key_id) = old_key_id_value {
                let len = self.current_len(index, AuthFieldKind::KeyId, &key_id);
                delta += Self::removal_field_delta(len, &key_id);
                old_key_id = Some(key_id);
            }
        }
        if let Some((hash, key_id)) = new_fields {
            delta += (AUTH_INDEX_RECORD_ENTRY_BYTES + auth_string_charge(storage_key)) as i64;
            if let Some(hash) = hash {
                let mut len = self.current_len(index, AuthFieldKind::Hash, &hash);
                if old_hash
                    .as_ref()
                    .is_some_and(|old| old.as_ref() == hash.as_ref())
                {
                    len = len.saturating_sub(1);
                }
                delta += Self::addition_field_delta(len, &hash);
            }
            if let Some(key_id) = key_id {
                let mut len = self.current_len(index, AuthFieldKind::KeyId, &key_id);
                if old_key_id
                    .as_ref()
                    .is_some_and(|old| old.as_ref() == key_id.as_ref())
                {
                    len = len.saturating_sub(1);
                }
                delta += Self::addition_field_delta(len, &key_id);
            }
        }
        delta
    }

    fn note_remove(&mut self, storage_key: &Arc<str>, kind: AuthFieldKind, field: &Arc<str>) {
        let base_contains = self.base_contains(storage_key, kind, field);
        let key = (kind, field.clone());
        let empty = {
            let entry = self.field_delta.entry(key.clone()).or_default();
            if entry.added.remove(storage_key) {
                // Pending insertion cancelled.
            } else if base_contains {
                entry.removed.insert(storage_key.clone());
            }
            entry.added.is_empty() && entry.removed.is_empty()
        };
        if empty {
            self.field_delta.remove(&key);
        }
    }

    fn note_add(&mut self, storage_key: &Arc<str>, kind: AuthFieldKind, field: &Arc<str>) {
        if self.current_contains(storage_key, kind, field) {
            return;
        }
        let base_contains = self.base_contains(storage_key, kind, field);
        let key = (kind, field.clone());
        let empty = {
            let entry = self.field_delta.entry(key.clone()).or_default();
            if base_contains && entry.removed.remove(storage_key) {
                // Restored to the base membership.
            } else {
                entry.added.insert(storage_key.clone());
            }
            entry.added.is_empty() && entry.removed.is_empty()
        };
        if empty {
            self.field_delta.remove(&key);
        }
    }

    fn commit_apply(&mut self, storage_key: &str, new_fields: Option<AuthFields>, delta: i64) {
        let sk: Arc<str> = Arc::from(storage_key);
        let old_fields = self.records.get(&sk).cloned().unwrap_or(None);
        if let Some((old_hash, old_key_id)) = old_fields {
            if let Some(hash) = old_hash {
                self.note_remove(&sk, AuthFieldKind::Hash, &hash);
            }
            if let Some(key_id) = old_key_id {
                self.note_remove(&sk, AuthFieldKind::KeyId, &key_id);
            }
        }
        if let Some((hash, key_id)) = new_fields {
            if let Some(ref hash) = hash {
                self.note_add(&sk, AuthFieldKind::Hash, hash);
            }
            if let Some(ref key_id) = key_id {
                self.note_add(&sk, AuthFieldKind::KeyId, key_id);
            }
            self.records.insert(sk, Some((hash, key_id)));
        } else {
            self.records.insert(sk, None);
        }
        self.cumulative_delta += delta;
    }

    fn clear_delta(&mut self) -> i64 {
        let current = self.base_charged as i64 + self.cumulative_delta;
        let delta = -current;
        self.cleared = true;
        self.base_records.clear();
        self.records.clear();
        self.base_lens.clear();
        self.field_delta.clear();
        self.cumulative_delta = -(self.base_charged as i64);
        delta
    }
}

fn adjust_signed_charge(counter: &AtomicU64, delta: i64) {
    if delta >= 0 {
        counter.fetch_add(delta as u64, Ordering::SeqCst);
    } else {
        counter.fetch_sub((-delta) as u64, Ordering::SeqCst);
    }
}

fn is_auth_stream_key(key: &IndexKey) -> bool {
    key.decode_stream().is_some_and(|(namespace, stream)| {
        namespace.is_empty() && stream == crate::security::AUTH_SYSTEM_STREAM
    })
}

pub struct StorageEngine {
    data_dir: PathBuf,
    /// Exclusive advisory lock on `<data_dir>/LOCK`, held for the engine's
    /// lifetime so a second process cannot open the same directory.
    _dir_lock: Arc<File>,
    max_segment_size: u64,
    current_sequence_id: Arc<AtomicU64>,
    active_segment_id: Arc<AtomicU64>,
    // We protect the active file handle and its size using a Mutex to serialize append operations
    active_file: Arc<Mutex<Option<File>>>,
    active_size: Arc<Mutex<u64>>,
    pub(crate) skipmap: Arc<SkipMap<IndexKey, LogPointer>>,
    broadcast_tx: broadcast::Sender<Record>,
    file_handles: Arc<RwLock<HashMap<u64, Arc<File>>>>,
    ring_buffer: ring_buffer::LogRingBuffer,
    #[allow(dead_code)]
    sync_mode: String,
    is_running: Arc<std::sync::atomic::AtomicBool>,
    /// Set when an I/O or fsync failure leaves the on-disk state uncertain.
    /// Once set, all future writes fail fast and the database must be reopened
    /// (which runs recovery and truncates any torn tail).
    failed: Arc<std::sync::atomic::AtomicBool>,
    max_streams_per_namespace: usize,
    /// Maximum length of a caller key, enforced before enqueue. The hard
    /// on-disk encoding limit (u16) still applies in `StreamKey`.
    pub max_key_bytes: usize,
    /// Maximum length of one namespace path component.
    pub max_namespace_component_bytes: usize,
    /// Optional per-namespace index RAM quota. `None` means only the global
    /// `max_index_ram_bytes` budget applies.
    pub namespace_index_ram_bytes: Option<u64>,
    /// Flusher-visible copy of the per-namespace quota (0 = unlimited), shared
    /// so it can be set after the flusher thread starts.
    ns_quota: Arc<AtomicU64>,
    max_fds: usize,
    max_index_ram_bytes: u64,
    /// Estimated memory of the in-memory index structures: primary skipmap
    /// entries, timestamp-index entries, the derived authentication lookup
    /// index, history summaries and retained or reserved memory graphs. Bounded globally by
    /// `max_index_ram_bytes` and per namespace by `namespace_index_ram_bytes`.
    pub index_ram_bytes: Arc<AtomicU64>,
    /// Percentage of `max_index_ram_bytes` at which the high-water metric flips.
    pub index_high_water_percent: AtomicU8,
    index_high_water_reached: Arc<AtomicBool>,
    /// Flusher counters for benchmarks and operational monitoring.
    flush_fsyncs: Arc<AtomicU64>,
    flush_batches: Arc<AtomicU64>,
    flush_entries: Arc<AtomicU64>,
    /// Enqueued look entries not yet processed by the flusher.
    pending_flush_entries: Arc<AtomicU64>,
    /// Unix milliseconds of the last commit-queue progress (enqueue when the
    /// queue was empty, or batch completion).
    last_flush_progress_ms: Arc<AtomicU64>,
    streams_set: Arc<Mutex<StreamRegistry>>,
    // Raw writers need not hold a stream stripe. Order admission through
    // enqueue against drops through acknowledgement so a slot cannot be
    // reused while an earlier admission can still enqueue a recreation.
    // The flusher never acquires this guard.
    stream_admission: RwLock<()>,
    /// Keys with an in-flight `insert` that has been enqueued but not yet
    /// acknowledged. Used to preserve insert uniqueness after the executor
    /// releases the per-stream write lock before the ack wait.
    pending_inserts: Arc<Mutex<HashSet<IndexKey>>>,
    /// Serializes compaction and retention, which both rewrite/delete inactive
    /// segments and move index pointers.
    maintenance_lock: Arc<Mutex<()>>,
    /// True while compaction's pointer-swap loop is replacing index entries.
    /// Readers that briefly see a missing key consult this before retrying.
    compaction_swapping: AtomicBool,
    /// Hot-backup reader/writer lock. A backup holds the read side for the whole
    /// copy; compaction and retention take the write side only around the step
    /// that unlinks segments.
    ///
    /// Lock order is **maintenance → backup** everywhere:
    /// * a backup takes `maintenance_lock`, then the backup read lock, captures
    ///   its cut, releases `maintenance_lock` and copies;
    /// * compaction/retention do their (long) work under `maintenance_lock`
    ///   and take the backup write lock only to unlink.
    ///
    /// A backup therefore never waits on `maintenance_lock` while holding the
    /// read side, so a compactor waiting for the write side cannot deadlock it.
    /// A running copy delays only the unlink, not compaction itself.
    backup_lock: Arc<RwLock<()>>,
    /// Root for online `backup("<name>")` queries (`None`: disabled).
    pub backup_root: Option<PathBuf>,
    /// Vector indexes of memory stores (rebuildable caches).
    pub(crate) memory_indexes: crate::memory::IndexRegistry,
    retention: Arc<Mutex<RetentionPolicy>>,
    pub max_connections: usize,
    pub broadcast_capacity: usize,
    pub conn_semaphore: Arc<tokio::sync::Semaphore>,
    compaction_counter: Arc<AtomicU64>,
    pub compaction_threshold_segments: usize,
    pub compaction_threshold_bytes: u64,
    /// Dedicated monotonic counter for segment file IDs.
    /// Incremented on each segment rollover, independent of the sequence ID.
    pub segment_id_counter: Arc<AtomicU64>,
    /// Per-`(namespace, stream)` write locks for read-check-then-write
    /// operations. Held by Insert, InsertBatch, Update, DeleteKey, Empty,
    /// Drop, PipelineUpdate, PipelineDelete and `insert_ns`. Upsert,
    /// UpsertBatch and Replace do **not** take it: they are last-writer-wins
    /// and replace a key with a single active frame. All writers still
    /// serialize on the flusher thread and the `active_file` mutex, so writes
    /// remain globally ordered on disk regardless.
    ///
    /// Lock order: a single stream lock, or every stripe in ascending index
    /// order for whole-tenant purge. Never acquire a stream lock while holding
    /// another stream lock.
    write_locks: WriteLockTable,
    pub(crate) timestamp_indexes:
        Arc<Mutex<HashMap<IndexKey, Arc<timestamp_index::TimestampIndex>>>>,
    auth_lookup_index: Arc<Mutex<AuthLookupIndex>>,
    /// Per-segment history metadata (all frames, including superseded versions and
    /// tombstones), keyed by segment id. Rebuilt on startup/lazily when a segment
    /// file is new, changed or missing from the cache.
    history_segments: Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    // Only one temporary summary per engine. Other readers scan without pruning.
    history_build: Mutex<()>,
    /// Highest log sequence applied to derived indexes.
    derived_watermark: Arc<AtomicU64>,
    /// Exact per-namespace index-RAM counters. Looked up once per handle/write so
    /// accounting is a single atomic add.
    namespace_ram: Arc<Mutex<HashMap<Vec<String>, Arc<AtomicU64>>>>,
    /// Namespaces that have already logged a per-namespace high-water warning.
    ns_high_water: Arc<Mutex<HashSet<Vec<String>>>>,
    /// Handle to the background flusher thread for clean shutdown coordination.
    flusher_handle: Option<std::thread::JoinHandle<()>>,
    /// Maximum number of records to return from a full scan operation.
    max_scan_results: usize,
    /// Debug/testing counter: number of on-disk frames read by scans. Used to
    /// assert that the live (index) scan cost is proportional to the queried
    /// stream, not the whole database.
    pub frames_read: AtomicU64,
    /// Group-commit drain window in microseconds.
    /// The flusher waits this long for additional entries before flushing.
    /// Default: 5000 (5ms). Set lower (e.g. 300) for lower-latency single-caller workloads.
    pub commit_drain_window_us: u64,
    /// Maximum number of entries to accumulate in one group-commit batch.
    /// Default: 2048.
    pub commit_max_batch_size: usize,
    /// Controls how corruption is handled during recovery.
    /// Default: RecoveryMode::Default.
    pub recovery_mode: RecoveryMode,
    /// On-disk format for newly created segments (1 headerless, 2 versioned).
    /// Existing files are detected independently and both are always readable.
    pub format_version: u8,
    /// Whether this engine encrypts new writes. Reads decrypt `0x08` frames
    /// whenever a cipher is configured, regardless of mode.
    pub encryption_mode: EncryptionMode,
    /// When true, new encrypted frames also hide the metadata prefix
    /// (stream/key/namespace) inside the envelope.
    pub encrypt_metadata: bool,
    /// Repair-only: allow truncating a corrupted frame whose encrypted metadata
    /// makes its key unidentifiable (an older version may resurface).
    pub accept_stale_risk: bool,
    /// Dedicated thread pool for scan decryption/read work. `None` when pool
    /// construction failed (scans then run sequentially).
    scan_pool: Option<Arc<rayon::ThreadPool>>,
    /// Optional cipher implementation (feature `crypto`). `None` means encrypted
    /// frames cannot be decrypted and are rejected with an actionable error.
    cipher: Option<Arc<dyn Cipher>>,
    /// True when the active segment uses the v2 payload layout. Payload v2 is
    /// only written into v2-format segments so a v1 directory stays readable by
    /// 0.1.x binaries until it rolls over.
    active_segment_v2: Arc<AtomicBool>,
    /// Timeout in seconds for advisory file locks during recovery.
    /// Default: 5. Set to 0 to disable (block indefinitely).
    pub lock_timeout_secs: u64,
    /// Populated after `recover()` completes; contains details of any
    /// truncation or segment-skipping that occurred.
    pub recovery_report: Option<RecoveryReport>,
    /// Highest segment ID observed in the normal (non-compaction) range.
    /// Used to seed the rollover counter without ever entering the reserved
    /// compaction range.
    max_normal_segment_id: u64,
    /// Highest segment ID observed at recovery. Seeds the compaction counter
    /// and distinguishes new compaction outputs from recovered files.
    max_segment_id: u64,
    /// Phase 2 integrity manifest and anchors. `None` when disabled.
    integrity: Option<Arc<Integrity>>,
    /// Current integrity state (ready / bootstrapping / degraded).
    integrity_status: Arc<RwLock<IntegrityStatus>>,
    /// Incremental BLAKE3 state for the active segment.
    active_hash: Arc<Mutex<SegmentHashState>>,
    /// Footer tokens accumulated for the active segment (encrypted metadata).
    active_footer: Arc<Mutex<FooterState>>,
    /// Background bootstrap thread for pre-existing directories.
    bootstrap_handle: Option<std::thread::JoinHandle<()>>,
    /// Segments whose background-scrub content hash did not match. Reads and
    /// writes that touch these segments fail closed.
    bad_segments: Arc<RwLock<HashSet<u64>>>,
    /// Background content-hash scrub thread.
    scrub_handle: Option<std::thread::JoinHandle<()>>,
    /// Set after a segment rollover so the snapshot thread writes a fresh cut.
    snapshot_requested: Arc<AtomicBool>,
    /// Watermark of the snapshot loaded during this open, if any.
    loaded_snapshot_watermark: Option<u64>,
    /// Highest watermark of any snapshot loaded or successfully written. Used
    /// by clean shutdown to avoid rewriting an unchanged cut.
    last_snapshot_watermark: Arc<AtomicU64>,
    /// Periodic snapshot worker (if configured).
    snapshot_worker: Mutex<Option<SnapshotWorker>>,
    /// False for offline repair engines, which must not write snapshots.
    shutdown_snapshot_allowed: bool,
}

struct SnapshotWorker {
    stop: Arc<(Mutex<bool>, Condvar)>,
    handle: std::thread::JoinHandle<()>,
}

// Admission reserves a namespace slot before a write is validated or queued.
// Only the flusher (or recovery) can make that registration snapshot-visible.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Registration {
    Admitted,
    Committed,
}

type StreamRegistry = HashMap<IndexKey, Registration>;

/// Everything a periodic or explicit snapshot write needs, cloned so the
/// background thread does not need an `Arc<StorageEngine>`.
#[derive(Clone)]
struct SnapshotWriter {
    data_dir: PathBuf,
    maintenance_lock: Arc<Mutex<()>>,
    active_file: Arc<Mutex<Option<File>>>,
    active_segment_id: Arc<AtomicU64>,
    current_sequence_id: Arc<AtomicU64>,
    streams: Arc<Mutex<StreamRegistry>>,
    skipmap: Arc<SkipMap<IndexKey, LogPointer>>,
    history_segments: Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    integrity: Option<Arc<Integrity>>,
    encryption_mode: EncryptionMode,
    cipher: Option<Arc<dyn Cipher>>,
    last_snapshot_watermark: Arc<AtomicU64>,
}

use std::cell::RefCell;

/// Footer entries accumulated for the active segment. Written at seal (before
/// the manifest `segment_sealed` event) when the segment carries encrypted
/// metadata. Reset after each seal and rebuilt during recovery.
#[derive(Default)]
struct FooterState {
    enabled: bool,
    entries: Vec<footer::FooterEntry>,
}

/// Per-segment history summary and segment metadata. The summary is optional:
/// sealed segments with no snapshot summary (v2 snapshot, no snapshot, after
/// compaction/retention) and an existing active segment get one built lazily on
/// the first history query. `first_seq`/`last_seq`/`file_len` describe the
/// segment at the snapshot cut and are used by snapshot v3's segment list.
struct SegmentHistoryMeta {
    file_len: u64,
    first_seq: Option<u64>,
    last_seq: Option<u64>,
    summary: Option<summary::SegmentSummary>,
    charged_bytes: u64,
}

impl SegmentHistoryMeta {
    fn new(file_len: u64) -> Self {
        Self {
            file_len,
            first_seq: None,
            last_seq: None,
            summary: None,
            charged_bytes: 0,
        }
    }

    fn set_summary(&mut self, summary: summary::SegmentSummary) -> i64 {
        let old = self.charged_bytes as i64;
        self.charged_bytes = summary.charged_bytes();
        self.summary = Some(summary);
        self.charged_bytes as i64 - old
    }

    fn take_summary(&mut self) -> u64 {
        let old = self.charged_bytes;
        self.charged_bytes = 0;
        self.summary = None;
        old
    }
}

fn adjust_history_charge(index_ram_bytes: &Arc<AtomicU64>, delta: i64) {
    if delta > 0 {
        index_ram_bytes.fetch_add(delta as u64, Ordering::SeqCst);
    } else if delta < 0 {
        let _ = index_ram_bytes.try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
            Some(value.saturating_sub((-delta) as u64))
        });
    }
}

// Like retained segment summaries, lazy candidates span namespaces and
// charge only the global index counter. A failed or stale scan rolls back.
struct SummaryReservation<'a> {
    engine: &'a StorageEngine,
    bytes: u64,
}

impl SummaryReservation<'_> {
    fn grow(&mut self, added: u64) -> bool {
        if added == 0 {
            return true;
        }
        // Respect headroom promised to an in-flight batch. Optional growth
        // must not queue the scan behind an fsync for every new Bloom layer.
        let Ok(_barrier) = self.engine.active_file.try_lock() else {
            return false;
        };
        let reserved =
            self.engine
                .index_ram_bytes
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                    used.checked_add(added).filter(|&total| {
                        total <= self.engine.max_index_ram_bytes && total <= i64::MAX as u64
                    })
                });
        if reserved.is_err() {
            return false;
        }
        self.bytes += added;
        true
    }
}

impl Drop for SummaryReservation<'_> {
    fn drop(&mut self) {
        self.engine
            .index_ram_bytes
            .fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Update a newly appended active-segment frame in its summary. If the segment
/// already has a summary it is updated incrementally; if the summary is
/// missing (an active segment opened without a snapshot summary) it is left
/// missing so the first history query builds it from the whole segment, never
/// from a partial tail.
fn record_summary_frame(
    headroom: &mut u64,
    history_segments: &Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    index_ram_bytes: &Arc<AtomicU64>,
    pointer: LogPointer,
    index_key: &IndexKey,
    stream_prefix: &IndexKey,
) {
    let LogPointer {
        segment_id,
        timestamp,
        seq_id,
        ..
    } = pointer;
    let mut map = history_segments.write().unwrap();
    let entry = map
        .entry(segment_id)
        .or_insert_with(|| SegmentHistoryMeta::new(0));
    entry.first_seq = Some(entry.first_seq.map_or(seq_id, |s| s.min(seq_id)));
    entry.last_seq = Some(entry.last_seq.map_or(seq_id, |s| s.max(seq_id)));
    let delta = if let Some(summary) = entry.summary.as_mut() {
        let added = summary.insert_frame(index_key, stream_prefix, timestamp);
        entry.charged_bytes = entry.charged_bytes.saturating_add(added);
        added as i64
    } else if entry.first_seq == Some(seq_id) {
        // First frame in a brand-new segment (the map entry was absent before
        // this call): create an empty summary and include this frame.
        let mut summary = summary::SegmentSummary::new();
        summary.insert_frame(index_key, stream_prefix, timestamp);
        entry.set_summary(summary)
    } else {
        0
    };
    if delta > 0 {
        // An optional Bloom layer must not consume a reservation or space
        // already promised to the rest of the batch. Never keep a partial
        // summary: a missing one means the segment must be scanned.
        if delta as u64 > *headroom {
            let previous = entry.take_summary() - delta as u64;
            adjust_history_charge(index_ram_bytes, -(previous as i64));
        } else {
            *headroom -= delta as u64;
            adjust_history_charge(index_ram_bytes, delta);
        }
    }
}

thread_local! {
    static SERIALIZATION_BUFFER: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(4096));
    static VALUE_BUFFER: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(1024));
    static READ_STAGING_BUFFER: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(4096));
    static FRAME_BUFFER: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(256 * 1024));
}

/// Maximum stream-name length (in bytes) that a single stream-scoped scan will
/// attempt to resolve from the payload prefix before falling back to reading the
/// full payload. Stream names are the first field of every payload.
const STREAM_PEEK_CAP: usize = 128;

/// Charged bytes for one primary-index node (`String` + `LogPointer` + skiplist
/// tower/allocator). The compound key length is added separately.
const PRIMARY_INDEX_NODE_BYTES: u64 = 64;

/// Charged bytes for one timestamp-index entry
/// (`(i64, u64)` key + `LogPointer` + skiplist tower/allocator).
const TIMESTAMP_INDEX_NODE_BYTES: u64 = 64;

/// Decode the fixed 26-byte on-disk frame header.
///
/// Layout: `seq_id(8) | timestamp(8) | type_tag(1) | flags(1) | payload_len(4) | crc32(4)`.
#[inline]
fn decode_frame_header(h: &[u8]) -> (u64, i64, u8, u8, usize, u32) {
    let seq_id = u64::from_be_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]]);
    let timestamp = i64::from_be_bytes([h[8], h[9], h[10], h[11], h[12], h[13], h[14], h[15]]);
    let type_tag = h[16];
    let flags = h[17];
    let payload_len = u32::from_be_bytes([h[18], h[19], h[20], h[21]]) as usize;
    let crc32 = u32::from_be_bytes([h[22], h[23], h[24], h[25]]);
    (seq_id, timestamp, type_tag, flags, payload_len, crc32)
}

fn decode_frame_payload(
    cipher: Option<&dyn Cipher>,
    payload: &[u8],
    declared_crc: u32,
    segment_id: u64,
    offset: u64,
    seq_id: u64,
    timestamp: i64,
    type_tag: u8,
    flags: u8,
) -> crate::error::Result<Record> {
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != declared_crc {
        return Err(LivenError::CrcMismatch { segment_id, offset });
    }
    // Only a CRC-valid frame is a genuine encrypted frame; a torn/garbage header
    // is reported as a CRC mismatch above.
    let payload_v2 = flags & FLAG_PAYLOAD_V2 != 0;

    if flags & FLAG_ENCRYPTED_PAYLOAD != 0 {
        // Fail closed when this build has no key: the ciphertext cannot be
        // parsed, and silently returning garbage would be worse than an error.
        let Some(cipher) = cipher else {
            return Err(LivenError::EncryptedPayloadUnsupported { segment_id, offset });
        };
        if flags & FLAG_ENCRYPTED_METADATA != 0 {
            if cipher.key_shredded(payload) {
                return Err(LivenError::Encryption(format!(
                    "payload key for segment {segment_id} offset {offset} has been shredded"
                )));
            }
            let aad = AadContext {
                seq_id,
                timestamp,
                type_tag,
                flags,
                payload_len: payload.len() as u32,
                metadata: &[],
            };
            let plaintext = cipher.decrypt(&aad, payload)?;
            let parsed = parse_payload_metadata(&plaintext, payload_v2)?;
            let value = decode_value_bytes(type_tag, &plaintext[parsed.value_offset..])?;
            return record_from_parsed(seq_id, timestamp, type_tag, flags, parsed, value);
        }
        let parsed = parse_payload_metadata(payload, payload_v2)?;
        let envelope = &payload[parsed.value_offset..];
        if cipher.key_shredded(envelope) {
            return Err(LivenError::Encryption(format!(
                "payload key for segment {segment_id} offset {offset} has been shredded"
            )));
        }
        let aad = AadContext {
            seq_id,
            timestamp,
            type_tag,
            flags,
            payload_len: payload.len() as u32,
            metadata: &payload[..parsed.value_offset],
        };
        let plaintext = cipher.decrypt(&aad, envelope)?;
        let value = decode_value_bytes(type_tag, &plaintext)?;
        return record_from_parsed(seq_id, timestamp, type_tag, flags, parsed, value);
    }

    let parsed = parse_payload_metadata(payload, payload_v2)?;
    let value = decode_value_bytes(type_tag, &payload[parsed.value_offset..])?;
    record_from_parsed(seq_id, timestamp, type_tag, flags, parsed, value)
}

fn record_from_parsed(
    seq_id: u64,
    timestamp: i64,
    type_tag: u8,
    flags: u8,
    parsed: ParsedPayload<'_>,
    value: DataValue,
) -> crate::error::Result<Record> {
    let stream_key = crate::storage::key::StreamKey::from_str(parsed.key)?;
    Ok(Record {
        sequence_id: seq_id,
        timestamp,
        type_tag,
        flags: flags & LOGICAL_FLAGS_MASK,
        namespace: parsed.namespace,
        stream_name: parsed.stream_name.to_string(),
        key: stream_key,
        value,
    })
}

/// Reads only the 26-byte frame headers of a segment and returns the highest
/// Builder for opening a [`StorageEngine`].
///
/// All fields have defaults, so `StorageOptions::new(path).open()` is the
/// minimal form. The older `new_with_*` constructors remain as compatibility
/// wrappers for one release.
#[derive(Clone)]
pub struct StorageOptions {
    data_dir: PathBuf,
    max_segment_size: u64,
    recovery_mode: RecoveryMode,
    max_streams_per_namespace: usize,
    max_key_bytes: usize,
    max_namespace_component_bytes: usize,
    namespace_index_ram_bytes: Option<u64>,
    max_index_ram_bytes: u64,
    max_fds: usize,
    max_connections: usize,
    broadcast_capacity: usize,
    commit_drain_window_us: u64,
    commit_max_batch_size: usize,
    format_version: u8,
    snapshot_interval_secs: u64,
    encryption_mode: EncryptionMode,
    encrypt_metadata: bool,
    scan_threads: usize,
    cipher: Option<Arc<dyn Cipher>>,
    /// Deferred cipher construction, resolved only after the data-directory
    /// lock is held. Used by `liven start` so a losing concurrent process does
    /// not create key-registry state before it discovers the directory is busy.
    cipher_factory: Option<CipherFactory>,
    /// Benchmark/test only (feature `test-hooks`). `"always"` is the durable
    /// default; anything else skips the per-batch `sync_data`.
    #[cfg(feature = "test-hooks")]
    sync_mode: String,
    integrity: IntegrityOptions,
    backup_root: Option<PathBuf>,
    shutdown_snapshot: bool,
}

type CipherFactory = Arc<dyn Fn(&Path) -> crate::error::Result<Arc<dyn Cipher>> + Send + Sync>;

impl std::fmt::Debug for StorageOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageOptions")
            .field("data_dir", &self.data_dir)
            .field("max_segment_size", &self.max_segment_size)
            .field("recovery_mode", &self.recovery_mode)
            .field("format_version", &self.format_version)
            .field("encryption_mode", &self.encryption_mode)
            .field("cipher", &self.cipher.is_some())
            .field("cipher_factory", &self.cipher_factory.is_some())
            .finish_non_exhaustive()
    }
}

impl StorageOptions {
    pub fn new<P: AsRef<Path>>(data_dir: P) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            max_segment_size: 16 * 1024 * 1024,
            recovery_mode: RecoveryMode::Default,
            max_streams_per_namespace: crate::storage::key::DEFAULT_MAX_STREAMS_PER_NAMESPACE,
            max_key_bytes: crate::storage::key::DEFAULT_MAX_KEY_BYTES,
            max_namespace_component_bytes:
                crate::storage::key::DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES,
            namespace_index_ram_bytes: None,
            max_index_ram_bytes: 16 * 1024 * 1024,
            max_fds: 64,
            max_connections: 10_000,
            broadcast_capacity: 4_096,
            commit_drain_window_us: 5_000,
            commit_max_batch_size: 2_048,
            format_version: 2,
            snapshot_interval_secs: 600,
            encryption_mode: EncryptionMode::Off,
            encrypt_metadata: false,
            scan_threads: 0,
            cipher: None,
            cipher_factory: None,
            #[cfg(feature = "test-hooks")]
            sync_mode: "always".to_string(),
            integrity: IntegrityOptions::default(),
            backup_root: None,
            shutdown_snapshot: true,
        }
    }

    pub fn segment_size(mut self, bytes: u64) -> Self {
        self.max_segment_size = bytes;
        self
    }

    pub fn segment_size_mb(self, mb: u64) -> Self {
        self.segment_size(mb * 1024 * 1024)
    }

    pub fn recovery_mode(mut self, mode: RecoveryMode) -> Self {
        self.recovery_mode = mode;
        self
    }

    /// Deprecated alias for [`StorageOptions::max_streams_per_namespace`].
    pub fn max_streams(self, n: usize) -> Self {
        self.max_streams_per_namespace(n)
    }

    /// Soft cap on distinct streams per namespace. Default: 1024.
    pub fn max_streams_per_namespace(mut self, n: usize) -> Self {
        self.max_streams_per_namespace = n;
        self
    }

    /// Maximum caller-key length in bytes. Default: 1024.
    pub fn max_key_bytes(mut self, n: usize) -> Self {
        self.max_key_bytes = n;
        self
    }

    /// Maximum length of one namespace path component. Default: 256.
    pub fn max_namespace_component_bytes(mut self, n: usize) -> Self {
        self.max_namespace_component_bytes = n;
        self
    }

    /// Optional per-namespace index RAM quota in megabytes. `None` (default)
    /// leaves only the global index budget in force.
    pub fn namespace_index_ram_mb(mut self, mb: Option<u64>) -> Self {
        self.namespace_index_ram_bytes = mb.map(|m| m * 1024 * 1024);
        self
    }

    pub fn max_index_ram_bytes(mut self, bytes: u64) -> Self {
        self.max_index_ram_bytes = bytes;
        self
    }

    pub fn max_index_ram_mb(self, mb: u64) -> Self {
        self.max_index_ram_bytes(mb * 1024 * 1024)
    }

    pub fn max_fds(mut self, n: usize) -> Self {
        self.max_fds = n;
        self
    }

    pub fn max_connections(mut self, n: usize) -> Self {
        self.max_connections = n;
        self
    }

    pub fn broadcast_capacity(mut self, n: usize) -> Self {
        self.broadcast_capacity = n;
        self
    }

    pub fn commit_drain_window_us(mut self, us: u64) -> Self {
        self.commit_drain_window_us = us;
        self
    }

    pub fn commit_max_batch_size(mut self, n: usize) -> Self {
        self.commit_max_batch_size = n;
        self
    }

    /// On-disk format for newly created segments: `2` (default) or `1`.
    pub fn format_version(mut self, version: u8) -> Self {
        self.format_version = version;
        self
    }

    /// How often the periodic snapshot thread writes a snapshot, in seconds.
    /// `0` disables the periodic thread (rollover/compaction/retention and
    /// clean shutdown still write snapshots). Default: 600.
    pub fn snapshot_interval_secs(mut self, secs: u64) -> Self {
        self.snapshot_interval_secs = secs;
        self
    }

    /// Select whether new writes are encrypted. `Off` (the default) still
    /// decrypts existing `0x08` frames when a [`cipher`](Self::cipher) is set.
    pub fn encryption_mode(mut self, mode: EncryptionMode) -> Self {
        self.encryption_mode = mode;
        self
    }

    /// Install the at-rest cipher. Required for `On`/`Required` writes and for
    /// reading any encrypted frame.
    pub fn cipher(mut self, cipher: Arc<dyn Cipher>) -> Self {
        self.cipher = Some(cipher);
        self
    }

    /// Install a deferred cipher constructor. It runs only after the exclusive
    /// data-directory lock is held, so initialization cannot create key
    /// registry files before another process has been ruled out.
    pub fn cipher_factory<F>(mut self, factory: F) -> Self
    where
        F: Fn(&Path) -> crate::error::Result<Arc<dyn Cipher>> + Send + Sync + 'static,
    {
        self.cipher_factory = Some(Arc::new(factory));
        self
    }

    /// Hide the metadata prefix (stream, key and namespace components) inside
    /// the envelope as well. Off by default: cleartext metadata lets recovery
    /// index without decrypting.
    pub fn encrypt_metadata(mut self, encrypt: bool) -> Self {
        self.encrypt_metadata = encrypt;
        self
    }

    /// Dedicated scan-decryption pool size. `0` (default) uses a conservative
    /// auto value (`min(available_parallelism, 8)`), separate from Rayon's global
    /// pool so scans cannot starve the flusher or async server.
    pub fn scan_threads(mut self, n: usize) -> Self {
        self.scan_threads = n;
        self
    }

    /// Configure the Phase 2 integrity manifest and anchors.
    /// Directory under which online `backup("<name>")` queries write, each
    /// into `<root>/<name>`. Unset (the default) disables online backups.
    pub fn backup_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.backup_root = Some(root.into());
        self
    }

    pub fn integrity(mut self, options: IntegrityOptions) -> Self {
        self.integrity = options;
        self
    }

    /// Internal: suppress the best-effort snapshot on clean shutdown. Used by
    /// restore's strict verification open, which must not leave a snapshot
    /// cache in the restored directory.
    pub(crate) fn shutdown_snapshot(mut self, enabled: bool) -> Self {
        self.shutdown_snapshot = enabled;
        self
    }

    /// **Benchmark/test only.** `"always"` (the only durable setting) fsyncs
    /// before acknowledging; any other value skips the per-batch `sync_data` and
    /// must never be used outside `cargo bench`/tests.
    #[cfg(feature = "test-hooks")]
    pub fn sync_mode(mut self, mode: &str) -> Self {
        self.sync_mode = mode.to_string();
        self
    }

    #[allow(deprecated)]
    pub fn open(self) -> crate::error::Result<StorageEngine> {
        let mut engine = StorageEngine::open_engine(
            self.data_dir,
            self.max_segment_size,
            self.recovery_mode,
            self.max_streams_per_namespace,
            self.max_index_ram_bytes,
            self.max_fds,
            self.max_connections,
            self.broadcast_capacity,
            self.commit_drain_window_us,
            self.commit_max_batch_size,
            self.format_version,
            self.snapshot_interval_secs,
            self.encryption_mode,
            self.encrypt_metadata,
            self.scan_threads,
            self.cipher,
            self.cipher_factory,
            {
                #[cfg(feature = "test-hooks")]
                {
                    self.sync_mode.clone()
                }
                #[cfg(not(feature = "test-hooks"))]
                {
                    "always".to_string()
                }
            },
            self.integrity,
        )?;
        // Limits that do not participate in recovery are applied after open.
        engine.max_key_bytes = self.max_key_bytes;
        engine.max_namespace_component_bytes = self.max_namespace_component_bytes;
        engine.namespace_index_ram_bytes = self.namespace_index_ram_bytes;
        engine.ns_quota.store(
            self.namespace_index_ram_bytes.unwrap_or(0),
            Ordering::SeqCst,
        );
        engine.backup_root = self.backup_root;
        engine.shutdown_snapshot_allowed = self.shutdown_snapshot;
        // Catch up the backup shred ledger (a crash may have hit between a shred
        // and its ledger write). Never blocks startup: the backup root may be on
        // storage that is not mounted yet.
        if let Err(e) = engine.sync_root_shred_ledger() {
            warn!("could not sync the backup shred ledger: {e}");
        }
        Ok(engine)
    }
}

fn referenced_snapshot_ids(
    primary: &[(IndexKey, LogPointer)],
    timestamps: &snapshot::StreamTimestamps,
) -> std::collections::BTreeSet<u64> {
    let mut ids = std::collections::BTreeSet::new();
    for (_, pointer) in primary {
        ids.insert(pointer.segment_id);
    }
    for (_, entries) in timestamps {
        for (_, _, pointer) in entries {
            ids.insert(pointer.segment_id);
        }
    }
    ids
}

fn snapshot_segment_set_hash_for(
    data_dir: &Path,
    integrity: Option<&Integrity>,
    ids: &std::collections::BTreeSet<u64>,
) -> crate::error::Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    for id in ids {
        let path = data_dir.join(format!("{id:020}.liven"));
        let len = match fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(LivenError::Integrity(format!(
                    "snapshot references missing segment {id}"
                )));
            }
            Err(e) => return Err(LivenError::Io(e)),
        };
        let content_hash = integrity
            .and_then(|integrity| integrity.latest_sealed(*id))
            .map_or([0u8; 32], |(_, hash)| hash);
        hasher.update(&id.to_be_bytes());
        hasher.update(&len.to_be_bytes());
        hasher.update(&content_hash);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn build_snapshot_sealed_segments(
    data_dir: &Path,
    active_id: u64,
    history_segments: &Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    integrity: Option<&Integrity>,
) -> crate::error::Result<Vec<snapshot::SnapshotSegment>> {
    let meta_map = history_segments.read().unwrap();
    let mut files = Vec::new();
    for entry in fs::read_dir(data_dir).map_err(LivenError::Io)? {
        let entry = entry.map_err(LivenError::Io)?;
        let path = entry.path();
        if path.is_file()
            && path.extension().and_then(|s| s.to_str()) == Some("liven")
            && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            && let Ok(id) = stem.parse::<u64>()
        {
            files.push((id, path));
        }
    }
    files.sort_by_key(|(id, _)| *id);
    let sealed_ranges = integrity.map(|i| i.sealed_ranges());
    let mut out = Vec::new();
    for (id, path) in files {
        if id == active_id {
            continue;
        }
        let file_len = match fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(_) => continue,
        };
        let meta = meta_map.get(&id);
        let first_seq = meta
            .and_then(|m| m.first_seq)
            .or_else(|| log_reader::first_seq_in_segment_file(&path, id));
        let last_seq = meta.and_then(|m| m.last_seq).or_else(|| {
            sealed_ranges
                .as_ref()
                .and_then(|ranges| ranges.get(&id).copied().flatten())
        });
        let (Some(first_seq), Some(last_seq)) = (first_seq, last_seq) else {
            continue;
        };
        out.push(snapshot::SnapshotSegment {
            id,
            file_len,
            first_seq,
            last_seq,
            compacted: id >= COMPACTION_ID_BASE,
            summary: meta.and_then(|m| m.summary.clone()),
        });
    }
    Ok(out)
}

/// Discovery needs only the watermark. Recovery still validates the entire
/// snapshot in `load_snapshot_file` before trusting any payload data.
fn snapshot_candidate(entry: std::io::Result<fs::DirEntry>) -> Option<(u64, PathBuf)> {
    let path = entry.ok()?.path();
    if path.extension().and_then(|s| s.to_str()) != Some("snap") {
        return None;
    }
    let file = File::open(&path).ok()?;
    let mut header_buf = [0u8; snapshot::SNAPSHOT_HEADER_LEN];
    file.read_exact_at(&mut header_buf, 0).ok()?;
    let header = snapshot::SnapshotHeader::decode(&header_buf).ok()?;
    Some((header.watermark, path))
}

impl SnapshotWriter {
    fn snapshots_dir(&self) -> PathBuf {
        self.data_dir.join("snapshots")
    }

    fn write_snapshot(&self) -> crate::error::Result<Option<PathBuf>> {
        // Block compaction/retention pointer swaps. Ordinary writes do not take
        // this lock, so they continue while the index is iterated.
        let _maintenance = self.maintenance_lock.lock().unwrap();
        // Brief barrier: the flusher holds `active_file` for a whole batch and
        // publishes `current_sequence_id` only after every frame in the batch is
        // indexed and acknowledged. Reading both under the lock gives a cut
        // below which everything is durable and already in the index.
        #[cfg(feature = "test-hooks")]
        let hold_barrier = std::env::var_os("LIVEN_SNAPSHOT_HOLD_BARRIER").is_some();
        #[cfg(not(feature = "test-hooks"))]
        let hold_barrier = false;
        let barrier_guard = self.active_file.lock().unwrap();
        let active_id = self.active_segment_id.load(Ordering::SeqCst);
        let active_offset = barrier_guard
            .as_ref()
            .and_then(|file| file.metadata().ok())
            .map(|m| m.len())
            .unwrap_or(0);
        let cut = self.current_sequence_id.load(Ordering::SeqCst);
        // A drop has no live primary key to consult after the cut. Freeze
        // membership here, before later commits can remove or recreate it.
        let mut streams: Vec<_> = self
            .streams
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, state)| **state == Registration::Committed)
            .map(|(prefix, _)| prefix.clone())
            .collect();
        if !hold_barrier {
            drop(barrier_guard);
            #[cfg(test)]
            if let Some(after_cut) = stream_registry_tests::AFTER_CUT.take() {
                after_cut();
            }
        }
        let watermark = cut.saturating_sub(1);
        let mut primary = Vec::new();
        let mut highest_timestamp = 0i64;
        // Iterate without the barrier. Entries at or below the cut are captured
        // as they were at the cut; concurrent writes have a higher seq and are
        // excluded here, then applied by tail replay.
        for entry in self.skipmap.iter() {
            let pointer = *entry.value();
            if pointer.seq_id > watermark {
                continue;
            }
            highest_timestamp = highest_timestamp.max(pointer.timestamp);
            primary.push((entry.key().clone(), pointer));
        }
        // Even an empty cut must supersede older registrations after the last
        // drop or tenant purge: compaction can remove the corresponding frames.
        if watermark == 0 && primary.is_empty() && streams.is_empty() {
            return Ok(None);
        }
        let timestamps: snapshot::StreamTimestamps = Vec::new();
        primary.sort_by(|a, b| a.0.cmp(&b.0));
        streams.sort_unstable();
        let mut ids = referenced_snapshot_ids(&primary, &timestamps);
        // The active segment keeps accepting appends, so its length is not part
        // of the immutable segment-set hash. Only its existence is checked.
        ids.remove(&active_id);
        let segment_set_hash =
            snapshot_segment_set_hash_for(&self.data_dir, self.integrity.as_deref(), &ids)?;
        let created_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let sealed_segments = build_snapshot_sealed_segments(
            &self.data_dir,
            active_id,
            &self.history_segments,
            self.integrity.as_deref(),
        )?;
        let data = snapshot::SnapshotData {
            version: snapshot::SNAPSHOT_VERSION,
            watermark,
            active_id,
            active_offset,
            created_ms,
            highest_timestamp,
            segment_set_hash,
            primary,
            streams,
            timestamps,
            sealed_segments,
        };
        let plain = snapshot::encode_payload(&data);
        let plain_len = plain.len();
        let mut flags = 0u8;
        let mut suite = 0u8;
        let mut payload = plain;
        if self.encryption_mode.encrypts_writes()
            && let Some(cipher) = self.cipher.as_deref()
        {
            flags = snapshot::SNAPSHOT_FLAG_ENCRYPTED;
            suite = 1;
            // `Cipher::encrypt` binds the AAD payload_len to the metadata plus
            // the full encrypted envelope (prefix + plaintext + tag).
            let envelope_len = ENVELOPE_PREFIX_LEN + plain_len + AEAD_TAG_LEN;
            let aad = AadContext {
                seq_id: watermark,
                timestamp: created_ms,
                type_tag: 0,
                flags,
                payload_len: (segment_set_hash.len() + envelope_len) as u32,
                metadata: &segment_set_hash,
            };
            payload = cipher.encrypt("liven/snapshot", &aad, &payload)?;
        }
        let header = snapshot::SnapshotHeader {
            version: snapshot::SNAPSHOT_VERSION,
            flags,
            suite,
            watermark,
            created_ms,
            highest_timestamp,
            segment_set_hash,
            payload_len: payload.len() as u32,
            payload_crc32: 0,
            payload_hash: *blake3::hash(&payload).as_bytes(),
        };
        let mut file = Vec::with_capacity(snapshot::SNAPSHOT_HEADER_LEN + payload.len());
        file.extend_from_slice(&header.encode());
        file.extend_from_slice(&payload);
        let file_hash = *blake3::hash(&file).as_bytes();

        let dir = self.snapshots_dir();
        fs::create_dir_all(&dir).map_err(LivenError::Io)?;
        let path = dir.join(format!("index-{watermark:020}.snap"));
        let tmp = dir.join(format!(".index-{watermark:020}.tmp.{}", std::process::id()));
        {
            let mut out = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)
                .map_err(LivenError::Io)?;
            out.write_all(&file).map_err(LivenError::Io)?;
            out.sync_all().map_err(LivenError::Io)?;
        }
        fs::rename(&tmp, &path).map_err(LivenError::Io)?;
        sync_data_dir(&dir).map_err(LivenError::Io)?;
        if let Some(integrity) = &self.integrity {
            integrity.append_snapshot(watermark, file_hash)?;
        }
        self.last_snapshot_watermark
            .store(watermark, Ordering::SeqCst);
        self.prune_snapshots(&path);
        info!(
            "wrote integrity snapshot {} (watermark {watermark})",
            path.display()
        );
        Ok(Some(path))
    }

    fn prune_snapshots(&self, keep: &Path) {
        let dir = self.snapshots_dir();
        let Ok(entries) = fs::read_dir(&dir) else {
            return;
        };
        let mut snapshots: Vec<_> = entries.filter_map(snapshot_candidate).collect();
        snapshots.sort_by_key(|(watermark, _)| std::cmp::Reverse(*watermark));
        for (_, path) in snapshots.into_iter().skip(2) {
            if path != keep {
                let _ = fs::remove_file(path);
            }
        }
    }
}

impl StorageEngine {
    pub fn new<P: AsRef<Path>>(data_dir: P, max_segment_size: u64) -> crate::error::Result<Self> {
        Self::new_with_recovery_mode(data_dir, max_segment_size, RecoveryMode::Default)
    }

    /// Like `new()`, but with an explicit `RecoveryMode`.
    /// Uses the standalone defaults for the limits that recovery enforces
    /// (see [`StorageEngine::new_with_limits`]).
    pub fn new_with_recovery_mode<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        recovery_mode: RecoveryMode,
    ) -> crate::error::Result<Self> {
        Self::new_with_limits(
            data_dir,
            max_segment_size,
            recovery_mode,
            32,
            16 * 1024 * 1024,
            64,
        )
    }

    /// Opens the database and runs recovery with the supplied limits already in
    /// effect.
    ///
    /// `recover()` rejects a database whose stream count or index RAM exceeds
    /// `max_streams` / `max_index_ram_bytes`, so those limits must be known
    /// **before** recovery runs. Passing them here (instead of calling
    /// `set_max_streams` / `set_max_index_ram_bytes` afterwards) is what lets a
    /// database that is larger than the standalone defaults reopen successfully.
    #[allow(deprecated)]
    pub fn new_with_limits<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        recovery_mode: RecoveryMode,
        max_streams: usize,
        max_index_ram_bytes: u64,
        max_fds: usize,
    ) -> crate::error::Result<Self> {
        Self::new_with_tuning(
            data_dir,
            max_segment_size,
            recovery_mode,
            max_streams,
            max_index_ram_bytes,
            max_fds,
            10_000,
            4_096,
            5_000,
            2_048,
        )
    }

    /// Full constructor used by the server and embedded API. The extra tuning
    /// values must be supplied before the flusher thread starts; setting the
    /// public fields afterwards has no effect on that thread.
    #[deprecated(note = "use StorageOptions instead")]
    #[allow(deprecated)]
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tuning<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        recovery_mode: RecoveryMode,
        max_streams: usize,
        max_index_ram_bytes: u64,
        max_fds: usize,
        max_connections: usize,
        broadcast_capacity: usize,
        commit_drain_window_us: u64,
        commit_max_batch_size: usize,
    ) -> crate::error::Result<Self> {
        Self::new_with_tuning_and_format(
            data_dir,
            max_segment_size,
            recovery_mode,
            max_streams,
            max_index_ram_bytes,
            max_fds,
            max_connections,
            broadcast_capacity,
            commit_drain_window_us,
            commit_max_batch_size,
            2,
        )
    }

    /// Like [`StorageEngine::new_with_tuning`], but chooses the on-disk format
    /// for newly created segments (`1` headerless, `2` versioned header).
    /// Existing segments are always detected per file.
    #[deprecated(note = "use StorageOptions instead")]
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_tuning_and_format<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        recovery_mode: RecoveryMode,
        max_streams: usize,
        max_index_ram_bytes: u64,
        max_fds: usize,
        max_connections: usize,
        broadcast_capacity: usize,
        commit_drain_window_us: u64,
        commit_max_batch_size: usize,
        format_version: u8,
    ) -> crate::error::Result<Self> {
        Self::open_engine(
            data_dir,
            max_segment_size,
            recovery_mode,
            max_streams,
            max_index_ram_bytes,
            max_fds,
            max_connections,
            broadcast_capacity,
            commit_drain_window_us,
            commit_max_batch_size,
            format_version,
            600,
            EncryptionMode::Off,
            false,
            0,
            None,
            None,
            "always".to_string(),
            IntegrityOptions::default(),
        )
    }

    /// Internal constructor: the single place that starts the flusher and runs
    /// recovery, allowing the cipher to be installed before `recover()` (which
    /// needs it to skip shredded frames and decrypt-aware reads).
    #[allow(clippy::too_many_arguments)]
    #[allow(deprecated)]
    fn open_engine<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        recovery_mode: RecoveryMode,
        max_streams: usize,
        max_index_ram_bytes: u64,
        max_fds: usize,
        max_connections: usize,
        broadcast_capacity: usize,
        commit_drain_window_us: u64,
        commit_max_batch_size: usize,
        format_version: u8,
        snapshot_interval_secs: u64,
        encryption_mode: EncryptionMode,
        encrypt_metadata: bool,
        scan_threads: usize,
        cipher: Option<Arc<dyn Cipher>>,
        cipher_factory: Option<CipherFactory>,
        sync_mode: String,
        integrity_options: IntegrityOptions,
    ) -> crate::error::Result<Self> {
        if !matches!(format_version, 1 | 2) {
            return Err(LivenError::Config(format!(
                "storage.format_version = {format_version}: only 1 and 2 are supported"
            )));
        }
        if encryption_mode.encrypts_writes() && cipher.is_none() && cipher_factory.is_none() {
            return Err(LivenError::Config(
                "encryption_mode requires a cipher, but none was configured".to_string(),
            ));
        }
        if encryption_mode.encrypts_writes() && format_version == 1 {
            return Err(LivenError::Config(
                "storage.format_version = 1 cannot hold encrypted frames; use format_version = 2"
                    .to_string(),
            ));
        }
        let path = data_dir.as_ref().to_path_buf();
        ensure_data_dir(&path)?;
        let dir_lock = lock_data_dir(&path)?;
        ensure_shred_log(&path)?;
        let integrity_open = Integrity::open(&path, &integrity_options)?;
        let cipher = match (cipher, cipher_factory) {
            (Some(cipher), _) => Some(cipher),
            (None, Some(factory)) => Some(factory(&path)?),
            (None, None) => None,
        };
        if encryption_mode.encrypts_writes() && cipher.is_none() {
            return Err(LivenError::Config(
                "encryption_mode requires a cipher, but none was configured".to_string(),
            ));
        }
        let integrity = integrity_open.manager;
        let integrity_status = Arc::new(RwLock::new(integrity_open.status));

        let max_scan_results: usize = 100_000;
        let scan_pool = build_scan_pool(scan_threads);

        let conn_semaphore = Arc::new(tokio::sync::Semaphore::new(max_connections));
        let (broadcast_tx, _) = broadcast::channel(broadcast_capacity);

        let current_sequence_id = Arc::new(AtomicU64::new(1));
        let active_segment_id = Arc::new(AtomicU64::new(1));
        let active_file = Arc::new(Mutex::new(None));
        let active_size = Arc::new(Mutex::new(0));
        let skipmap = Arc::new(SkipMap::new());
        let file_handles = Arc::new(RwLock::new(HashMap::new()));
        let is_running = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let (tx, rx) = std::sync::mpsc::sync_channel(2048);
        let pending_flush_entries = Arc::new(AtomicU64::new(0));
        let last_flush_progress_ms = Arc::new(AtomicU64::new(ring_buffer::now_ms_u64()));
        let ring_buffer = ring_buffer::LogRingBuffer::new(
            tx,
            pending_flush_entries.clone(),
            last_flush_progress_ms.clone(),
        );

        let index_ram_bytes = Arc::new(AtomicU64::new(0));
        let index_high_water_reached = Arc::new(AtomicBool::new(false));
        let flush_fsyncs = Arc::new(AtomicU64::new(0));
        let flush_batches = Arc::new(AtomicU64::new(0));
        let flush_entries = Arc::new(AtomicU64::new(0));
        let streams_set = Arc::new(Mutex::new(StreamRegistry::new()));
        let pending_inserts = Arc::new(Mutex::new(HashSet::new()));
        let maintenance_lock = Arc::new(Mutex::new(()));
        let backup_lock = Arc::new(RwLock::new(()));
        let retention = Arc::new(Mutex::new(RetentionPolicy::default()));
        let compaction_counter = Arc::new(AtomicU64::new(u64::MAX / 2));
        // Auto-compaction defaults: trigger after 4 inactive segments or 64 MB of inactive data
        // These can be overridden via config or LivenConfig before the engine is used.
        let compaction_threshold_segments = 4;
        let compaction_threshold_bytes = 64 * 1024 * 1024;
        let segment_id_counter = Arc::new(AtomicU64::new(1));
        let timestamp_indexes = Arc::new(Mutex::new(HashMap::new()));
        let history_segments = Arc::new(RwLock::new(HashMap::new()));
        let derived_watermark = Arc::new(AtomicU64::new(0));
        let namespace_ram = Arc::new(Mutex::new(HashMap::new()));
        let ns_high_water = Arc::new(Mutex::new(HashSet::new()));

        let mut engine = Self {
            data_dir: path,
            _dir_lock: dir_lock.clone(),
            max_segment_size,
            current_sequence_id: current_sequence_id.clone(),
            active_segment_id: active_segment_id.clone(),
            active_file: active_file.clone(),
            active_size: active_size.clone(),
            skipmap: skipmap.clone(),
            broadcast_tx,
            file_handles: file_handles.clone(),
            ring_buffer,
            sync_mode: sync_mode.clone(),
            is_running: is_running.clone(),
            failed: failed.clone(),
            max_streams_per_namespace: max_streams,
            max_key_bytes: crate::storage::key::DEFAULT_MAX_KEY_BYTES,
            max_namespace_component_bytes:
                crate::storage::key::DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES,
            namespace_index_ram_bytes: None,
            ns_quota: Arc::new(AtomicU64::new(0)),
            max_fds,
            max_index_ram_bytes,
            index_ram_bytes: index_ram_bytes.clone(),
            index_high_water_percent: AtomicU8::new(90),
            index_high_water_reached: index_high_water_reached.clone(),
            flush_fsyncs: flush_fsyncs.clone(),
            flush_batches: flush_batches.clone(),
            flush_entries: flush_entries.clone(),
            pending_flush_entries: pending_flush_entries.clone(),
            last_flush_progress_ms: last_flush_progress_ms.clone(),
            streams_set: streams_set.clone(),
            stream_admission: RwLock::new(()),
            pending_inserts: pending_inserts.clone(),
            maintenance_lock: maintenance_lock.clone(),
            compaction_swapping: AtomicBool::new(false),
            backup_lock: backup_lock.clone(),
            backup_root: None,
            memory_indexes: Default::default(),
            retention: retention.clone(),
            max_connections,
            broadcast_capacity,
            conn_semaphore,
            compaction_counter: compaction_counter.clone(),
            compaction_threshold_segments,
            compaction_threshold_bytes,
            segment_id_counter: segment_id_counter.clone(),
            write_locks: WriteLockTable::new(),
            timestamp_indexes: timestamp_indexes.clone(),
            auth_lookup_index: Arc::new(Mutex::new(AuthLookupIndex::default())),
            history_segments: history_segments.clone(),
            history_build: Mutex::new(()),
            derived_watermark: derived_watermark.clone(),
            namespace_ram: namespace_ram.clone(),
            ns_high_water: ns_high_water.clone(),
            flusher_handle: None,
            max_scan_results,
            frames_read: AtomicU64::new(0),
            commit_drain_window_us,
            commit_max_batch_size,
            recovery_mode,
            format_version,
            encryption_mode,
            encrypt_metadata,
            accept_stale_risk: false,
            scan_pool,
            cipher,
            active_segment_v2: Arc::new(AtomicBool::new(false)),
            lock_timeout_secs: 5,
            recovery_report: None,
            max_normal_segment_id: 0,
            max_segment_id: 0,
            integrity,
            integrity_status,
            active_hash: Arc::new(Mutex::new(SegmentHashState::empty(format_version))),
            active_footer: Arc::new(Mutex::new(FooterState::default())),
            bootstrap_handle: None,
            bad_segments: Arc::new(RwLock::new(HashSet::new())),
            scrub_handle: None,
            snapshot_requested: Arc::new(AtomicBool::new(false)),
            loaded_snapshot_watermark: None,
            last_snapshot_watermark: Arc::new(AtomicU64::new(0)),
            snapshot_worker: Mutex::new(None),
            shutdown_snapshot_allowed: true,
        };

        engine.recover()?;

        // Normal rollover IDs and compaction IDs live in disjoint ranges.
        // Seed the rollover counter from the highest *normal* segment only; a
        // compacted segment must never advance it into the reserved range.
        let active_id = engine.active_segment_id.load(Ordering::SeqCst);
        let next_normal = engine
            .max_normal_segment_id
            .max(active_id)
            .saturating_add(1);
        if next_normal >= COMPACTION_ID_BASE {
            return Err(LivenError::Internal(
                "normal segment ID space exhausted".to_string(),
            ));
        }
        engine
            .segment_id_counter
            .store(next_normal.max(1), Ordering::SeqCst);
        // Seed the compaction counter above any existing compacted file so a
        // retry after a crash never reuses an ID and `create_new` never hits a
        // stale leftover.
        engine.compaction_counter.store(
            engine
                .max_segment_id
                .saturating_add(1)
                .max(COMPACTION_ID_BASE),
            Ordering::SeqCst,
        );

        // Complete any shred whose key was destroyed but whose frames were not
        // yet purged. Runs before the flusher starts, so purges are serialized.
        engine.resume_pending_purges()?;
        // Build the derived authentication lookup index from the recovered live
        // state (including snapshot-installed entries).
        engine.rebuild_auth_lookup_index()?;
        // History summaries are loaded from snapshot v3 when present and built
        // lazily on the first history query; never at open.

        let flusher_data_dir = engine.data_dir.clone();
        let flusher_max_size = engine.max_segment_size;
        let flusher_seq = current_sequence_id;
        let flusher_active_id = active_segment_id;
        let flusher_segment_id_counter = segment_id_counter.clone();
        let flusher_file = active_file.clone();
        let flusher_size = active_size;
        let flusher_skipmap = skipmap;
        let flusher_broadcast = engine.broadcast_tx.clone();
        let flusher_handles = file_handles;
        let flusher_sync_mode = sync_mode.clone();
        let flusher_running = is_running.clone();
        let flusher_failed = failed.clone();
        let flusher_index_ram_bytes = index_ram_bytes.clone();
        let flusher_max_index_ram_bytes = engine.max_index_ram_bytes;
        let flusher_high_water_bytes = engine
            .max_index_ram_bytes
            .saturating_mul(engine.index_high_water_percent.load(Ordering::Relaxed) as u64)
            / 100;
        let flusher_high_water_reached = index_high_water_reached.clone();
        let flusher_fsyncs = flush_fsyncs.clone();
        let flusher_batches = flush_batches.clone();
        let flusher_entries = flush_entries.clone();
        let flusher_pending_entries = engine.pending_flush_entries.clone();
        let flusher_last_progress = engine.last_flush_progress_ms.clone();
        let flusher_timestamp_indexes = engine.timestamp_indexes.clone();
        let flusher_auth_lookup_index = engine.auth_lookup_index.clone();
        let flusher_history_segments = engine.history_segments.clone();
        let flusher_derived_watermark = engine.derived_watermark.clone();
        let flusher_drain_window_us = engine.commit_drain_window_us;
        let flusher_max_batch = engine.commit_max_batch_size;
        let flusher_format = engine.format_version;
        let flusher_active_v2 = engine.active_segment_v2.clone();
        let flusher_ns_quota = engine.ns_quota.clone();
        let flusher_cipher = engine.cipher.clone();
        let flusher_encryption_mode = engine.encryption_mode;
        let flusher_encrypt_metadata = engine.encrypt_metadata;
        let flusher_integrity = engine.integrity.clone();
        let flusher_active_hash = engine.active_hash.clone();
        let flusher_active_footer = engine.active_footer.clone();
        let flusher_snapshot_requested = engine.snapshot_requested.clone();

        let flusher_handle = std::thread::spawn(move || {
            run_flusher_loop(
                rx,
                flusher_data_dir,
                flusher_max_size,
                flusher_seq,
                flusher_active_id,
                flusher_segment_id_counter,
                flusher_file,
                flusher_size,
                flusher_skipmap,
                streams_set,
                flusher_broadcast,
                flusher_handles,
                flusher_sync_mode,
                flusher_running,
                flusher_failed,
                flusher_index_ram_bytes,
                flusher_max_index_ram_bytes,
                flusher_high_water_bytes,
                flusher_high_water_reached,
                flusher_fsyncs,
                flusher_batches,
                flusher_entries,
                flusher_pending_entries,
                flusher_last_progress,
                flusher_timestamp_indexes,
                flusher_auth_lookup_index,
                flusher_history_segments,
                flusher_derived_watermark,
                flusher_drain_window_us,
                flusher_max_batch,
                flusher_format,
                flusher_active_v2,
                flusher_ns_quota,
                flusher_cipher,
                flusher_encryption_mode,
                flusher_encrypt_metadata,
                flusher_integrity,
                flusher_active_hash,
                flusher_active_footer,
                flusher_snapshot_requested,
            );
        });

        engine.flusher_handle = Some(flusher_handle);
        if snapshot_interval_secs > 0 {
            engine.start_snapshot_worker(Duration::from_secs(snapshot_interval_secs));
        }

        Ok(engine)
    }

    /// Build the primary-index key for an explicit namespace, enforcing the
    /// configured caller-key and namespace-component caps.
    pub(crate) fn index_key_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
    ) -> crate::error::Result<IndexKey> {
        self.check_key_bytes(key)?;
        self.check_namespace(namespace)?;
        IndexKey::new(namespace, stream_name, key.as_bytes())
    }

    /// Enforce the configured caller-key length cap.
    fn check_key_bytes(&self, key: &str) -> crate::error::Result<()> {
        if key.len() > self.max_key_bytes {
            return Err(LivenError::KeyTooLong {
                len: key.len(),
                key: key.chars().take(64).collect(),
                max: self.max_key_bytes,
            });
        }
        Ok(())
    }

    /// Enforce the configured per-component namespace length cap. Depth is
    /// enforced by [`IndexKey`] (`MAX_NAMESPACE_DEPTH`).
    fn check_namespace(&self, namespace: &[String]) -> crate::error::Result<()> {
        for component in namespace {
            if component.len() > self.max_namespace_component_bytes {
                return Err(LivenError::KeyTooLong {
                    len: component.len(),
                    key: component.chars().take(64).collect(),
                    max: self.max_namespace_component_bytes,
                });
            }
        }
        Ok(())
    }

    /// Prefix covering every key in `stream_name` (default namespace).
    fn stream_index_prefix(&self, stream_name: &str) -> crate::error::Result<IndexKey> {
        IndexKey::stream_prefix(&[], stream_name)
    }

    /// Public stream prefix for callers that iterate the index.
    pub fn stream_key_prefix(&self, stream_name: &str) -> crate::error::Result<IndexKey> {
        self.stream_index_prefix(stream_name)
    }

    /// True when `key` is live in `stream_name` (default namespace).
    pub fn contains_key(&self, stream_name: &str, key: &str) -> bool {
        self.contains_key_ns(&[], stream_name, key)
    }

    /// Namespace-aware [`contains_key`](Self::contains_key).
    pub(crate) fn contains_key_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
    ) -> bool {
        self.index_key_ns(namespace, stream_name, key)
            .is_ok_and(|k| self.skipmap.contains_key(&k))
    }

    fn ensure_key_segment_healthy(&self, index_key: &IndexKey) -> crate::error::Result<()> {
        if let Some(pointer) = self.skipmap.get(index_key).map(|e| *e.value())
            && self
                .bad_segments
                .read()
                .unwrap()
                .contains(&pointer.segment_id)
        {
            return Err(LivenError::Integrity(format!(
                "segment {} failed the background integrity scrub; refusing to read or write through it",
                pointer.segment_id
            )));
        }
        Ok(())
    }

    /// Number of live keys across all streams.
    pub fn live_key_count(&self) -> usize {
        self.skipmap.len()
    }

    /// Pointer for a live key, without exposing the index itself.
    pub fn pointer(&self, stream_name: &str, key: &str) -> Option<LogPointer> {
        self.pointer_ns(&[], stream_name, key)
    }

    /// Namespace-aware [`pointer`](Self::pointer).
    pub(crate) fn pointer_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
    ) -> Option<LogPointer> {
        self.index_key_ns(namespace, stream_name, key)
            .ok()
            .and_then(|k| self.skipmap.get(&k).map(|e| *e.value()))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Record> {
        self.broadcast_tx.subscribe()
    }

    /// Get the number of active broadcast subscribers
    pub fn broadcast_subscriber_count(&self) -> usize {
        self.broadcast_tx.receiver_count()
    }

    pub fn with_max_connections(mut self, limit: usize) -> Self {
        self.max_connections = limit;
        self.conn_semaphore = Arc::new(tokio::sync::Semaphore::new(limit));
        self
    }

    /// Set the recovery mode before `recover()` is called during construction.
    /// Use before calling `new()` via the builder pattern, or call on the
    /// returned engine before any writes.
    pub fn with_recovery_mode(mut self, mode: RecoveryMode) -> Self {
        self.recovery_mode = mode;
        self
    }

    /// Run recovery in the given mode, print the report, and return without
    /// starting any server or flusher thread.  This is an offline maintenance
    /// operation — no writes are accepted.
    pub fn repair<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        mode: RecoveryMode,
    ) -> crate::error::Result<RecoveryReport> {
        Self::repair_with_cipher(data_dir, max_segment_size, mode, None, false)
    }

    /// Like [`repair`](Self::repair), but with a cipher so encrypted frames can
    /// be indexed (their metadata is cleartext) and their keys extracted during
    /// salvage. Salvaged frames are copied byte-for-byte, never re-encrypted.
    ///
    /// `accept_stale_risk` permits truncating a corrupted frame whose metadata is
    /// encrypted (its key cannot be identified, so an older version may
    /// resurface). Without it, such a frame aborts repair.
    pub fn repair_with_cipher<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        mode: RecoveryMode,
        cipher: Option<Arc<dyn Cipher>>,
        accept_stale_risk: bool,
    ) -> crate::error::Result<RecoveryReport> {
        let path = data_dir.as_ref().to_path_buf();
        // Repair must update an existing manifest, but never create one for a
        // directory that did not opt into integrity. Signed manifests require
        // the caller to pass the signing options through the extended API.
        let integrity = if path.join(crate::integrity::INTEGRITY_LOG).exists() {
            IntegrityOptions {
                enabled: true,
                bootstrap: false,
                verify_on_open: crate::integrity::VerifyOnOpen::Cheap,
                ..IntegrityOptions::default()
            }
        } else {
            IntegrityOptions {
                enabled: false,
                ..IntegrityOptions::default()
            }
        };
        Self::repair_with_cipher_and_integrity(
            path,
            max_segment_size,
            mode,
            cipher,
            accept_stale_risk,
            integrity,
        )
    }

    /// Extended repair entry point used by the CLI so a tamper-evidence
    /// manifest can be updated with the configured signing key and external
    /// anchor path.
    pub fn repair_with_cipher_and_integrity<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        mode: RecoveryMode,
        cipher: Option<Arc<dyn Cipher>>,
        accept_stale_risk: bool,
        integrity_options: IntegrityOptions,
    ) -> crate::error::Result<RecoveryReport> {
        Self::repair_with_options(
            data_dir,
            max_segment_size,
            RepairOptions {
                recovery_mode: mode,
                cipher,
                accept_stale_risk,
                encrypt_metadata: false,
                integrity: integrity_options,
            },
        )
    }

    /// Offline repair with full options, including `encrypt_metadata` so
    /// salvage and footer rewrites use the same format as the data.
    pub fn repair_with_options<P: AsRef<Path>>(
        data_dir: P,
        max_segment_size: u64,
        options: RepairOptions,
    ) -> crate::error::Result<RecoveryReport> {
        let path = data_dir.as_ref().to_path_buf();
        ensure_data_dir(&path)?;
        let dir_lock = lock_data_dir(&path)?;
        ensure_shred_log(&path)?;
        let integrity_open = Integrity::open(&path, &options.integrity)?;
        let integrity = integrity_open.manager;
        let integrity_status = Arc::new(RwLock::new(integrity_open.status));

        // Minimal engine construction — only what recover() needs.
        let skipmap = Arc::new(SkipMap::new());
        let index_ram_bytes = Arc::new(AtomicU64::new(0));
        let streams_set = Arc::new(Mutex::new(StreamRegistry::new()));
        let file_handles = Arc::new(RwLock::new(HashMap::new()));
        let timestamp_indexes = Arc::new(Mutex::new(HashMap::new()));
        let history_segments = Arc::new(RwLock::new(HashMap::new()));
        let derived_watermark = Arc::new(AtomicU64::new(0));
        let namespace_ram = Arc::new(Mutex::new(HashMap::new()));
        let ns_high_water = Arc::new(Mutex::new(HashSet::new()));
        let active_segment_id = Arc::new(AtomicU64::new(1));

        let mut engine = Self {
            data_dir: path,
            _dir_lock: dir_lock.clone(),
            max_segment_size,
            current_sequence_id: Arc::new(AtomicU64::new(1)),
            active_segment_id: active_segment_id.clone(),
            active_file: Arc::new(Mutex::new(None)),
            active_size: Arc::new(Mutex::new(0)),
            skipmap: skipmap.clone(),
            broadcast_tx: broadcast::channel(4096).0,
            file_handles,
            ring_buffer: {
                let (tx, _rx) = std::sync::mpsc::sync_channel(2048);
                ring_buffer::LogRingBuffer::new(
                    tx,
                    Arc::new(AtomicU64::new(0)),
                    Arc::new(AtomicU64::new(ring_buffer::now_ms_u64())),
                )
            },
            sync_mode: String::new(),
            is_running: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            failed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            max_streams_per_namespace: crate::storage::key::DEFAULT_MAX_STREAMS_PER_NAMESPACE,
            max_key_bytes: crate::storage::key::DEFAULT_MAX_KEY_BYTES,
            max_namespace_component_bytes:
                crate::storage::key::DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES,
            namespace_index_ram_bytes: None,
            ns_quota: Arc::new(AtomicU64::new(0)),
            max_fds: 64,
            max_index_ram_bytes: 16 * 1024 * 1024,
            index_ram_bytes: index_ram_bytes.clone(),
            index_high_water_percent: AtomicU8::new(90),
            index_high_water_reached: Arc::new(AtomicBool::new(false)),
            flush_fsyncs: Arc::new(AtomicU64::new(0)),
            flush_batches: Arc::new(AtomicU64::new(0)),
            flush_entries: Arc::new(AtomicU64::new(0)),
            pending_flush_entries: Arc::new(AtomicU64::new(0)),
            last_flush_progress_ms: Arc::new(AtomicU64::new(ring_buffer::now_ms_u64())),
            streams_set: streams_set.clone(),
            stream_admission: RwLock::new(()),
            pending_inserts: Arc::new(Mutex::new(HashSet::new())),
            maintenance_lock: Arc::new(Mutex::new(())),
            compaction_swapping: AtomicBool::new(false),
            backup_lock: Arc::new(RwLock::new(())),
            backup_root: None,
            memory_indexes: Default::default(),
            retention: Arc::new(Mutex::new(RetentionPolicy::default())),
            max_connections: 1,
            broadcast_capacity: 4096,
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
            compaction_counter: Arc::new(AtomicU64::new(u64::MAX / 2)),
            compaction_threshold_segments: 4,
            compaction_threshold_bytes: 64 * 1024 * 1024,
            segment_id_counter: Arc::new(AtomicU64::new(1)),
            write_locks: WriteLockTable::new(),
            timestamp_indexes,
            auth_lookup_index: Arc::new(Mutex::new(AuthLookupIndex::default())),
            history_segments,
            history_build: Mutex::new(()),
            derived_watermark,
            namespace_ram,
            ns_high_water,
            flusher_handle: None,
            max_scan_results: 100_000,
            frames_read: AtomicU64::new(0),
            commit_drain_window_us: 5000,
            commit_max_batch_size: 2048,
            recovery_mode: options.recovery_mode,
            format_version: 2,
            encryption_mode: if options.cipher.is_some() {
                EncryptionMode::On
            } else {
                EncryptionMode::Off
            },
            encrypt_metadata: options.encrypt_metadata,
            accept_stale_risk: options.accept_stale_risk,
            scan_pool: None,
            cipher: options.cipher,
            active_segment_v2: Arc::new(AtomicBool::new(false)),
            lock_timeout_secs: 5,
            recovery_report: None,
            max_normal_segment_id: 0,
            max_segment_id: 0,
            integrity,
            integrity_status,
            active_hash: Arc::new(Mutex::new(SegmentHashState::empty(2))),
            active_footer: Arc::new(Mutex::new(FooterState::default())),
            bootstrap_handle: None,
            bad_segments: Arc::new(RwLock::new(HashSet::new())),
            scrub_handle: None,
            snapshot_requested: Arc::new(AtomicBool::new(false)),
            loaded_snapshot_watermark: None,
            last_snapshot_watermark: Arc::new(AtomicU64::new(0)),
            snapshot_worker: Mutex::new(None),
            shutdown_snapshot_allowed: false,
        };

        engine.recover()?;
        Ok(engine.recovery_report.clone().unwrap_or_default())
    }

    /// Gets the next monotonic sequence ID
    pub fn next_sequence_id(&self) -> u64 {
        self.current_sequence_id.load(Ordering::SeqCst)
    }

    /// Returns the segment ID currently receiving writes. Normal rollover IDs
    /// are always below `u64::MAX / 2`; compaction output is always above it.
    pub fn active_segment_id(&self) -> u64 {
        self.active_segment_id.load(Ordering::SeqCst)
    }

    /// True while compaction is swapping its output segment into the live
    /// index.
    pub fn compaction_in_progress(&self) -> bool {
        self.compaction_swapping.load(Ordering::Acquire)
    }

    /// Start (or replace) the periodic snapshot worker. Snapshots are written
    /// after a rollover request and at least once per `interval`; `0` stops the
    /// periodic worker and disables it.
    pub fn start_snapshot_thread(self: &Arc<Self>, interval: Duration) {
        self.start_snapshot_worker(interval);
    }

    /// Current integrity state (`disabled`, `bootstrapping`, `ready` or
    /// `degraded`).
    pub fn integrity_status(&self) -> IntegrityStatus {
        self.integrity.as_ref().map_or_else(
            || self.integrity_status.read().unwrap().clone(),
            |i| i.status(),
        )
    }

    /// Manifest head `(event_seq, hash)`, or `None` when integrity is disabled.
    pub fn integrity_head(&self) -> Option<(u64, [u8; 32])> {
        self.integrity.as_ref().map(|integrity| integrity.head())
    }

    /// True when background content-hash scrubbing is enabled.
    pub fn integrity_scrub_enabled(&self) -> bool {
        self.integrity
            .as_ref()
            .is_some_and(|integrity| integrity.scrub_enabled())
    }

    /// Configured per-batch durability mode (`always` in production).
    pub fn sync_mode(&self) -> &str {
        &self.sync_mode
    }

    /// Snapshot watermark loaded during this open, if any.
    pub fn loaded_snapshot_watermark(&self) -> Option<u64> {
        self.loaded_snapshot_watermark
    }

    /// Helper to get a segment path from its ID
    fn segment_path(&self, segment_id: u64) -> PathBuf {
        self.data_dir.join(format!("{:020}.liven", segment_id))
    }

    fn get_or_load_file_handle(&self, segment_id: u64) -> crate::error::Result<Arc<File>> {
        if let Some(file_ref) = self.file_handles.read().unwrap().get(&segment_id).cloned() {
            return Ok(file_ref);
        }

        let mut handles_guard = self.file_handles.write().unwrap();
        if let Some(file_ref) = handles_guard.get(&segment_id) {
            return Ok(file_ref.clone());
        }

        // Enforce file descriptor limits by evicting inactive handles if cache is full
        while handles_guard.len() >= self.max_fds.saturating_sub(5) {
            if let Some(evict_id) = handles_guard.keys().next().copied() {
                handles_guard.remove(&evict_id);
            } else {
                break;
            }
        }

        let path = self.segment_path(segment_id);
        let file = File::open(&path).map_err(LivenError::Io)?;
        let file_ref = Arc::new(file);

        handles_guard.insert(segment_id, file_ref.clone());
        Ok(file_ref)
    }

    /// Plan for a snapshot fast open: replay the active segment plus any
    /// segment that may hold frames written after the snapshot cut. With
    /// integrity on, sealed segments are validated against the manifest and
    /// the snapshot's v3 segment list must agree with it. With integrity off,
    /// the v3 segment list is authoritative: a sealed segment is skipped only
    /// when its file length matches and its last sequence is at or below the
    /// watermark.
    fn snapshot_replay_plan(
        &self,
        segments: &[(u64, PathBuf)],
        info: &SnapshotRecoveryInfo,
    ) -> Option<SnapshotReplayPlan> {
        if self.encryption_mode == EncryptionMode::Required {
            return None;
        }
        let watermark = info.watermark;
        let snapshot_list: HashMap<u64, (u64, u64, u64, bool)> = info
            .sealed
            .iter()
            .map(|(id, len, first, last, compacted)| (*id, (*len, *first, *last, *compacted)))
            .collect();
        let integrity = self
            .integrity
            .as_ref()
            .filter(|i| i.verify_on_open() != crate::integrity::VerifyOnOpen::Off);

        let (active_id, replay) = if let Some(integrity) = integrity {
            let sealed = integrity.sealed_ranges();
            let mut normal_ids: Vec<u64> = segments
                .iter()
                .map(|(id, _)| *id)
                .filter(|id| *id < COMPACTION_ID_BASE)
                .collect();
            normal_ids.sort_unstable();
            let max_normal = normal_ids.last().copied().unwrap_or(0);
            let unsealed: Vec<u64> = normal_ids
                .iter()
                .copied()
                .filter(|id| !sealed.contains_key(id))
                .collect();
            let active_id = match unsealed.len() {
                // Every normal segment is sealed (a crash between `segment_sealed`
                // and creating the next active): start a fresh segment above them.
                0 => max_normal + 1,
                1 => {
                    let candidate = unsealed[0];
                    if candidate != max_normal {
                        return None;
                    }
                    // A footer can close a segment before the manifest records its
                    // seal (crash between the two). Use the full scan, which
                    // validates the footer and completes the seal.
                    let path = self.segment_path(candidate);
                    let file = File::open(&path).ok()?;
                    let len = file.metadata().ok()?.len();
                    if read_segment_footer(&file, len).ok().flatten().is_some() {
                        return None;
                    }
                    candidate
                }
                // An incomplete manifest or an unusual directory: use the full scan.
                _ => return None,
            };
            let mut replay = HashSet::new();
            replay.insert(active_id);
            for (id, _) in segments {
                if *id == active_id {
                    continue;
                }
                match sealed.get(id) {
                    // Sealed and entirely at or below the cut: the snapshot covers
                    // every live frame in it, so it need not be opened.
                    Some(Some(last_seq)) if *last_seq <= watermark => {}
                    // Sealed but possibly holding post-cut frames, or with an
                    // unknown range (repair rebaseline only): replay it.
                    _ => {
                        replay.insert(*id);
                    }
                }
            }
            // v3 snapshot segment list must agree with the manifest for every
            // segment the manifest lets us skip; otherwise fall back to a full
            // scan rather than risk trusting a stale list.
            if info.version >= snapshot::SNAPSHOT_VERSION {
                for (id, path) in segments {
                    if replay.contains(id) {
                        continue;
                    }
                    let (file_len, _first, last_seq, compacted) = snapshot_list.get(id).copied()?;
                    let len = fs::metadata(path).ok()?.len();
                    if len != file_len
                        || last_seq > watermark
                        || compacted != (*id >= COMPACTION_ID_BASE)
                        || sealed.get(id) != Some(&Some(last_seq))
                    {
                        return None;
                    }
                }
            }
            (active_id, replay)
        } else {
            // Integrity off: rely on the snapshot's sealed segment list.
            if info.version < snapshot::SNAPSHOT_VERSION {
                return None;
            }
            let mut normal_ids: Vec<u64> = segments
                .iter()
                .map(|(id, _)| *id)
                .filter(|id| *id < COMPACTION_ID_BASE)
                .collect();
            normal_ids.sort_unstable();
            let active_id = normal_ids
                .iter()
                .rev()
                .copied()
                .find(|id| !snapshot_list.contains_key(id))
                .unwrap_or_else(|| normal_ids.last().copied().unwrap_or(0) + 1);
            let mut replay = HashSet::new();
            replay.insert(active_id);
            for (id, path) in segments {
                if *id == active_id {
                    continue;
                }
                let skip =
                    if let Some(&(file_len, _first, last_seq, compacted)) = snapshot_list.get(id) {
                        compacted == (*id >= COMPACTION_ID_BASE)
                            && last_seq <= watermark
                            && fs::metadata(path).is_ok_and(|m| m.len() == file_len)
                    } else {
                        false
                    };
                if !skip {
                    replay.insert(*id);
                }
            }
            (active_id, replay)
        };

        // A footer gap needs frame-level validation, which the fast path skips.
        // Fall back to the full scan so `validate_footer_gap` can run.
        for (id, path) in segments {
            if replay.contains(id) {
                continue;
            }
            let Ok(file) = File::open(path) else {
                return None;
            };
            let Ok(len) = file.metadata().map(|m| m.len()) else {
                return None;
            };
            match read_segment_footer(&file, len) {
                Ok(Some((parsed, _))) => {
                    if (parsed.entries.len() as u64) < parsed.frame_count {
                        return None;
                    }
                }
                Ok(None) => {
                    // A sealed V3 segment must carry a footer. Fall back to the
                    // full scan so recovery fails closed instead of silently
                    // trusting a segment whose footer disappeared.
                    if let Ok((SegmentFormat::V3, _)) = detect_segment_format(&file, *id) {
                        return None;
                    }
                }
                Err(_) => return None,
            }
        }
        Some(SnapshotReplayPlan { active_id, replay })
    }

    /// Drop an uncommitted compacted output left by a crash between publication
    /// and the integrity manifest append. Only a fully valid V3 segment whose
    /// footer entries are all covered by manifest-sealed segments still on disk
    /// is removed; anything else is left for fail-closed recovery.
    fn remove_uncommitted_compacted_outputs(
        &self,
        segments: &mut Vec<(u64, PathBuf)>,
        manifest_sealed: &HashSet<u64>,
    ) -> crate::error::Result<()> {
        let Some(integrity) = self.integrity.as_ref() else {
            return Ok(());
        };
        let candidates: Vec<(u64, PathBuf)> = segments
            .iter()
            .filter(|(id, _)| {
                *id >= COMPACTION_ID_BASE
                    && !manifest_sealed.contains(id)
                    && integrity.latest_sealed(*id).is_none()
            })
            .cloned()
            .collect();
        if candidates.is_empty() {
            return Ok(());
        }

        let mut sealed_entries: HashSet<(u64, u32, [u8; footer::TOKEN_LEN])> = HashSet::new();
        for (id, path) in segments.iter() {
            if !manifest_sealed.contains(id) {
                continue;
            }
            let Ok(file) = File::open(path) else {
                continue;
            };
            let Ok(len) = file.metadata().map(|m| m.len()) else {
                continue;
            };
            if let Ok(Some((parsed, _))) = read_segment_footer(&file, len) {
                for entry in parsed.entries {
                    sealed_entries.insert((entry.seq_id, entry.key_index, entry.token));
                }
            }
        }
        if sealed_entries.is_empty() {
            return Ok(());
        }

        let mut remove = Vec::new();
        for (id, path) in candidates {
            let file = File::open(&path).map_err(LivenError::Io)?;
            let len = file.metadata().map_err(LivenError::Io)?.len();
            let (format, _) = detect_segment_format(&file, id)?;
            if format != SegmentFormat::V3 {
                continue;
            }
            let Some((parsed, footer_start)) = read_segment_footer(&file, len)? else {
                continue;
            };
            if parsed.segment_id != id || parsed.entries.len() as u64 > parsed.frame_count {
                continue;
            }
            self.validate_footer_gap(&file, id, footer_start, &parsed)?;
            let bytes = fs::read(&path).map_err(LivenError::Io)?;
            let computed = *blake3::hash(&bytes[..footer_start as usize]).as_bytes();
            if computed != parsed.frames_hash {
                return Err(LivenError::Integrity(format!(
                    "recovery: compacted segment {id} frames hash mismatch"
                )));
            }
            if parsed.entries.len() as u64 != parsed.frame_count {
                continue;
            }
            if parsed
                .entries
                .iter()
                .all(|entry| sealed_entries.contains(&(entry.seq_id, entry.key_index, entry.token)))
            {
                remove.push(id);
            }
        }

        for id in &remove {
            let path = self.segment_path(*id);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(LivenError::Io(e)),
            }
        }
        if !remove.is_empty() {
            segments.retain(|(id, _)| !remove.contains(id));
        }
        Ok(())
    }

    /// Scans the directory and rebuilds the concurrent SkipMap index
    fn recover(&mut self) -> crate::error::Result<()> {
        let mut segments = Vec::new();

        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
            {
                segments.push((segment_id, path));
            }
        }

        segments.sort_by_key(|a| a.0);

        // Segments the manifest already considers sealed (never appended to).
        let manifest_sealed: HashSet<u64> = self
            .integrity
            .as_ref()
            .map(|integrity| integrity.sealed_ranges().into_keys().collect())
            .unwrap_or_default();
        if self.integrity.is_some() && !manifest_sealed.is_empty() {
            self.remove_uncommitted_compacted_outputs(&mut segments, &manifest_sealed)?;
        }

        // Segments already removed by a durable manifest event. Compaction
        // inputs are only skipped when their replacement chain resolves to a
        // sealed segment still on disk (or an intentional retention delete), so
        // a lost output cannot discard the only copy of acknowledged records.
        let mut manifest_deleted: HashSet<u64> = HashSet::new();
        let mut skipped_deleted: HashSet<u64> = HashSet::new();
        if let Some(integrity) = self.integrity.as_ref() {
            let present_ids: HashSet<u64> = segments.iter().map(|(id, _)| *id).collect();
            let mut compacted_events: Vec<(Vec<u64>, Vec<u64>)> = Vec::new();
            for entry in integrity.events() {
                match entry.event {
                    crate::integrity::IntegrityEvent::Compacted {
                        inputs, outputs, ..
                    } => {
                        manifest_deleted.extend(inputs.iter().copied());
                        compacted_events.push((inputs, outputs));
                    }
                    crate::integrity::IntegrityEvent::RetentionDeleted { ids, .. } => {
                        manifest_deleted.extend(ids.iter().copied());
                        skipped_deleted.extend(ids);
                    }
                    _ => {}
                }
            }
            let mut covered = present_ids;
            loop {
                let mut changed = false;
                for (inputs, outputs) in &compacted_events {
                    if outputs.is_empty() || !outputs.iter().all(|output| covered.contains(output))
                    {
                        continue;
                    }
                    for input in inputs {
                        if skipped_deleted.insert(*input) {
                            changed = true;
                        }
                        if covered.insert(*input) {
                            changed = true;
                        }
                    }
                }
                if !changed {
                    break;
                }
            }
        }

        #[cfg(feature = "test-hooks")]
        let profile = std::env::var_os("LIVEN_PROFILE_RECOVERY").is_some();
        #[cfg(feature = "test-hooks")]
        let mut profile_mark = Instant::now();

        // Strict and repair recovery must inspect every frame; a snapshot would
        // let them skip a corrupted frame that the snapshot already covers.
        let snapshot = if self.recovery_mode == RecoveryMode::Default {
            self.load_snapshot_with_deleted(&manifest_deleted)
        } else {
            None
        };
        let snapshot_watermark = snapshot.as_ref().map_or(0, |s| s.watermark);
        let snapshot_info = snapshot.as_ref().map(|s| SnapshotRecoveryInfo {
            version: s.version,
            watermark: s.watermark,
            active_id: s.active_id,
            active_offset: s.active_offset,
            sealed: s
                .sealed_segments
                .iter()
                .map(|seg| {
                    (
                        seg.id,
                        seg.file_len,
                        seg.first_seq,
                        seg.last_seq,
                        seg.compacted,
                    )
                })
                .collect(),
        });
        if let Some(data) = snapshot {
            let watermark = data.watermark;
            self.install_snapshot(data)?;
            self.loaded_snapshot_watermark = Some(watermark);
            self.last_snapshot_watermark
                .store(watermark, Ordering::SeqCst);
        }
        // With a valid snapshot, only the active segment and any segment that
        // may hold post-cut frames need replaying. Sealed segments fully at or
        // below the watermark are validated against the integrity manifest (or
        // the snapshot's own segment list when integrity is off) and are not
        // opened here.
        let replay_plan = if self.loaded_snapshot_watermark.is_some() && skipped_deleted.is_empty()
        {
            snapshot_info
                .as_ref()
                .and_then(|info| self.snapshot_replay_plan(&segments, info))
        } else {
            None
        };
        #[cfg(feature = "test-hooks")]
        if profile {
            let replayed = replay_plan
                .as_ref()
                .map_or(segments.len(), |plan| plan.replay.len());
            let skipped = segments.len().saturating_sub(replayed);
            eprintln!(
                "recovery profile: snapshot decode+install {:?} ({skipped} sealed segment(s) skipped)",
                profile_mark.elapsed()
            );
            profile_mark = Instant::now();
        }

        // Track the id ceilings up front (no file I/O). The active normal
        // segment is chosen *after* the single replay pass below using the
        // highest complete sequence id per segment, so a segment file is never
        // scanned twice just to pick the write target. Compaction output lives
        // in a reserved high range and must never become active.
        let mut max_normal_segment_id = 0;
        let mut max_segment_id = 0;
        for (segment_id, _) in &segments {
            max_segment_id = max_segment_id.max(*segment_id);
            if *segment_id < COMPACTION_ID_BASE {
                max_normal_segment_id = max_normal_segment_id.max(*segment_id);
            }
        }
        self.max_normal_segment_id = max_normal_segment_id;
        self.max_segment_id = max_segment_id;

        let mut closed_normals: HashSet<u64> = manifest_sealed.clone();
        // Footer-bearing segments with no manifest seal yet; the seal is
        // completed after the replay pass (`recovery_seal`).
        let mut recovered_footers: Vec<(u64, footer::Footer, u64, u64)> = Vec::new();
        // Tokens rebuilt for the active v3 segment so its seal has a full footer.
        let mut footer_entries_by_segment: HashMap<u64, Vec<footer::FooterEntry>> = HashMap::new();

        // Per-normal-segment summary collected during the single replay pass:
        // (segment_id, highest complete seq, has at least one complete frame).
        let mut normal_summaries: Vec<(u64, u64, bool)> = Vec::new();
        let mut replayed_segment_meta: Vec<(u64, SegmentHistoryMeta)> = Vec::new();
        // Tears are deferred until the active segment is known; this is what
        // lets the replay pass be the only pass over each segment file.
        let mut deferred_tears: Vec<DeferredTear> = Vec::new();

        let mut highest_seq = snapshot_watermark;
        // Highest sequence ID seen for each key during this replay, including
        // tombstones. A tombstone removes the SkipMap entry, so without this
        // watermark an older frame replayed later (for example from a compacted
        // segment) would see `current = None` and resurrect a deleted key.
        let mut seq_watermarks: HashMap<IndexKey, u64> = HashMap::new();
        // Highest sequence ID seen for each stream, including drop markers, so
        // an older active frame replayed after a drop marker cannot resurrect
        // the stream in the registry.
        let mut stream_watermarks: HashMap<IndexKey, u64> = HashMap::new();
        let mut report = RecoveryReport::default();
        let mut plaintext_frames = 0usize;

        #[cfg(feature = "test-hooks")]
        let mut replayed_segments = 0usize;
        let mut stream_cache: HashMap<Vec<u8>, StreamReplayState> = HashMap::new();
        let mut stream_prefix_buf: Vec<u8> = Vec::new();

        for (segment_id, path) in &segments {
            if let Some(plan) = &replay_plan
                && !plan.replay.contains(segment_id)
            {
                continue;
            }
            if skipped_deleted.contains(segment_id) {
                continue;
            }
            #[cfg(feature = "test-hooks")]
            {
                replayed_segments += 1;
            }
            let mut file = File::open(path).map_err(LivenError::Io)?;
            self.lock_segment_with_timeout(&mut file, *segment_id, path)?;
            let (format, frame_start) = detect_segment_format(&file, *segment_id)?;

            let mut file_len = file.metadata().map_err(LivenError::Io)?.len();
            let mut scan_end = file_len;
            let mut has_footer = false;
            if format == SegmentFormat::V3 {
                match read_segment_footer(&file, file_len)? {
                    Some((parsed, start)) => {
                        if parsed.segment_id != *segment_id {
                            return Err(LivenError::Integrity(format!(
                                "segment {segment_id} footer names segment {}",
                                parsed.segment_id
                            )));
                        }
                        if parsed.entries.len() as u64 > parsed.frame_count {
                            return Err(LivenError::Integrity(format!(
                                "segment {segment_id} footer has more tokens than frames"
                            )));
                        }
                        self.validate_footer_gap(&file, *segment_id, start, &parsed)?;
                        scan_end = start;
                        has_footer = true;
                        closed_normals.insert(*segment_id);
                        let is_manifest_deleted = !manifest_sealed.contains(segment_id)
                            && self.integrity.as_ref().is_some_and(|integrity| {
                                integrity.latest_sealed(*segment_id).is_some()
                            });
                        if !manifest_sealed.contains(segment_id) && !is_manifest_deleted {
                            recovered_footers.push((*segment_id, parsed, file_len, start));
                        }
                    }
                    None => {
                        // Only the newest normal segment may be an as-yet-unsealed
                        // v3 active segment. A sealed one without a footer fails
                        // closed.
                        if *segment_id != self.max_normal_segment_id
                            || manifest_sealed.contains(segment_id)
                            || *segment_id >= COMPACTION_ID_BASE
                        {
                            return Err(LivenError::Integrity(format!(
                                "sealed v3 segment {segment_id} has no footer"
                            )));
                        }
                    }
                }
            }
            let allow_partial_footer = format == SegmentFormat::V3 && !has_footer;
            if format == SegmentFormat::V2TornHeader {
                // A torn header precedes every frame. Only the newest normal
                // segment can legitimately hold one (a crash during its
                // creation); resetting an older segment would discard data.
                if *segment_id != self.max_normal_segment_id || *segment_id >= COMPACTION_ID_BASE {
                    return Err(LivenError::UnsupportedFormatVersion {
                        segment_id: *segment_id,
                        detail: "torn v2 header on an inactive segment".to_string(),
                    });
                }
                let w = OpenOptions::new()
                    .write(true)
                    .open(path)
                    .map_err(LivenError::Io)?;
                w.set_len(0).map_err(LivenError::Io)?;
                w.sync_all().map_err(LivenError::Io)?;
                pl_truncate_sync(path, 0);
                file_len = 0;
            }
            if file_len == 0 {
                file.unlock().map_err(LivenError::Io)?;
                if *segment_id < COMPACTION_ID_BASE {
                    normal_summaries.push((*segment_id, 0, false));
                }
                replayed_segment_meta.push((*segment_id, SegmentHistoryMeta::new(0)));
                continue;
            }
            let after_seq = snapshot_watermark;
            let mut scan_from = frame_start;
            let mut used_active_offset = false;
            if replay_plan.is_some()
                && let Some(info) = &snapshot_info
                && info.version >= snapshot::SNAPSHOT_VERSION
                && *segment_id == info.active_id
            {
                let off = info.active_offset;
                let valid = off >= frame_start
                    && off <= scan_end
                    && (off == frame_start || off == scan_end || {
                        let mut header = [0u8; 26];
                        file.read_exact_at(&mut header, off)
                            .map_err(LivenError::Io)
                            .is_ok()
                            && {
                                let (seq, _, _, _, plen, _) = decode_frame_header(&header);
                                seq > snapshot_watermark
                                    && off.saturating_add(26).saturating_add(plen as u64)
                                        <= scan_end
                            }
                    });
                if valid {
                    scan_from = off;
                    used_active_offset = true;
                }
            }
            let first_from_disk = if used_active_offset {
                log_reader::read_first_frame_seq(&file, frame_start, scan_end)
            } else {
                None
            };
            let mut scanner = log_reader::SegmentLogScanner::new(
                file,
                *segment_id,
                file_len,
                scan_end,
                scan_from,
                after_seq,
                allow_partial_footer,
                self.cipher.clone(),
            )?;
            while let Some(frame) = scanner.next_frame()? {
                let log_reader::LogFrame {
                    file_offset: offset,
                    seq_id,
                    timestamp: _timestamp,
                    flags,
                    payload: payload_buf,
                    parsed,
                    shredded,
                    ..
                } = frame;
                if shredded {
                    continue;
                }
                let Some(parsed) = parsed else {
                    continue;
                };
                let namespace = parsed.namespace;
                let stream_name = parsed.stream_name;
                let key = parsed.key;
                IndexKey::encode_stream_prefix_into(
                    &namespace,
                    &stream_name,
                    &mut stream_prefix_buf,
                )?;
                if !stream_cache.contains_key(stream_prefix_buf.as_slice()) {
                    let stream_prefix = IndexKey::stream_prefix(&namespace, &stream_name)?;
                    let ns_ram = self.namespace_counter(&namespace);
                    let timestamp = TimestampIndexAdapter::new(
                        self.timestamp_indexes.clone(),
                        self.index_ram_bytes.clone(),
                        Some(ns_ram.clone()),
                        self.derived_watermark.clone(),
                    );
                    stream_cache.insert(
                        stream_prefix_buf.clone(),
                        StreamReplayState {
                            stream_prefix,
                            ns_ram,
                            timestamp,
                        },
                    );
                }
                let stream_state = stream_cache
                    .get(stream_prefix_buf.as_slice())
                    .expect("stream cache entry inserted above");
                let stream_prefix = &stream_state.stream_prefix;
                let index_key = stream_prefix.append_key(key.as_bytes());
                let ns_ram = &stream_state.ns_ram;
                let stream_is_newer =
                    seq_id > stream_watermarks.get(stream_prefix).copied().unwrap_or(0);
                // Rebuild the active v3 segment's footer as we replay it,
                // so its eventual seal carries a full token list.
                if format == SegmentFormat::V3
                    && !has_footer
                    && flags & FLAG_ENCRYPTED_METADATA != 0
                    && let Some(cipher) = self.cipher.as_deref()
                    && let Some(key_index) = cipher.key_index(&payload_buf)
                    && let Some(token) = cipher.footer_token(key_index, index_key.as_bytes())
                {
                    footer_entries_by_segment
                        .entry(*segment_id)
                        .or_default()
                        .push(footer::FooterEntry {
                            seq_id,
                            key_index,
                            token,
                        });
                }
                if seq_id > highest_seq {
                    highest_seq = seq_id;
                }

                let node_overhead = primary_charge(&index_key);

                // Segments are replayed in ascending segment-id order, but a
                // compacted segment carries an id in the reserved high range
                // while holding *older* sequence ids. Merge by sequence id so a
                // stale compacted frame can never overwrite a newer write, and an
                // old tombstone can never resurrect or delete a newer record.
                // The live pointer a newer frame would supersede. Fetched
                // before any mutation so the derived-index hook sees it.
                let previous = self.skipmap.get(&index_key).map(|e| *e.value());
                let current_seq = seq_watermarks
                    .get(&index_key)
                    .copied()
                    .or_else(|| previous.map(|p| p.seq_id));
                let is_newer = current_seq.is_none_or(|cur| seq_id > cur);
                if is_newer {
                    seq_watermarks.insert(index_key.clone(), seq_id);
                }

                if flags & FLAG_STREAM_DROP != 0 {
                    if stream_is_newer {
                        stream_watermarks.insert(stream_prefix.clone(), seq_id);
                        self.remove_stream_ns(&namespace, &stream_name);
                    }
                } else if flags & 0x02 != 0 {
                    // Tombstone — drop the derived entry, then remove from
                    // skipmap only; do not add stream to streams_set
                    if stream_is_newer {
                        stream_watermarks.insert(stream_prefix.clone(), seq_id);
                    }
                    if is_newer && self.skipmap.remove(&index_key).is_some() {
                        self.index_ram_bytes
                            .fetch_sub(node_overhead, Ordering::SeqCst);
                        ns_ram.fetch_sub(node_overhead, Ordering::SeqCst);
                        if let Some(prev) = previous {
                            stream_state
                                .timestamp
                                .on_tombstone(&index_key, stream_prefix, prev);
                        }
                    }
                } else if flags & 0x01 != 0 {
                    // Active — register the stream in its namespace and check the cap
                    if stream_is_newer {
                        stream_watermarks.insert(stream_prefix.clone(), seq_id);
                        self.register_stream(&namespace, &stream_name, Registration::Committed)?;
                    }
                    if is_newer {
                        // The configured charge includes the timestamp node;
                        // `on_recover` removes the superseded entry without
                        // adding a second charge.
                        let existed = previous.is_some();
                        let charge = if existed {
                            TIMESTAMP_INDEX_NODE_BYTES
                        } else {
                            node_overhead + TIMESTAMP_INDEX_NODE_BYTES
                        };
                        let current_ram =
                            self.index_ram_bytes.fetch_add(charge, Ordering::SeqCst) + charge;
                        ns_ram.fetch_add(charge, Ordering::SeqCst);
                        if current_ram > self.max_index_ram_bytes {
                            if self.recovery_mode == RecoveryMode::Strict {
                                return Err(create_index_ram_limit_error(
                                    self.max_index_ram_bytes,
                                    current_ram,
                                ));
                            }
                            let needed_mb = current_ram.div_ceil(1024 * 1024).max(1);
                            warn!(
                                "RECOVERY: index RAM limit exceeded: {} bytes used of {} allowed. Loaded anyway; new keys will be rejected until usage drops or the limit is raised. Set limits.max_index_ram_mb to at least {} to clear this.",
                                current_ram, self.max_index_ram_bytes, needed_mb
                            );
                            self.index_high_water_reached.store(true, Ordering::SeqCst);
                        }

                        let pointer = LogPointer {
                            segment_id: *segment_id,
                            file_offset: offset,
                            seq_id,
                            timestamp: _timestamp,
                        };
                        self.skipmap.insert(index_key.clone(), pointer);

                        // Populate the derived timestamp index through the
                        // shared hook (removes any superseded entry).
                        stream_state.timestamp.on_recover(
                            &index_key,
                            stream_prefix,
                            previous,
                            pointer,
                        );
                    }
                }
            }

            let (file, outcome) = scanner.finish();
            file.unlock().map_err(LivenError::Io)?;
            plaintext_frames += outcome.plaintext_frames;
            if let Some(tear) = outcome.tear {
                deferred_tears.push(tear);
            }
            if *segment_id < COMPACTION_ID_BASE {
                normal_summaries.push((*segment_id, outcome.max_seq, outcome.has_frame));
            }
            let mut first_seq = outcome.has_frame.then_some(outcome.min_seq);
            let mut last_seq = outcome.has_frame.then_some(outcome.max_seq);
            if used_active_offset {
                if first_from_disk.is_some() {
                    first_seq = first_from_disk;
                }
                if last_seq.is_none() {
                    last_seq = Some(snapshot_watermark);
                }
            }
            replayed_segment_meta.push((
                *segment_id,
                SegmentHistoryMeta {
                    file_len,
                    first_seq,
                    last_seq,
                    summary: None,
                    charged_bytes: 0,
                },
            ));
        }
        self.install_replayed_segment_metadata(replayed_segment_meta);

        #[cfg(feature = "test-hooks")]
        if profile {
            eprintln!(
                "recovery profile: replay {:?} ({} of {} segments opened)",
                profile_mark.elapsed(),
                replayed_segments,
                segments.len()
            );
        }

        // Complete a seal whose footer was fsynced but whose `segment_sealed`
        // event was not recorded (a crash between the two). Validate the footer
        // and the sequence continuity before adopting it; at tamper level the
        // append signs with the runtime signing key and fails closed if it is
        // unavailable.
        let manifest_last_seq = self
            .integrity
            .as_ref()
            .map(|integrity| {
                integrity
                    .sealed_ranges()
                    .values()
                    .filter_map(|v| *v)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0);
        for (segment_id, parsed, physical_len, footer_start) in recovered_footers.drain(..) {
            let path = self.segment_path(segment_id);
            let bytes = fs::read(&path).map_err(LivenError::Io)?;
            let computed = *blake3::hash(&bytes[..footer_start as usize]).as_bytes();
            if computed != parsed.frames_hash {
                return Err(LivenError::Integrity(format!(
                    "recovery seal for segment {segment_id}: footer frames hash mismatch"
                )));
            }
            let first_seq = parsed.entries.iter().map(|e| e.seq_id).min().unwrap_or(0);
            let last_seq = parsed.entries.iter().map(|e| e.seq_id).max().unwrap_or(0);
            if first_seq > 0 && manifest_last_seq > 0 && first_seq <= manifest_last_seq {
                return Err(LivenError::Integrity(format!(
                    "recovery seal for segment {segment_id}: first seq {first_seq} does not continue after manifest seq {manifest_last_seq}"
                )));
            }
            if let Some(integrity) = self.integrity.clone() {
                let sealed = SealedSegment {
                    segment_id,
                    file_len: physical_len,
                    content_hash: *blake3::hash(&bytes).as_bytes(),
                    first_seq,
                    last_seq,
                    frame_count: parsed.frame_count,
                    format_version: 3,
                };
                integrity.append_segment_sealed(&sealed, "recovery_seal")?;
            }
            closed_normals.insert(segment_id);
        }

        // With a snapshot plan the active segment is known without scanning the
        // sealed prefix. Otherwise choose it with the pre-pass rules: the
        // newest normal file wins when it holds no complete frame (a crash
        // immediately after rollover), otherwise the segment with the highest
        // complete sequence id (write recency) — never by max file id.
        let active_id = match &replay_plan {
            Some(plan) => plan.active_id,
            None => {
                let highest_normal = normal_summaries
                    .iter()
                    .max_by_key(|(segment_id, _, _)| *segment_id);
                match highest_normal {
                    Some((segment_id, _, false)) => *segment_id,
                    _ => normal_summaries
                        .iter()
                        .filter(|(_, _, has_frame)| *has_frame)
                        .max_by_key(|(segment_id, max_seq, _)| (*max_seq, *segment_id))
                        .map(|(segment_id, _, _)| *segment_id)
                        .unwrap_or(1),
                }
            }
        };
        // A sealed segment (footer or manifest) is never appended to. If the
        // chosen id is closed, start a fresh segment above every existing file
        // (including empty ones).
        let mut active_id = active_id;
        if closed_normals.contains(&active_id) {
            // A salvaged/sealed segment can hold newer sequence ids than the
            // still-active segment. Prefer the highest-id unsealed normal
            // segment; only start a new one when every normal segment is closed.
            active_id = normal_summaries
                .iter()
                .filter(|(id, _, _)| !closed_normals.contains(id))
                .max_by_key(|(id, _, _)| *id)
                .map(|(id, _, _)| *id)
                .unwrap_or(max_normal_segment_id + 1);
        }
        if active_id > max_normal_segment_id {
            self.max_normal_segment_id = active_id;
        }

        self.process_deferred_tears(deferred_tears, active_id, &mut report)?;

        self.current_sequence_id
            .store(highest_seq + 1, Ordering::SeqCst);
        self.active_segment_id.store(active_id, Ordering::SeqCst);

        // Open active file handle
        let active_path = self.segment_path(active_id);
        let active_existed = active_path.exists();
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&active_path)
            .map_err(LivenError::Io)?;
        if !active_existed {
            pl_create(&active_path);
            // The active segment was just created. Persist its directory entry
            // before any write can be acknowledged; otherwise a power loss can
            // remove the whole file even though its data was fsynced.
            sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
        }

        let mut active_len = file.metadata().map_err(LivenError::Io)?.len();
        let use_footer = self.format_version == 2 && self.encrypt_metadata && self.cipher.is_some();
        if active_len == 0 && self.format_version == 2 {
            // Fresh (or header-only-crash) active segment: write the header
            // before any frame can be acknowledged.
            let header = if use_footer {
                SegmentHeaderV2::versioned(
                    active_id,
                    SEGMENT_VERSION_V3,
                    SEGMENT_FLAG_FOOTER_PLANNED,
                )
            } else {
                SegmentHeaderV2::new(active_id)
            }
            .encode();
            let mut writer = &file;
            writer.write_all(&header).map_err(LivenError::Io)?;
            file.sync_data().map_err(LivenError::Io)?;
            pl_write(&active_path, 0, SEGMENT_HEADER_LEN);
            active_len = SEGMENT_HEADER_LEN;
        }

        // Track the active segment's payload layout. A v1 active file keeps
        // receiving v1 payloads until it rolls over into a v2 segment; v3 is a
        // versioned (v2-style) segment that seals with a footer.
        let (active_format, _) = detect_segment_format(&file, active_id)?;
        self.active_segment_v2.store(
            matches!(active_format, SegmentFormat::V2 | SegmentFormat::V3),
            Ordering::SeqCst,
        );
        {
            let mut footer_guard = self.active_footer.lock().unwrap();
            footer_guard.enabled = active_format == SegmentFormat::V3;
            footer_guard.entries = footer_entries_by_segment
                .remove(&active_id)
                .unwrap_or_default();
        }

        let mut active_file_guard = self.active_file.lock().unwrap();
        let mut active_size_guard = self.active_size.lock().unwrap();
        *active_file_guard = Some(file);
        *active_size_guard = active_len;
        *self.active_hash.lock().unwrap() = SegmentHashState::from_file(&active_path, active_id)?;
        drop(active_file_guard);
        drop(active_size_guard);

        if let Some(integrity) = self.integrity.clone() {
            if self.recovery_mode == RecoveryMode::Repair {
                self.rebaseline_integrity_after_repair(active_id, &integrity)?;
                *self.integrity_status.write().unwrap() = IntegrityStatus::Ready;
                integrity.set_status(IntegrityStatus::Ready);
            } else {
                let missing = integrity.verify_segments(&self.data_dir, active_id)?;
                if missing.is_empty() {
                    *self.integrity_status.write().unwrap() = IntegrityStatus::Ready;
                    integrity.set_status(IntegrityStatus::Ready);
                } else if integrity.bootstrap_enabled() && integrity.allows_bootstrap() {
                    *self.integrity_status.write().unwrap() = IntegrityStatus::Bootstrapping;
                    integrity.set_status(IntegrityStatus::Bootstrapping);
                    self.bootstrap_handle =
                        Some(integrity.spawn_bootstrap(self.data_dir.clone(), missing));
                } else if integrity.level() == crate::integrity::IntegrityLevel::TamperEvidence {
                    return Err(LivenError::Integrity(format!(
                        "{} segment(s) are not covered by the signed integrity manifest (first: {})",
                        missing.len(),
                        missing[0]
                    )));
                } else {
                    let reason = format!(
                        "{} segment(s) have no integrity manifest entry and bootstrap is disabled",
                        missing.len()
                    );
                    warn!("integrity: {reason}");
                    *self.integrity_status.write().unwrap() =
                        IntegrityStatus::Degraded(reason.clone());
                    integrity.set_status(IntegrityStatus::Degraded(reason));
                }
            }
        }
        if let Some(integrity) = self.integrity.clone()
            && self.recovery_mode != RecoveryMode::Repair
            && integrity.scrub_enabled()
            && !matches!(
                integrity.verify_on_open(),
                crate::integrity::VerifyOnOpen::Full | crate::integrity::VerifyOnOpen::Off
            )
        {
            self.scrub_handle = Some(integrity.spawn_scrub(
                self.data_dir.clone(),
                active_id,
                self.bad_segments.clone(),
            ));
        }

        // Log recovery summary if any issues were found
        if report.had_issues {
            warn!(
                "RECOVERY REPORT: {} truncated segment(s), {} skipped segment(s).",
                report.truncated_segments.len(),
                report.skipped_segments.len()
            );
            for (seg_id, off, discarded) in &report.truncated_segments {
                warn!(
                    "  Truncated segment {} at offset {}, {} bytes discarded",
                    seg_id, off, discarded
                );
            }
            for (seg_id, off, keys) in &report.skipped_segments {
                warn!(
                    "  Skipped segment {} (corrupted at offset {}, ~{} keys affected)",
                    seg_id, off, keys
                );
            }
            for (key, seg_id, off) in &report.dropped_keys {
                warn!(
                    "  Dropped key '{}' (newest frame at segment {} offset {})",
                    key, seg_id, off
                );
            }
            for backup in &report.repair_backups {
                warn!("  Repair backup: {}", backup.display());
            }
            for backup in &report.torn_backups {
                warn!("  Torn-tail backup: {}", backup.display());
            }
            for (target_id, target) in &report.salvage_segments {
                warn!(
                    "  Salvaged frames written to segment {} ({})",
                    target_id,
                    target.display()
                );
            }
            if report.salvaged_frames > 0 {
                warn!("  Salvaged {} frame(s) total", report.salvaged_frames);
            }
        }

        if !report.stale_risk_frames.is_empty() {
            warn!(
                "RECOVERY: {} corrupted frame(s) with encrypted metadata were truncated under --accept-stale-risk; an older version of those keys may be live",
                report.stale_risk_frames.len()
            );
            for (segment_id, offset) in &report.stale_risk_frames {
                warn!(
                    "  Stale-risk frame: segment {} offset {}",
                    segment_id, offset
                );
            }
        }

        report.plaintext_frames = plaintext_frames;
        if self.encryption_mode == EncryptionMode::Required && plaintext_frames > 0 {
            warn!(
                "ENCRYPTION: {} unencrypted frame(s) remain at startup; run compaction to rewrite them",
                plaintext_frames
            );
        }

        info!(
            "LIVEN Engine started. Active Segment ID: {}, Next Sequence ID: {}, Index Entries: {}",
            active_id,
            highest_seq + 1,
            self.skipmap.len()
        );

        self.recovery_report = Some(report);

        Ok(())
    }

    fn snapshots_dir(&self) -> PathBuf {
        self.data_dir.join("snapshots")
    }

    fn snapshot_writer(&self) -> SnapshotWriter {
        SnapshotWriter {
            data_dir: self.data_dir.clone(),
            maintenance_lock: self.maintenance_lock.clone(),
            active_file: self.active_file.clone(),
            active_segment_id: self.active_segment_id.clone(),
            current_sequence_id: self.current_sequence_id.clone(),
            skipmap: self.skipmap.clone(),
            streams: self.streams_set.clone(),
            history_segments: self.history_segments.clone(),
            integrity: self.integrity.clone(),
            encryption_mode: self.encryption_mode,
            cipher: self.cipher.clone(),
            last_snapshot_watermark: self.last_snapshot_watermark.clone(),
        }
    }

    /// Snapshot the live index and committed stream registrations (even
    /// those with no live keys) as of a brief write barrier. The cut
    /// (`watermark`) is the highest sequence id already applied to the index;
    /// recovery replays only frames with a higher id (plus the active segment).
    /// Entry iteration happens without holding the write path open. Best
    /// effort: failures are logged by callers.
    pub fn write_snapshot(&self) -> crate::error::Result<Option<PathBuf>> {
        self.snapshot_writer().write_snapshot()
    }

    /// Start (or replace) the periodic snapshot worker. `interval == 0` stops
    /// any existing worker and disables the periodic path.
    fn start_snapshot_worker(&self, interval: Duration) {
        self.stop_snapshot_worker();
        if interval.is_zero() {
            return;
        }
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_stop = stop.clone();
        let writer = self.snapshot_writer();
        let requested = self.snapshot_requested.clone();
        let handle = std::thread::spawn(move || {
            let mut last = Instant::now();
            let tick = interval.min(Duration::from_secs(1));
            loop {
                let (lock, cv) = &*worker_stop;
                let guard = lock.lock().unwrap();
                let (guard, _) = cv.wait_timeout(guard, tick).unwrap();
                if *guard {
                    break;
                }
                drop(guard);
                let due = requested.swap(false, Ordering::SeqCst) || last.elapsed() >= interval;
                if due {
                    if let Err(e) = writer.write_snapshot() {
                        warn!("scheduled snapshot failed: {e}");
                    }
                    last = Instant::now();
                }
            }
        });
        *self.snapshot_worker.lock().unwrap() = Some(SnapshotWorker { stop, handle });
    }

    fn stop_snapshot_worker(&self) {
        let worker = self.snapshot_worker.lock().unwrap().take();
        if let Some(worker) = worker {
            {
                let (lock, cv) = &*worker.stop;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            let _ = worker.handle.join();
        }
    }

    /// Load the newest valid snapshot. Invalid snapshots are logged and ignored.
    #[cfg(test)]
    fn load_snapshot(&self) -> Option<snapshot::SnapshotData> {
        self.load_snapshot_with_deleted(&HashSet::new())
    }

    fn load_snapshot_with_deleted(&self, deleted: &HashSet<u64>) -> Option<snapshot::SnapshotData> {
        let dir = self.snapshots_dir();
        let entries = fs::read_dir(&dir).ok()?;
        let mut snapshots: Vec<_> = entries.filter_map(snapshot_candidate).collect();
        snapshots.sort_by_key(|(watermark, _)| std::cmp::Reverse(*watermark));
        for (_, path) in snapshots {
            match self.load_snapshot_file(&path, deleted) {
                Ok(data) => return Some(data),
                Err(e) => warn!("discarding snapshot {}: {e}", path.display()),
            }
        }
        None
    }

    fn load_snapshot_file(
        &self,
        path: &Path,
        deleted: &HashSet<u64>,
    ) -> crate::error::Result<snapshot::SnapshotData> {
        let bytes = fs::read(path).map_err(LivenError::Io)?;
        let header = snapshot::SnapshotHeader::decode(&bytes)?;
        let payload_end = snapshot::SNAPSHOT_HEADER_LEN + header.payload_len as usize;
        if payload_end != bytes.len() {
            return Err(LivenError::Serialization(
                "snapshot payload length does not match the file".to_string(),
            ));
        }
        let payload = &bytes[snapshot::SNAPSHOT_HEADER_LEN..];
        // v3 writes one strong hash (BLAKE3); v2 also carried a redundant
        // full-payload CRC32, kept for loading old snapshots.
        if blake3::hash(payload).as_bytes() != &header.payload_hash
            || (header.version < snapshot::SNAPSHOT_VERSION
                && crc32fast::hash(payload) != header.payload_crc32)
        {
            return Err(LivenError::Serialization(
                "snapshot payload checksum mismatch".to_string(),
            ));
        }
        let plain = if header.flags & snapshot::SNAPSHOT_FLAG_ENCRYPTED != 0 {
            let Some(cipher) = self.cipher.as_deref() else {
                return Err(LivenError::Encryption(
                    "snapshot is encrypted but no key is configured".to_string(),
                ));
            };
            let aad = AadContext {
                seq_id: header.watermark,
                timestamp: header.created_ms,
                type_tag: 0,
                flags: header.flags,
                payload_len: (header.segment_set_hash.len() + payload.len()) as u32,
                metadata: &header.segment_set_hash,
            };
            std::borrow::Cow::Owned(cipher.decrypt(&aad, payload)?)
        } else {
            std::borrow::Cow::Borrowed(payload)
        };
        let mut data =
            snapshot::decode_payload_with_watermark(&plain, header.version, header.watermark)?;
        let mut ids = referenced_snapshot_ids(&data.primary, &data.timestamps);
        if ids.iter().any(|id| deleted.contains(id))
            || data
                .sealed_segments
                .iter()
                .any(|segment| deleted.contains(&segment.id))
        {
            return Err(LivenError::Integrity(
                "snapshot references a manifest-deleted segment".to_string(),
            ));
        }
        // The mutable active segment is not in the segment-set hash. Even
        // without a live pointer, a registry can be stale if compaction
        // removed this segment and the later drop markers it contained.
        let referenced_active = ids.remove(&data.active_id);
        if referenced_active || !data.streams.is_empty() {
            let active_path = self.segment_path(data.active_id);
            if !active_path.exists() {
                return Err(LivenError::Integrity(format!(
                    "snapshot references missing active segment {}",
                    data.active_id
                )));
            }
            // The active segment may have grown since the cut, but it must not
            // have been truncated below any frame the snapshot points at. The
            // highest active offset is sufficient for truncation (only the tail
            // is removed), but verify the frame itself so a torn or overwritten
            // header that happens to look valid cannot pass.
            let max_pointer = data
                .primary
                .iter()
                .map(|(_, p)| p)
                .chain(
                    data.timestamps
                        .iter()
                        .flat_map(|(_, e)| e.iter().map(|(_, _, p)| p)),
                )
                .filter(|p| p.segment_id == data.active_id)
                .max_by_key(|p| p.file_offset)
                .copied();
            if let Some(pointer) = max_pointer {
                let offset = pointer.file_offset;
                let file = File::open(&active_path).map_err(LivenError::Io)?;
                let len = file.metadata().map_err(LivenError::Io)?.len();
                if offset.saturating_add(26) > len {
                    return Err(LivenError::Integrity(format!(
                        "snapshot references active segment {} offset {offset} beyond file length {len}",
                        data.active_id
                    )));
                }
                let mut header = [0u8; 26];
                file.read_exact_at(&mut header, offset)
                    .map_err(LivenError::Io)?;
                let (seq_id, timestamp, _, flags, payload_len, declared_crc) =
                    decode_frame_header(&header);
                if flags & FLAG_ENCRYPTED_PAYLOAD != 0 && self.cipher.is_none() {
                    return Err(LivenError::EncryptedPayloadUnsupported {
                        segment_id: data.active_id,
                        offset,
                    });
                }
                if seq_id != pointer.seq_id || timestamp != pointer.timestamp {
                    return Err(LivenError::Integrity(format!(
                        "snapshot references stale frame in active segment {} at offset {offset}",
                        data.active_id
                    )));
                }
                if offset.saturating_add(26).saturating_add(payload_len as u64) > len {
                    return Err(LivenError::Integrity(format!(
                        "snapshot references truncated frame in active segment {} at offset {offset}",
                        data.active_id
                    )));
                }
                let mut payload = vec![0u8; payload_len];
                file.read_exact_at(&mut payload, offset + 26)
                    .map_err(LivenError::Io)?;
                if crc32fast::hash(&payload) != declared_crc {
                    return Err(LivenError::Integrity(format!(
                        "snapshot references corrupted frame in active segment {} at offset {offset}",
                        data.active_id
                    )));
                }
            }
        }
        let segment_set_hash =
            snapshot_segment_set_hash_for(&self.data_dir, self.integrity.as_deref(), &ids)?;
        if segment_set_hash != header.segment_set_hash {
            return Err(LivenError::Integrity(
                "snapshot segment set no longer matches the manifest/files".to_string(),
            ));
        }
        data.watermark = header.watermark;
        data.created_ms = header.created_ms;
        data.highest_timestamp = header.highest_timestamp;
        data.segment_set_hash = header.segment_set_hash;
        if !data.sealed_segments.is_empty() {
            self.install_snapshot_segment_metadata(&data.sealed_segments);
        }
        Ok(data)
    }

    /// Install segment metadata and sealed summaries carried by a v3 snapshot.
    /// Summaries are charged to `index_ram_bytes` with their actual size.
    fn install_snapshot_segment_metadata(&self, segments: &[snapshot::SnapshotSegment]) {
        let mut delta = 0i64;
        {
            let mut map = self.history_segments.write().unwrap();
            for segment in segments {
                let mut meta = SegmentHistoryMeta {
                    file_len: segment.file_len,
                    first_seq: Some(segment.first_seq),
                    last_seq: Some(segment.last_seq),
                    summary: None,
                    charged_bytes: 0,
                };
                if let Some(summary) = &segment.summary {
                    meta.set_summary(summary.clone());
                }
                let old = map
                    .get_mut(&segment.id)
                    .map(|existing| existing.take_summary())
                    .unwrap_or(0);
                map.insert(segment.id, meta);
                delta += map
                    .get(&segment.id)
                    .map(|m| m.charged_bytes as i64 - old as i64)
                    .unwrap_or(0);
            }
        }
        self.adjust_summary_charge(delta);
    }

    fn install_snapshot(&mut self, data: snapshot::SnapshotData) -> crate::error::Result<()> {
        let _active = self.active_file.lock().unwrap();
        let timestamps: snapshot::StreamTimestamps = if data.version >= snapshot::SNAPSHOT_VERSION {
            let mut per_stream: std::collections::BTreeMap<IndexKey, snapshot::TimestampEntries> =
                std::collections::BTreeMap::new();
            for (key, pointer) in &data.primary {
                let stream = key.stream_prefix_of();
                per_stream.entry(stream).or_default().push((
                    pointer.timestamp,
                    pointer.seq_id,
                    *pointer,
                ));
            }
            per_stream.into_iter().collect()
        } else {
            data.timestamps.clone()
        };
        {
            // Replay enforces the per-namespace stream cap through
            // `register_stream`; a snapshot installs streams directly, so it
            // must apply the same cap.
            let mut streams = self.streams_set.lock().unwrap();
            let mut counts: HashMap<Vec<String>, usize> = HashMap::new();
            for key in streams.keys() {
                if let Some((ns, _)) = key.decode_stream() {
                    *counts.entry(ns).or_default() += 1;
                }
            }
            for key in data.streams {
                let Some((ns, _)) = key.decode_stream() else {
                    continue;
                };
                if streams.insert(key, Registration::Committed).is_some() {
                    continue;
                }
                let count = counts.entry(ns).or_default();
                if *count >= self.max_streams_per_namespace {
                    return Err(LivenError::StreamLimitExceeded {
                        max: self.max_streams_per_namespace,
                    });
                }
                *count += 1;
            }
        }
        for (key, pointer) in data.primary {
            let charge = primary_charge(&key);
            self.index_ram_bytes.fetch_add(charge, Ordering::SeqCst);
            let ns = key.decode_stream().map(|(ns, _)| ns).unwrap_or_default();
            self.namespace_counter(&ns)
                .fetch_add(charge, Ordering::SeqCst);
            self.skipmap.insert(key, pointer);
        }
        // Charge one timestamp node per timestamp entry actually installed, so
        // the counters stay exact when a concurrent update left a primary entry
        // without its matching timestamp entry at the cut.
        let mut timestamp_charges: HashMap<Vec<String>, u64> = HashMap::new();
        {
            let mut indexes = self.timestamp_indexes.lock().unwrap();
            for (stream, entries) in timestamps {
                let ns = stream.decode_stream().map(|(ns, _)| ns).unwrap_or_default();
                if !entries.is_empty() {
                    *timestamp_charges.entry(ns).or_insert(0) +=
                        entries.len() as u64 * TIMESTAMP_INDEX_NODE_BYTES;
                }
                let index = indexes
                    .entry(stream)
                    .or_insert_with(|| Arc::new(timestamp_index::TimestampIndex::new()));
                for (timestamp, seq_id, pointer) in entries {
                    index.insert(timestamp, seq_id, pointer);
                }
            }
        }
        for (ns, charge) in timestamp_charges {
            self.index_ram_bytes.fetch_add(charge, Ordering::SeqCst);
            self.namespace_counter(&ns)
                .fetch_add(charge, Ordering::SeqCst);
        }
        self.derived_watermark
            .store(data.watermark, Ordering::SeqCst);
        let current = self.index_ram_bytes.load(Ordering::SeqCst);
        if current > self.max_index_ram_bytes {
            warn!(
                "RECOVERY: snapshot index exceeds max_index_ram_bytes ({} > {})",
                current, self.max_index_ram_bytes
            );
            self.index_high_water_reached.store(true, Ordering::SeqCst);
        }
        info!("loaded integrity snapshot at watermark {}", data.watermark);
        Ok(())
    }

    /// After offline repair, every inactive segment may have been truncated or
    /// rewritten. Re-hash the final files and append fresh `SegmentSealed`
    /// records so the manifest describes the repaired state. This runs only in
    /// `RecoveryMode::Repair`.
    fn rebaseline_integrity_after_repair(
        &self,
        active_id: u64,
        integrity: &Integrity,
    ) -> crate::error::Result<()> {
        let mut segments = Vec::new();
        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(id) = stem.parse::<u64>()
            {
                segments.push((id, path));
            }
        }
        if integrity.level() == crate::integrity::IntegrityLevel::TamperEvidence
            && !integrity.has_signer()
        {
            return Err(LivenError::Integrity(
                "repair rebaselining at tamper level requires the integrity signing key"
                    .to_string(),
            ));
        }
        segments.sort_by_key(|(id, _)| *id);
        for (id, path) in segments {
            // The active segment keeps accepting appends; it has no stable seal.
            // Recording it as sealed would make the next open treat it as a
            // closed segment and start a new active unnecessarily.
            if id == active_id {
                continue;
            }
            let sealed = hash_segment_file(&path, id)?;
            match integrity.latest_sealed(id) {
                Some((old_len, old_hash))
                    if old_len == sealed.file_len && old_hash == sealed.content_hash => {}
                Some((old_len, old_hash)) => {
                    info!("integrity: rebaselining repaired segment {id}");
                    integrity.append_repair_rebaseline(id, old_len, old_hash, &sealed, "repair")?;
                }
                None => {
                    info!("integrity: recording repaired segment {id}");
                    integrity.append_segment_sealed(&sealed, "repair")?;
                }
            }
        }
        integrity.anchor_now()?;
        Ok(())
    }

    /// Applies deferred tear decisions after the active segment has been chosen
    /// by the single replay pass. This replaces the inline tear handling that
    /// previously required a pre-pass to know the active segment up front.
    /// Identify a corrupted frame's key from the segment's footer token. The
    /// token is computed with the DEK at the entry's key index, so DEK rotation
    /// is handled. A shredded tenant has no DEK; its frame is treated as purged.
    fn footer_key_at(&self, file: &File, file_len: u64, offset: u64) -> FooterKeyLookup {
        let Some(cipher) = self.cipher.as_deref() else {
            return FooterKeyLookup::NoFooter;
        };
        let Ok(Some((parsed, _))) = read_segment_footer(file, file_len) else {
            return FooterKeyLookup::NoFooter;
        };
        let mut seq_bytes = [0u8; 8];
        if file.read_exact_at(&mut seq_bytes, offset).is_err() {
            return FooterKeyLookup::NoFooter;
        }
        let seq_id = u64::from_be_bytes(seq_bytes);
        let Some(entry) = parsed.entries.iter().find(|e| e.seq_id == seq_id) else {
            return FooterKeyLookup::NoFooter;
        };
        if cipher
            .footer_token(entry.key_index, b"liven/footer-probe")
            .is_none()
        {
            return FooterKeyLookup::Purged;
        }
        for candidate in self.skipmap.iter() {
            if let Some(token) = cipher.footer_token(entry.key_index, candidate.key().as_bytes())
                && token == entry.token
            {
                return FooterKeyLookup::Identified(candidate.key().clone());
            }
        }
        FooterKeyLookup::NotIndexed
    }

    /// A footer may omit an entry only when the frame's key was shredded. Any
    /// other gap is corruption: fail closed (repair surfaces the same error).
    fn validate_footer_gap(
        &self,
        file: &File,
        segment_id: u64,
        footer_start: u64,
        footer: &footer::Footer,
    ) -> crate::error::Result<()> {
        if footer.entries.len() as u64 >= footer.frame_count {
            return Ok(());
        }
        let entry_seqs: HashSet<u64> = footer.entries.iter().map(|e| e.seq_id).collect();
        let Some(cipher) = self.cipher.as_deref() else {
            return Err(LivenError::Integrity(format!(
                "segment {segment_id}: footer has missing entries and no cipher is configured"
            )));
        };
        let mut offset = SEGMENT_HEADER_LEN;
        let mut header = [0u8; 26];
        while offset + 26 <= footer_start {
            if file.read_exact_at(&mut header, offset).is_err() {
                break;
            }
            let seq_id = u64::from_be_bytes(header[..8].try_into().unwrap());
            let flags = header[17];
            let payload_len = u32::from_be_bytes(header[18..22].try_into().unwrap()) as u64;
            let frame_len = 26 + payload_len;
            if offset + frame_len > footer_start {
                break;
            }
            if !entry_seqs.contains(&seq_id) {
                if flags & FLAG_ENCRYPTED_METADATA == 0 {
                    return Err(LivenError::Integrity(format!(
                        "segment {segment_id}: footer is missing an entry for live frame {seq_id}"
                    )));
                }
                let mut payload = vec![0u8; payload_len as usize];
                if file.read_exact_at(&mut payload, offset + 26).is_err() {
                    return Err(LivenError::Integrity(format!(
                        "segment {segment_id}: could not read frame {seq_id} to check its footer entry"
                    )));
                }
                if !cipher.key_shredded(&payload) {
                    return Err(LivenError::Integrity(format!(
                        "segment {segment_id}: footer is missing an entry for live frame {seq_id} (key is not shredded)"
                    )));
                }
            }
            offset += frame_len;
        }
        Ok(())
    }

    /// After truncating a sealed v3 segment, write a fresh footer for the
    /// surviving frames. Tokens are copied from the original footer (never
    /// recomputed or decrypted); `frames_hash` covers the new header+frames.
    fn rewrite_truncated_footer(
        &self,
        path: &Path,
        segment_id: u64,
        frame_end: u64,
        original: footer::Footer,
    ) -> crate::error::Result<()> {
        let file = File::open(path).map_err(LivenError::Io)?;
        let mut offset = SEGMENT_HEADER_LEN;
        let mut header = [0u8; 26];
        let mut survivors = Vec::new();
        while offset + 26 <= frame_end {
            if file.read_exact_at(&mut header, offset).is_err() {
                break;
            }
            let seq_id = u64::from_be_bytes(header[..8].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[18..22].try_into().unwrap()) as u64;
            let frame_len = 26 + payload_len;
            if offset + frame_len > frame_end {
                break;
            }
            survivors.push(seq_id);
            offset += frame_len;
        }
        let survivor_set: HashSet<u64> = survivors.iter().copied().collect();
        let entries: Vec<footer::FooterEntry> = original
            .entries
            .into_iter()
            .filter(|e| survivor_set.contains(&e.seq_id))
            .collect();
        let mut hasher = blake3::Hasher::new();
        let mut pos = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        while pos < frame_end {
            let want = std::cmp::min(buf.len() as u64, frame_end - pos) as usize;
            let n = file
                .read_at(&mut buf[..want], pos)
                .map_err(LivenError::Io)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            pos += n as u64;
        }
        let new_footer = footer::Footer {
            segment_id,
            frame_count: survivors.len() as u64,
            frames_hash: *hasher.finalize().as_bytes(),
            entries,
        };
        let bytes = new_footer.encode();
        let mut writer = OpenOptions::new()
            .append(true)
            .open(path)
            .map_err(LivenError::Io)?;
        writer.write_all(&bytes).map_err(LivenError::Io)?;
        writer.sync_data().map_err(LivenError::Io)?;
        pl_sync(path, frame_end + bytes.len() as u64);
        info!(
            "rewrote footer for truncated segment {segment_id} ({} surviving frames, {} bytes)",
            survivors.len(),
            bytes.len()
        );
        Ok(())
    }

    fn process_deferred_tears(
        &mut self,
        deferred_tears: Vec<DeferredTear>,
        active_id: u64,
        report: &mut RecoveryReport,
    ) -> crate::error::Result<()> {
        for tear in deferred_tears {
            // Leftover bytes in an inactive segment are ignored, not truncated.
            if tear.kind == TearKind::Trailing && tear.segment_id != active_id {
                continue;
            }
            let is_active = tear.segment_id == active_id;
            let path = self.segment_path(tear.segment_id);
            let file = File::open(&path).map_err(LivenError::Io)?;
            // Capture the sealed footer before any truncation so losing tokens
            // can be restored for the surviving frames.
            let original_footer = if !is_active {
                read_segment_footer(&file, tear.file_len).ok().flatten()
            } else {
                None
            };

            // `--repair` truncation of a corrupted frame whose metadata is
            // encrypted cannot identify the frame's key from the payload. A v3
            // footer token can identify it (rotation-safe); without one an older
            // version could resurface, so the explicit opt-in is required.
            if !is_active
                && tear.kind != TearKind::Trailing
                && self.recovery_mode == RecoveryMode::Repair
                && flags_at(&file, tear.file_len, tear.offset)
                    .is_some_and(|f| f & FLAG_ENCRYPTED_METADATA != 0)
                && extract_key_at(&file, tear.file_len, tear.offset).is_none()
            {
                match self.footer_key_at(&file, tear.file_len, tear.offset) {
                    FooterKeyLookup::Identified(index_key) => {
                        warn!(
                            "repair: footer token identified the key at segment {} offset {}; dropping it before truncation",
                            tear.segment_id, tear.offset
                        );
                        self.drop_truncated_key(&index_key, tear.segment_id, tear.offset, report);
                    }
                    FooterKeyLookup::Purged | FooterKeyLookup::NotIndexed => {
                        info!(
                            "repair: footer token at segment {} offset {} maps to no live key (or a shredded tenant); no stale version to drop",
                            tear.segment_id, tear.offset
                        );
                    }
                    FooterKeyLookup::NoFooter => {
                        if !self.accept_stale_risk {
                            return Err(LivenError::StaleRiskNotAccepted {
                                segment_id: tear.segment_id,
                                offset: tear.offset,
                            });
                        }
                        warn!(
                            "ACCEPTING STALE RISK: segment {} offset {} has encrypted metadata; its key cannot be identified and an older value may resurface after truncation",
                            tear.segment_id, tear.offset
                        );
                        report
                            .stale_risk_frames
                            .push((tear.segment_id, tear.offset));
                    }
                }
            }

            if matches!(tear.kind, TearKind::Crc | TearKind::Parse) {
                self.maybe_backup_for_repair(&path, tear.segment_id, report)?;
            }
            if tear.kind == TearKind::Parse && self.recovery_mode == RecoveryMode::Strict {
                error!(
                    "Strict mode: unparseable payload in segment {} at offset {}: {}",
                    tear.segment_id,
                    tear.offset,
                    tear.parse_error.as_deref().unwrap_or("")
                );
            }

            let mut truncate_to: Option<u64> = None;
            let mut truncate_marker: Option<PathBuf> = None;
            // Frame scanning must stop at the footer; the physical length still
            // drives truncation/backup accounting below.
            let frame_end = original_footer
                .as_ref()
                .map_or(tear.file_len, |(_, start)| *start);

            match self.handle_tear(
                tear.segment_id,
                &path,
                &file,
                frame_end,
                tear.offset,
                tear.max_seq_in_prefix,
                is_active,
                tear.kind,
                report,
            )? {
                TearDecision::Truncate { offset: t, marker } => {
                    // The frame at the tear offset is the newest version of its
                    // key and is about to be discarded. For an *inactive*
                    // segment (repair) an older indexed version would otherwise
                    // be resurrected, so drop the key and report it. Active
                    // torn tails keep the previous behaviour: the torn frame
                    // was never acknowledged, so an older value stays live.
                    if !is_active
                        && tear.kind != TearKind::Trailing
                        && let Some(index_key) = extract_key_at(&file, tear.file_len, tear.offset)
                    {
                        self.drop_truncated_key(&index_key, tear.segment_id, tear.offset, report);
                    }
                    match tear.kind {
                        TearKind::Header => warn!(
                            "Torn header at offset {} in segment {} ({} bytes discarded). Truncating to {}.",
                            tear.offset,
                            tear.segment_id,
                            tear.file_len - tear.offset,
                            t
                        ),
                        TearKind::Payload => warn!(
                            "Torn payload at offset {} in segment {} (declared {} bytes, {} available). Truncating to {}.",
                            tear.offset,
                            tear.segment_id,
                            tear.declared_payload_len,
                            tear.file_len.saturating_sub(tear.offset + 26),
                            t
                        ),
                        TearKind::Crc => warn!(
                            "CRC mismatch at offset {} in segment {} - torn write assumed. Truncating to offset {} ({} bytes discarded).",
                            tear.offset,
                            tear.segment_id,
                            t,
                            tear.file_len - t
                        ),
                        TearKind::Parse => warn!(
                            "Unparseable payload at offset {} in segment {} - torn write assumed. Truncating to {} ({} bytes discarded).",
                            tear.offset,
                            tear.segment_id,
                            t,
                            tear.file_len - t
                        ),
                        TearKind::Trailing => warn!(
                            "Trailing bytes after last frame in segment {} (offset {}, {} bytes discarded). Truncating to {}.",
                            tear.segment_id,
                            tear.offset,
                            tear.file_len - tear.offset,
                            t
                        ),
                    }
                    report
                        .truncated_segments
                        .push((tear.segment_id, t, tear.file_len - t));
                    truncate_to = Some(t);
                    truncate_marker = marker;
                }
                TearDecision::SkipRemainder => match tear.kind {
                    TearKind::Header => {}
                    TearKind::Payload => {
                        warn!(
                            "Incomplete payload in inactive segment {} at offset {}. Skipping remainder.",
                            tear.segment_id, tear.offset
                        );
                        report
                            .skipped_segments
                            .push((tear.segment_id, tear.offset, 0));
                        report.had_issues = true;
                    }
                    TearKind::Crc | TearKind::Parse => {
                        // Unreachable after the inactive-segment change in
                        // `handle_tear`, but kept defensive: report the region
                        // and leave the index untouched. Removing index entries
                        // here would drop acknowledged keys from the readable
                        // prefix.
                        let approx_keys = self
                            .skipmap
                            .iter()
                            .filter(|e| e.value().segment_id == tear.segment_id)
                            .count();
                        warn!(
                            "Corrupt region in inactive segment {} at offset {} - leaving segment in place (~{} indexed keys unaffected).",
                            tear.segment_id, tear.offset, approx_keys
                        );
                        report
                            .skipped_segments
                            .push((tear.segment_id, tear.offset, approx_keys));
                        report.had_issues = true;
                    }
                    TearKind::Trailing => {}
                },
            }

            if let Some(target) = truncate_to {
                let w = OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(LivenError::Io)?;
                w.set_len(target).map_err(LivenError::Io)?;
                w.sync_all().map_err(LivenError::Io)?;
                pl_truncate_sync(&path, target);
                test_crash_point("repair_after_truncate");
                if let Some((parsed, _)) = original_footer {
                    self.rewrite_truncated_footer(&path, tear.segment_id, target, parsed)?;
                    test_crash_point("repair_after_footer_rewrite");
                }
                info!(
                    "Truncated segment {} to {} bytes (torn tail removed)",
                    tear.segment_id, target
                );
                if let Some(marker) = truncate_marker.take() {
                    pl_unlink(&marker);
                    let _ = fs::remove_file(&marker);
                    sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
                }
            }
        }
        Ok(())
    }

    /// Decide what to do at a torn/invalid frame. In Repair mode, stranded
    /// valid frames are copied to a new normal-range segment before the source
    /// tail is truncated. In Default/Strict mode, stranded frames cause
    /// `RecoveryRequired` instead of silent destruction.
    #[allow(clippy::too_many_arguments)]
    fn handle_tear(
        &mut self,
        segment_id: u64,
        path: &Path,
        file: &File,
        file_len: u64,
        tear_offset: u64,
        max_seq_in_prefix: u64,
        is_active: bool,
        kind: TearKind,
        report: &mut RecoveryReport,
    ) -> crate::error::Result<TearDecision> {
        let now_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let normal_range = segment_id < COMPACTION_ID_BASE;
        let min_seq = if normal_range {
            Some(max_seq_in_prefix)
        } else {
            None
        };
        let start = tear_offset.saturating_add(1);
        let (stranded, stranded_end) = match find_resync(file, file_len, start, now_ms, min_seq)? {
            Some(resync) => collect_stranded(file, file_len, resync, now_ms, min_seq)?,
            None => (Vec::new(), tear_offset),
        };

        if !stranded.is_empty() {
            if self.recovery_mode != RecoveryMode::Repair {
                // Name the bad frame and any torn frame after the last good
                // stranded frame so an operator knows what is at risk.
                let mut keys = Vec::new();
                if kind != TearKind::Trailing
                    && let Some(key) = extract_key_at(file, file_len, tear_offset)
                {
                    keys.push(key.label());
                }
                if stranded_end < file_len
                    && let Some(key) = extract_key_at(file, file_len, stranded_end)
                {
                    keys.push(key.label());
                }
                keys.sort();
                keys.dedup();
                let keys_label = if keys.is_empty() {
                    "none parseable".to_string()
                } else {
                    keys.join(", ")
                };
                warn!(
                    "RECOVERY REPORT: segment {} has a torn region at offset {} followed by {} valid stranded frame(s). Unrecoverable key(s): {}. Refusing to truncate.",
                    segment_id,
                    tear_offset,
                    stranded.len(),
                    keys_label
                );
                return Err(LivenError::RecoveryRequired {
                    segment_id,
                    offset: tear_offset,
                    stranded: stranded.len(),
                    keys: keys_label,
                });
            }

            // Order matters: write and fsync the salvage segment, fsync its
            // directory entry, then write and fsync the torn-region sidecar
            // (and its directory). Only then may the caller truncate.
            let (target_id, marker) =
                self.write_salvage_segment(path, file, tear_offset, &stranded, report)?;
            test_crash_point("repair_after_salvage");

            let backup = backup_torn_region(path, tear_offset)?;
            info!(
                "Torn-tail backup for segment {}: {}",
                segment_id,
                backup.display()
            );
            report.torn_backups.push(backup);
            report.had_issues = true;
            test_crash_point("repair_after_backup");

            info!(
                "Salvaged {} stranded frame(s) from segment {} into segment {}",
                stranded.len(),
                segment_id,
                target_id
            );
            report.salvaged_frames += stranded.len();
            return Ok(TearDecision::Truncate {
                offset: tear_offset,
                marker: Some(marker),
            });
        }

        if self.recovery_mode == RecoveryMode::Strict
            && matches!(kind, TearKind::Crc | TearKind::Parse)
        {
            return Err(LivenError::StrictCrcMismatch {
                segment_id,
                offset: tear_offset,
            });
        }

        // Default mode must fail closed for mid-file corruption in an inactive
        // segment: truncating it here could drop acknowledged keys. Only an
        // explicit `--repair` pass may truncate or salvage it.
        if !is_active
            && matches!(kind, TearKind::Crc | TearKind::Parse)
            && self.recovery_mode != RecoveryMode::Repair
        {
            let keys = extract_key_at(file, file_len, tear_offset)
                .map(|key| key.label())
                .unwrap_or_default();
            return Err(LivenError::RecoveryRequired {
                segment_id,
                offset: tear_offset,
                stranded: 0,
                keys,
            });
        }

        // Inactive segments with a torn header/payload are left on disk and
        // simply stop contributing frames; those tears are always at EOF, so
        // no valid frame is discarded. CRC/parse failures are different: they
        // can sit mid-file and leave the readable prefix intact, so they fall
        // through to a backed-up truncation like the active segment. Keys are
        // never removed from the index here (see `process_deferred_tears`).
        if !is_active
            && kind != TearKind::Trailing
            && !matches!(kind, TearKind::Crc | TearKind::Parse)
        {
            return Ok(TearDecision::SkipRemainder);
        }

        let backup = backup_torn_region(path, tear_offset)?;
        info!(
            "Torn-tail backup for segment {}: {}",
            segment_id,
            backup.display()
        );
        report.torn_backups.push(backup);
        report.had_issues = true;
        test_crash_point("repair_after_backup");
        Ok(TearDecision::Truncate {
            offset: tear_offset,
            marker: None,
        })
    }

    /// Removes any indexed older version of a key whose newest frame is being
    /// discarded with a truncated tail, and records the loss. Without this an
    /// earlier value would be resurrected, and a deleted key could reappear.
    fn drop_truncated_key(
        &mut self,
        index_key: &IndexKey,
        segment_id: u64,
        offset: u64,
        report: &mut RecoveryReport,
    ) {
        if let Some(entry) = self.skipmap.remove(index_key) {
            let pointer = *entry.value();
            let stream_prefix = index_key.stream_prefix_of();
            self.timestamp_adapter(&stream_prefix).on_retention_remove(
                index_key,
                &stream_prefix,
                pointer,
            );
            let charge = primary_charge(index_key);
            self.index_ram_bytes.fetch_sub(charge, Ordering::SeqCst);
            let ns = index_key
                .decode_stream()
                .map(|(ns, _)| ns)
                .unwrap_or_default();
            self.namespace_counter(&ns)
                .fetch_sub(charge, Ordering::SeqCst);
        }
        report
            .dropped_keys
            .push((index_key.label(), segment_id, offset));
    }

    fn next_salvage_id(&self) -> crate::error::Result<u64> {
        let mut id = self.max_normal_segment_id.saturating_add(1).max(1);
        while self.segment_path(id).exists() {
            id += 1;
        }
        if id >= COMPACTION_ID_BASE {
            return Err(LivenError::Internal(
                "normal segment ID space exhausted while salvaging".to_string(),
            ));
        }
        Ok(id)
    }

    /// Write stranded frames into a fresh normal-range segment. A marker file
    /// records the target ID and length so a crash between the salvage write and
    /// the source truncation is idempotent on rerun.
    fn write_salvage_segment(
        &mut self,
        source: &Path,
        file: &File,
        tear_offset: u64,
        frames: &[StrandedFrame],
        report: &mut RecoveryReport,
    ) -> crate::error::Result<(u64, PathBuf)> {
        // Salvage carries footer tokens only when the source footer survived. If
        // it did not, the output is a plain v2 segment: a v3 header without a
        // footer (or with an unverifiable gap) is never written.
        let source_len = file.metadata().map_err(LivenError::Io)?.len();
        let source_footer = read_segment_footer(file, source_len).ok().flatten();
        let use_footer = self.format_version == 2
            && self.encrypt_metadata
            && self.cipher.is_some()
            && source_footer.is_some();
        let header_len = if self.format_version == 2 {
            SEGMENT_HEADER_LEN
        } else {
            0
        };

        // Pair each salvaged frame with the token from the source footer, keyed
        // by sequence id. Tokens are copied verbatim, never recomputed.
        let mut entries: Vec<footer::FooterEntry> = Vec::new();
        if use_footer && let Some((parsed, _)) = &source_footer {
            let mut header = [0u8; 26];
            for frame in frames {
                if file.read_exact_at(&mut header, frame.offset).is_err() {
                    continue;
                }
                let seq_id = u64::from_be_bytes(header[..8].try_into().unwrap());
                if let Some(entry) = parsed.entries.iter().find(|e| e.seq_id == seq_id) {
                    entries.push(*entry);
                }
            }
        }

        let frames_len: u64 = frames.iter().map(|f| f.len).sum();
        let footer_len = if use_footer {
            footer::encoded_len(entries.len()) as u64
        } else {
            0
        };
        let total_len = header_len + frames_len + footer_len;
        let marker = salvage_marker_path(source, tear_offset);
        let existing = read_salvage_marker(&marker);

        let target_id = match existing {
            Some((id, _)) if id > 0 && id < COMPACTION_ID_BASE => id,
            _ => self.next_salvage_id()?,
        };
        let target_path = self.segment_path(target_id);
        let reuse = existing.is_some_and(|(id, len)| id == target_id && len == total_len)
            && fs::metadata(&target_path)
                .map(|m| m.len() == total_len)
                .unwrap_or(false);

        write_salvage_marker(&marker, target_id, total_len)?;
        if !reuse {
            // Write to a non-segment temp file and rename after the footer is
            // fsynced, so a crash can never expose a v3 header without a footer.
            let tmp_path = self
                .data_dir
                .join(format!("{:020}.liven.salvage-tmp", target_id));
            let mut out = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
                .map_err(LivenError::Io)?;
            pl_create(&tmp_path);
            let mut hasher = blake3::Hasher::new();
            if self.format_version == 2 {
                let header = if use_footer {
                    SegmentHeaderV2::versioned(
                        target_id,
                        SEGMENT_VERSION_V3,
                        SEGMENT_FLAG_FOOTER_PLANNED,
                    )
                } else {
                    SegmentHeaderV2::new(target_id)
                }
                .encode();
                hasher.update(&header);
                out.write_all(&header).map_err(LivenError::Io)?;
            }
            let mut buf = vec![0u8; 64 * 1024];
            for frame in frames {
                let mut read = 0u64;
                while read < frame.len {
                    let n = std::cmp::min(buf.len() as u64, frame.len - read) as usize;
                    file.read_exact_at(&mut buf[..n], frame.offset + read)
                        .map_err(LivenError::Io)?;
                    hasher.update(&buf[..n]);
                    out.write_all(&buf[..n]).map_err(LivenError::Io)?;
                    read += n as u64;
                }
            }
            if use_footer {
                let parsed = footer::Footer {
                    segment_id: target_id,
                    frame_count: frames.len() as u64,
                    frames_hash: *hasher.finalize().as_bytes(),
                    entries,
                };
                let bytes = parsed.encode();
                debug_assert_eq!(bytes.len() as u64, footer_len);
                out.write_all(&bytes).map_err(LivenError::Io)?;
            }
            out.sync_all().map_err(LivenError::Io)?;
            fs::rename(&tmp_path, &target_path).map_err(LivenError::Io)?;
            pl_write(&target_path, 0, total_len);
            pl_sync(&target_path, total_len);
            test_crash_point("repair_after_salvage_write");
            sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
            test_crash_point("repair_after_salvage_dir_sync");
        }

        self.max_normal_segment_id = self.max_normal_segment_id.max(target_id);
        self.max_segment_id = self.max_segment_id.max(target_id);
        report.salvage_segments.push((target_id, target_path));
        Ok((target_id, marker))
    }

    /// Attempts to acquire a shared advisory lock on `file` with a timeout.
    /// If `lock_timeout_secs` is 0, blocks indefinitely.
    fn lock_segment_with_timeout(
        &self,
        file: &mut File,
        segment_id: u64,
        path: &Path,
    ) -> crate::error::Result<()> {
        if self.lock_timeout_secs == 0 {
            return file.lock_shared().map_err(LivenError::Io);
        }
        let deadline = Instant::now() + Duration::from_secs(self.lock_timeout_secs);
        loop {
            match file.try_lock_shared() {
                Ok(()) => return Ok(()),
                Err(_) => {
                    if Instant::now() >= deadline {
                        let path_str = path.display().to_string();
                        return Err(LivenError::SegmentLockTimeout {
                            segment_id,
                            path: path_str,
                        });
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    /// In Repair mode, creates a timestamped backup copy before recovery actions.
    fn maybe_backup_for_repair(
        &self,
        path: &Path,
        segment_id: u64,
        report: &mut RecoveryReport,
    ) -> crate::error::Result<()> {
        if self.recovery_mode != RecoveryMode::Repair {
            return Ok(());
        }
        let timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let backup_name = format!("{:020}.liven.repair-{}", segment_id, timestamp);
        let backup_path = self.data_dir.join(&backup_name);
        fs::copy(path, &backup_path).map_err(LivenError::Io)?;
        let backup_len = fs::metadata(&backup_path).map(|m| m.len()).unwrap_or(0);
        pl_create(&backup_path);
        pl_write(&backup_path, 0, backup_len);
        // The copy must be durable before the caller truncates the source.
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&backup_path)
            .map_err(LivenError::Io)?
            .sync_all()
            .map_err(LivenError::Io)?;
        pl_sync(&backup_path, backup_len);
        sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
        info!(
            "Repair backup: {} -> {}",
            path.display(),
            backup_path.display()
        );
        report.repair_backups.push(backup_path);
        Ok(())
    }

    /// Appends a new record to the storage engine
    fn ensure_writable(&self) -> crate::error::Result<()> {
        if self.failed.load(Ordering::SeqCst) {
            return Err(LivenError::Storage(
                "storage engine is in a failed state after an I/O error; reopen the database"
                    .to_string(),
            ));
        }
        if !self.is_running.load(Ordering::Relaxed) {
            return Err(LivenError::FlusherTerminated);
        }
        Ok(())
    }

    /// True after a write/fsync failure. Future writes are rejected until the
    /// database is reopened (which runs recovery).
    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    pub fn flush_metrics(&self) -> FlushMetrics {
        FlushMetrics {
            fsyncs: self.flush_fsyncs.load(Ordering::Relaxed),
            batches: self.flush_batches.load(Ordering::Relaxed),
            entries: self.flush_entries.load(Ordering::Relaxed),
        }
    }

    pub fn reset_flush_metrics(&self) {
        self.flush_fsyncs.store(0, Ordering::Relaxed);
        self.flush_batches.store(0, Ordering::Relaxed);
        self.flush_entries.store(0, Ordering::Relaxed);
    }

    pub fn set_index_high_water_percent(&self, percent: u8) {
        self.index_high_water_percent
            .store(percent.clamp(1, 100), Ordering::Relaxed);
    }

    pub fn index_usage(&self) -> IndexUsage {
        let limit_bytes = self.max_index_ram_bytes;
        let high_water_bytes = limit_bytes
            .saturating_mul(self.index_high_water_percent.load(Ordering::Relaxed) as u64)
            / 100;
        let used_bytes = self.index_ram_bytes.load(Ordering::SeqCst);
        IndexUsage {
            used_bytes,
            limit_bytes,
            high_water_bytes,
            // Live value: retention and deletes must clear it.
            high_water_reached: used_bytes >= high_water_bytes,
        }
    }

    fn note_high_water(&self, projected_bytes: u64) {
        let high_water = self
            .max_index_ram_bytes
            .saturating_mul(self.index_high_water_percent.load(Ordering::Relaxed) as u64)
            / 100;
        if projected_bytes >= high_water
            && !self.index_high_water_reached.swap(true, Ordering::SeqCst)
        {
            warn!(
                "index RAM high-water mark reached: {} of {} bytes ({}%)",
                projected_bytes,
                self.max_index_ram_bytes,
                self.index_high_water_percent.load(Ordering::Relaxed)
            );
        }
    }

    /// Marks a key as having an in-flight insert. Returns false if another
    /// insert for the same key is already pending.
    pub(crate) fn mark_insert_pending(&self, key: &IndexKey) -> bool {
        self.pending_inserts.lock().unwrap().insert(key.clone())
    }

    pub(crate) fn clear_insert_pending(&self, key: &IndexKey) {
        self.pending_inserts.lock().unwrap().remove(key);
    }

    #[cfg(test)]
    pub(crate) fn pending_insert_count(&self) -> usize {
        self.pending_inserts.lock().unwrap().len()
    }

    /// Enqueues an append and returns the receiver for its acknowledgement.
    /// The caller can release application locks before waiting for fsync.
    pub(crate) fn append_async(
        &self,
        stream_name: &str,
        key: &str,
        value: DataValue,
        is_tombstone: bool,
    ) -> crate::error::Result<std::sync::mpsc::Receiver<Result<Record, ring_buffer::AckError>>>
    {
        self.append_async_ns(&[], stream_name, key, value, is_tombstone)
    }

    /// Namespace-aware [`append_async`](Self::append_async).
    pub(crate) fn append_async_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
        value: DataValue,
        is_tombstone: bool,
    ) -> crate::error::Result<std::sync::mpsc::Receiver<Result<Record, ring_buffer::AckError>>>
    {
        self.ensure_writable()?;
        let index_key = self.index_key_ns(namespace, stream_name, key)?;
        self.ensure_key_segment_healthy(&index_key)?;
        let admission = self.stream_admission.read().unwrap();
        self.register_stream(namespace, stream_name, Registration::Admitted)?;
        let ns_ram = self.namespace_counter(namespace);

        if !is_tombstone && !self.skipmap.contains_key(&index_key) {
            let size = primary_charge(&index_key) + TIMESTAMP_INDEX_NODE_BYTES;
            let current_ram = self.index_ram_bytes.load(Ordering::SeqCst);
            let projected = current_ram + size;
            if projected > self.max_index_ram_bytes {
                return Err(create_index_ram_limit_error(
                    self.max_index_ram_bytes,
                    projected,
                ));
            }
            self.check_namespace_quota(namespace, &ns_ram, size)?;
            self.note_ns_high_water(namespace, ns_ram.load(Ordering::SeqCst) + size);
            self.note_high_water(projected);
        }

        let stream_key = crate::storage::key::StreamKey::from_str(key)?;
        #[cfg(test)]
        stream_registry_tests::before_enqueue();
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        self.ring_buffer.tx_send(ring_buffer::LogEntry::Single {
            namespace: namespace.to_vec(),
            ns_ram,
            stream_name: stream_name.to_string(),
            key: stream_key,
            value,
            is_tombstone,
            response_tx,
        })?;
        drop(admission);
        Ok(rx)
    }

    /// Enforce the optional per-namespace quota against a prospective charge.
    fn check_namespace_quota(
        &self,
        namespace: &[String],
        ns_ram: &Arc<AtomicU64>,
        size: u64,
    ) -> crate::error::Result<()> {
        if let Some(quota) = self.namespace_index_ram_bytes {
            let projected = ns_ram.load(Ordering::SeqCst) + size;
            if projected > quota {
                return Err(LivenError::NamespaceIndexRamLimitExceeded {
                    namespace: namespace_label(namespace),
                    max_bytes: quota,
                    current_bytes: projected,
                });
            }
        }
        Ok(())
    }

    /// Warn once per namespace when its index usage crosses ~90% of the quota.
    fn note_ns_high_water(&self, namespace: &[String], projected: u64) {
        let Some(quota) = self.namespace_index_ram_bytes else {
            return;
        };
        if projected.saturating_mul(10) >= quota.saturating_mul(9) {
            let mut warned = self.ns_high_water.lock().unwrap();
            if warned.insert(namespace.to_vec()) {
                warn!(
                    "namespace '{}' index RAM high-water reached: {} of {} bytes",
                    namespace_label(namespace),
                    projected,
                    quota
                );
            }
        }
    }

    /// Atomically replaces a key with a single active frame.
    ///
    /// Unlike the old tombstone-then-append sequence, a crash while the frame
    /// is being written leaves the previous value live. This is the write path
    /// used by upsert and update.
    pub fn replace(
        &self,
        stream_name: &str,
        key: &str,
        value: DataValue,
    ) -> crate::error::Result<Record> {
        self.replace_ns(&[], stream_name, key, value)
    }

    /// Namespace-aware [`replace`](Self::replace).
    pub(crate) fn replace_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
        value: DataValue,
    ) -> crate::error::Result<Record> {
        self.ensure_writable()?;
        let index_key = self.index_key_ns(namespace, stream_name, key)?;
        self.ensure_key_segment_healthy(&index_key)?;
        let admission = self.stream_admission.read().unwrap();
        self.register_stream(namespace, stream_name, Registration::Admitted)?;
        let ns_ram = self.namespace_counter(namespace);

        if !self.skipmap.contains_key(&index_key) {
            let size = primary_charge(&index_key) + TIMESTAMP_INDEX_NODE_BYTES;
            let current_ram = self.index_ram_bytes.load(Ordering::SeqCst);
            let projected = current_ram + size;
            if projected > self.max_index_ram_bytes {
                return Err(create_index_ram_limit_error(
                    self.max_index_ram_bytes,
                    projected,
                ));
            }
            self.check_namespace_quota(namespace, &ns_ram, size)?;
            self.note_ns_high_water(namespace, ns_ram.load(Ordering::SeqCst) + size);
            self.note_high_water(projected);
        }

        let stream_key = crate::storage::key::StreamKey::from_str(key)?;
        #[cfg(test)]
        stream_registry_tests::before_enqueue();
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        self.ring_buffer.tx_send(ring_buffer::LogEntry::Replace {
            namespace: namespace.to_vec(),
            ns_ram,
            stream_name: stream_name.to_string(),
            key: stream_key,
            value,
            response_tx,
        })?;
        drop(admission);
        rx.recv()
            .map_err(|e| LivenError::Internal(format!("LogRingBuffer coordination error: {}", e)))?
            .map_err(Into::into)
    }

    pub fn append(
        &self,
        stream_name: &str,
        key: &str,
        value: DataValue,
        is_tombstone: bool,
    ) -> crate::error::Result<Record> {
        let rx = self.append_async(stream_name, key, value, is_tombstone)?;
        rx.recv()
            .map_err(|e| LivenError::Internal(format!("LogRingBuffer coordination error: {}", e)))?
            .map_err(Into::into)
    }

    /// Namespace-aware [`append`](Self::append).
    pub(crate) fn append_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
        value: DataValue,
        is_tombstone: bool,
    ) -> crate::error::Result<Record> {
        let rx = self.append_async_ns(namespace, stream_name, key, value, is_tombstone)?;
        rx.recv()
            .map_err(|e| LivenError::Internal(format!("LogRingBuffer coordination error: {}", e)))?
            .map_err(Into::into)
    }

    /// Locks writes for one `(namespace, stream)` pair. Callers that touch
    /// more than one stream acquire their stripes in ascending stripe-index
    /// order; whole-namespace operations use the internal all-stripe lock.
    pub fn lock_stream_writes(
        &self,
        namespace: &[String],
        stream_name: &str,
    ) -> std::sync::MutexGuard<'_, ()> {
        self.write_locks.lock_stream(namespace, stream_name)
    }

    /// Locks every write stripe in ascending index order. Used only by
    /// whole-namespace (tenant purge) operations.
    pub(crate) fn lock_all_stream_writes(&self) -> Vec<std::sync::MutexGuard<'_, ()>> {
        self.write_locks.lock_all()
    }

    /// Unique insert into a namespace: fails if the key is already live or an
    /// insert for the same key is in flight.
    pub(crate) fn insert_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
        value: DataValue,
    ) -> crate::error::Result<Record> {
        let index_key = self.index_key_ns(namespace, stream_name, key)?;
        let rx = {
            let _guard = self.lock_stream_writes(namespace, stream_name);
            if self.skipmap.contains_key(&index_key) || !self.mark_insert_pending(&index_key) {
                return Err(LivenError::KeyAlreadyExists {
                    key: key.to_string(),
                    stream: stream_name.to_string(),
                });
            }
            match self.append_async_ns(namespace, stream_name, key, value, false) {
                Ok(rx) => rx,
                Err(e) => {
                    self.clear_insert_pending(&index_key);
                    return Err(e);
                }
            }
        };
        let received = rx.recv();
        self.clear_insert_pending(&index_key);
        let result = received.map_err(|e| {
            LivenError::Internal(format!("LogRingBuffer coordination error: {}", e))
        })?;
        result.map_err(Into::into)
    }

    /// Appends a batch of records to the storage engine with high performance.
    pub fn append_batch(
        &self,
        batch: Vec<(String, String, DataValue)>,
    ) -> crate::error::Result<Vec<Record>> {
        let rx = self.append_batch_async(batch)?;
        rx.recv()
            .map_err(|e| LivenError::Internal(format!("LogRingBuffer coordination error: {}", e)))?
            .map_err(Into::into)
    }

    /// Enqueues an all-or-nothing batch and returns the acknowledgement
    /// receiver. Callers can release application locks before waiting.
    pub(crate) fn append_batch_async(
        &self,
        batch: Vec<(String, String, DataValue)>,
    ) -> crate::error::Result<std::sync::mpsc::Receiver<Result<Vec<Record>, ring_buffer::AckError>>>
    {
        self.append_batch_async_ns(&[], batch)
    }

    /// Namespace-aware [`append_batch_async`](Self::append_batch_async).
    pub(crate) fn append_batch_async_ns(
        &self,
        namespace: &[String],
        batch: Vec<(String, String, DataValue)>,
    ) -> crate::error::Result<std::sync::mpsc::Receiver<Result<Vec<Record>, ring_buffer::AckError>>>
    {
        self.ensure_writable()?;
        let admission = self.stream_admission.read().unwrap();
        // Register every target stream (per-namespace cap); cheap and idempotent.
        for (stream_name, _, _) in &batch {
            self.register_stream(namespace, stream_name, Registration::Admitted)?;
        }
        let ns_ram = self.namespace_counter(namespace);

        let mut records = Vec::with_capacity(batch.len());
        for (stream_name, key, value) in batch {
            self.check_key_bytes(&key)?;
            let stream_key = crate::storage::key::StreamKey::from_str(&key)?;
            records.push((stream_name, stream_key, value));
        }

        #[cfg(test)]
        stream_registry_tests::before_enqueue();
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        self.ring_buffer.tx_send(ring_buffer::LogEntry::Batch {
            namespace: namespace.to_vec(),
            ns_ram,
            records,
            response_tx,
        })?;
        drop(admission);
        Ok(rx)
    }

    /// Appends a batch of tombstones to the storage engine with high performance (O(1) disk syncs)
    pub fn append_tombstone_batch(
        &self,
        stream_name: &str,
        keys: &[String],
    ) -> crate::error::Result<Vec<Record>> {
        self.append_tombstone_batch_ns(&[], stream_name, keys)
    }

    /// Namespace-aware [`append_tombstone_batch`](Self::append_tombstone_batch).
    pub(crate) fn append_tombstone_batch_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        keys: &[String],
    ) -> crate::error::Result<Vec<Record>> {
        self.ensure_writable()?;
        let admission = self.stream_admission.read().unwrap();
        let rx = self.enqueue_tombstone_batch_ns(namespace, stream_name, keys)?;
        drop(admission);
        Ok(rx.recv().map_err(|_| LivenError::FlusherTerminated)??)
    }

    // Caller holds shared or exclusive write admission.
    fn enqueue_tombstone_batch_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        keys: &[String],
    ) -> crate::error::Result<std::sync::mpsc::Receiver<Result<Vec<Record>, ring_buffer::AckError>>>
    {
        self.register_stream(namespace, stream_name, Registration::Admitted)?;
        let ns_ram = self.namespace_counter(namespace);

        let mut stream_keys = Vec::with_capacity(keys.len());
        for key in keys {
            self.check_key_bytes(key)?;
            stream_keys.push(crate::storage::key::StreamKey::from_str(key)?);
        }
        #[cfg(test)]
        stream_registry_tests::before_enqueue();
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        let entry = ring_buffer::LogEntry::TombstoneBatch {
            namespace: namespace.to_vec(),
            ns_ram,
            stream_name: stream_name.to_string(),
            keys: stream_keys,
            response_tx,
        };
        self.ring_buffer.tx_send(entry)?;
        Ok(rx)
    }

    /// Fence queued and raw writers before enumerating keys. An append admitted
    /// after the marker recreates the name instead of surviving the drop.
    pub(crate) fn drop_stream(&self, stream_name: &str) -> crate::error::Result<usize> {
        let _stripe = self.lock_stream_writes(&[], stream_name);
        let _exclusive = self.stream_admission.write().unwrap();
        self.ensure_writable()?;
        self.wait_for_admitted_writes()?;
        if !self.stream_exists_ns(&[], stream_name) {
            return Err(LivenError::Query(format!(
                "Stream '{stream_name}' does not exist"
            )));
        }
        let keys = self.list_keys(stream_name);
        if !keys.is_empty() {
            self.enqueue_tombstone_batch_ns(&[], stream_name, &keys)?
                .recv()
                .map_err(|_| LivenError::FlusherTerminated)??;
        }
        self.persist_drop_marker_ns(&[], stream_name)?;
        self.memory_indexes.forget_stream(&[], stream_name);
        Ok(keys.len())
    }

    // Caller holds exclusive write admission. An empty FIFO batch acknowledges
    // earlier publication without adding a durable frame.
    fn wait_for_admitted_writes(&self) -> crate::error::Result<()> {
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        self.ring_buffer.tx_send(ring_buffer::LogEntry::Batch {
            namespace: Vec::new(),
            ns_ram: self.namespace_counter(&[]),
            records: Vec::new(),
            response_tx,
        })?;
        rx.recv().map_err(|_| LivenError::FlusherTerminated)??;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn append_drop_marker_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
    ) -> crate::error::Result<()> {
        self.ensure_writable()?;
        let _exclusive = self.stream_admission.write().unwrap();
        self.persist_drop_marker_ns(namespace, stream_name)
    }

    // Caller holds exclusive write admission.
    fn persist_drop_marker_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
    ) -> crate::error::Result<()> {
        let ns_ram = self.namespace_counter(namespace);
        let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
        self.ring_buffer
            .tx_send(ring_buffer::LogEntry::DropStream {
                namespace: namespace.to_vec(),
                ns_ram,
                stream_name: stream_name.to_string(),
                response_tx,
            })?;
        rx.recv().map_err(|e| {
            LivenError::Internal(format!("LogRingBuffer coordination error: {}", e))
        })??;
        Ok(())
    }

    /// Cheap adapter over the timestamp index for the [`DerivedIndex`] hooks.
    /// Looks up the namespace's exact RAM counter from the stream prefix.
    fn timestamp_adapter(&self, stream: &IndexKey) -> TimestampIndexAdapter {
        let ns = stream.decode_stream().map(|(n, _)| n).unwrap_or_default();
        TimestampIndexAdapter::new(
            self.timestamp_indexes.clone(),
            self.index_ram_bytes.clone(),
            Some(self.namespace_counter(&ns)),
            self.derived_watermark.clone(),
        )
    }

    /// The flusher holds this barrier from batch projection to publication.
    /// Reserve under it so a vector allocation cannot spend headroom already
    /// promised to a batch. Never retain the barrier during construction or I/O.
    pub(crate) fn reserve_index_bytes(
        &self,
        namespace: &[String],
        bytes: u64,
    ) -> crate::error::Result<IndexCharge> {
        let ns = self.namespace_counter(namespace);
        let _barrier = self.active_file.lock().unwrap();
        let limit = self.max_index_ram_bytes;
        let reserve = |counter: &AtomicU64, max| {
            counter.try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                used.checked_add(bytes)
                    .filter(|&next| next <= max && next <= i64::MAX as u64)
            })
        };
        reserve(&self.index_ram_bytes, limit)
            .map_err(|used| create_index_ram_limit_error(limit, used.saturating_add(bytes)))?;
        let quota = self.namespace_index_ram_bytes.unwrap_or(u64::MAX);
        if let Err(used) = reserve(&ns, quota) {
            self.index_ram_bytes.fetch_sub(bytes, Ordering::SeqCst);
            return Err(LivenError::NamespaceIndexRamLimitExceeded {
                namespace: namespace_label(namespace),
                max_bytes: quota,
                current_bytes: used.saturating_add(bytes),
            });
        }
        Ok(IndexCharge {
            global: self.index_ram_bytes.clone(),
            ns,
            bytes,
        })
    }

    /// Exact per-namespace index-RAM counter, created on first use.
    pub(crate) fn namespace_counter(&self, namespace: &[String]) -> Arc<AtomicU64> {
        let mut map = self.namespace_ram.lock().unwrap();
        map.entry(namespace.to_vec())
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone()
    }

    /// Dedicated scan-decryption pool (never Rayon's global pool).
    pub(crate) fn scan_pool(&self) -> Option<&rayon::ThreadPool> {
        self.scan_pool.as_deref()
    }

    /// Crypto-shred `tenant` (the root namespace component): destroy its key,
    /// drop every index entry under that namespace, force the active segment to
    /// roll over, then compact. After this returns, no frame for the tenant
    /// remains in any segment (active or inactive).
    ///
    /// The manifest records `PurgePending` after the key is destroyed; a crash
    /// before the compaction completes is resumed on the next open.
    pub fn shred_tenant(&self, tenant: &str) -> crate::error::Result<()> {
        if tenant.is_empty() {
            return Err(LivenError::Config(
                "shred_tenant requires a non-empty tenant name".to_string(),
            ));
        }
        let Some(cipher) = self.cipher.as_deref() else {
            return Err(LivenError::Config(
                "shred_tenant requires a configured cipher".to_string(),
            ));
        };
        // Hold every stream write lock across key destruction and the purge so
        // no writer can interleave with the tenant-wide operation.
        let _all_writes = self.lock_all_stream_writes();
        // Raw writers may not own a stripe, and queued writes have already
        // released admission. Fence them before destroying the key: otherwise
        // the flusher could create a fresh key and republish a purged stream.
        let _exclusive = self.stream_admission.write().unwrap();
        self.ensure_writable()?;
        if self.pending_flush_entries.load(Ordering::SeqCst) != 0 {
            // An empty FIFO batch acknowledges earlier publication without
            // adding a frame. Do not recursively acquire shared admission.
            let (response_tx, rx) = std::sync::mpsc::sync_channel(1);
            self.ring_buffer.tx_send(ring_buffer::LogEntry::Batch {
                namespace: Vec::new(),
                ns_ram: self.namespace_counter(&[]),
                records: Vec::new(),
                response_tx,
            })?;
            rx.recv().map_err(|_| LivenError::FlusherTerminated)??;
        }
        cipher.shred_tenant(tenant)?;
        // The key is destroyed and `PurgePending` is durable in the manifest.
        // A crash here resumes the purge in `open_engine`.
        test_crash_point("shred_after_key_destroyed");
        self.purge_tenant_frames(tenant)?;
        test_crash_point("shred_after_purge");
        cipher.mark_purge_complete(tenant)?;
        self.memory_indexes.forget_tenant(tenant);
        // Backups taken before this shred still hold the key. The ledger in the
        // backup root is what stops a restore from bringing it back.
        self.sync_root_shred_ledger().map_err(|e| {
            LivenError::Storage(format!(
                "tenant '{tenant}' is shredded here, but recording it in the backup shred \
                 ledger failed ({e}); older backups could restore it. Fix the backup root \
                 and run a backup (which re-syncs the ledger)"
            ))
        })?;
        Ok(())
    }

    /// Give `tenant` a new data key: new writes use it, existing data stays
    /// readable with the older keys (which are shredded with the tenant).
    /// Returns the new key index. Needs a configured cipher.
    pub fn rotate_tenant_key(&self, tenant: &str) -> crate::error::Result<u32> {
        let Some(cipher) = self.cipher.as_deref() else {
            return Err(LivenError::Config(
                "rotate_tenant_key requires a configured cipher".to_string(),
            ));
        };
        cipher.rotate_tenant_key(tenant)
    }

    /// Remove every index entry under `tenant`'s root namespace, roll the active
    /// segment over, then compact. The rollover is what guarantees the tenant's
    /// frames are no longer in the active segment, so compaction can delete every
    /// segment that held them.
    /// Caller must hold every stream write lock (`lock_all_stream_writes`).
    fn purge_tenant_frames(&self, tenant: &str) -> crate::error::Result<()> {
        let mut removed: Vec<(IndexKey, Vec<String>, LogPointer)> = Vec::new();
        for entry in self.skipmap.iter() {
            let Some((namespace, _stream)) = entry.key().decode_stream() else {
                continue;
            };
            if namespace.first().map(String::as_str) == Some(tenant) {
                removed.push((entry.key().clone(), namespace, *entry.value()));
            }
        }

        let mut namespaces_to_drop: HashSet<Vec<String>> = HashSet::new();
        for (index_key, namespace, pointer) in &removed {
            let stream_prefix = index_key.stream_prefix_of();
            namespaces_to_drop.insert(namespace.clone());
            if self.skipmap.remove(index_key).is_some() {
                let charge = primary_charge(index_key);
                self.index_ram_bytes.fetch_sub(charge, Ordering::SeqCst);
                self.namespace_counter(namespace)
                    .fetch_sub(charge, Ordering::SeqCst);
                self.timestamp_adapter(&stream_prefix).on_tombstone(
                    index_key,
                    &stream_prefix,
                    *pointer,
                );
            }
        }
        {
            let mut set = self.streams_set.lock().unwrap();
            // Empty registrations also survive snapshots; purge them even
            // when the tenant has no live primary entries left.
            set.retain(|prefix, _| {
                !prefix
                    .decode_stream()
                    .is_some_and(|(ns, _)| ns.first().is_some_and(|root| root == tenant))
            });
        }
        {
            let mut map = self.namespace_ram.lock().unwrap();
            for namespace in namespaces_to_drop {
                // An outstanding memory-index handle can outlive invalidation.
                // Keep its counter shared until the retained bytes are released.
                if map
                    .get(&namespace)
                    .is_some_and(|ram| ram.load(Ordering::SeqCst) == 0)
                {
                    map.remove(&namespace);
                }
            }
        }

        self.force_rollover()?;
        self.compact()
    }

    /// Finish any shred whose key destruction completed but whose physical purge
    /// did not. Runs during open, before the flusher starts.
    fn resume_pending_purges(&self) -> crate::error::Result<()> {
        let Some(cipher) = self.cipher.as_deref() else {
            return Ok(());
        };
        for tenant in cipher.pending_purges() {
            info!("resuming pending shred purge for tenant {tenant}");
            let _all_writes = self.lock_all_stream_writes();
            self.purge_tenant_frames(&tenant)?;
            cipher.mark_purge_complete(&tenant)?;
        }
        Ok(())
    }

    /// Seal the current active segment and start a new one. Serializes with the
    /// flusher on `active_file`, so no append can interleave.
    fn force_rollover(&self) -> crate::error::Result<()> {
        let mut active_file_guard = self.active_file.lock().unwrap();
        let mut active_size_guard = self.active_size.lock().unwrap();

        let old_segment_id = self.active_segment_id.load(Ordering::SeqCst);
        let old_path = self.segment_path(old_segment_id);
        if let Some(old_file) = active_file_guard.as_mut() {
            old_file.sync_all().map_err(LivenError::Io)?;
        }
        pl_sync(&old_path, *active_size_guard);

        // Footer fsync -> segment_sealed -> create/fsync the new active.
        seal_active_segment(
            &mut active_file_guard,
            &mut active_size_guard,
            &old_path,
            &self.active_hash,
            &self.active_footer,
            self.integrity.as_deref(),
            "rollover",
        )?;
        test_crash_point("rollover_after_seal");
        if let Some(old_file) = active_file_guard.take() {
            drop(old_file);
        }

        let use_footer = self.format_version == 2 && self.encrypt_metadata && self.cipher.is_some();
        let new_active_id = self.segment_id_counter.fetch_add(1, Ordering::SeqCst);
        if new_active_id >= COMPACTION_ID_BASE {
            return Err(LivenError::Internal(
                "normal segment ID space exhausted".to_string(),
            ));
        }
        self.active_segment_id
            .store(new_active_id, Ordering::SeqCst);
        let new_path = self.segment_path(new_active_id);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&new_path)
            .map_err(LivenError::Io)?;
        pl_create(&new_path);
        let header_bytes = if self.format_version == 2 {
            let header = if use_footer {
                SegmentHeaderV2::versioned(
                    new_active_id,
                    SEGMENT_VERSION_V3,
                    SEGMENT_FLAG_FOOTER_PLANNED,
                )
            } else {
                SegmentHeaderV2::new(new_active_id)
            }
            .encode();
            let mut writer = &file;
            writer.write_all(&header).map_err(LivenError::Io)?;
            pl_write(&new_path, 0, SEGMENT_HEADER_LEN);
            header.to_vec()
        } else {
            Vec::new()
        };
        sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
        test_crash_point("rollover_after_create");

        *active_file_guard = Some(file);
        self.active_segment_v2
            .store(self.format_version == 2, Ordering::SeqCst);
        *active_size_guard = if self.format_version == 2 {
            SEGMENT_HEADER_LEN
        } else {
            0
        };
        *self.active_hash.lock().unwrap() = SegmentHashState::new(
            new_active_id,
            if use_footer { 3 } else { self.format_version },
            &header_bytes,
        );
        self.active_footer.lock().unwrap().enabled = use_footer;
        self.snapshot_requested.store(true, Ordering::SeqCst);
        info!("Rolled over to new active segment {new_active_id} (purge)");
        Ok(())
    }

    /// A namespace-scoped handle (insert/get/upsert/delete/scan/list_keys).
    /// The handle holds the namespace's exact RAM counter so writes are a
    /// single atomic add.
    pub fn namespace(&self, namespace: &[&str]) -> NamespaceHandle<'_> {
        let namespace: Vec<String> = namespace.iter().map(|s| (*s).to_string()).collect();
        let ram = self.namespace_counter(&namespace);
        NamespaceHandle {
            engine: self,
            namespace,
            ram,
        }
    }

    /// Reads a record from disk via its LogPointer using safe positional reads.
    ///
    /// A normal small frame is fetched with a single `pread`: a fixed-size chunk
    /// covers the 26-byte header and the payload. Larger frames fall back to a
    /// payload read, and oversized/corrupt headers get an fstat bounds check.
    pub fn read_record(&self, pointer: LogPointer) -> crate::error::Result<Record> {
        let file = self.get_or_load_file_handle(pointer.segment_id)?;
        self.read_record_with_file(&file, pointer)
    }

    /// A missing segment file is the signature of a pointer superseded by
    /// compaction. Other I/O and integrity failures are genuine storage errors.
    fn is_missing_segment_error(error: &LivenError) -> bool {
        matches!(error, LivenError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
    }

    /// Current primary-index pointer for `key`, stable across compaction and
    /// writer pointer swaps. `SkipMap::insert` replaces a node by marking the
    /// old one and inserting a new one, so a concurrent `get` can briefly see
    /// no entry; pointer writers hold `active_file` across the index update, so
    /// taking the same barrier on a miss yields a stable answer.
    fn stable_live_pointer(&self, key: &IndexKey) -> Option<LogPointer> {
        if let Some(entry) = self.skipmap.get(key) {
            return Some(*entry.value());
        }
        if !self.compaction_swapping.load(Ordering::Acquire) {
            return None;
        }
        let _active = self.active_file.lock().unwrap();
        self.skipmap.get(key).map(|entry| *entry.value())
    }

    fn stable_timestamp_pointer(
        &self,
        index: &Arc<timestamp_index::TimestampIndex>,
        timestamp: i64,
        seq_id: u64,
    ) -> Option<LogPointer> {
        if let Some(pointer) = index.get(timestamp, seq_id) {
            return Some(pointer);
        }
        if !self.compaction_swapping.load(Ordering::Acquire) {
            return None;
        }
        let _active = self.active_file.lock().unwrap();
        index.get(timestamp, seq_id)
    }

    /// Snapshot up to `limit` live index entries for `prefix` after `after`.
    /// Holding `active_file` for one chunk prevents compaction's replace-based
    /// pointer swap from hiding a key from range iteration; chunks keep the
    /// barrier short and advance by the last key seen.
    fn collect_live_entries_chunk(
        &self,
        prefix: &IndexKey,
        after: Option<&IndexKey>,
        limit: usize,
    ) -> Vec<(IndexKey, LogPointer)> {
        use std::ops::Bound;
        let _active = self.active_file.lock().unwrap();
        let lower = match after {
            Some(key) => Bound::Excluded(key),
            None => Bound::Included(prefix),
        };
        let mut entries = Vec::with_capacity(limit.min(4096));
        for entry in self.skipmap.range::<IndexKey, _>((lower, Bound::Unbounded)) {
            if !prefix.is_prefix_of(entry.key()) {
                break;
            }
            entries.push((entry.key().clone(), *entry.value()));
            if entries.len() >= limit {
                break;
            }
        }
        entries
    }

    /// Read a pointer, following at most a few bounded relocations published by
    /// compaction. `refresh` returns the current pointer for the same logical
    /// entry, or `None` when the entry no longer exists. A missing file with no
    /// relocated pointer is a genuine storage error and is returned unchanged.
    fn read_record_following_relocation(
        &self,
        pointer: LogPointer,
        mut refresh: impl FnMut() -> Option<LogPointer>,
    ) -> crate::error::Result<Option<Record>> {
        const MAX_RELOCATION_RETRIES: usize = 4;
        let mut current = pointer;
        for attempt in 0..=MAX_RELOCATION_RETRIES {
            match self.read_record(current) {
                Ok(record) => return Ok(Some(record)),
                Err(error) if Self::is_missing_segment_error(&error) => {
                    let Some(next) = refresh() else {
                        return Ok(None);
                    };
                    if next == current || attempt == MAX_RELOCATION_RETRIES {
                        return Err(error);
                    }
                    current = next;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("relocation loop always returns")
    }

    /// Like [`read_record`](Self::read_record) but with an already-resolved file
    /// handle, so scans can avoid re-locking the handle cache per record.
    fn read_record_with_file(
        &self,
        file: &File,
        pointer: LogPointer,
    ) -> crate::error::Result<Record> {
        if self
            .bad_segments
            .read()
            .unwrap()
            .contains(&pointer.segment_id)
        {
            return Err(LivenError::Integrity(format!(
                "segment {} failed the background integrity scrub; refusing to read it",
                pointer.segment_id
            )));
        }
        let offset = pointer.file_offset;

        const HEADER_LEN: usize = 26;
        const READ_CHUNK: usize = 512;
        let mut chunk = [0u8; READ_CHUNK];
        let n = file.read_at(&mut chunk, offset).map_err(LivenError::Io)?;
        if n < HEADER_LEN {
            return Err(LivenError::PointerOutOfBounds {
                segment_id: pointer.segment_id,
                offset,
            });
        }
        let header_buf = &chunk[..HEADER_LEN];

        let seq_id = u64::from_be_bytes([
            header_buf[0],
            header_buf[1],
            header_buf[2],
            header_buf[3],
            header_buf[4],
            header_buf[5],
            header_buf[6],
            header_buf[7],
        ]);
        let timestamp = i64::from_be_bytes([
            header_buf[8],
            header_buf[9],
            header_buf[10],
            header_buf[11],
            header_buf[12],
            header_buf[13],
            header_buf[14],
            header_buf[15],
        ]);
        let type_tag = header_buf[16];
        let flags = header_buf[17];
        let payload_len = u32::from_be_bytes([
            header_buf[18],
            header_buf[19],
            header_buf[20],
            header_buf[21],
        ]) as usize;
        let crc32 = u32::from_be_bytes([
            header_buf[22],
            header_buf[23],
            header_buf[24],
            header_buf[25],
        ]);

        let frame_len = HEADER_LEN + payload_len;

        // Normal frames are bounded by the segment size; only large or corrupt
        // headers need an fstat to avoid a huge speculative allocation.
        if payload_len as u64 > self.max_segment_size {
            let file_len = file.metadata().map_err(LivenError::Io)?.len();
            if offset + frame_len as u64 > file_len {
                return Err(LivenError::PayloadOutOfBounds {
                    segment_id: pointer.segment_id,
                    offset,
                });
            }
        }

        if frame_len <= n {
            return decode_frame_payload(
                self.cipher.as_deref(),
                &chunk[HEADER_LEN..frame_len],
                crc32,
                pointer.segment_id,
                offset,
                seq_id,
                timestamp,
                type_tag,
                flags,
            );
        }

        READ_STAGING_BUFFER.with(|buf_cell| {
            let mut local_buf = buf_cell.borrow_mut();
            if local_buf.len() < payload_len {
                local_buf.resize(payload_len, 0);
            }
            let target_slice = &mut local_buf[..payload_len];

            if let Err(e) = file.read_exact_at(target_slice, offset + HEADER_LEN as u64) {
                return if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    Err(LivenError::PayloadOutOfBounds {
                        segment_id: pointer.segment_id,
                        offset,
                    })
                } else {
                    Err(LivenError::Io(e))
                };
            }

            decode_frame_payload(
                self.cipher.as_deref(),
                target_slice,
                crc32,
                pointer.segment_id,
                offset,
                seq_id,
                timestamp,
                type_tag,
                flags,
            )
        })
    }

    /// Performs complete point-in-time lookup for a stream key with zero stack/heap string allocations
    pub fn get(&self, stream_name: &str, key: &str) -> crate::error::Result<Option<Record>> {
        self.get_ns(&[], stream_name, key)
    }

    /// Namespace-aware [`get`](Self::get).
    pub(crate) fn get_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
    ) -> crate::error::Result<Option<Record>> {
        if namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM {
            note_auth_lookup_probe(0, 1);
        }
        let index_key = self.index_key_ns(namespace, stream_name, key)?;
        let Some(pointer) = self.stable_live_pointer(&index_key) else {
            return Ok(None);
        };
        run_read_test_hook();
        self.read_record_following_relocation(pointer, || self.stable_live_pointer(&index_key))
    }

    /// Lists all streams in the default (empty) namespace.
    pub fn list_streams(&self) -> Vec<String> {
        self.list_streams_ns(&[])
    }

    /// True when `stream_name` exists in `namespace`, without materializing
    /// the stream-name list.
    pub(crate) fn stream_exists_ns(&self, namespace: &[String], stream_name: &str) -> bool {
        let Ok(prefix) = IndexKey::stream_prefix(namespace, stream_name) else {
            return false;
        };
        self.streams_set.lock().unwrap().contains_key(&prefix)
    }

    /// Lists all streams in `namespace`, decoding them from the stream-prefix set.
    pub(crate) fn list_streams_ns(&self, namespace: &[String]) -> Vec<String> {
        let Ok(ns_prefix) = IndexKey::namespace_prefix(namespace) else {
            return Vec::new();
        };
        let set = self.streams_set.lock().unwrap();
        set.keys()
            .filter_map(|k| {
                if !ns_prefix.is_prefix_of(k) {
                    return None;
                }
                let (ns, stream) = k.decode_stream()?;
                (ns == namespace).then_some(stream)
            })
            .collect()
    }

    pub(crate) fn remove_stream_ns(&self, namespace: &[String], stream: &str) {
        if let Ok(prefix) = IndexKey::stream_prefix(namespace, stream) {
            self.streams_set.lock().unwrap().remove(&prefix);
        }
    }

    /// Register `(namespace, stream)`, enforcing the per-namespace stream cap.
    /// Idempotent for an already-registered stream.
    fn register_stream(
        &self,
        namespace: &[String],
        stream: &str,
        state: Registration,
    ) -> crate::error::Result<()> {
        let prefix = IndexKey::stream_prefix(namespace, stream)?;
        let mut set = self.streams_set.lock().unwrap();
        if let Some(current) = set.get_mut(&prefix) {
            if state == Registration::Committed {
                *current = state;
            }
            return Ok(());
        }
        let ns_prefix = IndexKey::namespace_prefix(namespace)?;
        let count = set.keys().filter(|k| ns_prefix.is_prefix_of(k)).count();
        if count >= self.max_streams_per_namespace {
            return Err(LivenError::StreamLimitExceeded {
                max: self.max_streams_per_namespace,
            });
        }
        set.insert(prefix, state);
        Ok(())
    }

    /// Lists all keys under a given stream
    pub fn list_keys(&self, stream_name: &str) -> Vec<String> {
        self.list_keys_ns(&[], stream_name)
    }

    /// Namespace-aware [`list_keys`](Self::list_keys).
    pub(crate) fn list_keys_ns(&self, namespace: &[String], stream_name: &str) -> Vec<String> {
        if namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM {
            note_auth_lookup_probe(1, 0);
        }
        let Ok(prefix) = IndexKey::stream_prefix(namespace, stream_name) else {
            return Vec::new();
        };
        let mut keys = Vec::new();
        let mut after: Option<IndexKey> = None;
        loop {
            let chunk = self.collect_live_entries_chunk(&prefix, after.as_ref(), 4096);
            let count = chunk.len();
            if count == 0 {
                break;
            }
            after = chunk.last().map(|(key, _)| key.clone());
            for (key, _) in chunk {
                if let Some(bytes) = key.key_bytes() {
                    keys.push(String::from_utf8_lossy(bytes).into_owned());
                }
            }
            if count < 4096 {
                break;
            }
        }
        keys
    }

    /// Estimated bytes currently charged to the derived authentication index
    /// (test-hooks).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn auth_index_charged_bytes(&self) -> u64 {
        self.auth_lookup_index.lock().unwrap().charged_bytes()
    }

    /// Candidate storage key for an authentication credential hash.
    #[cfg(feature = "server")]
    pub(crate) fn auth_storage_key_for_hash(&self, hash: &str) -> Option<String> {
        let index = self.auth_lookup_index.lock().unwrap();
        index
            .by_hash
            .get(hash)
            .and_then(|set| set.first())
            .map(str::to_string)
    }

    /// Candidate storage key for an authentication record's `key_id` field.
    #[cfg(feature = "server")]
    pub(crate) fn auth_storage_key_for_key_id(&self, key_id: &str) -> Option<String> {
        let index = self.auth_lookup_index.lock().unwrap();
        index
            .by_key_id
            .get(key_id)
            .and_then(|set| set.first())
            .map(str::to_string)
    }

    /// Rebuild the derived authentication lookup index from the recovered
    /// primary index and stored record values.
    fn rebuild_auth_lookup_index(&self) -> crate::error::Result<()> {
        let prefix = IndexKey::stream_prefix(&[], crate::security::AUTH_SYSTEM_STREAM)?;
        let mut entries = Vec::new();
        for entry in self.skipmap.iter() {
            if prefix.is_prefix_of(entry.key())
                && let Some(bytes) = entry.key().key_bytes()
                && let Ok(storage_key) = std::str::from_utf8(bytes)
            {
                entries.push((storage_key.to_string(), *entry.value()));
            }
        }
        let mut rebuilt = AuthLookupIndex::default();
        for (storage_key, pointer) in entries {
            if let Ok(record) = self.read_record(pointer)
                && record.namespace.is_empty()
                && record.stream_name == crate::security::AUTH_SYSTEM_STREAM
            {
                rebuilt.apply_record(&storage_key, &record.value, false);
            }
        }
        let charge = rebuilt.charged_bytes();
        *self.auth_lookup_index.lock().unwrap() = rebuilt;
        if charge > 0 {
            adjust_history_charge(&self.index_ram_bytes, charge as i64);
            adjust_signed_charge(&self.namespace_counter(&[]), charge as i64);
            let current = self.index_ram_bytes.load(Ordering::SeqCst);
            if current > self.max_index_ram_bytes {
                if self.recovery_mode == RecoveryMode::Strict {
                    return Err(create_index_ram_limit_error(
                        self.max_index_ram_bytes,
                        current,
                    ));
                }
                let needed_mb = current.div_ceil(1024 * 1024).max(1);
                warn!(
                    "RECOVERY: index RAM limit exceeded: {} bytes used of {} allowed. Loaded anyway; new keys will be rejected until usage drops or the limit is raised. Set limits.max_index_ram_mb to at least {} to clear this.",
                    current, self.max_index_ram_bytes, needed_mb
                );
                self.index_high_water_reached.store(true, Ordering::SeqCst);
            }
        }
        Ok(())
    }

    /// Scans all historical records from all segments sequentially using safe
    /// positional reads (latest live version per key; tombstones skipped).
    ///
    /// This is a full-database scan; the default read path is
    /// [`StorageEngine::scan_live_stream`]. Kept for the opt-in history view.
    #[tracing::instrument(skip(self))]
    pub fn scan_historical(&self) -> crate::error::Result<Vec<Record>> {
        self.scan_segment_frames(usize::MAX, None, None, false, true, None)
    }

    /// Like [`StorageEngine::scan_historical`] but stops early after `max_records`.
    pub fn scan_historical_limited(&self, max_records: usize) -> crate::error::Result<Vec<Record>> {
        self.scan_segment_frames(max_records, None, None, false, true, None)
    }

    /// Segment-scan limited to `stream_name` (latest live version per key, no tombstones).
    pub fn scan_historical_stream(
        &self,
        stream_name: &str,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_segment_frames(max_records, Some(stream_name), None, false, true, None)
    }

    /// Cancellable default-namespace segment scan used by query/replay. Returns
    /// an empty result when `cancel` is set before or during the scan.
    pub(crate) fn scan_historical_with_cancel(
        &self,
        stream_filter: Option<&str>,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_segment_frames(max_records, stream_filter, Some(&[]), false, true, cancel)
    }

    fn adjust_summary_charge(&self, delta: i64) {
        adjust_history_charge(&self.index_ram_bytes, delta);
    }

    fn list_segment_files(&self) -> crate::error::Result<Vec<(u64, PathBuf, u64)>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
            {
                let file_len = path.metadata().map_err(LivenError::Io)?.len();
                files.push((segment_id, path, file_len));
            }
        }
        files.sort_by_key(|(id, _, _)| *id);
        Ok(files)
    }

    /// The caller pins segment files with backup_lock, not the flusher barrier.
    fn build_history_summary(
        &self,
        segment_id: u64,
        path: &Path,
        file_len: u64,
        reservation: &mut SummaryReservation<'_>,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Option<SegmentHistoryMeta>> {
        let mut summary = summary::SegmentSummary::new();
        if !reservation.grow(summary.charged_bytes()) {
            return Ok(None);
        }
        #[cfg(test)]
        if let Some(hook) = snapshot_v3_tests::SUMMARY_SCAN.take() {
            hook();
        }
        let file = File::open(path).map_err(LivenError::Io)?;
        if file.metadata().map_err(LivenError::Io)?.len() < file_len {
            return Ok(None);
        }
        let (format, frame_start) = detect_segment_format(&file, segment_id)?;
        let mut meta = SegmentHistoryMeta::new(file_len);
        if format == SegmentFormat::V2TornHeader || frame_start >= file_len {
            meta.set_summary(summary);
            return Ok(Some(meta));
        }
        let mut scan_end = file_len;
        let mut has_footer = false;
        if format == SegmentFormat::V3
            && let Some((_, start)) = read_segment_footer(&file, file_len)?
        {
            scan_end = start.min(file_len);
            has_footer = true;
        }
        let allow_partial_footer = format == SegmentFormat::V3 && !has_footer;
        let mut scanner = log_reader::SegmentLogScanner::new(
            file,
            segment_id,
            file_len,
            scan_end,
            frame_start,
            0,
            allow_partial_footer,
            self.cipher.clone(),
        )?;
        while let Some(frame) = scanner.next_frame()? {
            if scan_cancelled(cancel) {
                return Ok(None);
            }
            if frame.flags & FLAG_STREAM_DROP != 0 || frame.shredded {
                continue;
            }
            let Some(parsed) = frame.parsed.as_ref() else {
                continue;
            };
            let index_key = IndexKey::new(
                &parsed.namespace,
                &parsed.stream_name,
                parsed.key.as_bytes(),
            )?;
            let stream_prefix = index_key.stream_prefix_of();
            if !reservation.grow(summary.insertion_charge(&stream_prefix)) {
                return Ok(None);
            }
            summary.insert_frame(&index_key, &stream_prefix, frame.timestamp);
        }
        let (_file, outcome) = scanner.finish();
        if outcome.tear.is_some() {
            return Ok(None);
        }
        if outcome.has_frame {
            meta.first_seq = Some(outcome.min_seq);
            meta.last_seq = Some(outcome.max_seq);
        }
        meta.set_summary(summary);
        Ok(Some(meta))
    }

    fn remove_history_metas(&self, segment_ids: &[u64]) {
        let mut subtract = 0u64;
        {
            let mut map = self.history_segments.write().unwrap();
            for id in segment_ids {
                if let Some(meta) = map.remove(id) {
                    subtract += meta.charged_bytes;
                }
            }
        }
        if subtract > 0 {
            self.adjust_summary_charge(-(subtract as i64));
        }
    }

    fn install_replayed_segment_metadata(&self, entries: Vec<(u64, SegmentHistoryMeta)>) {
        if entries.is_empty() {
            return;
        }
        let mut delta = 0i64;
        {
            let mut map = self.history_segments.write().unwrap();
            for (segment_id, wrapper_meta) in entries {
                let old = map
                    .get_mut(&segment_id)
                    .map(|existing| existing.take_summary())
                    .unwrap_or(0);
                map.insert(segment_id, wrapper_meta);
                delta -= old as i64;
            }
        }
        self.adjust_summary_charge(delta);
    }

    /// Callers hold backup_lock for this inventory and the subsequent scan.
    /// Missing summaries are always candidates, including while another query builds.
    fn ensure_history_summaries(&self, cancel: Option<&AtomicBool>) -> crate::error::Result<()> {
        let active_id = self.active_segment_id.load(Ordering::SeqCst);
        let files = self.list_segment_files()?;
        let present: HashSet<u64> = files.iter().map(|(id, _, _)| *id).collect();
        let mut missing = Vec::new();
        {
            let mut map = self.history_segments.write().unwrap();
            // Rollover can publish a new active segment after directory enumeration.
            map.retain(|id, meta| {
                if present.contains(id) || (*id >= active_id && *id < COMPACTION_ID_BASE) {
                    return true;
                }
                self.adjust_summary_charge(-(meta.take_summary() as i64));
                false
            });
            for (id, path, len) in files {
                // Compaction renames its output before taking backup_lock for
                // the input/output swap. Do not scan both generations.
                if id >= COMPACTION_ID_BASE && id > self.max_segment_id && !map.contains_key(&id) {
                    continue;
                }
                let meta = map
                    .entry(id)
                    .or_insert_with(|| SegmentHistoryMeta::new(len));
                if id > active_id && id < COMPACTION_ID_BASE {
                    continue;
                }
                if id != active_id && meta.file_len != len {
                    self.adjust_summary_charge(-(meta.take_summary() as i64));
                    meta.file_len = len;
                }
                if meta.summary.is_none() {
                    missing.push((id, path, len));
                }
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let Ok(_builder) = self.history_build.try_lock() else {
            return Ok(());
        };
        for (id, path, len) in missing {
            if scan_cancelled(cancel) {
                break;
            }
            if self
                .history_segments
                .read()
                .unwrap()
                .get(&id)
                .is_some_and(|m| m.summary.is_some())
            {
                continue;
            }
            // active_size advances only after successful group publication.
            // A disk stat can include bytes from an unacknowledged write.
            let active = id == active_id;
            let cut = if active {
                let Some(size) = self.capture_active_len(id) else {
                    continue;
                };
                size
            } else {
                len
            };
            let mut reservation = SummaryReservation {
                engine: self,
                bytes: 0,
            };
            let Some(candidate) =
                self.build_history_summary(id, &path, cut, &mut reservation, cancel)?
            else {
                continue;
            };
            // No replay journal or retry: a changed prefix cannot safely prune.
            // Leave it missing for the full scan and a later lazy build.
            let _publish = self.active_file.lock().unwrap();
            if scan_cancelled(cancel)
                || (active
                    && (self.active_segment_id() != id || *self.active_size.lock().unwrap() != cut))
            {
                continue;
            }
            let mut map = self.history_segments.write().unwrap();
            if let Some(meta) = map.get_mut(&id)
                && meta.summary.is_none()
            {
                debug_assert_eq!(candidate.charged_bytes, reservation.bytes);
                *meta = candidate;
                reservation.bytes = 0;
            }
        }
        Ok(())
    }

    fn capture_active_len(&self, segment_id: u64) -> Option<u64> {
        if segment_id != self.active_segment_id() {
            return None;
        }
        let _barrier = self.active_file.lock().unwrap();
        (segment_id == self.active_segment_id()).then(|| *self.active_size.lock().unwrap())
    }

    fn history_candidates(
        &self,
        predicate: impl Fn(&summary::SegmentSummary) -> bool,
    ) -> Vec<(u64, PathBuf)> {
        let map = self.history_segments.read().unwrap();
        map.iter()
            .filter(|(_, meta)| meta.summary.as_ref().is_none_or(&predicate))
            .map(|(id, _)| (*id, self.segment_path(*id)))
            .collect()
    }

    fn scan_history_segment_frames<F>(
        &self,
        segment_id: u64,
        path: &Path,
        active_len: Option<u64>,
        cancel: Option<&AtomicBool>,
        mut on_frame: F,
    ) -> crate::error::Result<()>
    where
        F: FnMut(&log_reader::LogFrame, &log_reader::ParsedLogPayload) -> crate::error::Result<()>,
    {
        if scan_cancelled(cancel) {
            return Ok(());
        }
        let file = File::open(path).map_err(LivenError::Io)?;
        let actual_len = file.metadata().map_err(LivenError::Io)?.len();
        let file_len = active_len.map_or(actual_len, |l| l.min(actual_len));
        let (format, frame_start) = match detect_segment_format(&file, segment_id) {
            Ok(value) => value,
            Err(_) => return Ok(()),
        };
        if format == SegmentFormat::V2TornHeader || frame_start >= file_len {
            return Ok(());
        }
        let mut scan_end = file_len;
        let mut has_footer = false;
        if format == SegmentFormat::V3
            && let Some((_, start)) = read_segment_footer(&file, file_len)?
        {
            scan_end = start.min(file_len);
            has_footer = true;
        }
        let allow_partial_footer = format == SegmentFormat::V3 && !has_footer;
        let mut scanner = log_reader::SegmentLogScanner::new(
            file,
            segment_id,
            file_len,
            scan_end,
            frame_start,
            0,
            allow_partial_footer,
            self.cipher.clone(),
        )?;
        while !scan_cancelled(cancel) {
            let Some(frame) = scanner.next_frame()? else {
                break;
            };
            if frame.flags & FLAG_STREAM_DROP != 0 || frame.shredded {
                continue;
            }
            let Some(parsed) = frame.parsed.as_ref() else {
                continue;
            };
            on_frame(&frame, parsed)?;
        }
        Ok(())
    }

    fn finish_history_records(
        &self,
        mut records: Vec<Record>,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        let effective_limit = std::cmp::min(max_records, self.max_scan_results);
        if max_records > self.max_scan_results && records.len() >= self.max_scan_results {
            return Err(LivenError::Query(format!(
                "Scan result limit reached ({} records).\n   Refine your query with filter(), limit(), or a key-based lookup.\n   Override with max_scan_results in liven.toml.",
                self.max_scan_results
            )));
        }
        records.sort_by_key(|r| r.sequence_id);
        records.truncate(effective_limit);
        Ok(records)
    }

    fn decode_history_frame(
        &self,
        frame: &log_reader::LogFrame,
    ) -> crate::error::Result<Option<Record>> {
        let decoded = decode_frame_payload(
            self.cipher.as_deref(),
            &frame.payload,
            frame.crc32,
            frame.segment_id,
            frame.file_offset,
            frame.seq_id,
            frame.timestamp,
            frame.type_tag,
            frame.flags,
        );
        match decoded {
            Ok(record) => Ok(Some(record)),
            Err(LivenError::Integrity(message)) => Err(LivenError::Integrity(message)),
            Err(_) => Ok(None),
        }
    }

    fn read_history_pointers(
        &self,
        mut pointers: Vec<(IndexKey, LogPointer)>,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        let effective_limit = std::cmp::min(max_records, self.max_scan_results);
        pointers.sort_by_key(|(_, pointer)| pointer.seq_id);
        if max_records > self.max_scan_results && pointers.len() >= self.max_scan_results {
            return Err(LivenError::Query(format!(
                "Scan result limit reached ({} records).\n   Refine your query with filter(), limit(), or a key-based lookup.\n   Override with max_scan_results in liven.toml.",
                self.max_scan_results
            )));
        }
        run_read_test_hook();
        let mut records = Vec::with_capacity(pointers.len().min(effective_limit));
        for (key, pointer) in pointers.into_iter().take(effective_limit) {
            self.frames_read.fetch_add(1, Ordering::Relaxed);
            let Some(record) = self.read_record_following_relocation(pointer, || {
                self.stable_live_pointer(&key)
                    .filter(|current| current.seq_id == pointer.seq_id)
            })?
            else {
                // The historical version is no longer present: compaction only
                // copies the current live version, so an older version that was
                // removed by compaction is consistent with post-compaction state.
                continue;
            };
            records.push(record);
        }
        records.sort_by_key(|r| r.sequence_id);
        Ok(records)
    }

    fn collect_history_stream_records(
        &self,
        stream_name: &str,
        namespace: Option<&[String]>,
        time_range: Option<(i64, i64)>,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        run_scan_test_hook(stream_name);
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        // Direct segment-file reader: keep compaction/retention from unlinking
        // inputs until the candidate snapshot has been scanned.
        let _backup = self.backup_lock.read().unwrap();
        self.ensure_history_summaries(cancel)?;
        let candidates = self.history_candidates(|summary| {
            summary.contains_stream(stream_name, namespace)
                && time_range.is_none_or(|(start, end)| summary.timestamp_overlaps(start, end))
        });
        let mut records = Vec::new();
        for (segment_id, path) in candidates {
            if scan_cancelled(cancel) {
                return Ok(Vec::new());
            }
            let active_len = self.capture_active_len(segment_id);
            self.scan_history_segment_frames(
                segment_id,
                &path,
                active_len,
                cancel,
                |frame, parsed| {
                    if parsed.stream_name != stream_name
                        || namespace.is_some_and(|expected| parsed.namespace != expected)
                    {
                        return Ok(());
                    }
                    if let Some((start, end)) = time_range
                        && (frame.timestamp < start || frame.timestamp > end)
                    {
                        return Ok(());
                    }
                    self.frames_read.fetch_add(1, Ordering::Relaxed);
                    if let Some(record) = self.decode_history_frame(frame)? {
                        records.push(record);
                    }
                    Ok(())
                },
            )?;
        }
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        self.finish_history_records(records, max_records)
    }

    fn collect_history_key_records(
        &self,
        stream_name: &str,
        key: &str,
        namespace: Option<&[String]>,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        let _backup = self.backup_lock.read().unwrap();
        self.ensure_history_summaries(None)?;
        let candidates = self.history_candidates(|summary| {
            summary.may_contain_stream_key(stream_name, namespace, key)
        });
        let mut records = Vec::new();
        for (segment_id, path) in candidates {
            let active_len = self.capture_active_len(segment_id);
            self.scan_history_segment_frames(
                segment_id,
                &path,
                active_len,
                None,
                |frame, parsed| {
                    if parsed.stream_name != stream_name
                        || namespace.is_some_and(|expected| parsed.namespace != expected)
                        || parsed.key.as_str() != key
                    {
                        return Ok(());
                    }
                    self.frames_read.fetch_add(1, Ordering::Relaxed);
                    if let Some(record) = self.decode_history_frame(frame)? {
                        records.push(record);
                    }
                    Ok(())
                },
            )?;
        }
        self.finish_history_records(records, max_records)
    }

    fn collect_history_latest_at_records(
        &self,
        namespace: &[String],
        stream_name: &str,
        at_ms: i64,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        let _backup = self.backup_lock.read().unwrap();
        self.ensure_history_summaries(None)?;
        let candidates = self.history_candidates(|summary| {
            summary.contains_stream(stream_name, Some(namespace))
                && summary.min_timestamp() <= at_ms
        });
        let mut latest: HashMap<IndexKey, LogPointer> = HashMap::new();
        for (segment_id, path) in candidates {
            let active_len = self.capture_active_len(segment_id);
            self.scan_history_segment_frames(
                segment_id,
                &path,
                active_len,
                None,
                |frame, parsed| {
                    if parsed.stream_name != stream_name
                        || parsed.namespace != namespace
                        || frame.timestamp > at_ms
                    {
                        return Ok(());
                    }
                    let index_key = IndexKey::new(
                        &parsed.namespace,
                        &parsed.stream_name,
                        parsed.key.as_bytes(),
                    )?;
                    let pointer = LogPointer {
                        segment_id,
                        file_offset: frame.file_offset,
                        seq_id: frame.seq_id,
                        timestamp: frame.timestamp,
                    };
                    let replace = latest
                        .get(&index_key)
                        .is_none_or(|current| pointer.seq_id > current.seq_id);
                    if replace {
                        latest.insert(index_key, pointer);
                    }
                    Ok(())
                },
            )?;
        }
        let pointers: Vec<(IndexKey, LogPointer)> = latest.into_iter().collect();
        self.read_history_pointers(pointers, max_records)
    }

    /// Opt-in history view for `stream_name`: **every** frame, including tombstones
    /// and superseded versions, in ascending `sequence_id` order.
    ///
    /// Uses per-segment history summaries to skip segments that cannot contain
    /// the stream or the requested time range; frames are read lazily with the
    /// buffered log reader.
    pub fn scan_history_stream(
        &self,
        stream_name: &str,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_stream_records(stream_name, None, None, max_records, None)
    }

    /// Cancellable default-namespace history scan used by query/replay.
    pub(crate) fn scan_history_stream_with_cancel(
        &self,
        stream_name: &str,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_stream_records(stream_name, Some(&[]), None, max_records, cancel)
    }

    /// History for one stream restricted to frames whose timestamps fall in
    /// `[start_ms, end_ms]` inclusive.
    pub fn scan_history_stream_time(
        &self,
        stream_name: &str,
        start_ms: i64,
        end_ms: i64,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_stream_records(
            stream_name,
            None,
            Some((start_ms, end_ms)),
            max_records,
            None,
        )
    }

    /// Namespace-scoped history for one stream restricted to a time range.
    pub(crate) fn scan_history_stream_time_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        start_ms: i64,
        end_ms: i64,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_stream_records(
            stream_name,
            Some(namespace),
            Some((start_ms, end_ms)),
            max_records,
            None,
        )
    }

    /// History for one key in a stream (all versions, including tombstones).
    pub fn scan_history_stream_key(
        &self,
        stream_name: &str,
        key: &str,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_key_records(stream_name, key, None, max_records)
    }

    /// Namespace-scoped history for one key.
    pub(crate) fn scan_history_stream_key_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        key: &str,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_key_records(stream_name, key, Some(namespace), max_records)
    }

    /// Latest version per key at `at_ms` (including tombstones) for a stream in
    /// a namespace. Used by `MemoryStore::recall_as_of`.
    pub(crate) fn scan_history_stream_latest_at_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        at_ms: i64,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.collect_history_latest_at_records(namespace, stream_name, at_ms, max_records)
    }

    /// Opt-in history view across **all** streams: every frame, including tombstones
    /// and superseded versions, in ascending `sequence_id` order.
    pub fn scan_history_all(&self, max_records: usize) -> crate::error::Result<Vec<Record>> {
        self.scan_history_all_impl(max_records, None, None)
    }

    /// Cancellable whole-history scan for the default namespace used by query/replay.
    pub(crate) fn scan_history_all_with_cancel(
        &self,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_history_all_impl(max_records, cancel, Some(&[]))
    }

    fn scan_history_all_impl(
        &self,
        max_records: usize,
        cancel: Option<&AtomicBool>,
        namespace: Option<&[String]>,
    ) -> crate::error::Result<Vec<Record>> {
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        run_scan_test_hook("*");
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        let _backup = self.backup_lock.read().unwrap();
        self.ensure_history_summaries(cancel)?;
        let candidates: Vec<(u64, PathBuf)> = {
            let map = self.history_segments.read().unwrap();
            map.keys().map(|id| (*id, self.segment_path(*id))).collect()
        };
        let mut records = Vec::new();
        for (segment_id, path) in candidates {
            if scan_cancelled(cancel) {
                return Ok(Vec::new());
            }
            let active_len = self.capture_active_len(segment_id);
            self.scan_history_segment_frames(
                segment_id,
                &path,
                active_len,
                cancel,
                |frame, parsed| {
                    if namespace.is_some_and(|expected| parsed.namespace != expected) {
                        return Ok(());
                    }
                    self.frames_read.fetch_add(1, Ordering::Relaxed);
                    if let Some(record) = self.decode_history_frame(frame)? {
                        records.push(record);
                    }
                    Ok(())
                },
            )?;
        }
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        self.finish_history_records(records, max_records)
    }

    /// Default read path: return the live records of one stream by ranging over the
    /// in-memory key index (the skipmap holds one live `LogPointer` per key) and
    /// reading each record with a positional read.
    ///
    /// Cost is proportional to the number of live keys in `stream_name`, **not** to
    /// the total database size or the number of segments. Results are returned in
    /// ascending `sequence_id` order (a sort of the stream's records).
    /// `max_scan_results` is applied to the number of records returned.
    pub fn scan_live_stream(
        &self,
        stream_name: &str,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_live_stream_ns(&[], stream_name, max_records, None)
    }

    /// Cancellable live-stream scan used by subscription replay.
    pub(crate) fn scan_live_stream_with_cancel(
        &self,
        stream_name: &str,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_live_stream_ns(&[], stream_name, max_records, cancel)
    }

    /// Return up to `limit` live records of a stream whose keys are strictly
    /// greater than `after_key`, in ascending key order. An empty `after_key`
    /// starts at the first key. This ranges directly over the primary skipmap
    /// index, so cost is O(log n + limit).
    pub(crate) fn scan_live_stream_after_key(
        &self,
        stream_name: &str,
        after_key: &str,
        limit: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        if limit == 0 || scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        let effective_limit = std::cmp::min(limit, self.max_scan_results);
        let prefix = IndexKey::stream_prefix(&[], stream_name)?;
        let start_key = if after_key.is_empty() {
            prefix.clone()
        } else {
            IndexKey::new(&[], stream_name, after_key.as_bytes())?
        };
        let mut after = if after_key.is_empty() {
            None
        } else {
            Some(start_key)
        };
        let mut records = Vec::with_capacity(effective_limit.min(64));
        while records.len() < effective_limit {
            if scan_cancelled(cancel) {
                return Ok(Vec::new());
            }
            let chunk_limit = (effective_limit - records.len()).min(4096);
            let chunk = self.collect_live_entries_chunk(&prefix, after.as_ref(), chunk_limit);
            let count = chunk.len();
            if count == 0 {
                break;
            }
            after = chunk.last().map(|(key, _)| key.clone());
            for (key, pointer) in chunk {
                if scan_cancelled(cancel) {
                    return Ok(Vec::new());
                }
                run_read_test_hook();
                if scan_cancelled(cancel) {
                    return Ok(Vec::new());
                }
                if let Some(record) = self
                    .read_record_following_relocation(pointer, || self.stable_live_pointer(&key))?
                {
                    records.push(record);
                }
                if records.len() >= effective_limit {
                    break;
                }
            }
            if records.len() >= effective_limit || count < chunk_limit {
                break;
            }
        }
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        if records.len() >= self.max_scan_results && limit > self.max_scan_results {
            return Err(LivenError::Query(format!(
                "Scan result limit reached ({} records).\n   Refine your query with filter(), limit(), or a key-based lookup.\n   Override with max_scan_results in liven.toml.",
                self.max_scan_results
            )));
        }
        Ok(records)
    }

    /// Namespace-aware [`scan_live_stream`](Self::scan_live_stream).
    /// Visit every live record of one namespaced stream, without the
    /// `max_scan_results` cap (used to build derived structures such as the
    /// memory vector index).
    pub(crate) fn for_each_live_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        mut visit: impl FnMut(Record) -> crate::error::Result<()>,
    ) -> crate::error::Result<()> {
        let Ok(prefix) = IndexKey::stream_prefix(namespace, stream_name) else {
            return Ok(());
        };
        let mut after: Option<IndexKey> = None;
        loop {
            let chunk = self.collect_live_entries_chunk(&prefix, after.as_ref(), 4096);
            let count = chunk.len();
            if count == 0 {
                break;
            }
            after = chunk.last().map(|(key, _)| key.clone());
            for (key, pointer) in chunk {
                run_read_test_hook();
                if let Some(record) = self
                    .read_record_following_relocation(pointer, || self.stable_live_pointer(&key))?
                {
                    visit(record)?;
                }
            }
            if count < 4096 {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn scan_live_stream_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        max_records: usize,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        let effective_limit = std::cmp::min(max_records, self.max_scan_results);
        let Ok(prefix) = IndexKey::stream_prefix(namespace, stream_name) else {
            return Ok(Vec::new());
        };

        // Snapshot the stream's live pointers, then read/decrypt them in
        // parallel. `par_iter().collect()` preserves index order. Chunked
        // snapshots keep pointer-swap visibility stable without a long barrier.
        let mut entries: Vec<(IndexKey, LogPointer)> =
            Vec::with_capacity(effective_limit.min(4096));
        let mut after: Option<IndexKey> = None;
        while entries.len() < effective_limit && !scan_cancelled(cancel) {
            let limit = (effective_limit - entries.len()).min(4096);
            let chunk = self.collect_live_entries_chunk(&prefix, after.as_ref(), limit);
            let count = chunk.len();
            if count == 0 {
                break;
            }
            after = chunk.last().map(|(key, _)| key.clone());
            entries.extend(chunk);
            if entries.len() >= effective_limit || count < limit {
                break;
            }
        }
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        if let Some((_, pointer)) = entries
            .iter()
            .find(|(_, p)| self.bad_segments.read().unwrap().contains(&p.segment_id))
        {
            return Err(LivenError::Integrity(format!(
                "segment {} failed the background integrity scrub; refusing to scan it",
                pointer.segment_id
            )));
        }

        run_read_test_hook();
        run_scan_test_hook(stream_name);
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }

        // Resolve each referenced segment's handle once; the per-record path
        // otherwise locks the handle cache for every read.
        let mut handles: HashMap<u64, Arc<File>> = HashMap::new();
        for (_, pointer) in &entries {
            if !handles.contains_key(&pointer.segment_id)
                && let Ok(file) = self.get_or_load_file_handle(pointer.segment_id)
            {
                handles.insert(pointer.segment_id, file);
            }
        }

        let read_error: Mutex<Option<LivenError>> = Mutex::new(None);
        let read_one = |key: &IndexKey, pointer: &LogPointer| -> Option<Record> {
            if scan_cancelled(cancel) {
                return None;
            }
            let result = (|| -> crate::error::Result<Option<Record>> {
                self.frames_read.fetch_add(1, Ordering::Relaxed);
                if let Some(file) = handles.get(&pointer.segment_id) {
                    match self.read_record_with_file(file, *pointer) {
                        Ok(r) => return Ok(Some(r)),
                        Err(error) if Self::is_missing_segment_error(&error) => {}
                        Err(error) => return Err(error),
                    }
                }
                // Compaction may have relocated the record; follow the fresh
                // pointer for the same key. If the key is gone, it was deleted
                // concurrently.
                let Some(current) = self.stable_live_pointer(key) else {
                    return Ok(None);
                };
                self.frames_read.fetch_add(1, Ordering::Relaxed);
                self.read_record_following_relocation(current, || self.stable_live_pointer(key))
            })();
            match result {
                Ok(record) => record,
                Err(error) => {
                    let mut slot = read_error.lock().unwrap();
                    if slot.is_none() {
                        *slot = Some(error);
                    }
                    None
                }
            }
        };
        let mut records: Vec<Record> = match self.scan_pool.as_deref() {
            Some(pool) => pool.install(|| {
                entries
                    .par_iter()
                    .with_min_len(512)
                    .filter_map(|(key, pointer)| read_one(key, pointer))
                    .collect()
            }),
            None => entries
                .iter()
                .filter_map(|(key, pointer)| read_one(key, pointer))
                .collect(),
        };
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        if let Some(error) = read_error.into_inner().unwrap() {
            return Err(error);
        }

        if records.len() >= self.max_scan_results && max_records > self.max_scan_results {
            return Err(LivenError::Query(format!(
                "Scan result limit reached ({} records).\n   Refine your query with filter(), limit(), or a key-based lookup.\n   Override with max_scan_results in liven.toml.",
                self.max_scan_results
            )));
        }

        // Deterministic order: ascending sequence_id (a sort of the stream's live
        // records; O(m log m) for m records in the stream).
        records.sort_by_key(|r| r.sequence_id);
        Ok(records)
    }

    /// Shared segment-scan implementation.
    ///
    /// * `stream_filter`  — restrict to one stream (others are dropped before
    ///   materialization).
    /// * `include_tombstones` — keep tombstone frames (history view) instead of
    ///   skipping them.
    /// * `dedup` — keep only the latest version per (stream, key).
    fn scan_segment_frames(
        &self,
        max_records: usize,
        stream_filter: Option<&str>,
        namespace_filter: Option<&[String]>,
        include_tombstones: bool,
        dedup: bool,
        cancel: Option<&AtomicBool>,
    ) -> crate::error::Result<Vec<Record>> {
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        run_scan_test_hook(stream_filter.unwrap_or("*"));
        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        // Direct segment-file scan: prevent compaction/retention from unlinking
        // a segment between directory enumeration and read.
        let _backup = self.backup_lock.read().unwrap();
        // Apply the global max_scan_results limit if it's lower than the requested max_records
        let effective_limit = std::cmp::min(max_records, self.max_scan_results);

        let mut segments = Vec::new();

        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
            {
                segments.push((segment_id, path));
            }
        }

        segments.sort_by_key(|a| a.0);

        let mut records: Vec<Record> = Vec::new();
        // Track the index of the latest record for each (stream, key) pair so that
        // older versions (from before the most recent upsert) are replaced in-place.
        // Records are read in offset order (oldest-first), so each subsequent
        // occurrence of the same (stream, key) overwrites the previous one.
        use std::collections::HashMap;
        let mut latest_idx: HashMap<(Vec<String>, String, String), usize> = HashMap::new();

        // When scoping to a single stream we read the frame header plus a prefix of
        // the payload in one positional read. The stream name is the first field of
        // the payload (see `serialize_payload_into`), so a short prefix is enough to
        // decide whether to read the rest of the frame. Frames from other streams are
        // dropped before materialization and are not counted against the limit.
        let mut peek_buf = [0u8; 26 + 2 + STREAM_PEEK_CAP];
        let scoping = stream_filter.is_some();

        for (segment_id, _path) in &segments {
            if scan_cancelled(cancel) {
                return Ok(Vec::new());
            }
            if records.len() >= effective_limit {
                break;
            }

            let file = match self.get_or_load_file_handle(*segment_id) {
                Ok(f) => f,
                Err(e) => {
                    let err_str = e.to_string();
                    if err_str.contains("Cannot mmap 0-byte file") || err_str.contains("is empty") {
                        continue;
                    }
                    return Err(e);
                }
            };
            let (format, frame_start) = detect_segment_format(&file, *segment_id)?;
            if format == SegmentFormat::V2TornHeader {
                // Recovery resets the newest segment's torn header before any
                // scan; anything else is unrecoverable data, not an empty file.
                return Err(LivenError::CorruptSegmentHeader {
                    segment_id: *segment_id,
                });
            }
            let file_len = file.metadata().map_err(LivenError::Io)?.len();
            let mut scan_end = file_len;
            if format == SegmentFormat::V3
                && let Some((_, start)) = read_segment_footer(&file, file_len)?
            {
                scan_end = start;
            }
            let mut offset = frame_start;

            while offset + 26 <= scan_end
                && records.len() < effective_limit
                && !scan_cancelled(cancel)
            {
                // Read the fixed header. When scoping, read a payload prefix in the
                // same positional read so the stream can be identified cheaply.
                let (payload_prefix_avail, header_bytes): (usize, [u8; 26]) = if scoping {
                    let n1 = std::cmp::min(peek_buf.len() as u64, scan_end - offset) as usize;
                    if file.read_exact_at(&mut peek_buf[..n1], offset).is_err() {
                        break;
                    }
                    let mut h = [0u8; 26];
                    h.copy_from_slice(&peek_buf[..26]);
                    (n1 - 26, h)
                } else {
                    let mut h = [0u8; 26];
                    if file.read_exact_at(&mut h, offset).is_err() {
                        break;
                    }
                    (0, h)
                };

                let (seq_id, timestamp, type_tag, flags, payload_len, crc32) =
                    decode_frame_header(&header_bytes);
                self.frames_read.fetch_add(1, Ordering::Relaxed);

                // Stream-drop markers are never records; they are replayed by
                // recovery, not exposed by scans (including history).
                if flags & FLAG_STREAM_DROP != 0 {
                    offset += 26 + (payload_len as u64);
                    continue;
                }

                // Tombstone frames are normally skipped; the history view keeps them.
                if flags & 0x02 != 0 && !include_tombstones {
                    offset += 26 + (payload_len as u64);
                    continue;
                }

                if offset + 26 + (payload_len as u64) > scan_end {
                    break;
                }

                // Decide stream membership from the payload prefix when possible.
                // `None` means "not yet decided" (stream name longer than the peek
                // window) and is resolved after the full payload is parsed below.
                let mut stream_decided: Option<bool> = None;
                if let Some(target) = stream_filter {
                    // Encrypted-metadata frames have ciphertext at the payload
                    // prefix, so membership can only be decided after decoding.
                    if flags & FLAG_ENCRYPTED_METADATA == 0 && payload_prefix_avail >= 2 {
                        let stream_len = u16::from_be_bytes([peek_buf[26], peek_buf[27]]) as usize;
                        if 2 + stream_len <= payload_prefix_avail {
                            stream_decided =
                                Some(&peek_buf[28..28 + stream_len] == target.as_bytes());
                        }
                    }
                    if stream_decided == Some(false) {
                        // Non-matching stream: drop before materialization and do not
                        // count it against max_scan_results.
                        offset += 26 + (payload_len as u64);
                        continue;
                    }
                }

                let seg_id = *segment_id;
                let payload_record = READ_STAGING_BUFFER.with(|buf_cell| {
                    let mut local_buf = buf_cell.borrow_mut();
                    if local_buf.len() < payload_len {
                        local_buf.resize(payload_len, 0);
                    }
                    if payload_prefix_avail >= payload_len {
                        // The whole payload was already read into the peek buffer; avoid
                        // a second positional read.
                        local_buf[..payload_len].copy_from_slice(&peek_buf[26..26 + payload_len]);
                    } else {
                        file.read_exact_at(&mut local_buf[..payload_len], offset + 26)
                            .map_err(LivenError::Io)?;
                    }
                    let target_slice = &local_buf[..payload_len];

                    let actual_crc = crc32fast::hash(target_slice);
                    if actual_crc != crc32 {
                        return Ok(None);
                    }
                    // Shredded frames are unreadable by design; skip them like
                    // recovery does instead of failing the whole scan.
                    if flags & FLAG_ENCRYPTED_PAYLOAD != 0
                        && let Some(cipher) = self.cipher.as_deref()
                    {
                        let shredded = if flags & FLAG_ENCRYPTED_METADATA != 0 {
                            cipher.key_shredded(target_slice)
                        } else {
                            parse_payload_metadata(target_slice, flags & FLAG_PAYLOAD_V2 != 0)
                                .is_ok_and(|p| cipher.key_shredded(&target_slice[p.value_offset..]))
                        };
                        if shredded {
                            return Ok(None);
                        }
                    }
                    match decode_frame_payload(
                        self.cipher.as_deref(),
                        target_slice,
                        crc32,
                        seg_id,
                        offset,
                        seq_id,
                        timestamp,
                        type_tag,
                        flags,
                    ) {
                        Ok(rec) => {
                            // For stream names longer than the peek window, decide now.
                            if let Some(target) = stream_filter {
                                if stream_decided.is_none() && rec.stream_name != target {
                                    return Ok(None);
                                }
                            }
                            if namespace_filter.is_some_and(|expected| rec.namespace != expected) {
                                return Ok(None);
                            }
                            Ok(Some(rec))
                        }
                        // Encryption failures must surface: silently skipping a
                        // frame we cannot decrypt would hide acknowledged data.
                        Err(e @ LivenError::EncryptedPayloadUnsupported { .. })
                        | Err(e @ LivenError::Encryption(_)) => Err(e),
                        // Malformed/decodable-but-invalid frames keep the historical
                        // behaviour of being skipped by scans.
                        Err(_) => Ok(None),
                    }
                })?;

                if let Some(rec) = payload_record {
                    if dedup {
                        let dedup_key = (
                            rec.namespace.clone(),
                            rec.stream_name.clone(),
                            rec.key.to_string(),
                        );
                        if let Some(&prev_idx) = latest_idx.get(&dedup_key) {
                            // Replace older version of the same key
                            records[prev_idx] = rec;
                        } else {
                            latest_idx.insert(dedup_key, records.len());
                            records.push(rec);
                        }
                    } else {
                        records.push(rec);
                    }
                }

                offset += 26 + (payload_len as u64);
            }
        }

        if scan_cancelled(cancel) {
            return Ok(Vec::new());
        }
        // Check if we hit the global scan limit
        if records.len() >= self.max_scan_results && max_records > self.max_scan_results {
            return Err(LivenError::Query(format!(
                "Scan result limit reached ({} records).\n   Refine your query with filter(), limit(), or a key-based lookup.\n   Override with max_scan_results in liven.toml.",
                self.max_scan_results
            )));
        }

        Ok(records)
    }

    /// Performs background compaction of historical files
    pub fn compact(&self) -> crate::error::Result<()> {
        if !self.bad_segments.read().unwrap().is_empty() {
            return Err(LivenError::Integrity(
                "compaction refused: one or more segments failed the background integrity scrub"
                    .to_string(),
            ));
        }
        // Lock order is maintenance → backup everywhere (see `backup_lock`). The
        // backup write lock is taken only around the unlink below, so a running
        // backup copy does not stop compaction from doing its work.
        let _maintenance = self.maintenance_lock.lock().unwrap();
        info!("Starting log compaction...");
        let active_id = self.active_segment_id.load(Ordering::SeqCst);

        // Gather all inactive segments on disk
        let mut inactive_segments = Vec::new();
        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
                && inactive_at(segment_id, active_id)
            {
                inactive_segments.push((segment_id, path));
            }
        }
        inactive_segments.sort_by_key(|(segment_id, _)| *segment_id);

        if inactive_segments.is_empty() {
            info!("No inactive segments available for compaction.");
            return Ok(());
        }

        // Identify all keys in the SkipMap that point to an inactive segment.
        // Write the output in sequence order so a compacted segment remains a
        // sequentially readable log (the reader orders frames by sequence).
        let mut active_pointers_to_rewrite = Vec::new();
        for entry in self.skipmap.iter() {
            let pointer = *entry.value();
            if inactive_at(pointer.segment_id, active_id) {
                active_pointers_to_rewrite.push((entry.key().clone(), pointer));
            }
        }
        active_pointers_to_rewrite.sort_by_key(|(_, pointer)| pointer.seq_id);

        info!(
            "Compactor will consolidate {} active records into a compacted segment.",
            active_pointers_to_rewrite.len()
        );

        // We will write compacted records into a brand new compacted segment file
        // To avoid conflicts, we use a dedicated compaction counter that lives in a reserved
        // range (starting at u64::MAX / 2) that sequence IDs will never reach during normal operation.
        let compacted_segment_id = self.compaction_counter.fetch_add(1, Ordering::SeqCst);
        if compacted_segment_id < COMPACTION_ID_BASE || compacted_segment_id == active_id {
            return Err(LivenError::Internal(format!(
                "compaction produced an invalid segment ID {compacted_segment_id} (active {active_id})"
            )));
        }
        let compacted_path = self.segment_path(compacted_segment_id);
        // Write to a non-segment temp file and publish it only after every
        // record, the V3 footer, and the file sync are complete. A crash before
        // publication leaves an ignored temp file instead of an incomplete
        // finalized segment that recovery would fail to open.
        let tmp_path = self
            .data_dir
            .join(format!("{:020}.liven.compaction-tmp", compacted_segment_id));
        let mut comp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(LivenError::Io)?;
        pl_create(&tmp_path);

        comp_file.lock_exclusive().map_err(LivenError::Io)?;
        test_crash_point("after_create");

        let use_footer = self.format_version == 2 && self.encrypt_metadata && self.cipher.is_some();
        let header_bytes = if self.format_version == 2 {
            let header = if use_footer {
                SegmentHeaderV2::versioned(
                    compacted_segment_id,
                    SEGMENT_VERSION_V3,
                    SEGMENT_FLAG_FOOTER_PLANNED,
                )
            } else {
                SegmentHeaderV2::new(compacted_segment_id)
            }
            .encode();
            comp_file.write_all(&header).map_err(LivenError::Io)?;
            pl_write(&tmp_path, 0, SEGMENT_HEADER_LEN);
            header.to_vec()
        } else {
            Vec::new()
        };
        let mut output_hash = SegmentHashState::new(
            compacted_segment_id,
            if use_footer { 3 } else { self.format_version },
            &header_bytes,
        );
        let mut offset = header_bytes.len() as u64;
        let mut output_first_seq = u64::MAX;
        let mut output_last_seq = 0u64;
        let input_ids: Vec<u64> = inactive_segments.iter().map(|(id, _)| *id).collect();

        // Copy footer tokens verbatim from the input segments. Compaction never
        // decrypts or recomputes them; only entries for copied frames are kept.
        let mut footer_entries: Vec<footer::FooterEntry> = Vec::new();
        let mut token_map: HashMap<u64, (u32, [u8; footer::TOKEN_LEN])> = HashMap::new();
        if use_footer {
            for (_, path) in &inactive_segments {
                if let Ok(file) = File::open(path)
                    && let Ok(len) = file.metadata().map(|m| m.len())
                    && let Ok(Some((parsed, _))) = read_segment_footer(&file, len)
                {
                    for entry in parsed.entries {
                        token_map.insert(entry.seq_id, (entry.key_index, entry.token));
                    }
                }
            }
        }

        // Group rewritten pointers to batch updates: (old, new) so the swap can
        // verify the entry still points at the frame we read.
        let mut new_pointers: HashMap<IndexKey, (LogPointer, LogPointer)> = HashMap::new();
        // If any live frame cannot be read or verified, abort instead of deleting
        // sources. `abort_reason` carries the actionable cause.
        let mut abort_reason: Option<String> = None;
        // Reused per-frame buffers (one pread usually covers header + payload).
        let mut peek = [0u8; 512];
        let mut frame_buf: Vec<u8> = Vec::with_capacity(512);

        for (compound_key, pointer) in active_pointers_to_rewrite {
            // Copy the frame verbatim. Compaction must not decode/re-encode: the
            // header fields (seq_id, timestamp, type_tag, flags, payload_len) and
            // the payload bytes (including an encrypted envelope) must survive
            // byte-for-byte so the AAD and key binding stay valid.
            let src = match self.get_or_load_file_handle(pointer.segment_id) {
                Ok(f) => f,
                Err(e) => {
                    warn!(
                        "Compaction cannot open segment {} for key {}: {} — aborting to avoid data loss",
                        pointer.segment_id,
                        compound_key.label(),
                        e
                    );
                    abort_reason
                        .get_or_insert_with(|| format!("a live record could not be read ({e})"));
                    continue;
                }
            };
            let src_len = match src.metadata() {
                Ok(m) => m.len(),
                Err(e) => {
                    warn!(
                        "Compaction cannot stat segment {}: {} — aborting",
                        pointer.segment_id, e
                    );
                    abort_reason
                        .get_or_insert_with(|| format!("a live record could not be read ({e})"));
                    continue;
                }
            };

            let n = match src.read_at(&mut peek, pointer.file_offset) {
                Ok(n) => n,
                Err(_) => {
                    warn!(
                        "Compaction cannot read frame for key {} at {}:{} — aborting",
                        compound_key.label(),
                        pointer.segment_id,
                        pointer.file_offset
                    );
                    abort_reason.get_or_insert_with(|| {
                        "a live record could not be read (short frame)".to_string()
                    });
                    continue;
                }
            };
            if n < 26 {
                abort_reason.get_or_insert_with(|| {
                    "a live record could not be read (truncated frame header)".to_string()
                });
                continue;
            }
            let mut header = [0u8; 26];
            header.copy_from_slice(&peek[..26]);
            let (seq_id, timestamp, _type_tag, flags, payload_len, crc32) =
                decode_frame_header(&header);
            let frame_len = 26u64 + payload_len as u64;
            if pointer.file_offset.saturating_add(frame_len) > src_len {
                warn!(
                    "Compaction cannot read frame for key {} at {}:{} (declared {} bytes) — aborting",
                    compound_key.label(),
                    pointer.segment_id,
                    pointer.file_offset,
                    frame_len
                );
                abort_reason.get_or_insert_with(|| {
                    "a live record could not be read (truncated frame payload)".to_string()
                });
                continue;
            }

            // A headerless v1 target cannot represent payload-v2 or encrypted
            // frames. Refuse rather than writing a frame the format can't encode.
            if self.format_version == 1 && flags & (FLAG_PAYLOAD_V2 | FLAG_ENCRYPTED_PAYLOAD) != 0 {
                warn!(
                    "Compaction cannot copy key {} (flags 0x{flags:02x}) into a v1 segment — aborting",
                    compound_key.label()
                );
                abort_reason.get_or_insert_with(|| {
                    format!("cannot copy a frame with flags 0x{flags:02x} into format_version = 1")
                });
                continue;
            }

            let frame_len_usize = frame_len as usize;
            frame_buf.clear();
            if n >= frame_len_usize {
                frame_buf.extend_from_slice(&peek[..frame_len_usize]);
            } else {
                frame_buf.resize(frame_len_usize, 0);
                if src
                    .read_exact_at(&mut frame_buf, pointer.file_offset)
                    .is_err()
                {
                    warn!(
                        "Compaction cannot read payload for key {} at {}:{} — aborting",
                        compound_key.label(),
                        pointer.segment_id,
                        pointer.file_offset
                    );
                    abort_reason.get_or_insert_with(|| {
                        "a live record could not be read (short payload)".to_string()
                    });
                    continue;
                }
            }
            if crc32fast::hash(&frame_buf[26..]) != crc32 {
                warn!(
                    "Compaction CRC mismatch for key {} at {}:{} — aborting to avoid copying corruption",
                    compound_key.label(),
                    pointer.segment_id,
                    pointer.file_offset
                );
                abort_reason
                    .get_or_insert_with(|| "a live record failed its CRC verification".to_string());
                continue;
            }

            let new_ptr = LogPointer {
                segment_id: compacted_segment_id,
                file_offset: offset,
                seq_id,
                timestamp,
            };
            if use_footer && let Some((key_index, token)) = token_map.get(&seq_id) {
                footer_entries.push(footer::FooterEntry {
                    seq_id,
                    key_index: *key_index,
                    token: *token,
                });
            }
            comp_file.write_all(&frame_buf).map_err(LivenError::Io)?;
            pl_write(&tmp_path, offset, offset + frame_len);
            output_hash.update_frames(&frame_buf, seq_id, seq_id, 1);
            output_first_seq = output_first_seq.min(seq_id);
            output_last_seq = output_last_seq.max(seq_id);
            new_pointers.insert(compound_key, (pointer, new_ptr));
            offset += frame_len;
        }

        test_crash_point("after_write");
        comp_file.sync_all().map_err(LivenError::Io)?;
        pl_sync(&tmp_path, offset);
        if use_footer {
            let frames_hash = output_hash.content_hash_so_far().unwrap_or([0u8; 32]);
            let parsed = footer::Footer {
                segment_id: compacted_segment_id,
                frame_count: output_hash.frame_count(),
                frames_hash,
                entries: std::mem::take(&mut footer_entries),
            };
            let bytes = parsed.encode();
            comp_file.write_all(&bytes).map_err(LivenError::Io)?;
            comp_file.sync_all().map_err(LivenError::Io)?;
            offset += bytes.len() as u64;
            pl_sync(&tmp_path, offset);
            output_hash.update_bytes(&bytes);
            test_crash_point("after_footer");
        }
        test_crash_point("after_sync_data");
        comp_file.unlock().map_err(LivenError::Io)?;
        drop(comp_file);

        if let Some(reason) = abort_reason {
            // Never publish a partial output or delete sources we may have
            // failed to copy.
            let _ = fs::remove_file(&tmp_path);
            warn!("Compaction aborted: {reason}; old segments kept");
            return Err(LivenError::Internal(format!(
                "compaction aborted: {reason}; old segments kept"
            )));
        }

        // A collision must fail loudly instead of overwriting a live segment.
        if compacted_path.exists() {
            let _ = fs::remove_file(&tmp_path);
            return Err(LivenError::Internal(format!(
                "compaction output segment {compacted_segment_id} already exists"
            )));
        }
        fs::rename(&tmp_path, &compacted_path).map_err(LivenError::Io)?;
        pl_rename(&tmp_path, &compacted_path);

        // Make the new segment's directory entry durable *before* removing the
        // sources. A crash from here on therefore leaves either the old or the new
        // copy on disk, never neither.
        sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
        test_crash_point("after_sync_dir");

        if let Some(integrity) = &self.integrity {
            if let Some(sealed) = output_hash.seal() {
                integrity.append_segment_sealed(&sealed, "compaction")?;
                test_crash_point("after_segment_sealed");
            }
            integrity.append_compacted(&input_ids, &[compacted_segment_id], "compaction")?;
        }

        // Swap pointers. The flusher holds `active_file` while applying a group
        // commit, including its index updates, so taking the same mutex here closes
        // the race with concurrent upserts and tombstones. The flag covers the
        // replace-based SkipMap updates so readers that briefly observe a missing
        // key know to wait for the swap barrier instead of treating it as deleted.
        {
            let _swap_guard = CompactionSwapGuard::enter(&self.compaction_swapping);
            let _flusher_guard = self.active_file.lock().unwrap();
            for (compound_key, (old_ptr, new_ptr)) in new_pointers {
                // Only swap if the entry still points at the exact frame we read.
                // A concurrent update or delete has moved or removed it and must win.
                let should_update = self
                    .skipmap
                    .get(&compound_key)
                    .is_some_and(|cur| *cur.value() == old_ptr);

                if should_update {
                    // Re-point the timestamp index at the compacted frame before the old
                    // segment is deleted; otherwise time-range scans would follow stale
                    // pointers into a removed file and silently drop the record.
                    let stream_prefix = compound_key.stream_prefix_of();
                    self.timestamp_adapter(&stream_prefix).on_compaction_move(
                        &compound_key,
                        &stream_prefix,
                        old_ptr,
                        new_ptr,
                    );
                    self.skipmap.insert(compound_key, new_ptr);
                }
            }
        }
        test_crash_point("after_pointer_swap");

        // Remove inactive file handles from the cache first to prevent Windows sharing violations!
        {
            let mut handles_guard = self.file_handles.write().unwrap();
            for (segment_id, _) in &inactive_segments {
                handles_guard.remove(segment_id);
            }
        }

        // Wait for any backup that is still copying (it may hold the inputs) and
        // block new backup cuts while the inputs are unlinked. A backup acquires
        // `maintenance_lock` before its read lock, so none can be waiting on
        // `maintenance_lock` while holding the read side: no deadlock.
        let _backup = self.backup_lock.write().unwrap();
        test_crash_point("compaction_after_backup_lock");

        // Now we can safely remove the old inactive segment files!
        test_crash_point("before_unlink");
        let mut removed_any = false;
        for (_, path) in inactive_segments {
            pl_unlink(&path);
            let _ = fs::remove_file(path);
            if !removed_any {
                removed_any = true;
                test_crash_point("after_first_unlink");
            }
        }
        self.remove_history_metas(&input_ids);
        {
            // Record the compacted output's metadata (no summary: built
            // lazily). This lets a v3 snapshot list it even with integrity off.
            let first_seq = (output_first_seq != u64::MAX).then_some(output_first_seq);
            let last_seq = first_seq.map(|_| output_last_seq);
            let mut map = self.history_segments.write().unwrap();
            map.insert(
                compacted_segment_id,
                SegmentHistoryMeta {
                    file_len: offset,
                    first_seq,
                    last_seq,
                    summary: None,
                    charged_bytes: 0,
                },
            );
        }
        test_crash_point("after_unlinks");
        // Best-effort: persist the unlinks. If this is lost, recovery finds both
        // copies and the sequence-id merge picks the newer frames.
        let _ = sync_data_dir(&self.data_dir);
        test_crash_point("after_final_sync");

        info!(
            "Log compaction completed successfully. Compacted Segment ID: {}, Size: {} bytes",
            compacted_segment_id, offset
        );
        drop(_maintenance);
        drop(_backup);
        if let Err(e) = self.write_snapshot() {
            warn!("post-compaction snapshot failed: {e}");
        }
        Ok(())
    }
}

/// Resets the compaction pointer-swap flag on normal exit and unwinding.
struct CompactionSwapGuard<'a>(&'a AtomicBool);

impl<'a> CompactionSwapGuard<'a> {
    fn enter(flag: &'a AtomicBool) -> Self {
        flag.store(true, Ordering::SeqCst);
        Self(flag)
    }
}

impl Drop for CompactionSwapGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Finalize the active segment: write and fsync its footer (when the segment
/// carries encrypted metadata), then append a `SegmentSealed` manifest event.
/// The caller must hold `active_file` and must create/fsync the next active
/// segment **after** this returns, so a crash never leaves an appendable window
/// in a sealed segment.
fn seal_active_segment(
    file: &mut Option<File>,
    size: &mut u64,
    path: &Path,
    active_hash: &Arc<Mutex<SegmentHashState>>,
    footer_state: &Arc<Mutex<FooterState>>,
    integrity: Option<&Integrity>,
    reason: &str,
) -> crate::error::Result<()> {
    let mut footer_guard = footer_state.lock().unwrap();
    let mut hash = active_hash.lock().unwrap();
    if footer_guard.enabled {
        let segment_id = hash.segment_id();
        let frames_hash = hash.content_hash_so_far().unwrap_or([0u8; 32]);
        let entries = std::mem::take(&mut footer_guard.entries);
        let footer = footer::Footer {
            segment_id,
            frame_count: hash.frame_count(),
            frames_hash,
            entries,
        };
        let bytes = footer.encode();
        let Some(file) = file.as_mut() else {
            return Err(LivenError::Internal(
                "no active file while sealing a footer-bearing segment".to_string(),
            ));
        };
        file.write_all(&bytes).map_err(LivenError::Io)?;
        file.sync_data().map_err(LivenError::Io)?;
        *size += bytes.len() as u64;
        pl_sync(path, *size);
        test_crash_point("rollover_after_footer");
        // Fold the footer into the manifest content hash. The footer itself
        // stores the hash of the header + frames only.
        hash.update_bytes(&bytes);
    }
    // The next segment must opt in explicitly; never inherit a stale flag.
    footer_guard.enabled = false;
    let sealed: Option<SealedSegment> = hash.seal();
    drop(hash);
    drop(footer_guard);
    if let (Some(integrity), Some(sealed)) = (integrity, sealed) {
        integrity.append_segment_sealed(&sealed, reason)?;
    }
    Ok(())
}

/// Test-only crash injection point for the compaction crash-consistency test.
/// Compiled only with the `test-hooks` feature; a matching env var aborts the
/// process without running destructors, simulating a hard crash.
#[inline]
fn test_should_fail_sync() -> bool {
    #[cfg(feature = "test-hooks")]
    {
        std::env::var_os("LIVEN_TEST_FAIL_SYNC").is_some()
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        false
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static RETENTION_TEST_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(feature = "test-hooks")]
thread_local! {
    /// `(auth_keys list_keys calls, auth_keys record get calls)` on this thread.
    static AUTH_LOOKUP_PROBE: std::cell::Cell<(u64, u64)> =
        const { std::cell::Cell::new((0, 0)) };
}

/// Reset the thread-local authentication lookup work counters (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn reset_auth_lookup_probe() {
    AUTH_LOOKUP_PROBE.with(|probe| probe.set((0, 0)));
}

/// Read the thread-local authentication lookup work counters (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn auth_lookup_probe() -> (u64, u64) {
    AUTH_LOOKUP_PROBE.with(|probe| probe.get())
}

#[inline]
fn note_auth_lookup_probe(list_keys: u64, record_gets: u64) {
    #[cfg(feature = "test-hooks")]
    {
        AUTH_LOOKUP_PROBE.with(|probe| {
            let (list_keys_total, gets_total) = probe.get();
            probe.set((list_keys_total + list_keys, gets_total + record_gets));
        });
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = (list_keys, record_gets);
    }
}

/// Test-only hook invoked before retention validates/removes an expired key.
/// Runs on the calling thread, so setting it inside the retention thread keeps
/// concurrent tests isolated.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_retention_test_hook<F>(hook: F)
where
    F: FnOnce() + 'static,
{
    RETENTION_TEST_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[inline]
fn run_retention_test_hook() {
    #[cfg(feature = "test-hooks")]
    {
        let hook = RETENTION_TEST_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static READ_TEST_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

/// Test-only hook invoked after a read path captures a pointer and before it
/// resolves the segment, so tests can run compaction in the window.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_read_test_hook<F>(hook: F)
where
    F: FnOnce() + 'static,
{
    READ_TEST_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[inline]
fn run_read_test_hook() {
    #[cfg(feature = "test-hooks")]
    {
        let hook = READ_TEST_HOOK.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(feature = "test-hooks")]
type ScanTestHook = Arc<dyn Fn(&str) + Send + Sync>;
#[cfg(feature = "test-hooks")]
static SCAN_TEST_HOOK: Mutex<Option<ScanTestHook>> = Mutex::new(None);
#[cfg(feature = "test-hooks")]
static SCAN_TEST_HOOK_SET: AtomicBool = AtomicBool::new(false);

/// Test-only hook invoked once at the start of a scan with the target stream
/// name (`"*"` for whole-database scans). Compiled only with `test-hooks`.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_scan_test_hook<F>(hook: F)
where
    F: Fn(&str) + Send + Sync + 'static,
{
    *SCAN_TEST_HOOK.lock().unwrap() = Some(Arc::new(hook));
    SCAN_TEST_HOOK_SET.store(true, Ordering::Release);
}

/// Remove the test-only scan hook.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn clear_scan_test_hook() {
    *SCAN_TEST_HOOK.lock().unwrap() = None;
    SCAN_TEST_HOOK_SET.store(false, Ordering::Release);
}

#[inline]
fn run_scan_test_hook(stream: &str) {
    #[cfg(feature = "test-hooks")]
    {
        if !SCAN_TEST_HOOK_SET.load(Ordering::Acquire) {
            return;
        }
        let hook = SCAN_TEST_HOOK.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(stream);
        }
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = stream;
    }
}

#[inline]
fn scan_cancelled(cancel: Option<&AtomicBool>) -> bool {
    cancel.is_some_and(|flag| flag.load(Ordering::Relaxed))
}

#[inline]
pub(crate) fn test_crash_point(point: &str) {
    #[cfg(feature = "test-hooks")]
    {
        if let Ok(value) = std::env::var("LIVEN_TEST_CRASH_POINT")
            && value == point
        {
            if std::env::var_os("LIVEN_POWER_LOSS").is_some() {
                crate::power_loss::materialize();
            }
            std::process::abort();
        }
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = point;
    }
}

#[inline]
fn pl_create(path: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_create(path);
    #[cfg(not(feature = "test-hooks"))]
    let _ = path;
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
fn pl_unlink(path: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_unlink(path);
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
fn pl_dir_sync(dir: &Path) {
    #[cfg(feature = "test-hooks")]
    crate::power_loss::record_dir_sync(dir);
    #[cfg(not(feature = "test-hooks"))]
    let _ = dir;
}

/// Create the data directory and, when it is new, persist its entry in the
/// parent directory before any segment can be acknowledged.
/// Build the dedicated scan pool. Never uses Rayon's global pool.
fn build_scan_pool(threads: usize) -> Option<Arc<rayon::ThreadPool>> {
    let n = if threads == 0 {
        std::thread::available_parallelism()
            .map(|v| v.get())
            .unwrap_or(2)
            .clamp(1, 8)
    } else {
        threads.max(1)
    };
    rayon::ThreadPoolBuilder::new()
        .num_threads(n)
        .thread_name(|i| format!("liven-scan-{i}"))
        .build()
        .ok()
        .map(Arc::new)
}

/// Take an exclusive lock on `<data_dir>/LOCK`. Fails if another process (or
/// another engine in this process) already has the directory open. The OS
/// releases the lock when the file is closed, including after a crash.
fn lock_data_dir(path: &Path) -> crate::error::Result<Arc<File>> {
    let lock_path = path.join("LOCK");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(LivenError::Io)?;
    // Retry briefly: a child process spawned (fork/exec) by this process at
    // the moment a previous engine closed the lock file holds the lock until
    // its exec closes inherited descriptors.
    let deadline = Instant::now() + Duration::from_secs(2);
    while file.try_lock_exclusive().is_err() {
        if Instant::now() >= deadline {
            return Err(LivenError::Config(format!(
                "data directory {} is already in use by another LIVEN process",
                path.display()
            )));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(Arc::new(file))
}

fn ensure_data_dir(path: &Path) -> crate::error::Result<()> {
    // Record every missing level so each new directory entry can be made
    // durable in its parent, not just the leaf.
    let mut missing = Vec::new();
    let mut cursor = path;
    while !cursor.exists() {
        missing.push(cursor.to_path_buf());
        match cursor.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cursor = parent,
            _ => break,
        }
    }
    fs::create_dir_all(path).map_err(LivenError::Io)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for dir in &missing {
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
        }
    }
    for dir in missing.iter().rev() {
        pl_create(dir);
        let parent = dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_data_dir(parent).map_err(LivenError::Io)?;
    }
    Ok(())
}

/// Create the empty `shred.log` journal if it does not exist yet. It is copied
/// into every backup so a restore can always reason about shred state.
fn ensure_shred_log(data_dir: &Path) -> crate::error::Result<()> {
    let path = data_dir.join(SHRED_LOG);
    if path.exists() {
        return Ok(());
    }
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .map_err(LivenError::Io)?;
    file.sync_all().map_err(LivenError::Io)?;
    pl_create(&path);
    sync_data_dir(data_dir).map_err(LivenError::Io)?;
    Ok(())
}

/// Flushes a directory entry so freshly created or removed segment files are
/// durable. No-op on platforms where directories cannot be opened as files.
pub(crate) fn sync_data_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(feature = "test-hooks")]
    if std::env::var_os("LIVEN_TEST_SKIP_DIR_SYNC").is_some() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    pl_dir_sync(dir);
    Ok(())
}

/// Why recovery stopped replaying a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TearKind {
    Header,
    Payload,
    Crc,
    Parse,
    Trailing,
}

#[derive(Debug, Clone)]
struct StrandedFrame {
    offset: u64,
    len: u64,
}

enum TearDecision {
    /// Truncate the segment at this offset. `marker` is removed only after the
    /// truncation has been fsynced (repair idempotence marker).
    Truncate {
        offset: u64,
        marker: Option<PathBuf>,
    },
    /// Leave the file untouched and stop replaying this segment (inactive
    /// segments only, matching pre-salvage behavior).
    SkipRemainder,
}

/// A tear recorded during the single replay pass and resolved after the active
/// segment is known (see `process_deferred_tears`). Keeping the tear decision
/// out of the replay loop is what lets recovery read each segment only once.
#[derive(Debug, Clone)]
struct DeferredTear {
    segment_id: u64,
    file_len: u64,
    offset: u64,
    max_seq_in_prefix: u64,
    kind: TearKind,
    declared_payload_len: u64,
    parse_error: Option<String>,
}

/// Per-stream replay cache: the stream prefix, namespace RAM counter and
/// timestamp-index adapter are looked up once per stream, not per frame.
struct StreamReplayState {
    stream_prefix: IndexKey,
    ns_ram: Arc<AtomicU64>,
    timestamp: TimestampIndexAdapter,
}

/// Snapshot metadata recovery needs after the snapshot payload itself has been
/// installed (the summaries/entries stay in `history_segments`).
struct SnapshotRecoveryInfo {
    version: u16,
    watermark: u64,
    active_id: u64,
    active_offset: u64,
    sealed: Vec<(u64, u64, u64, u64, bool)>,
}

/// Segments recovery must replay when a snapshot is loaded. Sealed segments
/// whose content is entirely at or below the snapshot watermark are omitted.
struct SnapshotReplayPlan {
    active_id: u64,
    replay: HashSet<u64>,
}

/// Result of identifying a corrupted frame's key from a footer token.
enum FooterKeyLookup {
    /// The footer token matched a live index key.
    Identified(IndexKey),
    /// The frame belongs to a shredded tenant; it will be purged, not corruption.
    Purged,
    /// The token matched no live key, so no older version can be resurrected.
    NotIndexed,
    /// No footer entry is available (v2 segment, or the frame's sequence id is
    /// unreadable).
    NoFooter,
}

/// Hard ceiling for a salvaged frame payload. A garbage header must not make
/// recovery allocate an arbitrary amount of memory while scanning.
const MAX_SALVAGE_PAYLOAD: u64 = 512 * 1024 * 1024;

const RESYNC_CHUNK: usize = 1024 * 1024;

fn is_plausible_timestamp(ts: i64, now_ms: i64) -> bool {
    // 2000-01-01 .. now + 1 day. The engine stamps writes with the wall clock.
    ts >= 946_684_800_000 && ts <= now_ms.saturating_add(86_400_000)
}

/// Cheap header checks run before any payload I/O. The header is not covered
/// by the payload CRC, so these checks plus the payload CRC and structural
/// checks are what make a resync candidate credible.
fn header_shape_plausible(header: &[u8; 26], now_ms: i64) -> Option<(u64, i64, u8, u8, u64, u32)> {
    let (seq_id, timestamp, type_tag, flags, payload_len, crc32) = decode_frame_header(header);
    let payload_len = payload_len as u64;
    // Flags that may legitimately appear on disk. 0x04 (FLAG_TRASH_MARKER) is
    // an executor-only in-memory bit and is deliberately excluded so a resync
    // never mistakes garbage for a frame.
    const WRITTEN_FLAGS: u8 = FLAG_ACTIVE
        | FLAG_TOMBSTONE
        | FLAG_STREAM_DROP
        | FLAG_ENCRYPTED_PAYLOAD
        | FLAG_ENCRYPTED_METADATA
        | FLAG_PAYLOAD_V2;
    let has_state = flags & (FLAG_ACTIVE | FLAG_TOMBSTONE);
    if seq_id == 0
        || !is_plausible_timestamp(timestamp, now_ms)
        || type_tag > 9
        || flags & !WRITTEN_FLAGS != 0
        || has_state != FLAG_ACTIVE && has_state != FLAG_TOMBSTONE
        || !(4..=MAX_SALVAGE_PAYLOAD).contains(&payload_len)
    {
        return None;
    }
    Some((seq_id, timestamp, type_tag, flags, payload_len, crc32))
}

fn plausible_header(
    header: &[u8; 26],
    offset: u64,
    file_len: u64,
    now_ms: i64,
) -> Option<(u64, i64, u8, u8, u64, u32)> {
    let (seq_id, timestamp, type_tag, flags, payload_len, crc32) =
        header_shape_plausible(header, now_ms)?;
    if offset.saturating_add(26).saturating_add(payload_len) > file_len {
        return None;
    }
    Some((seq_id, timestamp, type_tag, flags, payload_len, crc32))
}

/// Validate one complete frame: plausible header, payload CRC, and consistent
/// `stream_len` / `key_len` structure. Returns `(frame_len, seq_id)`.
fn validate_frame_at(
    file: &File,
    file_len: u64,
    offset: u64,
    now_ms: i64,
) -> crate::error::Result<Option<(u64, u64)>> {
    if offset.saturating_add(26) > file_len {
        return Ok(None);
    }
    let mut header = [0u8; 26];
    if file.read_exact_at(&mut header, offset).is_err() {
        return Ok(None);
    }
    let Some((seq_id, _ts, _tag, flags, payload_len, declared_crc)) =
        plausible_header(&header, offset, file_len, now_ms)
    else {
        return Ok(None);
    };

    if flags & FLAG_ENCRYPTED_METADATA != 0 {
        // The payload is an envelope whose metadata cannot be parsed without the
        // key. Its length and CRC still identify a valid frame boundary.
        if payload_len < (ENVELOPE_PREFIX_LEN + AEAD_TAG_LEN) as u64 {
            return Ok(None);
        }
    } else {
        // Read only the structural prefix: stream_len, stream, key_len.
        let mut len_buf = [0u8; 2];
        if file.read_exact_at(&mut len_buf, offset + 26).is_err() {
            return Ok(None);
        }
        let stream_len = u16::from_be_bytes(len_buf) as u64;
        if 4 + stream_len > payload_len {
            return Ok(None);
        }
        let mut prefix = vec![0u8; (4 + stream_len) as usize];
        if file.read_exact_at(&mut prefix, offset + 26).is_err() {
            return Ok(None);
        }
        let key_len = u16::from_be_bytes([
            prefix[(2 + stream_len) as usize],
            prefix[(3 + stream_len) as usize],
        ]) as u64;
        if 4 + stream_len + key_len > payload_len {
            return Ok(None);
        }
        let stream_bytes = &prefix[2..(2 + stream_len) as usize];
        if std::str::from_utf8(stream_bytes).is_err() {
            return Ok(None);
        }
        let mut key = vec![0u8; key_len as usize];
        if file
            .read_exact_at(&mut key, offset + 26 + 4 + stream_len)
            .is_err()
        {
            return Ok(None);
        }
        let Ok(key_str) = std::str::from_utf8(&key) else {
            return Ok(None);
        };
        if crate::storage::key::StreamKey::from_str(key_str).is_err() {
            return Ok(None);
        }
    }

    // CRC the whole payload in chunks without materializing it.
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0u8; std::cmp::min(payload_len, 64 * 1024) as usize];
    let mut read = 0u64;
    while read < payload_len {
        let n = std::cmp::min(buf.len() as u64, payload_len - read) as usize;
        if file
            .read_exact_at(&mut buf[..n], offset + 26 + read)
            .is_err()
        {
            return Ok(None);
        }
        hasher.update(&buf[..n]);
        read += n as u64;
    }
    if hasher.finalize() != declared_crc {
        return Ok(None);
    }

    Ok(Some((26 + payload_len, seq_id)))
}

/// Scan forward from `start` for a credible resync point. Two consecutive valid
/// frames are required. For normal-range segments the sequence IDs must also
/// increase past `min_seq`; compacted segments are exempt because compaction
/// rewrites records in SkipMap order, not sequence order.
fn find_resync(
    file: &File,
    file_len: u64,
    start: u64,
    now_ms: i64,
    min_seq: Option<u64>,
) -> crate::error::Result<Option<u64>> {
    if start.saturating_add(26) > file_len {
        return Ok(None);
    }

    let mut chunk_start = start;
    let first_len = std::cmp::min(RESYNC_CHUNK as u64, file_len - start) as usize;
    let mut chunk = vec![0u8; first_len];
    file.read_exact_at(&mut chunk, chunk_start)
        .map_err(LivenError::Io)?;

    let last_candidate = file_len - 26;
    let mut pos = start;
    while pos <= last_candidate {
        if pos + 26 > chunk_start + chunk.len() as u64 {
            let n = std::cmp::min(RESYNC_CHUNK as u64, file_len - pos) as usize;
            chunk.resize(n, 0);
            file.read_exact_at(&mut chunk, pos)
                .map_err(LivenError::Io)?;
            chunk_start = pos;
        }
        let idx = (pos - chunk_start) as usize;
        let mut header = [0u8; 26];
        header.copy_from_slice(&chunk[idx..idx + 26]);

        if plausible_header(&header, pos, file_len, now_ms).is_some()
            && let Some((frame_len, seq_id)) = validate_frame_at(file, file_len, pos, now_ms)?
            && min_seq.is_none_or(|min| seq_id > min)
        {
            let next = pos + frame_len;
            let next_valid = validate_frame_at(file, file_len, next, now_ms)?
                .is_some_and(|(_, next_seq)| min_seq.is_none_or(|_| next_seq > seq_id));
            // A single valid frame is credible when it is the last frame (EOF)
            // or when the bytes after it are a torn header/payload. This is the
            // 0.1.3 shape where the last stranded frame was itself torn.
            if next_valid || tail_looks_torn(file, file_len, next, now_ms)? {
                return Ok(Some(pos));
            }
        }
        pos += 1;
    }
    Ok(None)
}

/// True when `offset` is EOF or the bytes there cannot form a complete frame
/// but do look like the beginning of one (partial header or truncated payload).
fn tail_looks_torn(
    file: &File,
    file_len: u64,
    offset: u64,
    now_ms: i64,
) -> crate::error::Result<bool> {
    if offset >= file_len {
        return Ok(true);
    }
    let remaining = file_len - offset;
    if remaining < 26 {
        return Ok(true);
    }
    let mut header = [0u8; 26];
    if file.read_exact_at(&mut header, offset).is_err() {
        return Ok(false);
    }
    let Some((_seq, _ts, _tag, _flags, payload_len, _crc)) =
        header_shape_plausible(&header, now_ms)
    else {
        return Ok(false);
    };
    Ok(offset.saturating_add(26).saturating_add(payload_len) > file_len)
}

/// Collect every consecutive valid frame starting at `resync`. Returns the
/// frames and the offset immediately after the last valid one.
fn collect_stranded(
    file: &File,
    file_len: u64,
    resync: u64,
    now_ms: i64,
    min_seq: Option<u64>,
) -> crate::error::Result<(Vec<StrandedFrame>, u64)> {
    let mut frames = Vec::new();
    let mut pos = resync;
    let mut last_seq = min_seq.unwrap_or(0);
    while let Some((frame_len, seq_id)) = validate_frame_at(file, file_len, pos, now_ms)? {
        if let Some(min) = min_seq
            && seq_id <= min.max(last_seq)
        {
            break;
        }
        frames.push(StrandedFrame {
            offset: pos,
            len: frame_len,
        });
        last_seq = seq_id;
        pos += frame_len;
    }
    Ok((frames, pos))
}

/// Read the flag byte of the frame at `offset`, if a complete header exists.
fn flags_at(file: &File, file_len: u64, offset: u64) -> Option<u8> {
    if offset.saturating_add(26) > file_len {
        return None;
    }
    let mut header = [0u8; 26];
    file.read_exact_at(&mut header, offset).ok()?;
    Some(header[17])
}

/// Extract an `IndexKey` from a frame at `offset` even if the payload is torn
/// or its CRC is bad. Used only to make `RecoveryRequired` actionable.
fn extract_key_at(file: &File, file_len: u64, offset: u64) -> Option<IndexKey> {
    if offset.saturating_add(30) > file_len {
        return None;
    }
    let mut header = [0u8; 26];
    file.read_exact_at(&mut header, offset).ok()?;
    let (_seq, _ts, type_tag, _flags, payload_len, _crc) = decode_frame_header(&header);
    let payload_len = payload_len as u64;
    if type_tag > 9 || payload_len < 4 {
        return None;
    }
    let mut len_buf = [0u8; 2];
    file.read_exact_at(&mut len_buf, offset + 26).ok()?;
    let stream_len = u16::from_be_bytes(len_buf) as u64;
    if 4 + stream_len > payload_len || offset + 30 + stream_len > file_len {
        return None;
    }
    let mut prefix = vec![0u8; (4 + stream_len) as usize];
    file.read_exact_at(&mut prefix, offset + 26).ok()?;
    let stream = std::str::from_utf8(&prefix[2..(2 + stream_len) as usize]).ok()?;
    let key_len = u16::from_be_bytes([
        prefix[(2 + stream_len) as usize],
        prefix[(3 + stream_len) as usize],
    ]) as u64;
    if 4 + stream_len + key_len > payload_len || offset + 26 + 4 + stream_len + key_len > file_len {
        return None;
    }
    let mut key = vec![0u8; key_len as usize];
    file.read_exact_at(&mut key, offset + 26 + 4 + stream_len)
        .ok()?;
    let key = std::str::from_utf8(&key).ok()?;
    crate::storage::key::StreamKey::from_str(key).ok()?;
    IndexKey::new(&[], stream, key.as_bytes()).ok()
}

/// Copy `tear_offset..EOF` to `<segment>.torn-<offset>.bak` and fsync both the
/// copy and its directory before any truncation. Existing backups are rewritten
/// from the still-intact source, so a crash between backup and truncation is
/// safe and idempotent.
fn backup_torn_region(path: &Path, tear_offset: u64) -> crate::error::Result<PathBuf> {
    let meta = fs::metadata(path).map_err(LivenError::Io)?;
    let file_len = meta.len();
    if tear_offset >= file_len {
        return Err(LivenError::Storage(format!(
            "no torn region to back up in {} at offset {}",
            path.display(),
            tear_offset
        )));
    }
    let name = format!(
        "{}.torn-{}.bak",
        path.file_name()
            .map(|n| n.to_string_lossy())
            .unwrap_or_default(),
        tear_offset
    );
    let backup = path.with_file_name(name);
    let mut src = File::open(path).map_err(LivenError::Io)?;
    src.seek(SeekFrom::Start(tear_offset))
        .map_err(LivenError::Io)?;
    let mut dst = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&backup)
        .map_err(LivenError::Io)?;
    pl_create(&backup);
    std::io::copy(&mut src.take(file_len - tear_offset), &mut dst).map_err(LivenError::Io)?;
    pl_write(&backup, 0, file_len - tear_offset);
    dst.sync_all().map_err(LivenError::Io)?;
    pl_sync(&backup, file_len - tear_offset);
    if let Some(parent) = backup.parent() {
        sync_data_dir(parent).map_err(LivenError::Io)?;
    }
    Ok(backup)
}

fn salvage_marker_path(source: &Path, tear_offset: u64) -> PathBuf {
    let name = format!(
        "{}.salvage-{}",
        source
            .file_name()
            .map(|n| n.to_string_lossy())
            .unwrap_or_default(),
        tear_offset
    );
    source.with_file_name(name)
}

fn read_salvage_marker(path: &Path) -> Option<(u64, u64)> {
    let text = fs::read_to_string(path).ok()?;
    let mut parts = text.split_whitespace();
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

fn write_salvage_marker(path: &Path, target_id: u64, total_len: u64) -> crate::error::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .map_err(LivenError::Io)?;
    pl_create(path);
    writeln!(file, "{} {}", target_id, total_len).map_err(LivenError::Io)?;
    let marker_len = file.metadata().map(|m| m.len()).unwrap_or(0);
    pl_write(path, 0, marker_len);
    file.sync_all().map_err(LivenError::Io)?;
    pl_sync(path, marker_len);
    if let Some(parent) = path.parent() {
        sync_data_dir(parent).map_err(LivenError::Io)?;
    }
    Ok(())
}

/// Helper function to create IndexRamLimitExceeded errors
fn primary_charge(index_key: &IndexKey) -> u64 {
    index_key.len() as u64 + PRIMARY_INDEX_NODE_BYTES
}

/// A reservation uses the same counters as committed index bytes. Ownership
/// follows the allocation, including when the registry drops its last handle.
pub(crate) struct IndexCharge {
    global: Arc<AtomicU64>,
    ns: Arc<AtomicU64>,
    bytes: u64,
}

impl IndexCharge {
    /// Transfer part of an admitted allocation without reopening admission.
    pub(crate) fn split(&mut self, bytes: u64) -> Self {
        self.bytes = self.bytes.checked_sub(bytes).expect("pre-reserved charge");
        Self {
            global: self.global.clone(),
            ns: self.ns.clone(),
            bytes,
        }
    }

    pub(crate) fn commit(&mut self, mut extra: Self, retained: u64) {
        debug_assert!(Arc::ptr_eq(&self.ns, &extra.ns));
        let total = self
            .bytes
            .checked_add(extra.bytes)
            .expect("reserved index bytes");
        extra.bytes = total
            .checked_sub(retained)
            .expect("index growth must be reserved");
        self.bytes = retained;
    }

    pub(crate) fn shrink_to(&mut self, bytes: u64) {
        let release = self.bytes.checked_sub(bytes).expect("charge must shrink");
        self.ns.fetch_sub(release, Ordering::SeqCst);
        self.global.fetch_sub(release, Ordering::SeqCst);
        self.bytes = bytes;
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for IndexCharge {
    fn drop(&mut self) {
        self.ns.fetch_sub(self.bytes, Ordering::SeqCst);
        self.global.fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Human label for a namespace (`org/user/agent`, or `""` for default).
fn namespace_label(namespace: &[String]) -> String {
    namespace.join("/")
}

fn create_index_ram_limit_error(max_bytes: u64, current_bytes: u64) -> LivenError {
    LivenError::IndexRamLimitExceeded {
        max_bytes,
        current_bytes,
    }
}

fn get_process_memory() -> u64 {
    #[cfg(target_os = "macos")]
    {
        if let Ok(output) = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            && let Ok(stdout) = String::from_utf8(output.stdout)
            && let Ok(rss_kb) = stdout.trim().parse::<u64>()
        {
            return rss_kb * 1024;
        }
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
            let fields: Vec<&str> = statm.split_whitespace().collect();
            if let Some(rss_pages_str) = fields.get(1)
                && let Ok(rss_pages) = rss_pages_str.parse::<u64>()
            {
                return rss_pages * 4096;
            }
        }
    }

    0
}

impl StorageEngine {
    /// Returns true if the number of inactive segments or their total size exceeds thresholds.
    pub fn should_compact(&self) -> bool {
        let active_id = self
            .active_segment_id
            .load(std::sync::atomic::Ordering::SeqCst);
        let mut inactive_count = 0usize;
        let mut inactive_bytes = 0u64;

        if let Ok(entries) = std::fs::read_dir(&self.data_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file()
                    && path.extension().and_then(|s| s.to_str()) == Some("liven")
                    && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                    && let Ok(segment_id) = stem.parse::<u64>()
                    && segment_id != active_id
                {
                    inactive_count += 1;
                    if let Ok(meta) = path.metadata() {
                        inactive_bytes += meta.len();
                    }
                }
            }
        }

        inactive_count >= self.compaction_threshold_segments
            || inactive_bytes >= self.compaction_threshold_bytes
    }

    /// Gets database disk size and record metrics
    pub fn metrics(&self) -> crate::error::Result<(u64, u64, u64, usize)> {
        let mut ram_usage = get_process_memory();
        if ram_usage == 0 {
            ram_usage = self.index_ram_bytes.load(Ordering::SeqCst);
        }
        let mut total_size = 0u64;
        let mut segment_count = 0u64;

        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("liven") {
                total_size += path.metadata().map_err(LivenError::Io)?.len();
                segment_count += 1;
            }
        }

        let total_streams = self.streams_set.lock().unwrap().len();

        Ok((ram_usage, total_size, segment_count, total_streams))
    }

    /// Returns true if the flusher thread is still running (has not exited or panicked).
    pub fn is_flusher_alive(&self) -> bool {
        self.is_running.load(Ordering::Relaxed)
            && self
                .flusher_handle
                .as_ref()
                .is_some_and(|h| !h.is_finished())
    }

    /// Returns an error when entries are queued but the flusher has made no
    /// progress for longer than `timeout`. Idle engines are healthy.
    pub fn commit_queue_health(&self, timeout: std::time::Duration) -> Result<(), String> {
        let pending = self.pending_flush_entries.load(Ordering::Relaxed);
        if pending == 0 {
            return Ok(());
        }
        let now = ring_buffer::now_ms_u64();
        let last = self.last_flush_progress_ms.load(Ordering::Relaxed);
        let elapsed = now.saturating_sub(last);
        if elapsed > timeout.as_millis() as u64 {
            Err(format!(
                "commit queue has not made progress for {elapsed} ms ({pending} pending)"
            ))
        } else {
            Ok(())
        }
    }

    /// Returns the recovery report, if one was produced during startup.
    pub fn recovery_report(&self) -> Option<&RecoveryReport> {
        self.recovery_report.as_ref()
    }

    /// Scan historical records within a time range using the timestamp index.
    /// Returns records with timestamps in [start_ms, end_ms] inclusive.
    pub fn scan_by_time_range(
        &self,
        stream_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> crate::error::Result<Vec<Record>> {
        self.scan_by_time_range_ns(&[], stream_name, start_ms, end_ms)
    }

    /// Namespace-aware [`scan_by_time_range`](Self::scan_by_time_range).
    pub(crate) fn scan_by_time_range_ns(
        &self,
        namespace: &[String],
        stream_name: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> crate::error::Result<Vec<Record>> {
        let stream_prefix = IndexKey::stream_prefix(namespace, stream_name)?;
        let ts_idx = {
            let ts_idx_guard = self.timestamp_indexes.lock().unwrap();
            match ts_idx_guard.get(&stream_prefix) {
                Some(idx) => idx.clone(),
                None => return Ok(vec![]),
            }
        };
        let mut pointers = Vec::new();
        let mut after: Option<(i64, u64)> = None;
        loop {
            let chunk = {
                let _active = self.active_file.lock().unwrap();
                ts_idx.range_chunk(start_ms, end_ms, after, 4096)
            };
            let count = chunk.len();
            if count == 0 {
                break;
            }
            after = chunk.last().map(|(key, _)| *key);
            pointers.extend(chunk.into_iter().map(|(_, pointer)| pointer));
            if count < 4096 {
                break;
            }
        }
        run_read_test_hook();

        let mut records = Vec::with_capacity(pointers.len());
        use std::collections::HashMap;
        let mut seen: HashMap<IndexKey, usize> = HashMap::new();
        for ptr in pointers {
            match self.read_record_following_relocation(ptr, || {
                // Compaction keeps the (timestamp, seq_id) index key and only
                // replaces the pointer, so this resolves a relocated frame
                // without ever returning a different version.
                self.stable_timestamp_pointer(&ts_idx, ptr.timestamp, ptr.seq_id)
                    .filter(|current| current.seq_id == ptr.seq_id)
            }) {
                Ok(Some(rec)) => {
                    if rec.namespace == namespace
                        && rec.stream_name == stream_name
                        && rec.timestamp >= start_ms
                        && rec.timestamp <= end_ms
                        && rec.flags & 0x02 == 0
                    // Skip tombstones
                    {
                        // Liveness check: only accept the version the key still
                        // points at. Compaction may have relocated the frame, so
                        // compare sequence ids rather than full pointer identity.
                        let Ok(compound) =
                            IndexKey::new(&rec.namespace, &rec.stream_name, rec.key.as_bytes())
                        else {
                            continue;
                        };
                        if self
                            .stable_live_pointer(&compound)
                            .map(|current| current.seq_id)
                            != Some(ptr.seq_id)
                        {
                            continue;
                        }
                        if let Some(&prev_idx) = seen.get(&compound) {
                            records[prev_idx] = rec;
                        } else {
                            seen.insert(compound, records.len());
                            records.push(rec);
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(records)
    }
}

fn run_flusher_loop(
    rx: std::sync::mpsc::Receiver<ring_buffer::LogEntry>,
    data_dir: PathBuf,
    max_segment_size: u64,
    current_sequence_id: Arc<AtomicU64>,
    active_segment_id: Arc<AtomicU64>,
    segment_id_counter: Arc<AtomicU64>,
    active_file: Arc<Mutex<Option<File>>>,
    active_size: Arc<Mutex<u64>>,
    skipmap: Arc<SkipMap<IndexKey, LogPointer>>,
    streams: Arc<Mutex<StreamRegistry>>,
    broadcast_tx: broadcast::Sender<Record>,
    file_handles: Arc<RwLock<HashMap<u64, Arc<File>>>>,
    sync_mode: String,
    is_running: Arc<std::sync::atomic::AtomicBool>,
    failed: Arc<std::sync::atomic::AtomicBool>,
    index_ram_bytes: Arc<AtomicU64>,
    max_index_ram_bytes: u64,
    high_water_bytes: u64,
    high_water_reached: Arc<AtomicBool>,
    flush_fsyncs: Arc<AtomicU64>,
    flush_batches: Arc<AtomicU64>,
    flush_entries: Arc<AtomicU64>,
    pending_flush_entries: Arc<AtomicU64>,
    last_flush_progress_ms: Arc<AtomicU64>,
    timestamp_indexes: Arc<Mutex<HashMap<IndexKey, Arc<timestamp_index::TimestampIndex>>>>,
    auth_lookup_index: Arc<Mutex<AuthLookupIndex>>,
    history_segments: Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    derived_watermark: Arc<AtomicU64>,
    drain_window_us: u64,
    max_batch: usize,
    format_version: u8,
    active_segment_v2: Arc<AtomicBool>,
    ns_quota: Arc<AtomicU64>,
    cipher: Option<Arc<dyn Cipher>>,
    encryption_mode: EncryptionMode,
    encrypt_metadata: bool,
    integrity: Option<Arc<Integrity>>,
    active_hash: Arc<Mutex<SegmentHashState>>,
    active_footer: Arc<Mutex<FooterState>>,
    snapshot_requested: Arc<AtomicBool>,
) {
    let mut batch = Vec::with_capacity(max_batch);
    while is_running.load(Ordering::Relaxed) {
        // Wait for the first entry with a short timeout to prevent blocking indefinitely on shutdown
        let first_entry = match rx.recv_timeout(std::time::Duration::from_millis(100)) {
            Ok(entry) => entry,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };

        // Handle shutdown sentinel
        if matches!(first_entry, ring_buffer::LogEntry::Shutdown) {
            break;
        }
        batch.push(first_entry);

        // Drain everything immediately available without blocking. Flush as
        // soon as the queue is empty; `drain_window_us` is only an upper cap
        // on how long one batch may keep collecting under continuous load.
        let start_time = std::time::Instant::now();
        while batch.len() < max_batch {
            match rx.try_recv() {
                Ok(entry) => {
                    batch.push(entry);
                    if start_time.elapsed().as_micros() as u64 >= drain_window_us {
                        break;
                    }
                }
                Err(std::sync::mpsc::TryRecvError::Empty)
                | Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
            }
        }

        // Process the batch!
        let batch_len = batch.len() as u64;
        if !matches!(batch.first(), Some(ring_buffer::LogEntry::Shutdown)) {
            flush_batches.fetch_add(1, Ordering::Relaxed);
            flush_entries.fetch_add(batch_len, Ordering::Relaxed);
        }
        #[cfg(feature = "test-hooks")]
        if let Ok(ms) = std::env::var("LIVEN_TEST_FLUSH_STALL_MS")
            && let Ok(ms) = ms.parse::<u64>()
            && ms > 0
        {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
        if let Err(e) = execute_batch_append(
            &mut batch,
            &data_dir,
            max_segment_size,
            &current_sequence_id,
            &active_segment_id,
            &segment_id_counter,
            &active_file,
            &active_size,
            &skipmap,
            &streams,
            &broadcast_tx,
            &file_handles,
            &sync_mode,
            &failed,
            &index_ram_bytes,
            max_index_ram_bytes,
            high_water_bytes,
            &high_water_reached,
            &flush_fsyncs,
            &timestamp_indexes,
            &auth_lookup_index,
            &history_segments,
            &derived_watermark,
            format_version,
            &active_segment_v2,
            &ns_quota,
            cipher.as_deref(),
            encryption_mode.encrypts_writes(),
            encrypt_metadata,
            integrity.as_deref(),
            &active_hash,
            &active_footer,
            &snapshot_requested,
        ) {
            // Notify all waiting entries of the failure
            for entry in batch.drain(..) {
                let err_str = e.to_string();
                match entry {
                    ring_buffer::LogEntry::Single { response_tx, .. } => {
                        let _ =
                            response_tx.send(Err(ring_buffer::AckError::Message(err_str.clone())));
                    }
                    ring_buffer::LogEntry::TombstoneBatch { response_tx, .. } => {
                        let _ =
                            response_tx.send(Err(ring_buffer::AckError::Message(err_str.clone())));
                    }
                    ring_buffer::LogEntry::DropStream { response_tx, .. } => {
                        let _ =
                            response_tx.send(Err(ring_buffer::AckError::Message(err_str.clone())));
                    }
                    ring_buffer::LogEntry::Replace { response_tx, .. } => {
                        let _ =
                            response_tx.send(Err(ring_buffer::AckError::Message(err_str.clone())));
                    }
                    ring_buffer::LogEntry::Batch { response_tx, .. } => {
                        let _ =
                            response_tx.send(Err(ring_buffer::AckError::Message(err_str.clone())));
                    }
                    ring_buffer::LogEntry::Shutdown => {
                        // Shutdown sentinel, no response needed
                    }
                }
            }
            if failed.load(Ordering::Relaxed) {
                is_running.store(false, Ordering::Relaxed);
            }
        }
        if batch_len > 0 {
            let _ = pending_flush_entries.try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                Some(value.saturating_sub(batch_len))
            });
            last_flush_progress_ms.store(ring_buffer::now_ms_u64(), Ordering::SeqCst);
        }
        batch.clear();
    }
}

fn execute_batch_append(
    batch: &mut Vec<ring_buffer::LogEntry>,
    data_dir: &Path,
    max_segment_size: u64,
    current_sequence_id: &Arc<AtomicU64>,
    active_segment_id: &Arc<AtomicU64>,
    segment_id_counter: &Arc<AtomicU64>,
    active_file: &Arc<Mutex<Option<File>>>,
    active_size: &Arc<Mutex<u64>>,
    skipmap: &Arc<SkipMap<IndexKey, LogPointer>>,
    streams: &Mutex<StreamRegistry>,
    broadcast_tx: &broadcast::Sender<Record>,
    file_handles: &Arc<RwLock<HashMap<u64, Arc<File>>>>,
    sync_mode: &str,
    failed: &Arc<std::sync::atomic::AtomicBool>,
    index_ram_bytes: &Arc<AtomicU64>,
    max_index_ram_bytes: u64,
    high_water_bytes: u64,
    high_water_reached: &Arc<AtomicBool>,
    flush_fsyncs: &Arc<AtomicU64>,
    timestamp_indexes: &Arc<Mutex<HashMap<IndexKey, Arc<timestamp_index::TimestampIndex>>>>,
    auth_lookup_index: &Arc<Mutex<AuthLookupIndex>>,
    history_segments: &Arc<RwLock<HashMap<u64, SegmentHistoryMeta>>>,
    derived_watermark: &Arc<AtomicU64>,
    format_version: u8,
    active_segment_v2: &Arc<AtomicBool>,
    ns_quota: &Arc<AtomicU64>,
    cipher: Option<&dyn Cipher>,
    encrypt_writes: bool,
    encrypt_metadata: bool,
    integrity: Option<&Integrity>,
    active_hash: &Arc<Mutex<SegmentHashState>>,
    footer_state: &Arc<Mutex<FooterState>>,
    snapshot_requested: &Arc<AtomicBool>,
) -> crate::error::Result<()> {
    let mut active_file_guard = active_file.lock().unwrap();
    let mut active_size_guard = active_size.lock().unwrap();

    let mut current_seq = current_sequence_id.load(Ordering::SeqCst);

    // A batch must not write v1 payloads into a freshly rolled v2 segment.
    // If the active segment is still v1 and the configured format is v2, seal
    // it and roll to a v2 segment before serializing anything.
    if format_version == 2 && !active_segment_v2.load(Ordering::Relaxed) && !batch.is_empty() {
        let old_segment_id = active_segment_id.load(Ordering::SeqCst);
        let old_path = data_dir.join(format!("{:020}.liven", old_segment_id));
        if let Some(old_file) = active_file_guard.as_mut() {
            old_file.sync_all().map_err(|e| {
                failed.store(true, Ordering::SeqCst);
                LivenError::Io(e)
            })?;
        }
        pl_sync(&old_path, *active_size_guard);
        seal_active_segment(
            &mut active_file_guard,
            &mut active_size_guard,
            &old_path,
            active_hash,
            footer_state,
            integrity,
            "rollover",
        )?;
        test_crash_point("rollover_after_seal");
        if let Some(old_file) = active_file_guard.take() {
            drop(old_file);
        }

        let use_footer = format_version == 2 && encrypt_metadata && cipher.is_some();
        let new_active_id = segment_id_counter.fetch_add(1, Ordering::SeqCst);
        if new_active_id >= COMPACTION_ID_BASE {
            return Err(LivenError::Internal(
                "normal segment ID space exhausted".to_string(),
            ));
        }
        active_segment_id.store(new_active_id, Ordering::SeqCst);
        let new_path = data_dir.join(format!("{:020}.liven", new_active_id));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&new_path)
            .map_err(|e| {
                failed.store(true, Ordering::SeqCst);
                LivenError::Io(e)
            })?;
        pl_create(&new_path);
        let header = if use_footer {
            SegmentHeaderV2::versioned(
                new_active_id,
                SEGMENT_VERSION_V3,
                SEGMENT_FLAG_FOOTER_PLANNED,
            )
        } else {
            SegmentHeaderV2::new(new_active_id)
        }
        .encode();
        let mut writer = &file;
        writer.write_all(&header).map_err(|e| {
            failed.store(true, Ordering::SeqCst);
            LivenError::Io(e)
        })?;
        pl_write(&new_path, 0, SEGMENT_HEADER_LEN);
        sync_data_dir(data_dir).map_err(|e| {
            failed.store(true, Ordering::SeqCst);
            LivenError::Io(e)
        })?;
        test_crash_point("rollover_after_create");

        *active_file_guard = Some(file);
        *active_size_guard = SEGMENT_HEADER_LEN;
        *active_hash.lock().unwrap() = SegmentHashState::new(
            new_active_id,
            if use_footer { 3 } else { format_version },
            &header,
        );
        footer_state.lock().unwrap().enabled = use_footer;
        active_segment_v2.store(true, Ordering::SeqCst);
        snapshot_requested.store(true, Ordering::SeqCst);
    }
    let payload_v2 = active_segment_v2.load(Ordering::Relaxed);

    enum PendingComplete {
        Single {
            response_tx: std::sync::mpsc::SyncSender<Result<Record, ring_buffer::AckError>>,
        },
        Replace {
            response_tx: std::sync::mpsc::SyncSender<Result<Record, ring_buffer::AckError>>,
        },
        Batch {
            response_tx: std::sync::mpsc::SyncSender<Result<Vec<Record>, ring_buffer::AckError>>,
            count: usize,
        },
        DropStream {
            response_tx: std::sync::mpsc::SyncSender<Result<(), ring_buffer::AckError>>,
        },
    }

    enum PendingReply {
        Record {
            response_tx: std::sync::mpsc::SyncSender<Result<Record, ring_buffer::AckError>>,
            record: Record,
        },
        Batch {
            response_tx: std::sync::mpsc::SyncSender<Result<Vec<Record>, ring_buffer::AckError>>,
            records: Vec<Record>,
        },
        DropStream {
            response_tx: std::sync::mpsc::SyncSender<Result<(), ring_buffer::AckError>>,
        },
    }

    let batch_has_replace = batch
        .iter()
        .any(|entry| matches!(entry, ring_buffer::LogEntry::Replace { .. }));
    let mut pending_completes = Vec::with_capacity(batch.len());
    let mut batch_records_to_add = Vec::new();

    // Use the pre-allocated thread-local frame buffer to avoid heap reallocations per batch.
    let mut frame_buf = FRAME_BUFFER.with(|fb| {
        let mut buf = fb.borrow_mut();
        buf.clear();
        std::mem::take(&mut *buf)
    });

    // Authoritative index-budget check. The caller's pre-check is only a fast
    // path; this runs on the single flusher thread, so concurrent writers cannot
    // overshoot by racing a stale `index_ram_bytes` read.
    let mut projected_new_bytes = 0u64;
    let mut batch_new_keys: HashSet<IndexKey> = HashSet::new();
    let mut high_water_logged = false;
    // Per-namespace projected new bytes within this batch, keyed by counter ptr.
    let mut projected_ns_bytes: HashMap<usize, u64> = HashMap::new();
    // Projected auth-index charge deltas within this batch (signed).
    let mut projected_auth_bytes: i64 = 0;
    let mut projected_auth_ns_bytes: HashMap<usize, i64> = HashMap::new();
    let mut auth_overlay = {
        let guard = auth_lookup_index.lock().unwrap();
        AuthChargeOverlay::new(guard.charged_bytes())
    };

    SERIALIZATION_BUFFER.with(|buf_cell| {
        let mut local_buf = buf_cell.borrow_mut();
        'entries: for entry in batch.iter() {
            match entry {
                ring_buffer::LogEntry::Single {
                    namespace,
                    ns_ram,
                    stream_name,
                    key,
                    value,
                    is_tombstone,
                    response_tx,
                } => {
                    let is_auth =
                        namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM;
                    let auth_new_fields = if is_auth && !*is_tombstone {
                        AuthLookupIndex::extract_fields(value)
                    } else {
                        None
                    };
                    let auth_delta = if is_auth {
                        let guard = auth_lookup_index.lock().unwrap();
                        auth_overlay.compute_delta(&guard, key.as_str(), auth_new_fields.clone())
                    } else {
                        0
                    };
                    let new_key_index = if !*is_tombstone {
                        let index_key = IndexKey::new(namespace, stream_name, key.as_bytes())?;
                        if !skipmap.contains_key(&index_key) && !batch_new_keys.contains(&index_key)
                        {
                            Some(index_key)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let primary_new_bytes = new_key_index
                        .as_ref()
                        .map(|k| primary_charge(k) + TIMESTAMP_INDEX_NODE_BYTES)
                        .unwrap_or(0);
                    let ns_key = Arc::as_ptr(ns_ram) as usize;
                    let projected = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes
                        + primary_new_bytes as i64
                        + auth_delta;
                    let ns_projected = ns_ram.load(Ordering::SeqCst) as i64
                        + projected_ns_bytes.get(&ns_key).copied().unwrap_or(0) as i64
                        + projected_auth_ns_bytes.get(&ns_key).copied().unwrap_or(0)
                        + primary_new_bytes as i64
                        + auth_delta;
                    if new_key_index.is_some() || auth_delta > 0 {
                        if projected > max_index_ram_bytes as i64 {
                            let _ = response_tx.send(Err(ring_buffer::AckError::IndexRam {
                                max_bytes: max_index_ram_bytes,
                                current_bytes: projected.max(0) as u64,
                                key: None,
                                namespace: None,
                            }));
                            continue;
                        }
                        let ns_quota_val = ns_quota.load(Ordering::SeqCst);
                        if ns_quota_val != 0 && ns_projected > ns_quota_val as i64 {
                            let _ = response_tx.send(Err(ring_buffer::AckError::IndexRam {
                                max_bytes: ns_quota_val,
                                current_bytes: ns_projected.max(0) as u64,
                                key: None,
                                namespace: Some(namespace_label(namespace)),
                            }));
                            continue;
                        }
                    }
                    if let Some(index_key) = new_key_index {
                        projected_new_bytes += primary_new_bytes;
                        *projected_ns_bytes.entry(ns_key).or_insert(0) += primary_new_bytes;
                        batch_new_keys.insert(index_key);
                    }
                    if is_auth {
                        projected_auth_bytes += auth_delta;
                        *projected_auth_ns_bytes.entry(ns_key).or_insert(0) += auth_delta;
                        auth_overlay.commit_apply(key.as_str(), auth_new_fields, auth_delta);
                    }
                    let projected_total_i64 = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes;
                    let projected_total = projected_total_i64.max(0) as u64;
                    if projected_total_i64 >= high_water_bytes as i64
                        && !high_water_reached.swap(true, Ordering::SeqCst)
                        && !high_water_logged
                    {
                        warn!(
                            "index RAM high-water mark reached: {} of {} bytes",
                            projected_total, max_index_ram_bytes
                        );
                        high_water_logged = true;
                    }

                    let seq_id = current_seq;
                    current_seq += 1;

                    let timestamp = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .map_err(|e| LivenError::Internal(e.to_string()))?
                        .as_millis() as i64;

                    let type_tag = value.type_tag();
                    let base_flags = if *is_tombstone {
                        FLAG_TOMBSTONE
                    } else {
                        FLAG_ACTIVE
                    };
                    let flags = encode_payload_for_frame(
                        &mut local_buf,
                        namespace,
                        stream_name,
                        key.as_str(),
                        value,
                        payload_v2,
                        cipher,
                        encrypt_writes,
                        encrypt_metadata,
                        seq_id,
                        timestamp,
                        type_tag,
                        base_flags,
                    )?;
                    let payload_len = local_buf.len() as u32;
                    let crc32 = crc32fast::hash(&local_buf);

                    let start_idx = frame_buf.len() as u64;

                    frame_buf.extend_from_slice(&seq_id.to_be_bytes());
                    frame_buf.extend_from_slice(&timestamp.to_be_bytes());
                    frame_buf.push(type_tag);
                    frame_buf.push(flags);
                    frame_buf.extend_from_slice(&payload_len.to_be_bytes());
                    frame_buf.extend_from_slice(&crc32.to_be_bytes());
                    frame_buf.extend_from_slice(&local_buf);

                    let end_idx = frame_buf.len() as u64;
                    let frame_len = end_idx - start_idx;

                    let record = Record {
                        sequence_id: seq_id,
                        timestamp,
                        type_tag,
                        flags: flags & LOGICAL_FLAGS_MASK,
                        namespace: namespace.clone(),
                        stream_name: stream_name.clone(),
                        key: key.clone(),
                        value: value.clone(),
                    };

                    batch_records_to_add.push((
                        record,
                        frame_len,
                        *is_tombstone,
                        false,
                        ns_ram.clone(),
                    ));
                    pending_completes.push(PendingComplete::Single {
                        response_tx: response_tx.clone(),
                    });
                }
                ring_buffer::LogEntry::Replace {
                    namespace,
                    ns_ram,
                    stream_name,
                    key,
                    value,
                    response_tx,
                } => {
                    let is_auth =
                        namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM;
                    let auth_new_fields = if is_auth {
                        AuthLookupIndex::extract_fields(value)
                    } else {
                        None
                    };
                    let auth_delta = if is_auth {
                        let guard = auth_lookup_index.lock().unwrap();
                        auth_overlay.compute_delta(&guard, key.as_str(), auth_new_fields.clone())
                    } else {
                        0
                    };
                    let index_key = IndexKey::new(namespace, stream_name, key.as_bytes())?;
                    let new_key_index = if !skipmap.contains_key(&index_key)
                        && !batch_new_keys.contains(&index_key)
                    {
                        Some(index_key)
                    } else {
                        None
                    };
                    let primary_new_bytes = new_key_index
                        .as_ref()
                        .map(|k| primary_charge(k) + TIMESTAMP_INDEX_NODE_BYTES)
                        .unwrap_or(0);
                    let ns_key = Arc::as_ptr(ns_ram) as usize;
                    let projected = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes
                        + primary_new_bytes as i64
                        + auth_delta;
                    let ns_projected = ns_ram.load(Ordering::SeqCst) as i64
                        + projected_ns_bytes.get(&ns_key).copied().unwrap_or(0) as i64
                        + projected_auth_ns_bytes.get(&ns_key).copied().unwrap_or(0)
                        + primary_new_bytes as i64
                        + auth_delta;
                    if new_key_index.is_some() || auth_delta > 0 {
                        if projected > max_index_ram_bytes as i64 {
                            let _ = response_tx.send(Err(ring_buffer::AckError::IndexRam {
                                max_bytes: max_index_ram_bytes,
                                current_bytes: projected.max(0) as u64,
                                key: None,
                                namespace: None,
                            }));
                            continue;
                        }
                        let ns_quota_val = ns_quota.load(Ordering::SeqCst);
                        if ns_quota_val != 0 && ns_projected > ns_quota_val as i64 {
                            let _ = response_tx.send(Err(ring_buffer::AckError::IndexRam {
                                max_bytes: ns_quota_val,
                                current_bytes: ns_projected.max(0) as u64,
                                key: None,
                                namespace: Some(namespace_label(namespace)),
                            }));
                            continue;
                        }
                    }
                    if let Some(index_key) = new_key_index {
                        projected_new_bytes += primary_new_bytes;
                        *projected_ns_bytes.entry(ns_key).or_insert(0) += primary_new_bytes;
                        batch_new_keys.insert(index_key);
                    }
                    if is_auth {
                        projected_auth_bytes += auth_delta;
                        *projected_auth_ns_bytes.entry(ns_key).or_insert(0) += auth_delta;
                        auth_overlay.commit_apply(key.as_str(), auth_new_fields, auth_delta);
                    }
                    let projected_total_i64 = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes;
                    let projected_total = projected_total_i64.max(0) as u64;
                    if projected_total_i64 >= high_water_bytes as i64
                        && !high_water_reached.swap(true, Ordering::SeqCst)
                        && !high_water_logged
                    {
                        warn!(
                            "index RAM high-water mark reached: {} of {} bytes",
                            projected_total, max_index_ram_bytes
                        );
                        high_water_logged = true;
                    }

                    let seq_id = current_seq;
                    current_seq += 1;

                    let timestamp = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .map_err(|e| LivenError::Internal(e.to_string()))?
                        .as_millis() as i64;

                    let type_tag = value.type_tag();
                    let flags = encode_payload_for_frame(
                        &mut local_buf,
                        namespace,
                        stream_name,
                        key.as_str(),
                        value,
                        payload_v2,
                        cipher,
                        encrypt_writes,
                        encrypt_metadata,
                        seq_id,
                        timestamp,
                        type_tag,
                        FLAG_ACTIVE,
                    )?;
                    let payload_len = local_buf.len() as u32;
                    let crc32 = crc32fast::hash(&local_buf);

                    let start_idx = frame_buf.len() as u64;
                    frame_buf.extend_from_slice(&seq_id.to_be_bytes());
                    frame_buf.extend_from_slice(&timestamp.to_be_bytes());
                    frame_buf.push(type_tag);
                    frame_buf.push(flags);
                    frame_buf.extend_from_slice(&payload_len.to_be_bytes());
                    frame_buf.extend_from_slice(&crc32.to_be_bytes());
                    frame_buf.extend_from_slice(&local_buf);
                    let end_idx = frame_buf.len() as u64;
                    let frame_len = end_idx - start_idx;

                    let record = Record {
                        sequence_id: seq_id,
                        timestamp,
                        type_tag,
                        flags: 0x01,
                        namespace: namespace.clone(),
                        stream_name: stream_name.clone(),
                        key: key.clone(),
                        value: value.clone(),
                    };
                    batch_records_to_add.push((record, frame_len, false, true, ns_ram.clone()));
                    pending_completes.push(PendingComplete::Replace {
                        response_tx: response_tx.clone(),
                    });
                }
                ring_buffer::LogEntry::TombstoneBatch {
                    namespace,
                    ns_ram,
                    stream_name,
                    keys,
                    response_tx,
                } => {
                    let projected_total_i64 = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes;
                    let projected_total = projected_total_i64.max(0) as u64;
                    if projected_total_i64 >= high_water_bytes as i64
                        && !high_water_reached.swap(true, Ordering::SeqCst)
                        && !high_water_logged
                    {
                        warn!(
                            "index RAM high-water mark reached: {} of {} bytes",
                            projected_total, max_index_ram_bytes
                        );
                        high_water_logged = true;
                    }
                    let is_auth =
                        namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM;
                    let ns_key = Arc::as_ptr(ns_ram) as usize;
                    let mut count = 0;
                    for key in keys {
                        if is_auth {
                            let auth_delta = {
                                let guard = auth_lookup_index.lock().unwrap();
                                auth_overlay.compute_delta(&guard, key.as_str(), None)
                            };
                            projected_auth_bytes += auth_delta;
                            *projected_auth_ns_bytes.entry(ns_key).or_insert(0) += auth_delta;
                            auth_overlay.commit_apply(key.as_str(), None, auth_delta);
                        }
                        let seq_id = current_seq;
                        current_seq += 1;

                        let timestamp = SystemTime::now()
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .map_err(|e| LivenError::Internal(e.to_string()))?
                            .as_millis() as i64;

                        let type_tag = DataValue::Null.type_tag();
                        let flags = encode_payload_for_frame(
                            &mut local_buf,
                            namespace,
                            stream_name,
                            key.as_str(),
                            &DataValue::Null,
                            payload_v2,
                            cipher,
                            encrypt_writes,
                            encrypt_metadata,
                            seq_id,
                            timestamp,
                            type_tag,
                            FLAG_TOMBSTONE,
                        )?;
                        let payload_len = local_buf.len() as u32;
                        let crc32 = crc32fast::hash(&local_buf);

                        let start_idx = frame_buf.len() as u64;

                        frame_buf.extend_from_slice(&seq_id.to_be_bytes());
                        frame_buf.extend_from_slice(&timestamp.to_be_bytes());
                        frame_buf.push(type_tag);
                        frame_buf.push(flags);
                        frame_buf.extend_from_slice(&payload_len.to_be_bytes());
                        frame_buf.extend_from_slice(&crc32.to_be_bytes());
                        frame_buf.extend_from_slice(&local_buf);

                        let end_idx = frame_buf.len() as u64;
                        let frame_len = end_idx - start_idx;

                        let record = Record {
                            sequence_id: seq_id,
                            timestamp,
                            type_tag,
                            flags: flags & LOGICAL_FLAGS_MASK,
                            namespace: namespace.clone(),
                            stream_name: stream_name.clone(),
                            key: key.clone(),
                            value: DataValue::Null,
                        };

                        batch_records_to_add.push((record, frame_len, true, false, ns_ram.clone()));
                        count += 1;
                    }
                    pending_completes.push(PendingComplete::Batch {
                        response_tx: response_tx.clone(),
                        count,
                    });
                }
                ring_buffer::LogEntry::DropStream {
                    namespace,
                    ns_ram,
                    stream_name,
                    response_tx,
                } => {
                    if namespace.is_empty() && stream_name == crate::security::AUTH_SYSTEM_STREAM {
                        let auth_delta = auth_overlay.clear_delta();
                        projected_auth_bytes += auth_delta;
                        let ns_key = Arc::as_ptr(ns_ram) as usize;
                        *projected_auth_ns_bytes.entry(ns_key).or_insert(0) += auth_delta;
                    }
                    let seq_id = current_seq;
                    current_seq += 1;
                    let timestamp = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .map_err(|e| LivenError::Internal(e.to_string()))?
                        .as_millis() as i64;
                    let type_tag = DataValue::Null.type_tag();
                    let flags = encode_payload_for_frame(
                        &mut local_buf,
                        namespace,
                        stream_name,
                        "",
                        &DataValue::Null,
                        payload_v2,
                        cipher,
                        encrypt_writes,
                        encrypt_metadata,
                        seq_id,
                        timestamp,
                        type_tag,
                        FLAG_TOMBSTONE | FLAG_STREAM_DROP,
                    )?;
                    let payload_len = local_buf.len() as u32;
                    let crc32 = crc32fast::hash(&local_buf);
                    let start_idx = frame_buf.len() as u64;
                    frame_buf.extend_from_slice(&seq_id.to_be_bytes());
                    frame_buf.extend_from_slice(&timestamp.to_be_bytes());
                    frame_buf.push(type_tag);
                    frame_buf.push(flags);
                    frame_buf.extend_from_slice(&payload_len.to_be_bytes());
                    frame_buf.extend_from_slice(&crc32.to_be_bytes());
                    frame_buf.extend_from_slice(&local_buf);
                    let end_idx = frame_buf.len() as u64;
                    let frame_len = end_idx - start_idx;
                    let record = Record {
                        sequence_id: seq_id,
                        timestamp,
                        type_tag,
                        flags: flags & LOGICAL_FLAGS_MASK,
                        namespace: namespace.clone(),
                        stream_name: stream_name.clone(),
                        key: crate::storage::key::StreamKey::from_str_truncated(""),
                        value: DataValue::Null,
                    };
                    batch_records_to_add.push((record, frame_len, true, false, ns_ram.clone()));
                    pending_completes.push(PendingComplete::DropStream {
                        response_tx: response_tx.clone(),
                    });
                }
                ring_buffer::LogEntry::Batch {
                    namespace,
                    ns_ram,
                    records,
                    response_tx,
                } => {
                    // Validate the whole batch before writing any frame. If one
                    // new key does not fit, reject all of it atomically.
                    let ns_key = Arc::as_ptr(ns_ram) as usize;
                    let mut trial_overlay = auth_overlay.clone();
                    let mut batch_auth_delta = 0i64;
                    let mut first_auth_key: Option<String> = None;
                    if namespace.is_empty() {
                        let guard = auth_lookup_index.lock().unwrap();
                        for (stream_name, key, value) in records.iter() {
                            if stream_name == crate::security::AUTH_SYSTEM_STREAM {
                                let fields = AuthLookupIndex::extract_fields(value);
                                let delta = trial_overlay.compute_delta(
                                    &guard,
                                    key.as_str(),
                                    fields.clone(),
                                );
                                trial_overlay.commit_apply(key.as_str(), fields, delta);
                                batch_auth_delta += delta;
                                if first_auth_key.is_none() {
                                    let index_key =
                                        IndexKey::new(namespace, stream_name, key.as_bytes())?;
                                    first_auth_key = Some(index_key.label());
                                }
                            }
                        }
                    }
                    let projected_after_auth = projected_auth_bytes + batch_auth_delta;
                    let mut projected = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_after_auth;
                    let ns_auth_after = projected_auth_ns_bytes.get(&ns_key).copied().unwrap_or(0)
                        + batch_auth_delta;
                    let mut ns_projected = ns_ram.load(Ordering::SeqCst) as i64
                        + projected_ns_bytes.get(&ns_key).copied().unwrap_or(0) as i64
                        + ns_auth_after;
                    let ns_quota_val = ns_quota.load(Ordering::SeqCst);
                    let mut local_new: HashSet<IndexKey> = HashSet::new();
                    let mut added_live_bytes = 0u64;
                    let mut offending: Option<(String, u64, bool)> = None;
                    for (stream_name, key, _) in records.iter() {
                        let index_key = IndexKey::new(namespace, stream_name, key.as_bytes())?;
                        if skipmap.contains_key(&index_key)
                            || batch_new_keys.contains(&index_key)
                            || local_new.contains(&index_key)
                        {
                            continue;
                        }
                        let size = (primary_charge(&index_key) + TIMESTAMP_INDEX_NODE_BYTES) as i64;
                        if ns_quota_val != 0 && ns_projected + size > ns_quota_val as i64 {
                            offending = Some((
                                index_key.label(),
                                (ns_projected + size).max(0) as u64,
                                true,
                            ));
                            break;
                        }
                        if projected + size > max_index_ram_bytes as i64 {
                            offending =
                                Some((index_key.label(), (projected + size).max(0) as u64, false));
                            break;
                        }
                        projected += size;
                        ns_projected += size;
                        added_live_bytes += size as u64;
                        local_new.insert(index_key);
                    }
                    if offending.is_none() && batch_auth_delta > 0 {
                        if ns_quota_val != 0 && ns_projected > ns_quota_val as i64 {
                            let key = first_auth_key
                                .clone()
                                .unwrap_or_else(|| namespace_label(namespace));
                            offending = Some((key, ns_projected.max(0) as u64, true));
                        } else if projected > max_index_ram_bytes as i64 {
                            let key = first_auth_key
                                .clone()
                                .unwrap_or_else(|| namespace_label(namespace));
                            offending = Some((key, projected.max(0) as u64, false));
                        }
                    }
                    if let Some((key, current_bytes, ns_over)) = offending {
                        let _ = response_tx.send(Err(ring_buffer::AckError::IndexRam {
                            max_bytes: if ns_over {
                                ns_quota_val
                            } else {
                                max_index_ram_bytes
                            },
                            current_bytes,
                            key: Some(key),
                            namespace: ns_over.then(|| namespace_label(namespace)),
                        }));
                        continue 'entries;
                    }
                    projected_new_bytes += added_live_bytes;
                    let prior_ns = projected_ns_bytes.get(&ns_key).copied().unwrap_or(0);
                    projected_ns_bytes.insert(ns_key, prior_ns.saturating_add(added_live_bytes));
                    projected_auth_bytes += batch_auth_delta;
                    *projected_auth_ns_bytes.entry(ns_key).or_insert(0) += batch_auth_delta;
                    auth_overlay = trial_overlay;
                    batch_new_keys.extend(local_new);
                    let projected_total_i64 = index_ram_bytes.load(Ordering::SeqCst) as i64
                        + projected_new_bytes as i64
                        + projected_auth_bytes;
                    let projected_total = projected_total_i64.max(0) as u64;
                    if projected_total_i64 >= high_water_bytes as i64
                        && !high_water_reached.swap(true, Ordering::SeqCst)
                        && !high_water_logged
                    {
                        warn!(
                            "index RAM high-water mark reached: {} of {} bytes",
                            projected_total, max_index_ram_bytes
                        );
                        high_water_logged = true;
                    }

                    let mut count = 0;
                    for (stream_name, key, value) in records {
                        let seq_id = current_seq;
                        current_seq += 1;
                        let timestamp = SystemTime::now()
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .map_err(|e| LivenError::Internal(e.to_string()))?
                            .as_millis() as i64;
                        let type_tag = value.type_tag();
                        let flags = encode_payload_for_frame(
                            &mut local_buf,
                            namespace,
                            stream_name,
                            key.as_str(),
                            value,
                            payload_v2,
                            cipher,
                            encrypt_writes,
                            encrypt_metadata,
                            seq_id,
                            timestamp,
                            type_tag,
                            FLAG_ACTIVE,
                        )?;
                        let payload_len = local_buf.len() as u32;
                        let crc32 = crc32fast::hash(&local_buf);
                        let start_idx = frame_buf.len() as u64;
                        frame_buf.extend_from_slice(&seq_id.to_be_bytes());
                        frame_buf.extend_from_slice(&timestamp.to_be_bytes());
                        frame_buf.push(type_tag);
                        frame_buf.push(flags);
                        frame_buf.extend_from_slice(&payload_len.to_be_bytes());
                        frame_buf.extend_from_slice(&crc32.to_be_bytes());
                        frame_buf.extend_from_slice(&local_buf);
                        let end_idx = frame_buf.len() as u64;
                        let frame_len = end_idx - start_idx;
                        let record = Record {
                            sequence_id: seq_id,
                            timestamp,
                            type_tag,
                            flags: 0x01,
                            namespace: namespace.clone(),
                            stream_name: stream_name.clone(),
                            key: key.clone(),
                            value: value.clone(),
                        };
                        batch_records_to_add.push((
                            record,
                            frame_len,
                            false,
                            false,
                            ns_ram.clone(),
                        ));
                        count += 1;
                    }
                    pending_completes.push(PendingComplete::Batch {
                        response_tx: response_tx.clone(),
                        count,
                    });
                }
                ring_buffer::LogEntry::Shutdown => {
                    // Shutdown sentinel, break out of processing
                    return Ok(());
                }
            }
        }
        Ok::<(), LivenError>(())
    })?;

    let mut rolled_over = false;
    if *active_size_guard + (frame_buf.len() as u64) > max_segment_size {
        rolled_over = true;
        let old_segment_id = active_segment_id.load(Ordering::SeqCst);
        let old_path = data_dir.join(format!("{:020}.liven", old_segment_id));
        if let Some(old_file) = active_file_guard.as_mut() {
            if let Err(e) = old_file.sync_all() {
                failed.store(true, Ordering::SeqCst);
                return Err(LivenError::Io(e));
            }
        }
        pl_sync(&old_path, *active_size_guard);
        test_crash_point("rollover_after_old_sync");

        // Footer fsync -> segment_sealed -> create/fsync the new active.
        seal_active_segment(
            &mut active_file_guard,
            &mut active_size_guard,
            &old_path,
            active_hash,
            footer_state,
            integrity,
            "rollover",
        )?;
        test_crash_point("rollover_after_seal");
        if let Some(old_file) = active_file_guard.take() {
            drop(old_file);
        }

        let use_footer = format_version == 2 && encrypt_metadata && cipher.is_some();
        let new_active_id = segment_id_counter.fetch_add(1, Ordering::SeqCst);
        if new_active_id >= COMPACTION_ID_BASE {
            return Err(LivenError::Internal(
                "normal segment ID space exhausted".to_string(),
            ));
        }
        active_segment_id.store(new_active_id, Ordering::SeqCst);

        let new_path = data_dir.join(format!("{:020}.liven", new_active_id));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&new_path)
            .map_err(|e| {
                failed.store(true, Ordering::SeqCst);
                LivenError::Io(e)
            })?;
        pl_create(&new_path);
        test_crash_point("rollover_after_create");
        let mut header_bytes = Vec::new();
        if format_version == 2 {
            let header = if use_footer {
                SegmentHeaderV2::versioned(
                    new_active_id,
                    SEGMENT_VERSION_V3,
                    SEGMENT_FLAG_FOOTER_PLANNED,
                )
            } else {
                SegmentHeaderV2::new(new_active_id)
            }
            .encode();
            header_bytes.extend_from_slice(&header);
            let mut writer = &file;
            writer.write_all(&header).map_err(|e| {
                failed.store(true, Ordering::SeqCst);
                LivenError::Io(e)
            })?;
            pl_write(&new_path, 0, SEGMENT_HEADER_LEN);
        }
        // Persist the directory entry before acknowledging records written into
        // this segment; otherwise a crash can lose the file (and the writes).
        sync_data_dir(data_dir).map_err(|e| {
            failed.store(true, Ordering::SeqCst);
            LivenError::Io(e)
        })?;
        test_crash_point("rollover_after_dir_sync");

        *active_file_guard = Some(file);
        *active_size_guard = if format_version == 2 {
            SEGMENT_HEADER_LEN
        } else {
            0
        };
        *active_hash.lock().unwrap() = SegmentHashState::new(
            new_active_id,
            if use_footer { 3 } else { format_version },
            &header_bytes,
        );
        footer_state.lock().unwrap().enabled = use_footer;
        active_segment_v2.store(format_version == 2, Ordering::SeqCst);
        snapshot_requested.store(true, Ordering::SeqCst);
        info!("Rolled over to new active segment: {}", new_active_id);
    }

    let file = active_file_guard.as_mut().ok_or_else(|| {
        failed.store(true, Ordering::SeqCst);
        LivenError::Internal("No active file handle found".to_string())
    })?;
    let current_offset = *active_size_guard;
    let write_segment_id = active_segment_id.load(Ordering::SeqCst);
    let write_path = data_dir.join(format!("{:020}.liven", write_segment_id));

    file.write_all(&frame_buf).map_err(|e| {
        // A partial write leaves the file in an unknown state. Stop accepting
        // writes; recovery will truncate the torn tail on reopen.
        failed.store(true, Ordering::SeqCst);
        if e.kind() == std::io::ErrorKind::StorageFull || e.kind() == std::io::ErrorKind::WriteZero
        {
            LivenError::DiskFull
        } else {
            LivenError::Io(e)
        }
    })?;
    pl_write(
        &write_path,
        current_offset,
        current_offset + frame_buf.len() as u64,
    );
    test_crash_point("flush_after_write");
    if rolled_over {
        test_crash_point("rollover_after_write");
    }
    if batch_has_replace {
        test_crash_point("replace_after_write");
    }

    if sync_mode == "always" {
        if test_should_fail_sync() {
            failed.store(true, Ordering::SeqCst);
            return Err(LivenError::Io(std::io::Error::other(
                "injected fsync failure",
            )));
        }
        file.sync_data().map_err(|e| {
            failed.store(true, Ordering::SeqCst);
            LivenError::Io(e)
        })?;
        flush_fsyncs.fetch_add(1, Ordering::Relaxed);
    }
    pl_sync(&write_path, current_offset + frame_buf.len() as u64);
    test_crash_point("flush_after_sync");
    if rolled_over {
        test_crash_point("rollover_after_sync");
    }
    if batch_has_replace {
        test_crash_point("replace_after_sync");
    }

    let segment_id = write_segment_id;
    let batch_first_seq = batch_records_to_add
        .first()
        .map(|(record, ..)| record.sequence_id)
        .unwrap_or(0);
    let batch_last_seq = batch_records_to_add
        .last()
        .map(|(record, ..)| record.sequence_id)
        .unwrap_or(0);
    let batch_frame_count = batch_records_to_add.len() as u64;
    if batch_frame_count > 0 {
        active_hash.lock().unwrap().update_frames(
            &frame_buf,
            batch_first_seq,
            batch_last_seq,
            batch_frame_count,
        );
    }

    // Record a key-identity token for every frame (including tombstones) so the
    // footer written at seal can identify keys without decrypting metadata.
    if footer_state.lock().unwrap().enabled {
        let mut entries = Vec::with_capacity(batch_records_to_add.len());
        let mut off = current_offset;
        for (record, frame_len, ..) in &batch_records_to_add {
            let start = (off - current_offset) as usize;
            let end = start.saturating_add(*frame_len as usize);
            if end <= frame_buf.len() {
                let frame = &frame_buf[start..end];
                let flags = frame[17];
                if flags & FLAG_ENCRYPTED_METADATA != 0
                    && let Some(cipher) = cipher
                    && let Some(key_index) = cipher.key_index(&frame[26..])
                {
                    let index_key = IndexKey::new(
                        &record.namespace,
                        &record.stream_name,
                        record.key.as_bytes(),
                    )?;
                    if let Some(token) = cipher.footer_token(key_index, index_key.as_bytes()) {
                        entries.push(footer::FooterEntry {
                            seq_id: record.sequence_id,
                            key_index,
                            token,
                        });
                    }
                }
            }
            off += *frame_len;
        }
        footer_state.lock().unwrap().entries.extend(entries);
    }

    let mut offset_acc = current_offset;
    let mut summary_headroom = max_index_ram_bytes
        .saturating_sub(index_ram_bytes.load(Ordering::SeqCst))
        .saturating_sub(projected_new_bytes)
        .saturating_sub(projected_auth_bytes.max(0) as u64);
    // Publish registration changes in log order after sync, while active_file
    // still excludes snapshot cuts. Reuse the derived-index stream prefix.
    let commit_stream = |prefix: &IndexKey| {
        let mut registry = streams.lock().unwrap();
        if let Some(state) = registry.get_mut(prefix) {
            *state = Registration::Committed;
        } else {
            // Internal writes may not have gone through normal admission.
            registry.insert(prefix.clone(), Registration::Committed);
        }
    };
    let mut records_iter = batch_records_to_add.into_iter();
    let mut replies = Vec::with_capacity(pending_completes.len());

    for comp in pending_completes {
        match comp {
            PendingComplete::Single { response_tx } => {
                if let Some((record, frame_len, is_tombstone, _, ns_ram)) = records_iter.next() {
                    let index_key = IndexKey::new(
                        &record.namespace,
                        &record.stream_name,
                        record.key.as_bytes(),
                    )?;
                    let stream_prefix = index_key.stream_prefix_of();
                    commit_stream(&stream_prefix);
                    let derived = TimestampIndexAdapter::new(
                        timestamp_indexes.clone(),
                        index_ram_bytes.clone(),
                        Some(ns_ram.clone()),
                        derived_watermark.clone(),
                    );
                    let node_overhead = primary_charge(&index_key);
                    let previous = skipmap.get(&index_key).map(|e| *e.value());
                    let pointer = LogPointer {
                        segment_id,
                        file_offset: offset_acc,
                        seq_id: record.sequence_id,
                        timestamp: record.timestamp,
                    };
                    if is_tombstone {
                        if skipmap.remove(&index_key).is_some() {
                            index_ram_bytes.fetch_sub(node_overhead, Ordering::SeqCst);
                            ns_ram.fetch_sub(node_overhead, Ordering::SeqCst);
                        }
                        if let Some(prev) = previous {
                            derived.on_tombstone(&index_key, &stream_prefix, prev);
                        }
                        record_summary_frame(
                            &mut summary_headroom,
                            history_segments,
                            index_ram_bytes,
                            pointer,
                            &index_key,
                            &stream_prefix,
                        );
                    } else {
                        skipmap.insert(index_key.clone(), pointer);
                        if previous.is_none() {
                            index_ram_bytes.fetch_add(node_overhead, Ordering::SeqCst);
                            ns_ram.fetch_add(node_overhead, Ordering::SeqCst);
                        }
                        derived.on_append(&index_key, &stream_prefix, previous, pointer);
                        record_summary_frame(
                            &mut summary_headroom,
                            history_segments,
                            index_ram_bytes,
                            pointer,
                            &index_key,
                            &stream_prefix,
                        );
                    }
                    if record.namespace.is_empty()
                        && record.stream_name == crate::security::AUTH_SYSTEM_STREAM
                    {
                        let delta = auth_lookup_index.lock().unwrap().apply_record(
                            record.key.as_str(),
                            &record.value,
                            is_tombstone,
                        );
                        if delta != 0 {
                            adjust_history_charge(index_ram_bytes, delta);
                            adjust_signed_charge(&ns_ram, delta);
                        }
                    }

                    replies.push(PendingReply::Record {
                        response_tx,
                        record,
                    });
                    offset_acc += frame_len;
                }
            }
            PendingComplete::Replace { response_tx } => {
                if let Some((record, frame_len, _, _, ns_ram)) = records_iter.next() {
                    let index_key = IndexKey::new(
                        &record.namespace,
                        &record.stream_name,
                        record.key.as_bytes(),
                    )?;
                    let stream_prefix = index_key.stream_prefix_of();
                    commit_stream(&stream_prefix);
                    let derived = TimestampIndexAdapter::new(
                        timestamp_indexes.clone(),
                        index_ram_bytes.clone(),
                        Some(ns_ram.clone()),
                        derived_watermark.clone(),
                    );
                    let node_overhead = primary_charge(&index_key);

                    let previous = skipmap.get(&index_key).map(|e| *e.value());
                    let pointer = LogPointer {
                        segment_id,
                        file_offset: offset_acc,
                        seq_id: record.sequence_id,
                        timestamp: record.timestamp,
                    };
                    skipmap.insert(index_key.clone(), pointer);
                    if previous.is_none() {
                        index_ram_bytes.fetch_add(node_overhead, Ordering::SeqCst);
                        ns_ram.fetch_add(node_overhead, Ordering::SeqCst);
                    }
                    derived.on_append(&index_key, &stream_prefix, previous, pointer);
                    record_summary_frame(
                        &mut summary_headroom,
                        history_segments,
                        index_ram_bytes,
                        pointer,
                        &index_key,
                        &stream_prefix,
                    );
                    if record.namespace.is_empty()
                        && record.stream_name == crate::security::AUTH_SYSTEM_STREAM
                    {
                        let delta = auth_lookup_index.lock().unwrap().apply_record(
                            record.key.as_str(),
                            &record.value,
                            false,
                        );
                        if delta != 0 {
                            adjust_history_charge(index_ram_bytes, delta);
                            adjust_signed_charge(&ns_ram, delta);
                        }
                    }

                    replies.push(PendingReply::Record {
                        response_tx,
                        record,
                    });
                    offset_acc += frame_len;
                }
            }
            PendingComplete::Batch { response_tx, count } => {
                let mut added_records = Vec::with_capacity(count);
                for _ in 0..count {
                    if let Some((record, frame_len, is_tombstone, _, ns_ram)) = records_iter.next()
                    {
                        let index_key = IndexKey::new(
                            &record.namespace,
                            &record.stream_name,
                            record.key.as_bytes(),
                        )?;
                        let stream_prefix = index_key.stream_prefix_of();
                        commit_stream(&stream_prefix);
                        let derived = TimestampIndexAdapter::new(
                            timestamp_indexes.clone(),
                            index_ram_bytes.clone(),
                            Some(ns_ram.clone()),
                            derived_watermark.clone(),
                        );
                        let node_overhead = primary_charge(&index_key);
                        let previous = skipmap.get(&index_key).map(|e| *e.value());
                        let pointer = LogPointer {
                            segment_id,
                            file_offset: offset_acc,
                            seq_id: record.sequence_id,
                            timestamp: record.timestamp,
                        };
                        if is_tombstone {
                            if skipmap.remove(&index_key).is_some() {
                                index_ram_bytes.fetch_sub(node_overhead, Ordering::SeqCst);
                                ns_ram.fetch_sub(node_overhead, Ordering::SeqCst);
                            }
                            if let Some(prev) = previous {
                                derived.on_tombstone(&index_key, &stream_prefix, prev);
                            }
                            record_summary_frame(
                                &mut summary_headroom,
                                history_segments,
                                index_ram_bytes,
                                pointer,
                                &index_key,
                                &stream_prefix,
                            );
                        } else {
                            skipmap.insert(index_key.clone(), pointer);
                            if previous.is_none() {
                                index_ram_bytes.fetch_add(node_overhead, Ordering::SeqCst);
                                ns_ram.fetch_add(node_overhead, Ordering::SeqCst);
                            }
                            derived.on_append(&index_key, &stream_prefix, previous, pointer);
                            record_summary_frame(
                                &mut summary_headroom,
                                history_segments,
                                index_ram_bytes,
                                pointer,
                                &index_key,
                                &stream_prefix,
                            );
                        }
                        if record.namespace.is_empty()
                            && record.stream_name == crate::security::AUTH_SYSTEM_STREAM
                        {
                            let delta = auth_lookup_index.lock().unwrap().apply_record(
                                record.key.as_str(),
                                &record.value,
                                is_tombstone,
                            );
                            if delta != 0 {
                                adjust_history_charge(index_ram_bytes, delta);
                                adjust_signed_charge(&ns_ram, delta);
                            }
                        }

                        added_records.push(record);
                        offset_acc += frame_len;
                    }
                }
                replies.push(PendingReply::Batch {
                    response_tx,
                    records: added_records,
                });
            }
            PendingComplete::DropStream { response_tx } => {
                if let Some((record, frame_len, _, _, ns_ram)) = records_iter.next() {
                    let prefix = IndexKey::stream_prefix(&record.namespace, &record.stream_name)?;
                    streams.lock().unwrap().remove(&prefix);
                    if record.namespace.is_empty()
                        && record.stream_name == crate::security::AUTH_SYSTEM_STREAM
                    {
                        let delta = auth_lookup_index.lock().unwrap().clear();
                        if delta != 0 {
                            adjust_history_charge(index_ram_bytes, delta);
                            adjust_signed_charge(&ns_ram, delta);
                        }
                    }
                    offset_acc += frame_len;
                }
                replies.push(PendingReply::DropStream { response_tx });
            }
        }
    }

    *active_size_guard = offset_acc;
    {
        let mut history = history_segments.write().unwrap();
        if let Some(meta) = history.get_mut(&segment_id) {
            meta.file_len = offset_acc;
        }
    }
    // Subscribers must not see a record ahead of the durable replay watermark.
    current_sequence_id.store(current_seq, Ordering::SeqCst);
    for reply in replies {
        match reply {
            PendingReply::Record {
                response_tx,
                record,
            } => {
                let _ = broadcast_tx.send(record.clone());
                let _ = response_tx.send(Ok(record));
            }
            PendingReply::Batch {
                response_tx,
                records,
            } => {
                for record in &records {
                    let _ = broadcast_tx.send(record.clone());
                }
                let _ = response_tx.send(Ok(records));
            }
            PendingReply::DropStream { response_tx } => {
                let _ = response_tx.send(Ok(()));
            }
        }
    }

    let mut handles_guard = file_handles.write().unwrap();
    handles_guard.remove(&segment_id);

    // Return the pre-allocated frame buffer to the thread-local for reuse
    FRAME_BUFFER.with(|fb| {
        *fb.borrow_mut() = frame_buf;
    });

    test_crash_point("flush_after_ack");
    Ok(())
}

fn encode_value_into(value: &DataValue, buf: &mut Vec<u8>) {
    match value {
        DataValue::Vector(vec) => {
            let ptr = vec.as_ptr() as *const u8;
            let len = vec.len();
            // SAFETY: `vec` is a valid Vec<i8>, live for the duration of this function call.
            // Reinterpreting i8 as u8 is sound because both types have the same size (1 byte),
            // alignment (1), and bit layout. The resulting slice is immediately copied into
            // `buf` via `extend_from_slice`, so it does not outlive `vec`. If the DataValue
            // variant changes or the buffer is stored instead of copied, this safety
            // justification would need to be revisited.
            let u8_slice = unsafe { std::slice::from_raw_parts(ptr, len) };
            buf.extend_from_slice(u8_slice);
        }
        _ => {
            let _ = rmp_serde::encode::write(buf, value);
        }
    }
}

pub fn serialize_payload_into(stream_name: &str, key: &str, value: &DataValue, buf: &mut Vec<u8>) {
    serialize_metadata_into(&[], stream_name, key, false, buf);
    encode_value_into(value, buf);
}

/// Write the cleartext metadata prefix of a payload: `u16 stream | stream |
/// u16 key | key`, plus `u8 ns_count | (u16 len | component)*` when
/// `payload_v2`. The returned buffer can be used directly as the AEAD AAD.
fn serialize_metadata_into(
    namespace: &[String],
    stream_name: &str,
    key: &str,
    payload_v2: bool,
    buf: &mut Vec<u8>,
) {
    buf.clear();
    let stream_bytes = stream_name.as_bytes();
    let key_bytes = key.as_bytes();

    buf.extend_from_slice(&(stream_bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(stream_bytes);
    buf.extend_from_slice(&(key_bytes.len() as u16).to_be_bytes());
    buf.extend_from_slice(key_bytes);
    if payload_v2 {
        buf.push(namespace.len() as u8);
        for component in namespace {
            buf.extend_from_slice(&(component.len() as u16).to_be_bytes());
            buf.extend_from_slice(component.as_bytes());
        }
    }
}

/// v2 payload: `u16 stream | stream | u16 key | key | u8 ns_count |
/// (u16 len | component)* | value`.
///
/// The stream/key prefix is deliberately identical to v1 so recovery and
/// salvage structural scanners keep working unchanged; the namespace is placed
/// after the key, immediately before the value. `key_len` is `u16`, matching
/// `stream_len` and the 65535-byte hard key limit.
pub fn serialize_payload_v2_into(
    namespace: &[String],
    stream_name: &str,
    key: &str,
    value: &DataValue,
    buf: &mut Vec<u8>,
) {
    serialize_metadata_into(namespace, stream_name, key, true, buf);
    encode_value_into(value, buf);
}

/// The tenant used for DEK selection: the root namespace component. The default
/// (empty) namespace maps to the empty tenant.
fn tenant_of(namespace: &[String]) -> &str {
    namespace.first().map(String::as_str).unwrap_or("")
}

/// Benchmark-only wrapper around [`encode_payload_for_frame`]. The function is
/// on the hot write path and deliberately not public.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn bench_encode_payload_for_frame(
    namespace: &[String],
    stream_name: &str,
    key: &str,
    value: &DataValue,
    payload_v2: bool,
    cipher: Option<&dyn Cipher>,
    encrypt_writes: bool,
    encrypt_metadata: bool,
    seq_id: u64,
    timestamp: i64,
) -> crate::error::Result<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let value_type = value.type_tag();
    let flags = encode_payload_for_frame(
        &mut out,
        namespace,
        stream_name,
        key,
        value,
        payload_v2,
        cipher,
        encrypt_writes,
        encrypt_metadata,
        seq_id,
        timestamp,
        value_type,
        FLAG_ACTIVE,
    )?;
    Ok((flags, out))
}

/// Benchmark-only wrapper around [`decode_frame_payload`].
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn bench_decode_frame_payload(
    cipher: Option<&dyn Cipher>,
    payload: &[u8],
    seq_id: u64,
    timestamp: i64,
    type_tag: u8,
    flags: u8,
) -> crate::error::Result<Record> {
    let crc = crc32fast::hash(payload);
    decode_frame_payload(
        cipher, payload, crc, 0, 0, seq_id, timestamp, type_tag, flags,
    )
}

/// Encode one frame payload into `out`: cleartext metadata followed by either
/// the plaintext value bytes or an AEAD envelope. Returns the frame flags, which
/// include `0x08`/`0x10` as appropriate and must be used to build the AAD.
#[allow(clippy::too_many_arguments)]
fn encode_payload_for_frame(
    out: &mut Vec<u8>,
    namespace: &[String],
    stream_name: &str,
    key: &str,
    value: &DataValue,
    payload_v2: bool,
    cipher: Option<&dyn Cipher>,
    encrypt_writes: bool,
    encrypt_metadata: bool,
    seq_id: u64,
    timestamp: i64,
    type_tag: u8,
    base_flags: u8,
) -> crate::error::Result<u8> {
    serialize_metadata_into(namespace, stream_name, key, payload_v2, out);
    let metadata_len = out.len();

    let mut flags = base_flags;
    if payload_v2 {
        flags |= FLAG_PAYLOAD_V2;
    }

    VALUE_BUFFER.with(|value_cell| {
        let mut value_buf = value_cell.borrow_mut();
        value_buf.clear();
        encode_value_into(value, &mut value_buf);

        if encrypt_writes {
            let Some(cipher) = cipher else {
                return Err(LivenError::Encryption(
                    "encryption_mode requires a cipher".to_string(),
                ));
            };
            flags |= FLAG_ENCRYPTED_PAYLOAD;
            if encrypt_metadata {
                // Encrypt the metadata + value together; the AAD then binds only
                // the header, suite and key index.
                flags |= FLAG_ENCRYPTED_METADATA;
                out.extend_from_slice(&value_buf);
                let payload_len = (ENVELOPE_PREFIX_LEN + out.len() + AEAD_TAG_LEN) as u32;
                let aad = AadContext {
                    seq_id,
                    timestamp,
                    type_tag,
                    flags,
                    payload_len,
                    metadata: &[],
                };
                let envelope = cipher.encrypt(tenant_of(namespace), &aad, out.as_slice())?;
                out.clear();
                out.extend_from_slice(&envelope);
            } else {
                let envelope_len = ENVELOPE_PREFIX_LEN + value_buf.len() + AEAD_TAG_LEN;
                let payload_len = (metadata_len + envelope_len) as u32;
                let aad = AadContext {
                    seq_id,
                    timestamp,
                    type_tag,
                    flags,
                    payload_len,
                    metadata: out.as_slice(),
                };
                let envelope = cipher.encrypt(tenant_of(namespace), &aad, &value_buf)?;
                out.extend_from_slice(&envelope);
            }
        } else {
            out.extend_from_slice(&value_buf);
        }
        Ok(flags)
    })
}

struct ParsedPayload<'a> {
    namespace: Vec<String>,
    stream_name: &'a str,
    key: &'a str,
    /// Offset of the value (or ciphertext envelope) within the payload.
    value_offset: usize,
}

/// Parse only the cleartext metadata of a payload. Recovery uses this so it can
/// index an encrypted frame without decrypting it.
fn parse_payload_metadata<'a>(
    payload: &'a [u8],
    payload_v2: bool,
) -> crate::error::Result<ParsedPayload<'a>> {
    if payload.len() < 4 {
        return Err(LivenError::PayloadTooShort { kind: "payload" });
    }
    let stream_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    if payload.len() < 4 + stream_len {
        return Err(LivenError::PayloadTooShort {
            kind: "stream name",
        });
    }
    let stream_name = std::str::from_utf8(&payload[2..2 + stream_len])
        .map_err(|e| LivenError::Serialization(e.to_string()))?;

    let key_len_offset = 2 + stream_len;
    let key_len =
        u16::from_be_bytes([payload[key_len_offset], payload[key_len_offset + 1]]) as usize;
    if payload.len() < 4 + stream_len + key_len {
        return Err(LivenError::PayloadTooShort { kind: "key" });
    }
    let key_offset = key_len_offset + 2;
    let key = std::str::from_utf8(&payload[key_offset..key_offset + key_len])
        .map_err(|e| LivenError::Serialization(e.to_string()))?;

    let mut val_offset = key_offset + key_len;
    let namespace = if payload_v2 {
        let count = *payload.get(val_offset).ok_or(LivenError::PayloadTooShort {
            kind: "namespace count",
        })? as usize;
        if count > self::key::MAX_NAMESPACE_DEPTH {
            return Err(LivenError::Serialization(format!(
                "namespace depth {count} exceeds the maximum"
            )));
        }
        val_offset += 1;
        let mut namespace = Vec::with_capacity(count);
        for _ in 0..count {
            if payload.len() < val_offset + 2 {
                return Err(LivenError::PayloadTooShort {
                    kind: "namespace component length",
                });
            }
            let len = u16::from_be_bytes([payload[val_offset], payload[val_offset + 1]]) as usize;
            val_offset += 2;
            if payload.len() < val_offset + len {
                return Err(LivenError::PayloadTooShort {
                    kind: "namespace component",
                });
            }
            namespace.push(
                std::str::from_utf8(&payload[val_offset..val_offset + len])
                    .map_err(|e| LivenError::Serialization(e.to_string()))?
                    .to_string(),
            );
            val_offset += len;
        }
        namespace
    } else {
        Vec::new()
    };

    Ok(ParsedPayload {
        namespace,
        stream_name,
        key,
        value_offset: val_offset,
    })
}

fn decode_value_bytes(type_tag: u8, bytes: &[u8]) -> crate::error::Result<DataValue> {
    if type_tag == 8 {
        let ptr = bytes.as_ptr() as *const i8;
        let count = bytes.len();
        // SAFETY: `bytes` is a valid slice whose lifetime is bounded by the
        // caller. Reinterpreting u8 as i8 is sound because both types have the
        // same size (1 byte), alignment (1), and bit layout. The resulting slice
        // is immediately converted to an owned Vec<i8> via `.to_vec()`, which
        // copies the bytes, so the resulting DataValue does not borrow from it.
        let vec_i8 = unsafe { std::slice::from_raw_parts(ptr, count) }.to_vec();
        Ok(DataValue::Vector(vec_i8))
    } else {
        rmp_serde::from_slice(bytes).map_err(|e| LivenError::Serialization(e.to_string()))
    }
}

fn deserialize_payload_borrowed(
    payload: &[u8],
    type_tag: u8,
    payload_v2: bool,
) -> crate::error::Result<(Vec<String>, &str, &str, DataValue)> {
    let parsed = parse_payload_metadata(payload, payload_v2)?;
    let value = decode_value_bytes(type_tag, &payload[parsed.value_offset..])?;
    Ok((parsed.namespace, parsed.stream_name, parsed.key, value))
}

pub fn deserialize_payload(payload: &[u8]) -> crate::error::Result<(String, String, DataValue)> {
    // Try MsgPack first (type_tag 0x02). If that fails, try raw Vector
    // (type_tag 8). This handles fuzz tests where serialize_payload_into may
    // write a Vector as raw bytes but the caller has no header type_tag.
    if let Ok(result) = deserialize_payload_borrowed(payload, 0x02, false) {
        return Ok((result.1.to_string(), result.2.to_string(), result.3));
    }
    let result = deserialize_payload_borrowed(payload, 8, false)?;
    Ok((result.1.to_string(), result.2.to_string(), result.3))
}

pub struct FrameReader<'a> {
    pub data: &'a [u8],
}

impl<'a> FrameReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data }
    }

    pub fn as_vector_slice(&self) -> Option<&[i8]> {
        if self.data.len() < 26 {
            return None;
        }
        let type_tag = self.data[16];
        if type_tag != 8 {
            return None;
        }
        let payload_len =
            u32::from_be_bytes([self.data[18], self.data[19], self.data[20], self.data[21]])
                as usize;

        if self.data.len() < 26 + payload_len {
            return None;
        }

        let payload = &self.data[26..26 + payload_len];
        if payload.len() < 4 {
            return None;
        }

        let stream_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() < 4 + stream_len {
            return None;
        }

        let key_len_offset = 2 + stream_len;
        let key_len =
            u16::from_be_bytes([payload[key_len_offset], payload[key_len_offset + 1]]) as usize;

        let flags = self.data[17];
        let mut val_offset = key_len_offset + 2 + key_len;
        if flags & FLAG_PAYLOAD_V2 != 0 {
            let count = *payload.get(val_offset)? as usize;
            if count > self::key::MAX_NAMESPACE_DEPTH {
                return None;
            }
            val_offset += 1;
            for _ in 0..count {
                let len =
                    u16::from_be_bytes([*payload.get(val_offset)?, *payload.get(val_offset + 1)?])
                        as usize;
                val_offset += 2 + len;
                if val_offset > payload.len() {
                    return None;
                }
            }
        }
        if payload.len() < val_offset {
            return None;
        }

        let raw_bytes = &payload[val_offset..];
        let ptr = raw_bytes.as_ptr() as *const i8;
        let len = raw_bytes.len();
        // SAFETY: `raw_bytes` is a valid &[u8] slice derived from `self.data`, which is
        // borrowed for the lifetime `'a` of the FrameReader. Reinterpreting u8 as i8 is
        // sound because both types have the same size (1 byte), alignment (1), and bit
        // layout. The returned &[i8] has lifetime `'a` tied to the FrameReader's borrow,
        // so it cannot outlive the underlying data. If the type_tag check were removed or
        // the payload layout changed, this safety justification would need to be revisited.
        Some(unsafe { std::slice::from_raw_parts(ptr, len) })
    }
}

pub fn deserialize_payload_fuzz(
    payload: &[u8],
) -> crate::error::Result<(String, String, DataValue)> {
    deserialize_payload(payload)
}

impl StorageEngine {
    /// Legacy alias for [`StorageEngine::set_max_streams_per_namespace`].
    pub fn set_max_streams(&mut self, val: usize) {
        self.max_streams_per_namespace = val;
    }
    pub fn set_max_streams_per_namespace(&mut self, val: usize) {
        self.max_streams_per_namespace = val;
    }
    pub fn set_max_key_bytes(&mut self, val: usize) {
        self.max_key_bytes = val;
    }
    pub fn set_max_namespace_component_bytes(&mut self, val: usize) {
        self.max_namespace_component_bytes = val;
    }
    /// Per-namespace index RAM quota in bytes. `None` removes the per-tenant
    /// limit (the global `max_index_ram_bytes` budget still applies).
    pub fn set_namespace_index_ram_bytes(&mut self, val: Option<u64>) {
        self.namespace_index_ram_bytes = val;
        self.ns_quota.store(val.unwrap_or(0), Ordering::SeqCst);
    }
    pub fn set_max_index_ram_bytes(&mut self, val: u64) {
        self.max_index_ram_bytes = val;
    }
    pub fn set_max_fds(&mut self, val: usize) {
        self.max_fds = val;
    }

    pub fn set_max_scan_results(&mut self, val: usize) {
        self.max_scan_results = val;
    }

    pub(crate) fn max_scan_results(&self) -> usize {
        self.max_scan_results
    }

    pub fn active_handles_count(&self) -> usize {
        self.file_handles.read().unwrap().len()
    }

    /// Sets the fallback max-age for streams without an explicit policy.
    /// `0` disables retention.
    pub fn set_default_retention(&self, max_age_ms: u64) {
        self.retention.lock().unwrap().default_max_age_ms = max_age_ms;
    }

    /// Sets or clears a per-stream max-age. `None` removes the override.
    pub fn set_stream_retention(&self, stream_name: &str, max_age_ms: Option<u64>) {
        let mut policy = self.retention.lock().unwrap();
        match max_age_ms {
            Some(ms) if ms > 0 => {
                policy.streams.insert(stream_name.to_string(), ms);
            }
            _ => {
                policy.streams.remove(stream_name);
            }
        }
    }

    pub fn retention_policy(&self) -> RetentionPolicy {
        self.retention.lock().unwrap().clone()
    }

    /// Deletes inactive segments whose live records are all older than their
    /// stream's max-age. This is segment-level expiry: a segment containing any
    /// unexpired record (or a stream with retention disabled) is kept.
    pub fn enforce_retention(&self) -> crate::error::Result<RetentionReport> {
        if !self.bad_segments.read().unwrap().is_empty() {
            return Err(LivenError::Integrity(
                "retention refused: one or more segments failed the background integrity scrub"
                    .to_string(),
            ));
        }
        // Lock order is maintenance → backup everywhere (see `backup_lock`).
        let _maintenance = self.maintenance_lock.lock().unwrap();
        let policy = self.retention.lock().unwrap().clone();
        if policy.default_max_age_ms == 0 && policy.streams.is_empty() {
            return Ok(RetentionReport::default());
        }

        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let active_id = self.active_segment_id.load(Ordering::SeqCst);
        let mut segments = Vec::new();
        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
                && inactive_at(segment_id, active_id)
            {
                segments.push((segment_id, path));
            }
        }
        segments.sort_by_key(|(id, _)| *id);

        let mut report = RetentionReport::default();
        // Decide what is expired first: this reads every inactive segment and
        // needs only `maintenance_lock`, so a running backup copy does not block it.
        let mut expired = Vec::new();
        for (segment_id, path) in segments {
            report.checked_segments += 1;
            if self
                .segment_is_fully_expired(&path, now, &policy)
                .unwrap_or(false)
            {
                expired.push((segment_id, path));
            }
        }
        // Only the deletions need the backup write lock (see `compact`).
        let _backup = if expired.is_empty() {
            None
        } else {
            Some(self.backup_lock.write().unwrap())
        };

        let mut first_unlink = true;
        test_crash_point("retention_before_unlink");
        for (segment_id, path) in expired {
            if let Some(integrity) = &self.integrity {
                integrity.append_retention_deleted(
                    &[segment_id],
                    self.current_sequence_id
                        .load(Ordering::SeqCst)
                        .saturating_sub(1),
                    "retention",
                )?;
            }

            let freed_bytes = path.metadata().map(|m| m.len()).unwrap_or(0);
            let keys: Vec<(IndexKey, LogPointer)> = self
                .skipmap
                .iter()
                .filter(|entry| entry.value().segment_id == segment_id)
                .map(|entry| (entry.key().clone(), *entry.value()))
                .collect();
            for (key, expired_pointer) in keys {
                let Some(entry) = self.skipmap.get(&key) else {
                    continue;
                };
                if *entry.value() != expired_pointer {
                    continue;
                }
                run_retention_test_hook();
                // The flusher holds `active_file` while replacing pointers and
                // updating the derived timestamp index/charges. Serialize the
                // exact-entry removal with it so the primary index, timestamp
                // index, and memory accounting stay consistent.
                let ns = key.decode_stream().map(|(ns, _)| ns).unwrap_or_default();
                let ns_ram = self.namespace_counter(&ns);
                let removed = {
                    let _active = self.active_file.lock().unwrap();
                    let removed = entry.remove();
                    let mut auth_delta = 0i64;
                    if removed
                        && is_auth_stream_key(&key)
                        && let Some(bytes) = key.key_bytes()
                        && let Ok(storage_key) = std::str::from_utf8(bytes)
                    {
                        auth_delta = self
                            .auth_lookup_index
                            .lock()
                            .unwrap()
                            .remove_storage_key(storage_key);
                    }
                    if auth_delta != 0 {
                        adjust_history_charge(&self.index_ram_bytes, auth_delta);
                        adjust_signed_charge(&ns_ram, auth_delta);
                    }
                    removed
                };
                if !removed {
                    continue;
                }
                drop(entry);
                let stream_prefix = key.stream_prefix_of();
                if self.read_record(expired_pointer).is_ok() {
                    self.timestamp_adapter(&stream_prefix).on_retention_remove(
                        &key,
                        &stream_prefix,
                        expired_pointer,
                    );
                }
                let charge = primary_charge(&key);
                self.index_ram_bytes.fetch_sub(charge, Ordering::SeqCst);
                let ns = key.decode_stream().map(|(ns, _)| ns).unwrap_or_default();
                self.namespace_counter(&ns)
                    .fetch_sub(charge, Ordering::SeqCst);
                report.deleted_keys += 1;
            }

            self.file_handles.write().unwrap().remove(&segment_id);
            pl_unlink(&path);
            fs::remove_file(&path).map_err(LivenError::Io)?;
            self.remove_history_metas(&[segment_id]);
            if first_unlink {
                first_unlink = false;
                test_crash_point("retention_after_unlink");
            }
            report.deleted_segments += 1;
            report.freed_bytes += freed_bytes;
        }

        if report.deleted_segments > 0 {
            sync_data_dir(&self.data_dir).map_err(LivenError::Io)?;
            test_crash_point("retention_after_dir_sync");
            info!(
                "Retention: deleted {} segment(s), {} key(s), {} bytes",
                report.deleted_segments, report.deleted_keys, report.freed_bytes
            );
        }
        drop(_maintenance);
        drop(_backup);
        if let Err(e) = self.write_snapshot() {
            warn!("post-retention snapshot failed: {e}");
        }
        Ok(report)
    }

    /// True when every live record in the segment is older than its stream's
    /// retention policy. Conservative: unreadable/torn frames, unknown streams,
    /// invalid footers, or streams with retention disabled keep the segment.
    fn segment_is_fully_expired(
        &self,
        path: &Path,
        now_ms: i64,
        policy: &RetentionPolicy,
    ) -> crate::error::Result<bool> {
        let file = File::open(path).map_err(LivenError::Io)?;
        let segment_id = path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let (format, frame_start) = detect_segment_format(&file, segment_id)?;
        if format == SegmentFormat::V2TornHeader {
            // Never expire a segment we cannot parse; fail closed.
            return Err(LivenError::CorruptSegmentHeader { segment_id });
        }
        let file_len = file.metadata().map_err(LivenError::Io)?.len();
        let mut footer_check: Option<(u64, [u8; 32])> = None;
        let scan_end = if format == SegmentFormat::V3 {
            match read_segment_footer(&file, file_len)? {
                Some((footer, footer_start)) => {
                    if footer.segment_id != segment_id {
                        return Err(LivenError::Integrity(format!(
                            "segment {segment_id} footer names segment {}",
                            footer.segment_id
                        )));
                    }
                    if footer.entries.len() as u64 > footer.frame_count {
                        return Err(LivenError::Integrity(format!(
                            "segment {segment_id} footer has more tokens than frames"
                        )));
                    }
                    self.validate_footer_gap(&file, segment_id, footer_start, &footer)?;
                    footer_check = Some((footer.frame_count, footer.frames_hash));
                    footer_start
                }
                // An inactive V3 segment must be sealed with a footer; keep it
                // conservatively if it is not.
                None => return Ok(false),
            }
        } else {
            file_len
        };
        if frame_start > scan_end {
            return Ok(false);
        }

        let mut scanner = log_reader::SegmentLogScanner::new(
            file,
            segment_id,
            file_len,
            scan_end,
            frame_start,
            0,
            false,
            self.cipher.clone(),
        )?;
        let mut saw_frame = false;
        let mut saw_live_frame = false;
        let mut scanned_frames = 0u64;
        while let Some(frame) = scanner.next_frame()? {
            saw_frame = true;
            scanned_frames += 1;
            if frame.shredded {
                return Ok(false);
            }
            if frame.flags & (FLAG_TOMBSTONE | FLAG_STREAM_DROP) != 0 {
                // Keeping tombstone and stream-drop markers prevents an older
                // live frame in another retained segment from resurfacing after
                // a crash before the post-retention snapshot.
                return Ok(false);
            }
            let Some(parsed) = frame.parsed.as_ref() else {
                return Ok(false);
            };
            saw_live_frame = true;
            let max_age_ms = policy
                .streams
                .get(&parsed.stream_name)
                .copied()
                .unwrap_or(policy.default_max_age_ms);
            if max_age_ms == 0 {
                return Ok(false);
            }
            let cutoff = now_ms.saturating_sub(max_age_ms as i64);
            if frame.timestamp >= cutoff {
                return Ok(false);
            }
        }
        let (file, outcome) = scanner.finish();
        if outcome.tear.is_some() {
            return Ok(false);
        }
        if let Some((frame_count, frames_hash)) = footer_check {
            if scanned_frames != frame_count {
                return Err(LivenError::Integrity(format!(
                    "segment {segment_id} footer frame count {frame_count} != scanned {scanned_frames}"
                )));
            }
            let mut hasher = blake3::Hasher::new();
            let mut buf = vec![0u8; 256 * 1024];
            let mut offset = 0u64;
            while offset < scan_end {
                let n = ((scan_end - offset) as usize).min(buf.len());
                file.read_exact_at(&mut buf[..n], offset)
                    .map_err(LivenError::Io)?;
                hasher.update(&buf[..n]);
                offset += n as u64;
            }
            if hasher.finalize().as_bytes() != &frames_hash {
                return Err(LivenError::Integrity(format!(
                    "segment {segment_id} footer frames hash mismatch"
                )));
            }
        }
        // Empty segments hold no data and can always expire.
        Ok(!saw_frame || saw_live_frame)
    }
}

/// A namespace-scoped view over a [`StorageEngine`].
///
/// Created by [`StorageEngine::namespace`]. It holds the namespace path and that
/// namespace's exact index-RAM counter, so the hot write path is a single atomic
/// add with no map lookup.
pub struct NamespaceHandle<'a> {
    engine: &'a StorageEngine,
    namespace: Vec<String>,
    ram: Arc<AtomicU64>,
}

impl NamespaceHandle<'_> {
    /// The namespace path this handle operates on.
    pub fn namespace(&self) -> &[String] {
        &self.namespace
    }

    /// Exact index-RAM bytes currently charged to this namespace.
    pub fn index_ram_bytes(&self) -> u64 {
        self.ram.load(Ordering::SeqCst)
    }

    /// Insert a record (fails if the key already exists in this namespace).
    pub fn insert(
        &self,
        stream_name: &str,
        key: &str,
        value: DataValue,
    ) -> crate::error::Result<Record> {
        self.engine
            .insert_ns(&self.namespace, stream_name, key, value)
    }

    /// Insert or replace a record (last-writer-wins).
    pub fn upsert(
        &self,
        stream_name: &str,
        key: &str,
        value: DataValue,
    ) -> crate::error::Result<Record> {
        self.engine
            .replace_ns(&self.namespace, stream_name, key, value)
    }

    /// Delete a record (writes a tombstone).
    pub fn delete(&self, stream_name: &str, key: &str) -> crate::error::Result<Record> {
        self.engine
            .append_ns(&self.namespace, stream_name, key, DataValue::Null, true)
    }

    /// Point lookup.
    pub fn get(&self, stream_name: &str, key: &str) -> crate::error::Result<Option<Record>> {
        self.engine.get_ns(&self.namespace, stream_name, key)
    }

    /// Live scan of a stream in this namespace.
    pub fn scan(&self, stream_name: &str, max_records: usize) -> crate::error::Result<Vec<Record>> {
        self.engine
            .scan_live_stream_ns(&self.namespace, stream_name, max_records, None)
    }

    /// Live keys of a stream in this namespace.
    pub fn list_keys(&self, stream_name: &str) -> Vec<String> {
        self.engine.list_keys_ns(&self.namespace, stream_name)
    }

    /// True when the key is live in this namespace.
    pub fn contains_key(&self, stream_name: &str, key: &str) -> bool {
        self.engine
            .contains_key_ns(&self.namespace, stream_name, key)
    }
}

impl StorageEngine {
    pub(crate) fn data_dir_ref(&self) -> &Path {
        &self.data_dir
    }

    /// The highest sequence id applied so far (0 when the log is empty).
    pub(crate) fn last_sequence_id(&self) -> u64 {
        self.current_sequence_id
            .load(Ordering::SeqCst)
            .saturating_sub(1)
    }

    fn pin_durable_replay(
        &self,
        cancel: Option<&AtomicBool>,
    ) -> Option<std::sync::RwLockReadGuard<'_, ()>> {
        if cancel.is_none() {
            return Some(self.backup_lock.read().unwrap());
        }
        while !scan_cancelled(cancel) {
            match self.backup_lock.try_read() {
                Ok(pin) => return Some(pin),
                Err(std::sync::TryLockError::WouldBlock) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(err) => panic!("failed to acquire replay backup pin: {err}"),
            }
        }
        None
    }

    /// Replay committed durable frames with sequence strictly greater than
    /// `after_seq` through `target_seq`, in sequence order, passing each
    /// decoded record to `visit`. Used by sequence-based subscription replay.
    ///
    /// Returns a clear `Subscription` error when retention or compaction has
    /// removed a frame required to cover the requested range. Cancellation
    /// stops the replay early without reporting the unread tail as a gap.
    pub(crate) fn replay_durable_after(
        &self,
        after_seq: u64,
        target_seq: u64,
        stream_filter: Option<&str>,
        cancel: Option<&AtomicBool>,
        mut visit: impl FnMut(Record) -> crate::error::Result<()>,
    ) -> crate::error::Result<()> {
        if target_seq <= after_seq {
            return Ok(());
        }
        // Pin the input files. Compaction can rename its output before it
        // takes the write lock, but publishes its metadata under that lock.
        let Some(_backup) = self.pin_durable_replay(cancel) else {
            return Ok(());
        };
        let reader = log_reader::LogReader::open_filtered(
            &self.data_dir,
            after_seq,
            target_seq,
            self.cipher.clone(),
            cancel,
            |id| {
                id < COMPACTION_ID_BASE
                    || id <= self.max_segment_id
                    || self.history_segments.read().unwrap().contains_key(&id)
            },
        );
        if scan_cancelled(cancel) {
            return Ok(());
        }
        let Some(mut reader) = reader? else {
            return Ok(());
        };
        let mut last_seen = after_seq;
        while last_seen < target_seq {
            let step = reader.next_with_cancel(cancel);
            if scan_cancelled(cancel) {
                return Ok(());
            }
            match step? {
                log_reader::LogReadStep::Frame(frame) => {
                    last_seen = frame.seq_id;
                    if frame.shredded || frame.flags & FLAG_STREAM_DROP != 0 {
                        continue;
                    }
                    if let Some(stream) = stream_filter
                        && let Some(parsed) = frame.parsed.as_ref()
                        && (!parsed.namespace.is_empty() || parsed.stream_name != stream)
                    {
                        continue;
                    }
                    let record = decode_frame_payload(
                        self.cipher.as_deref(),
                        &frame.payload,
                        frame.crc32,
                        frame.segment_id,
                        frame.file_offset,
                        frame.seq_id,
                        frame.timestamp,
                        frame.type_tag,
                        frame.flags,
                    )?;
                    visit(record)?;
                }
                log_reader::LogReadStep::Gap(gap) => {
                    return Err(LivenError::Subscription(format!(
                        "requested subscription history after sequence {after_seq} is no longer available: retention or compaction removed required frames after sequence {} (next available sequence is {})",
                        gap.after_seq, gap.next_seq
                    )));
                }
                log_reader::LogReadStep::End => break,
            }
        }
        if last_seen < target_seq {
            return Err(LivenError::Subscription(format!(
                "requested subscription history after sequence {after_seq} through sequence {target_seq} is no longer available: retention or compaction removed required frames (history ends at sequence {last_seen})"
            )));
        }
        Ok(())
    }

    pub(crate) fn integrity_ref(&self) -> Option<&Arc<Integrity>> {
        self.integrity.as_ref()
    }

    pub(crate) fn cipher_ref(&self) -> Option<&Arc<dyn Cipher>> {
        self.cipher.as_ref()
    }

    /// Record every destroyed key in `<backup_root>/shred-ledger.log` (no-op
    /// without a backup root or cipher).
    fn sync_root_shred_ledger(&self) -> crate::error::Result<()> {
        if let (Some(root), Some(cipher)) = (&self.backup_root, self.cipher.as_deref()) {
            crate::backup::sync_shred_ledger(
                root,
                &cipher.shredded_keys(),
                self.integrity.as_deref(),
            )?;
        }
        Ok(())
    }

    /// Online backup into `<backup_root>/<name>` (the `backup("<name>")`
    /// query). `name` must be a plain directory name (letters, digits, `.`,
    /// `_`, `-`; not starting with `.`), so a caller can never choose where on
    /// disk the server writes. Refused when no backup root is configured.
    pub fn backup_named(&self, name: &str) -> crate::error::Result<crate::backup::BackupReport> {
        let Some(root) = &self.backup_root else {
            return Err(LivenError::Config(
                "online backup is disabled: set backup.root (StorageOptions::backup_root)"
                    .to_string(),
            ));
        };
        let valid = !name.is_empty()
            && name.len() <= 128
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !valid {
            return Err(LivenError::Query(format!(
                "invalid backup name {name:?}: use letters, digits, '.', '_' or '-' \
                 (not starting with '.')"
            )));
        }
        fs::create_dir_all(root).map_err(LivenError::Io)?;
        let (root_real, data_real) = (
            root.canonicalize().map_err(LivenError::Io)?,
            self.data_dir.canonicalize().map_err(LivenError::Io)?,
        );
        if root_real.starts_with(&data_real) || data_real.starts_with(&root_real) {
            return Err(LivenError::Config(format!(
                "backup root {} overlaps the data directory {}; a backup must live elsewhere",
                root.display(),
                self.data_dir.display()
            )));
        }
        self.backup_to(root.join(name), crate::backup::BackupOptions::default())
    }

    /// Write a consistent hot backup of this engine into `target`. Ordinary
    /// writes continue; the copy holds the backup read lock for its duration.
    pub fn backup_to(
        &self,
        target: impl AsRef<Path>,
        options: crate::backup::BackupOptions,
    ) -> crate::error::Result<crate::backup::BackupReport> {
        crate::backup::backup_engine(self, target.as_ref(), &options)
    }

    /// Capture a consistent cut under the brief write barrier and return it with
    /// the backup read lock, which the caller must hold for the whole copy so
    /// compaction/retention cannot unlink an enumerated segment.
    ///
    /// Lock order is maintenance → backup: `maintenance_lock` is taken first (no
    /// compaction or retention is mid-flight), then the backup read lock (never
    /// blocks: the write side is only taken by holders of `maintenance_lock`),
    /// then `active_file` so no rollover or manifest append can interleave.
    /// `maintenance_lock` is released on return; only the read lock is kept.
    pub(crate) fn backup_barrier(
        &self,
    ) -> crate::error::Result<(std::sync::RwLockReadGuard<'_, ()>, crate::backup::BackupCut)> {
        let _maintenance = self.maintenance_lock.lock().unwrap();
        let read = self.backup_lock.read().unwrap();
        let _active = self.active_file.lock().unwrap();
        let active_segment_id = self.active_segment_id.load(Ordering::SeqCst);
        let cut_seq = self
            .current_sequence_id
            .load(Ordering::SeqCst)
            .saturating_sub(1);
        let active_offset = *self.active_size.lock().unwrap();

        let mut sealed = Vec::new();
        for entry in fs::read_dir(&self.data_dir).map_err(LivenError::Io)? {
            let entry = entry.map_err(LivenError::Io)?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(segment_id) = stem.parse::<u64>()
                && segment_id != active_segment_id
            {
                let len = entry.metadata().map_err(LivenError::Io)?.len();
                sealed.push((segment_id, len));
            }
        }
        sealed.sort_by_key(|(id, _)| *id);

        let mut key_files = Vec::new();
        if let Ok(entries) = fs::read_dir(self.data_dir.join("keys")) {
            for entry in entries.filter_map(|e| e.ok()) {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !path.is_file() || name.starts_with('.') || name.ends_with(".tmp") {
                    continue;
                }
                let len = entry.metadata().map_err(LivenError::Io)?.len();
                key_files.push((name.to_string(), len));
            }
        }
        key_files.sort_by(|a, b| a.0.cmp(&b.0));

        let integrity = self.integrity.as_ref().map(|i| i.cut());
        let mut anchors = Vec::new();
        if let Some(cut) = &integrity {
            let anchors_dir = self.data_dir.join(crate::integrity::ANCHORS_DIR);
            if let Ok(entries) = fs::read_dir(&anchors_dir) {
                for entry in entries.filter_map(|e| e.ok()) {
                    let path = entry.path();
                    if path.extension().and_then(|s| s.to_str()) != Some("anchor") {
                        continue;
                    }
                    let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                        continue;
                    };
                    let Ok(seq) = stem.parse::<u64>() else {
                        continue;
                    };
                    if seq > cut.seq {
                        continue;
                    }
                    if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                        let len = entry.metadata().map_err(LivenError::Io)?.len();
                        anchors.push((name.to_string(), len));
                    }
                }
            }
            anchors.sort_by(|a, b| a.0.cmp(&b.0));
        }

        let snapshot = self.newest_snapshot_at_or_before(cut_seq);
        Ok((
            read,
            crate::backup::BackupCut {
                cut_seq,
                active_segment_id,
                active_offset,
                sealed,
                key_files,
                integrity,
                snapshot,
                anchors,
                format_version: self.format_version,
            },
        ))
    }

    fn newest_snapshot_at_or_before(&self, cut_seq: u64) -> Option<(u64, PathBuf)> {
        let dir = self.snapshots_dir();
        let entries = fs::read_dir(&dir).ok()?;
        let mut best: Option<(u64, PathBuf)> = None;
        for (watermark, path) in entries.filter_map(snapshot_candidate) {
            if watermark > cut_seq {
                continue;
            }
            if best.as_ref().is_none_or(|(w, _)| watermark > *w) {
                best = Some((watermark, path));
            }
        }
        best
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod ack_tests {
    use super::*;

    #[test]
    fn flusher_budget_rejection_is_typed() {
        let dir = tempfile::tempdir().unwrap();
        let active_path = dir.path().join(format!("{:020}.liven", 1u64));
        let active = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&active_path)
            .unwrap();

        let (response_tx, response_rx) = std::sync::mpsc::sync_channel(1);
        let mut batch = vec![ring_buffer::LogEntry::Single {
            namespace: Vec::new(),
            ns_ram: Arc::new(AtomicU64::new(0)),
            stream_name: "s".to_string(),
            key: crate::storage::key::StreamKey::from_str("k").unwrap(),
            value: DataValue::String("v".to_string()),
            is_tombstone: false,
            response_tx,
        }];

        let seq = Arc::new(AtomicU64::new(1));
        let active_id = Arc::new(AtomicU64::new(1));
        let id_counter = Arc::new(AtomicU64::new(2));
        let file = Arc::new(Mutex::new(Some(active)));
        let size = Arc::new(Mutex::new(0u64));
        let skipmap = Arc::new(SkipMap::new());
        let (broadcast_tx, _) = broadcast::channel(16);
        let handles = Arc::new(RwLock::new(HashMap::new()));
        let failed = Arc::new(AtomicBool::new(false));
        let index_ram = Arc::new(AtomicU64::new(0));
        let high_water = Arc::new(AtomicBool::new(false));
        let fsyncs = Arc::new(AtomicU64::new(0));
        let timestamp_indexes = Arc::new(Mutex::new(HashMap::new()));
        let active_v2 = Arc::new(AtomicBool::new(false));

        execute_batch_append(
            &mut batch,
            dir.path(),
            1024 * 1024,
            &seq,
            &active_id,
            &id_counter,
            &file,
            &size,
            &skipmap,
            &Mutex::new(StreamRegistry::new()),
            &broadcast_tx,
            &handles,
            "always",
            &failed,
            &index_ram,
            1,
            1,
            &high_water,
            &fsyncs,
            &timestamp_indexes,
            &Arc::new(Mutex::new(AuthLookupIndex::default())),
            &Arc::new(RwLock::new(HashMap::new())),
            &Arc::new(AtomicU64::new(0)),
            2,
            &active_v2,
            &Arc::new(AtomicU64::new(0)),
            None,
            false,
            false,
            None,
            &Arc::new(Mutex::new(SegmentHashState::empty(2))),
            &Arc::new(Mutex::new(FooterState::default())),
            &Arc::new(AtomicBool::new(false)),
        )
        .unwrap();

        match response_rx.recv().unwrap() {
            Err(ring_buffer::AckError::IndexRam { max_bytes, .. }) => {
                assert_eq!(max_bytes, 1);
            }
            other => panic!("expected typed IndexRam ack error, got {other:?}"),
        }
    }
}

impl Drop for StorageEngine {
    fn drop(&mut self) {
        // Signal shutdown to flusher thread
        self.is_running.store(false, Ordering::Relaxed);
        let _ = self.ring_buffer.send_shutdown();

        // Wait for flusher thread to complete
        if let Some(handle) = self.flusher_handle.take() {
            let _ = handle.join();
        }
        self.stop_snapshot_worker();
        if let Some(handle) = self.bootstrap_handle.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.scrub_handle.take() {
            let _ = handle.join();
        }

        // Clean up active file before snapshotting so every acknowledged frame
        // covered by the cut is durable. A failure here cannot be returned from
        // Drop, but it must not be silent: the next open recovers from the log.
        if let Ok(mut active_file_guard) = self.active_file.lock()
            && let Some(file) = active_file_guard.take()
        {
            let path = self
                .data_dir
                .join(format!("{:020}.liven", self.active_segment_id()));
            let len = file.metadata().map(|m| m.len()).unwrap_or(0);
            if let Err(e) = file.sync_all() {
                error!("final fsync on shutdown failed: {}", e);
            } else {
                pl_sync(&path, len);
            }
        }

        // Best-effort clean-shutdown snapshot: only if the committed sequence has
        // advanced past what is already on disk. A failure is logged and shutdown
        // continues; the next open falls back to replaying the log.
        if self.shutdown_snapshot_allowed {
            let current = self
                .current_sequence_id
                .load(Ordering::SeqCst)
                .saturating_sub(1);
            let last = self.last_snapshot_watermark.load(Ordering::SeqCst);
            if current > last
                && let Err(e) = self.write_snapshot()
            {
                warn!("shutdown snapshot failed: {e}");
            }
        }

        if let Some(integrity) = &self.integrity
            && let Err(e) = integrity.anchor_now()
        {
            error!("final integrity anchor on shutdown failed: {e}");
        }
    }
}

#[cfg(test)]
mod history_equivalence_tests {
    use super::*;

    fn legacy_history_stream(engine: &StorageEngine, stream: &str) -> Vec<Record> {
        let mut records = engine
            .scan_segment_frames(usize::MAX, Some(stream), None, true, false, None)
            .unwrap();
        records.sort_by_key(|r| r.sequence_id);
        records
    }

    fn summary(records: &[Record]) -> Vec<(u64, String, u8, DataValue)> {
        let mut out: Vec<_> = records
            .iter()
            .map(|r| (r.sequence_id, r.key.to_string(), r.flags, r.value.clone()))
            .collect();
        out.sort_by_key(|(seq, _, _, _)| *seq);
        out
    }

    fn assert_matches_legacy(engine: &StorageEngine, streams: &[&str]) {
        for stream in streams {
            let legacy = legacy_history_stream(engine, stream);
            let new = engine.scan_history_stream(stream, usize::MAX).unwrap();
            assert_eq!(
                summary(&new),
                summary(&legacy),
                "history mismatch for stream {stream}"
            );
            let by_key = |key: &str| {
                let mut records = engine
                    .scan_history_stream_key(stream, key, usize::MAX)
                    .unwrap();
                records.sort_by_key(|r| r.sequence_id);
                records
            };
            let legacy_key: Vec<Record> = legacy
                .iter()
                .filter(|r| r.key.as_str() == "hot")
                .cloned()
                .collect();
            assert_eq!(summary(&by_key("hot")), summary(&legacy_key));
        }
        let legacy_all = {
            let mut records = engine
                .scan_segment_frames(usize::MAX, None, None, true, false, None)
                .unwrap();
            records.sort_by_key(|r| r.sequence_id);
            records
        };
        let new_all = engine.scan_history_all(usize::MAX).unwrap();
        assert_eq!(summary(&new_all), summary(&legacy_all));
    }

    #[test]
    fn history_index_matches_legacy_across_compaction_retention_drop_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let options = || {
            StorageOptions::new(dir.path())
                .segment_size(2048)
                .max_streams(64)
                .max_index_ram_bytes(128 * 1024 * 1024)
        };
        let streams = ["alpha", "beta", "gamma"];
        {
            let engine = options().open().unwrap();
            for round in 0..20 {
                let mut batch = Vec::new();
                for stream in streams {
                    for i in 0..4 {
                        batch.push((
                            stream.to_string(),
                            format!("k{round}-{i}"),
                            DataValue::Int(round * 10 + i),
                        ));
                    }
                }
                batch.push((
                    "alpha".to_string(),
                    "hot".to_string(),
                    DataValue::Int(round),
                ));
                engine.append_batch(batch).unwrap();
                if round % 3 == 0 {
                    engine
                        .append("beta", "hot", DataValue::Int(round), false)
                        .unwrap();
                    engine.append("beta", "hot", DataValue::Null, true).unwrap();
                }
            }
            engine.append_drop_marker_ns(&[], "gamma").unwrap();
            assert_matches_legacy(&engine, &streams);

            engine.compact().unwrap();
            assert_matches_legacy(&engine, &streams);

            // Retention: roll the active segment over, age it, and enforce.
            engine
                .append_batch(vec![(
                    "alpha".to_string(),
                    "after-compact".to_string(),
                    DataValue::Int(999),
                )])
                .unwrap();
            engine.force_rollover().unwrap();
            engine
                .append_batch(vec![(
                    "alpha".to_string(),
                    "live".to_string(),
                    DataValue::Int(1000),
                )])
                .unwrap();
            std::thread::sleep(Duration::from_millis(5));
            engine.set_stream_retention("alpha", Some(1));
            engine.set_stream_retention("beta", Some(1));
            let _ = engine.enforce_retention().unwrap();
            assert_matches_legacy(&engine, &streams);
        }
        // Restart: metadata is rebuilt from the segment files.
        let engine = options().open().unwrap();
        assert_matches_legacy(&engine, &streams);
        assert_eq!(
            engine
                .scan_history_stream("gamma", usize::MAX)
                .unwrap()
                .len(),
            legacy_history_stream(&engine, "gamma").len()
        );
    }
}

#[cfg(all(test, feature = "crypto"))]
mod snapshot_encryption_plan_tests {
    use super::*;
    use crate::cipher::EncryptionMode;
    use crate::crypto::{MasterKey, MasterKeyConfig, open};

    #[test]
    fn encrypted_snapshot_plan_skips_covered_sealed_segments() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let key_path = root.path().join("master.key");
        fs::create_dir_all(&data).unwrap();
        MasterKey::generate().save(&key_path).unwrap();
        let make_options = || {
            let cipher = open(
                &data,
                &MasterKeyConfig {
                    path: Some(key_path.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
            StorageOptions::new(&data)
                .format_version(2)
                .segment_size(512)
                .max_index_ram_bytes(64 * 1024 * 1024)
                .encryption_mode(EncryptionMode::On)
                .encrypt_metadata(true)
                .cipher(Arc::new(cipher))
        };
        {
            let engine = make_options().open().unwrap();
            for i in 0..24 {
                engine
                    .append(
                        "events",
                        &format!("k{i}"),
                        DataValue::String("x".repeat(100)),
                        false,
                    )
                    .unwrap();
            }
            engine.write_snapshot().unwrap().expect("snapshot");
        }

        let engine = make_options().open().unwrap();
        let watermark = engine.loaded_snapshot_watermark().expect("snapshot load");
        let mut segments = Vec::new();
        for entry in fs::read_dir(&data).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(id) = stem.parse::<u64>()
            {
                segments.push((id, path));
            }
        }
        segments.sort_by_key(|(id, _)| *id);
        assert!(segments.len() > 1, "need sealed and active segments");
        let sealed = {
            let map = engine.history_segments.read().unwrap();
            map.iter()
                .filter_map(|(id, meta)| {
                    Some((
                        *id,
                        meta.file_len,
                        meta.first_seq?,
                        meta.last_seq?,
                        *id >= COMPACTION_ID_BASE,
                    ))
                })
                .collect()
        };
        let info = SnapshotRecoveryInfo {
            version: snapshot::SNAPSHOT_VERSION,
            watermark,
            active_id: engine.active_segment_id(),
            active_offset: 0,
            sealed,
        };
        let plan = engine
            .snapshot_replay_plan(&segments, &info)
            .expect("replay plan");
        assert_eq!(plan.active_id, segments.last().unwrap().0);
        let skipped: Vec<u64> = segments
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| !plan.replay.contains(id))
            .collect();
        assert!(
            !skipped.is_empty(),
            "covered sealed segments must be skipped"
        );
        assert!(
            skipped.iter().all(|id| *id != plan.active_id),
            "replay plan must replay the active segment"
        );
        assert_eq!(plan.replay.len(), 1);
    }
}

#[cfg(test)]
mod snapshot_v3_tests {
    thread_local! {
        pub(super) static SUMMARY_SCAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }
    use super::*;
    use crate::integrity::IntegrityOptions;
    use tempfile::tempdir;

    fn options(dir: &Path, segment_size: u64) -> StorageOptions {
        StorageOptions::new(dir)
            .segment_size(segment_size)
            .max_index_ram_bytes(256 * 1024 * 1024)
            .snapshot_interval_secs(0)
    }

    fn write_keys(engine: &StorageEngine, n: usize, value_len: usize) {
        for i in 0..n {
            engine
                .append(
                    "s",
                    &format!("k{i:04}"),
                    DataValue::String("x".repeat(value_len)),
                    false,
                )
                .unwrap();
        }
    }

    fn segment_list(dir: &Path) -> Vec<(u64, PathBuf)> {
        let mut list = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(id) = stem.parse::<u64>()
            {
                list.push((id, path));
            }
        }
        list.sort_by_key(|(id, _)| *id);
        list
    }

    #[test]
    fn history_build_allows_tail_writes_and_concurrent_full_scan() {
        let dir = tempdir().unwrap();
        let open = || {
            options(dir.path(), 1 << 20)
                .shutdown_snapshot(false)
                .open()
                .unwrap()
        };
        open().append("s", "k", DataValue::Int(1), false).unwrap();
        let e = Arc::new(open());
        let id = e.active_segment_id();
        let other = e.clone();
        SUMMARY_SCAN.set(Some(Box::new(move || {
            assert!(other.active_file.try_lock().is_ok());
            assert!(other.history_build.try_lock().is_err());
            std::thread::spawn(move || {
                other.append("s", "k", DataValue::Int(2), false).unwrap();
                other
                    .append_batch(vec![("s".into(), "k".into(), DataValue::Int(3))])
                    .unwrap();
                other.replace("s", "k", DataValue::Int(4)).unwrap();
                other.append_tombstone_batch("s", &["k".into()]).unwrap();
                other.append_drop_marker_ns(&[], "s").unwrap();
                other.append("s", "k", DataValue::Int(6), false).unwrap();
                other
                    .append_ns(&["other".into()], "s", "k", DataValue::Int(7), false)
                    .unwrap();
                other.append("tail", "x", DataValue::Int(8), false).unwrap();
                assert_eq!(
                    other
                        .scan_history_stream_key_ns(&[], "s", "k", 10)
                        .unwrap()
                        .len(),
                    6
                );
                assert!(
                    other.history_segments.read().unwrap()[&id]
                        .summary
                        .is_none()
                );
            })
            .join()
            .unwrap();
        })));
        // A prefix-only filter would incorrectly prune this tail-only stream.
        assert_eq!(e.scan_history_stream("tail", 10).unwrap().len(), 1);
        assert!(e.history_segments.read().unwrap()[&id].summary.is_none());
        let before = e.index_usage().used_bytes;
        let records = e.scan_history_stream_key_ns(&[], "s", "k", 10).unwrap();
        assert_eq!(
            records.iter().map(|r| r.sequence_id).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5, 7]
        );
        assert_eq!(
            e.scan_history_stream_key_ns(&["other".into()], "s", "k", 10)
                .unwrap()
                .len(),
            1
        );
        let charge = e.history_segments.read().unwrap()[&id].charged_bytes;
        assert!(charge > 0);
        assert_eq!(e.index_usage().used_bytes, before + charge);
        e.append("later", "key", DataValue::Int(9), false).unwrap();
        assert_eq!(
            e.scan_history_stream_key("later", "key", 10).unwrap().len(),
            1
        );
    }

    #[test]
    fn history_build_releases_cancelled_failed_and_rejected_candidates() {
        let dir = tempdir().unwrap();
        let open = || {
            options(dir.path(), 1 << 20)
                .shutdown_snapshot(false)
                .open()
                .unwrap()
        };
        let e = open();
        e.append_batch(
            (0..257)
                .map(|i| ("s".into(), format!("k{i}"), DataValue::Int(i)))
                .collect(),
        )
        .unwrap();
        let id = e.active_segment_id();
        let needed = e.history_segments.read().unwrap()[&id].charged_bytes;
        drop(e);
        let e = open();
        let base = e.index_usage().used_bytes;
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        SUMMARY_SCAN.set(Some(Box::new(move || flag.store(true, Ordering::SeqCst))));
        assert!(
            e.scan_history_stream_with_cancel("s", 300, Some(&cancelled))
                .unwrap()
                .is_empty()
        );
        assert_eq!(e.index_usage().used_bytes, base);
        {
            let mut reservation = SummaryReservation {
                engine: &e,
                bytes: 0,
            };
            assert!(
                e.build_history_summary(id, &dir.path().join("absent"), 1, &mut reservation, None)
                    .is_err()
            );
        }
        assert_eq!(e.index_usage().used_bytes, base);
        let mut hold = e
            .reserve_index_bytes(&[], e.max_index_ram_bytes - base - needed + 1)
            .unwrap();
        let before = e.index_usage().used_bytes;
        assert_eq!(e.scan_history_stream("s", 300).unwrap().len(), 257);
        assert!(e.history_segments.read().unwrap()[&id].summary.is_none());
        assert_eq!(e.index_usage().used_bytes, before);
        hold.shrink_to(hold.bytes() - 1);
        assert_eq!(e.scan_history_stream("s", 300).unwrap().len(), 257);
        assert_eq!(e.index_usage().used_bytes, e.max_index_ram_bytes);
        drop(hold);
        assert_eq!(e.index_usage().used_bytes, base + needed);
    }

    #[test]
    fn history_build_rollover_and_compaction_pin_the_input_generation() {
        let dir = tempdir().unwrap();
        let open = || {
            options(dir.path(), 1 << 20)
                .shutdown_snapshot(false)
                .open()
                .unwrap()
        };
        open()
            .append("s", "first", DataValue::Int(1), false)
            .unwrap();
        let e = Arc::new(open());
        let old = e.active_segment_id();
        let worker = e.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        SUMMARY_SCAN.set(Some(Box::new(move || {
            worker.force_rollover().unwrap();
            worker
                .append("s", "next", DataValue::Int(2), false)
                .unwrap();
            assert!(worker.backup_lock.try_write().is_err());
            let output = worker.segment_path(worker.compaction_counter.load(Ordering::SeqCst));
            tx.send(std::thread::spawn(move || worker.compact()))
                .unwrap();
            let start = std::time::Instant::now();
            while !output.exists() {
                assert!(start.elapsed() < Duration::from_secs(10));
                std::thread::yield_now();
            }
        })));
        let records = e.scan_history_stream("s", 10).unwrap();
        assert_eq!(
            records.iter().map(|r| r.sequence_id).collect::<Vec<_>>(),
            [1, 2]
        );
        rx.recv_timeout(Duration::from_secs(10))
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert!(!e.history_segments.read().unwrap().contains_key(&old));
        assert_eq!(e.scan_history_stream("s", 10).unwrap().len(), 2);
        let summaries: u64 = e
            .history_segments
            .read()
            .unwrap()
            .values()
            .map(|m| m.charged_bytes)
            .sum();
        let live: u64 = e
            .skipmap
            .iter()
            .map(|ent| primary_charge(ent.key()) + TIMESTAMP_INDEX_NODE_BYTES)
            .sum();
        assert_eq!(e.index_usage().used_bytes, live + summaries);
    }

    #[cfg(feature = "crypto")]
    #[test]
    fn encrypted_history_build_does_not_republish_shredded_segments() {
        let dir = tempdir().unwrap();
        let data = dir.path().join("data");
        fs::create_dir_all(&data).unwrap();
        let key = dir.path().join("master.key");
        crate::crypto::MasterKey::generate().save(&key).unwrap();
        let open = || {
            let cipher = crate::crypto::open(
                &data,
                &crate::crypto::MasterKeyConfig {
                    path: Some(key.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
            options(&data, 1 << 20)
                .encryption_mode(EncryptionMode::On)
                .encrypt_metadata(true)
                .cipher(Arc::new(cipher))
                .shutdown_snapshot(false)
                .open()
                .unwrap()
        };
        let e = open();
        for tenant in ["gone", "keep"] {
            e.append_ns(&[tenant.into()], "s", "k", DataValue::Int(1), false)
                .unwrap();
        }
        drop(e);
        let e = Arc::new(open());
        let old = e.active_segment_id();
        let other = e.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        SUMMARY_SCAN.set(Some(Box::new(move || {
            let worker = other.clone();
            tx.send(std::thread::spawn(move || worker.shred_tenant("gone")))
                .unwrap();
            let start = std::time::Instant::now();
            while other.active_segment_id() == old {
                assert!(start.elapsed() < Duration::from_secs(10));
                std::thread::yield_now();
            }
        })));
        assert_eq!(
            e.scan_history_stream_key_ns(&["keep".into()], "s", "k", 10)
                .unwrap()
                .len(),
            1
        );
        rx.recv_timeout(Duration::from_secs(10))
            .unwrap()
            .join()
            .unwrap()
            .unwrap();
        assert!(!e.history_segments.read().unwrap().contains_key(&old));
        assert!(
            e.scan_history_stream_key_ns(&["gone".into()], "s", "k", 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(e.scan_history_stream("s", 10).unwrap().len(), 1);
    }

    #[test]
    fn snapshot_candidates_use_header_watermarks_and_inclusive_backup_cuts() {
        let dir = tempdir().unwrap();
        let e = options(dir.path(), 1 << 20)
            .shutdown_snapshot(false)
            .open()
            .unwrap();
        assert!(e.newest_snapshot_at_or_before(u64::MAX).is_none());
        assert!(e.load_snapshot().is_none());
        write_keys(&e, 2, 8);
        let old = e.write_snapshot().unwrap().unwrap();
        write_keys(&e, 2, 8);
        let new = e.write_snapshot().unwrap().unwrap();
        let snaps = e.snapshots_dir();
        fs::rename(old, snaps.join("z.snap")).unwrap();
        fs::rename(new, snaps.join("a.snap")).unwrap();
        let old = snaps.join("z.snap");
        let new = snaps.join("a.snap");
        assert!(e.newest_snapshot_at_or_before(1).is_none());
        for cut in [2, 3] {
            assert_eq!(e.newest_snapshot_at_or_before(cut), Some((2, old.clone())));
        }
        for cut in [4, 5] {
            assert_eq!(e.newest_snapshot_at_or_before(cut), Some((4, new.clone())));
        }
        assert_eq!(e.load_snapshot().unwrap().watermark, 4);

        let mut header = snapshot::SnapshotHeader::decode(&fs::read(&new).unwrap()).unwrap();
        header.watermark = 9;
        let mut magic = header.encode();
        magic[0] ^= 1;
        fs::write(snaps.join("magic.snap"), magic).unwrap();
        let mut crc = header.encode();
        crc[20] ^= 1;
        fs::write(snaps.join("crc.snap"), crc).unwrap();
        fs::write(
            snaps.join("short.snap"),
            &header.encode()[..snapshot::SNAPSHOT_HEADER_LEN - 1],
        )
        .unwrap();
        fs::write(snaps.join("ignored.tmp"), header.encode()).unwrap();
        header.version = 99;
        fs::write(snaps.join("future.snap"), header.encode()).unwrap();
        let gone = snaps.join("gone.snap");
        fs::copy(&new, &gone).unwrap();
        let entry = fs::read_dir(&snaps)
            .unwrap()
            .flatten()
            .find(|e| e.path() == gone)
            .unwrap();
        fs::remove_file(gone).unwrap();
        assert!(snapshot_candidate(Ok(entry)).is_none());
        assert_eq!(e.newest_snapshot_at_or_before(9), Some((4, new.clone())));

        // Directory order is unspecified. Either tie can win, and recovery
        // must still try its sibling before falling back to watermark 2.
        let tie = snaps.join("tie.snap");
        fs::copy(&new, &tie).unwrap();
        let (watermark, selected) = e.newest_snapshot_at_or_before(9).unwrap();
        assert_eq!(watermark, 4);
        assert!(selected == new || selected == tie);
        fs::OpenOptions::new()
            .write(true)
            .open(selected)
            .unwrap()
            .set_len(snapshot::SNAPSHOT_HEADER_LEN as u64)
            .unwrap();
        assert_eq!(e.load_snapshot().unwrap().watermark, 4);
        e.snapshot_writer().prune_snapshots(&new);
        assert!(!old.exists());
        assert!(new.exists() && tie.exists());
    }

    #[test]
    fn snapshot_header_eligibility_does_not_bypass_payload_validation() {
        let dir = tempdir().unwrap();
        let open = || {
            options(dir.path(), 1 << 20)
                .shutdown_snapshot(false)
                .open()
                .unwrap()
        };
        let e = open();
        e.append("empty", "k", DataValue::Int(1), false).unwrap();
        e.append("empty", "k", DataValue::Null, true).unwrap();
        e.write_snapshot().unwrap().unwrap();
        e.append("tail", "k", DataValue::Int(2), false).unwrap();
        let new = e.write_snapshot().unwrap().unwrap();
        let mut bytes = fs::read(&new).unwrap();
        fs::write(&new, &bytes[..snapshot::SNAPSHOT_HEADER_LEN]).unwrap();
        // Backup selects by header alone; recovery must try the older payload.
        assert_eq!(e.newest_snapshot_at_or_before(3), Some((3, new.clone())));
        assert_eq!(e.load_snapshot().unwrap().watermark, 2);
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&new, bytes).unwrap();
        drop(e);
        let e = open();
        assert_eq!(e.loaded_snapshot_watermark(), Some(2));
        assert!(e.stream_exists_ns(&[], "empty"));
        assert!(e.get("tail", "k").unwrap().is_some());
    }

    #[test]
    fn v2_snapshot_loads_and_summaries_are_built_lazily() {
        let dir = tempdir().unwrap();
        let engine = options(dir.path(), 300).open().unwrap();
        write_keys(&engine, 20, 40);
        let primary: Vec<(IndexKey, LogPointer)> = engine
            .skipmap
            .iter()
            .map(|e| (e.key().clone(), *e.value()))
            .collect();
        let streams: Vec<IndexKey> = engine.streams_set.lock().unwrap().keys().cloned().collect();
        let timestamps: snapshot::StreamTimestamps = {
            let indexes = engine.timestamp_indexes.lock().unwrap();
            indexes
                .iter()
                .map(|(stream, index)| {
                    (
                        stream.clone(),
                        index
                            .entries()
                            .into_iter()
                            .map(|((ts, seq), pointer)| (ts, seq, pointer))
                            .collect(),
                    )
                })
                .collect()
        };
        let watermark = engine.last_sequence_id();
        let active_id = engine.active_segment_id();
        let highest_timestamp = primary.iter().map(|(_, p)| p.timestamp).max().unwrap_or(0);
        let mut ids = referenced_snapshot_ids(&primary, &timestamps);
        ids.remove(&active_id);
        let segment_set_hash =
            snapshot_segment_set_hash_for(dir.path(), engine.integrity.as_deref(), &ids).unwrap();
        let data = snapshot::SnapshotData {
            version: snapshot::SNAPSHOT_VERSION_V2,
            watermark,
            active_id,
            active_offset: 0,
            created_ms: 1,
            highest_timestamp,
            segment_set_hash,
            primary,
            streams,
            timestamps,
            sealed_segments: Vec::new(),
        };
        let plain = snapshot::encode_payload(&data);
        let header = snapshot::SnapshotHeader {
            version: snapshot::SNAPSHOT_VERSION_V2,
            flags: 0,
            suite: 0,
            watermark,
            created_ms: 1,
            highest_timestamp,
            segment_set_hash,
            payload_len: plain.len() as u32,
            payload_crc32: crc32fast::hash(&plain),
            payload_hash: *blake3::hash(&plain).as_bytes(),
        };
        let snap_dir = dir.path().join("snapshots");
        fs::create_dir_all(&snap_dir).unwrap();
        let mut bytes = header.encode().to_vec();
        bytes.extend_from_slice(&plain);
        fs::write(snap_dir.join(format!("index-{watermark:020}.snap")), bytes).unwrap();
        let mut engine = engine;
        engine.shutdown_snapshot_allowed = false;
        drop(engine);

        let engine = options(dir.path(), 300).open().unwrap();
        assert!(engine.loaded_snapshot_watermark().is_some());
        {
            let map = engine.history_segments.read().unwrap();
            assert!(
                map.values().all(|m| m.summary.is_none()),
                "a v2 snapshot carries no summaries; none may be built at open"
            );
        }
        let history = engine.scan_history_stream("s", usize::MAX).unwrap();
        assert_eq!(history.len(), 20);
        {
            let map = engine.history_segments.read().unwrap();
            assert!(!map.is_empty());
            assert!(
                map.values().all(|m| m.summary.is_some()),
                "the first history query builds missing summaries lazily"
            );
            assert!(
                map.values()
                    .all(|m| m.summary.as_ref().unwrap().charged_bytes() > 0)
            );
        }
    }

    #[test]
    fn v3_snapshot_carries_summaries_that_survive_restart() {
        let dir = tempdir().unwrap();
        {
            let engine = options(dir.path(), 300).open().unwrap();
            write_keys(&engine, 20, 40);
            engine.write_snapshot().unwrap().expect("snapshot");
        }
        let snaps: Vec<PathBuf> = fs::read_dir(dir.path().join("snapshots"))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("snap"))
            .collect();
        assert!(!snaps.is_empty());
        let header = snapshot::SnapshotHeader::decode(&fs::read(&snaps[0]).unwrap()).unwrap();
        assert_eq!(header.version, snapshot::SNAPSHOT_VERSION);

        let engine = options(dir.path(), 300).open().unwrap();
        assert!(engine.loaded_snapshot_watermark().is_some());
        let seeded_summaries = {
            let map = engine.history_segments.read().unwrap();
            map.values()
                .filter(|m| m.summary.is_some())
                .map(|m| m.charged_bytes)
                .sum::<u64>()
        };
        assert!(
            seeded_summaries > 0,
            "v3 sealed summaries must load from the snapshot"
        );
        assert_eq!(
            engine.scan_history_stream("s", usize::MAX).unwrap().len(),
            20
        );
    }

    #[test]
    fn integrity_off_plan_uses_the_segment_list_and_replays_a_changed_length() {
        let dir = tempdir().unwrap();
        let off_options = || {
            options(dir.path(), 300).integrity(IntegrityOptions {
                enabled: false,
                ..Default::default()
            })
        };
        let engine = off_options().open().unwrap();
        write_keys(&engine, 20, 40);
        engine.write_snapshot().unwrap().expect("snapshot");
        let snapshot_data = engine.load_snapshot().unwrap();
        let segments = segment_list(dir.path());
        let info = SnapshotRecoveryInfo {
            version: snapshot_data.version,
            watermark: snapshot_data.watermark,
            active_id: snapshot_data.active_id,
            active_offset: snapshot_data.active_offset,
            sealed: snapshot_data
                .sealed_segments
                .iter()
                .map(|s| (s.id, s.file_len, s.first_seq, s.last_seq, s.compacted))
                .collect(),
        };
        let plan = engine
            .snapshot_replay_plan(&segments, &info)
            .expect("integrity-off plan");
        assert!(segments.len() > 1);
        assert!(
            segments
                .iter()
                .filter(|(id, _)| *id != plan.active_id)
                .any(|(id, _)| !plan.replay.contains(id)),
            "covered sealed segments must be skipped"
        );
        let sealed_id = snapshot_data
            .sealed_segments
            .iter()
            .find(|s| !s.compacted)
            .unwrap()
            .id;
        let sealed_path = segments
            .iter()
            .find(|(id, _)| *id == sealed_id)
            .unwrap()
            .1
            .clone();
        let mut bytes = fs::read(&sealed_path).unwrap();
        bytes.push(0);
        fs::write(&sealed_path, bytes).unwrap();
        let plan = engine
            .snapshot_replay_plan(&segments, &info)
            .expect("plan after length change");
        assert!(
            plan.replay.contains(&sealed_id),
            "a changed segment length must fall back to replay"
        );
    }

    #[test]
    fn compaction_and_retention_build_summaries_lazily_and_drop_removed_ones() {
        let dir = tempdir().unwrap();
        let engine = options(dir.path(), 300).open().unwrap();
        write_keys(&engine, 20, 40);
        engine.compact().unwrap();
        let compacted_id = segment_list(dir.path())
            .into_iter()
            .map(|(id, _)| id)
            .find(|id| *id >= COMPACTION_ID_BASE)
            .expect("compacted segment");
        {
            let map = engine.history_segments.read().unwrap();
            assert!(
                map.get(&compacted_id).is_none_or(|m| m.summary.is_none()),
                "compaction output has no summary until a history query needs it"
            );
        }
        assert_eq!(
            engine.scan_history_stream("s", usize::MAX).unwrap().len(),
            20
        );
        {
            let map = engine.history_segments.read().unwrap();
            assert!(map.get(&compacted_id).is_some_and(|m| m.summary.is_some()));
        }
        drop(engine);

        let dir2 = tempdir().unwrap();
        let engine = options(dir2.path(), 120).open().unwrap();
        for i in 0..6 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                    false,
                )
                .unwrap();
        }
        let _ = engine.scan_history_stream("s", usize::MAX).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        engine.set_stream_retention("s", Some(1));
        let report = engine.enforce_retention().unwrap();
        assert!(report.deleted_segments >= 1);
        let remaining_ids: HashSet<u64> = segment_list(dir2.path())
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        {
            let map = engine.history_segments.read().unwrap();
            assert!(
                map.keys().all(|id| remaining_ids.contains(id)),
                "deleted segment summaries must be removed"
            );
        }
        let history = engine.scan_history_stream("s", usize::MAX).unwrap();
        assert!(!history.is_empty());
        {
            let map = engine.history_segments.read().unwrap();
            assert!(map.values().all(|m| m.summary.is_some()));
        }
    }

    #[test]
    fn forced_bloom_false_positives_do_not_change_results() {
        let dir = tempdir().unwrap();
        let engine = options(dir.path(), 300).open().unwrap();
        write_keys(&engine, 20, 40);
        let stream_a = engine.scan_history_stream("s", usize::MAX).unwrap();
        let stream_b = engine
            .scan_history_stream_key("s", "k0005", usize::MAX)
            .unwrap();
        {
            let mut map = engine.history_segments.write().unwrap();
            for meta in map.values_mut() {
                if let Some(summary) = meta.summary.as_mut() {
                    summary.force_all_bits();
                }
            }
        }
        let stream_after = engine.scan_history_stream("s", usize::MAX).unwrap();
        let key_after = engine
            .scan_history_stream_key("s", "k0005", usize::MAX)
            .unwrap();
        let seq = |records: &[Record]| records.iter().map(|r| r.sequence_id).collect::<Vec<_>>();
        assert_eq!(seq(&stream_a), seq(&stream_after));
        assert_eq!(seq(&stream_b), seq(&key_after));
    }

    #[test]
    fn summary_charges_are_exact_and_removed_with_segments() {
        let dir = tempdir().unwrap();
        let engine = options(dir.path(), 300).open().unwrap();
        write_keys(&engine, 20, 40);
        let _ = engine.scan_history_stream("s", usize::MAX).unwrap();
        let live_charge: u64 = {
            let mut total = 0;
            for entry in engine.skipmap.iter() {
                total += primary_charge(entry.key());
            }
            let ts: usize = engine
                .timestamp_indexes
                .lock()
                .unwrap()
                .values()
                .map(|i| i.len())
                .sum();
            total + ts as u64 * TIMESTAMP_INDEX_NODE_BYTES
        };
        let summary_charge: u64 = engine
            .history_segments
            .read()
            .unwrap()
            .values()
            .map(|m| m.charged_bytes)
            .sum();
        assert!(summary_charge > 0);
        assert_eq!(
            engine.index_ram_bytes.load(Ordering::SeqCst),
            live_charge + summary_charge
        );
    }

    #[test]
    fn active_offset_is_used_and_falls_back_when_invalid() {
        let dir = tempdir().unwrap();
        let mut engine = options(dir.path(), 1024 * 1024).open().unwrap();
        engine.append("s", "k1", DataValue::Int(1), false).unwrap();
        engine.append("s", "dead", DataValue::Null, true).unwrap();
        engine.write_snapshot().unwrap().expect("snapshot");
        let active_offset = engine.load_snapshot().unwrap().active_offset;
        assert!(active_offset > SEGMENT_HEADER_LEN);
        engine.append("s", "k2", DataValue::Int(2), false).unwrap();
        let active_id = engine.active_segment_id();
        engine.shutdown_snapshot_allowed = false;
        drop(engine);

        // Corrupt the already-covered tombstone frame header. A full scan from
        // the start of the active segment would stop at that tear and lose k2;
        // replaying from the snapshot's committed active offset must not.
        let active_path = dir.path().join(format!("{active_id:020}.liven"));
        let mut bytes = fs::read(&active_path).unwrap();
        let p1 = u32::from_be_bytes(bytes[64 + 18..64 + 22].try_into().unwrap()) as usize;
        let second = 64 + 26 + p1;
        bytes[second + 18..second + 22].copy_from_slice(&u32::MAX.to_be_bytes());
        fs::write(&active_path, bytes).unwrap();

        let engine = options(dir.path(), 1024 * 1024).open().unwrap();
        assert!(engine.loaded_snapshot_watermark().is_some());
        assert!(engine.get("s", "k1").unwrap().is_some());
        assert!(
            engine.get("s", "k2").unwrap().is_some(),
            "the active offset replay must keep post-cut frames"
        );
        drop(engine);

        // Invalid offset (file truncated below it): fall back to a full active
        // scan and still open from the snapshot.
        let mut bytes = fs::read(&active_path).unwrap();
        bytes.truncate(active_offset as usize - 1);
        fs::write(&active_path, bytes).unwrap();
        let engine = options(dir.path(), 1024 * 1024).open().unwrap();
        assert!(engine.loaded_snapshot_watermark().is_some());
        assert!(engine.get("s", "k1").unwrap().is_some());
    }
}

#[cfg(test)]
mod stream_registry_tests {
    use super::*;
    use tempfile::tempdir;

    fn engine(dir: &Path) -> StorageEngine {
        StorageOptions::new(dir)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .snapshot_interval_secs(0)
            .open()
            .unwrap()
    }

    fn snapshot_options(dir: &Path) -> StorageOptions {
        StorageOptions::new(dir)
            .snapshot_interval_secs(0)
            .shutdown_snapshot(false)
    }

    #[test]
    fn drop_cannot_reuse_a_slot_before_an_admitted_write_queues() {
        let dir = tempdir().unwrap();
        let e = Arc::new(
            snapshot_options(dir.path())
                .max_streams_per_namespace(1)
                .open()
                .unwrap(),
        );
        e.append("old", "k", DataValue::Null, false).unwrap();
        e.append("old", "k", DataValue::Null, true).unwrap();
        let check = || {
            assert!(AFTER_ADMISSION.take().is_none());
            let other = e.clone();
            AFTER_ADMISSION.set(Some(Box::new(move || {
                assert!(matches!(
                    other.stream_admission.try_write(),
                    Err(std::sync::TryLockError::WouldBlock)
                ));
            })));
        };
        check();
        e.append("old", "k", DataValue::Null, false).unwrap();
        check();
        e.replace("old", "k", DataValue::Int(2)).unwrap();
        check();
        e.append_batch(vec![("old".into(), "k".into(), DataValue::Int(3))])
            .unwrap();
        check();
        e.append_tombstone_batch("old", &["k".into()]).unwrap();
        assert!(AFTER_ADMISSION.take().is_none());
        // Stop publication after the marker queues. The competing admission
        // must see the released slot only after acknowledgement.
        let barrier = e.active_file.lock().unwrap();
        let other = e.clone();
        let dropper = std::thread::spawn(move || other.append_drop_marker_ns(&[], "old"));
        let start = std::time::Instant::now();
        while e.pending_flush_entries.load(Ordering::SeqCst) == 0
            || e.stream_admission.try_read().is_ok()
        {
            assert!(start.elapsed() < Duration::from_secs(10));
            std::thread::yield_now();
        }
        let other = e.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            assert!(other.stream_admission.try_read().is_err());
            tx.send(()).unwrap();
            other.append("new", "k", DataValue::Null, false)
        });
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(barrier);
        dropper.join().unwrap().unwrap();
        writer.join().unwrap().unwrap();
        assert!(matches!(
            e.append_batch(vec![("old".into(), "k".into(), DataValue::Null)]),
            Err(LivenError::StreamLimitExceeded { .. })
        ));
        assert_eq!(e.list_streams(), ["new"]);
    }

    #[test]
    fn saturated_queue_drains_before_drop_and_recreation() {
        let dir = tempdir().unwrap();
        let e = Arc::new(
            snapshot_options(dir.path())
                .max_streams_per_namespace(1)
                .commit_max_batch_size(1)
                .sync_mode("never")
                .open()
                .unwrap(),
        );
        let barrier = e.active_file.lock().unwrap();
        // One entry in the flusher, 2048 in the bounded channel, one blocked sender.
        let writer = e.clone();
        let writes = std::thread::spawn(move || {
            let mut receipts = Vec::new();
            for _ in 0..2049 {
                receipts.push(
                    writer
                        .append_async("old", "k", DataValue::Null, true)
                        .unwrap(),
                );
            }
            writer.append_tombstone_batch("old", &["k".into()]).unwrap();
            for ack in receipts {
                ack.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
            }
        });
        let start = std::time::Instant::now();
        while e.pending_flush_entries.load(Ordering::SeqCst) != 2050 {
            assert!(start.elapsed() < Duration::from_secs(10));
            std::thread::yield_now();
        }
        let other = e.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let dropper = std::thread::spawn(move || {
            assert!(other.stream_admission.try_write().is_err());
            tx.send(()).unwrap();
            other.append_drop_marker_ns(&[], "old").unwrap();
        });
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
        drop(barrier);
        writes.join().unwrap();
        dropper.join().unwrap();
        e.append_batch(vec![("new".into(), "k".into(), DataValue::Int(1))])
            .unwrap();
        assert!(matches!(
            e.append("old", "k", DataValue::Null, false),
            Err(LivenError::StreamLimitExceeded { .. })
        ));
        assert_eq!(e.list_streams(), ["new"]);
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn failed_drop_releases_admission_and_preserves_committed_slot() {
        // Keep the process-wide sync fault out of parallel library tests.
        const CHILD: &str = "LIVEN_DROP_FAILURE_DIR";
        if let Some(path) = std::env::var_os(CHILD) {
            let e = snapshot_options(Path::new(&path))
                .max_streams_per_namespace(1)
                .sync_mode("always")
                .open()
                .unwrap();
            assert!(e.append_drop_marker_ns(&[], "old").is_err());
            assert!(e.is_failed());
            assert!(e.stream_admission.try_write().is_ok());
            assert!(matches!(
                e.register_stream(&[], "other", Registration::Admitted),
                Err(LivenError::StreamLimitExceeded { .. })
            ));
            assert!(
                e.append("old", "k", DataValue::Null, false)
                    .unwrap_err()
                    .to_string()
                    .contains("failed state")
            );
            e.write_snapshot().unwrap().unwrap();
            let snap = e.load_snapshot().unwrap();
            assert_eq!(snap.streams, [IndexKey::stream_prefix(&[], "old").unwrap()]);
            return;
        }
        let dir = tempdir().unwrap();
        let e = snapshot_options(dir.path()).open().unwrap();
        e.append("old", "k", DataValue::Int(1), false).unwrap();
        e.append("old", "k", DataValue::Null, true).unwrap();
        drop(e);
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .arg("failed_drop_releases_admission_and_preserves_committed_slot")
                .env(CHILD, dir.path())
                .env("LIVEN_TEST_FAIL_SYNC", "1")
                .status()
                .unwrap()
                .success()
        );
        let e = snapshot_options(dir.path()).open().unwrap();
        e.append("old", "k", DataValue::Int(2), false).unwrap();
    }

    #[test]
    fn drop_stream_tombstones_a_racing_raw_upsert() {
        let dir = tempdir().unwrap();
        let e = Arc::new(snapshot_options(dir.path()).open().unwrap());
        let timeout = Duration::from_secs(10);
        let flush = e.active_file.lock().unwrap();
        let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
        let (enqueue_tx, enqueue_rx) = std::sync::mpsc::channel();
        let writer = e.clone();
        let upsert = std::thread::spawn(move || {
            AFTER_ADMISSION.set(Some(Box::new(move || {
                admitted_tx.send(()).unwrap();
                enqueue_rx.recv_timeout(timeout).unwrap();
            })));
            writer.replace("s", "racing", DataValue::Int(7))
        });
        admitted_rx.recv_timeout(timeout).unwrap();

        let other = e.clone();
        let dropper = std::thread::spawn(move || other.drop_stream("s"));
        let stripe = e.write_locks.stripe(&[], "s");
        let start = std::time::Instant::now();
        while e.write_locks.stripes[stripe].try_lock().is_ok() {
            assert!(start.elapsed() < timeout, "drop did not take its stripe");
            std::thread::yield_now();
        }
        enqueue_tx.send(()).unwrap();

        // Keep the upsert uncommitted until drop has queued its drain fence.
        let start = std::time::Instant::now();
        while e.pending_flush_entries.load(Ordering::SeqCst) < 2 {
            assert!(
                !dropper.is_finished(),
                "drop finished before the upsert committed"
            );
            assert!(
                start.elapsed() < timeout,
                "drop did not queue behind the upsert"
            );
            std::thread::yield_now();
        }
        drop(flush);
        let upsert = upsert.join().unwrap().unwrap();
        assert_eq!(dropper.join().unwrap().unwrap(), 1);
        assert!(e.get("s", "racing").unwrap().is_none());
        assert!(!e.stream_exists_ns(&[], "s"));

        let mut seen = Vec::new();
        e.replay_durable_after(0, e.last_sequence_id(), None, None, |record| {
            seen.push(record);
            Ok(())
        })
        .unwrap();
        let [written, tombstone] = seen.as_slice() else {
            panic!("expected an upsert and a tombstone, got {seen:?}");
        };
        assert_eq!(written.sequence_id, upsert.sequence_id);
        assert_eq!(written.value, DataValue::Int(7));
        assert_eq!(tombstone.sequence_id, upsert.sequence_id + 1);
        assert_eq!(tombstone.key, upsert.key);
        assert_eq!(tombstone.flags, FLAG_TOMBSTONE);
    }

    pub(super) fn before_enqueue() {
        if let Some(check) = AFTER_ADMISSION.take() {
            check();
        }
    }

    thread_local! {
        static AFTER_ADMISSION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
        pub(super) static AFTER_CUT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }

    #[cfg(feature = "crypto")]
    #[test]
    fn shred_removes_empty_tenant_registration_from_snapshots() {
        let dir = tempdir().unwrap();
        let key = dir.path().join("master.key");
        crate::crypto::MasterKey::generate().save(&key).unwrap();
        let open = || {
            crate::Liven::open_with_config(
                dir.path().join("data"),
                crate::embed::LivenConfig {
                    encryption_mode: EncryptionMode::On,
                    encryption_master_key_path: Some(key.clone()),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let ns = vec!["tenant".to_string()];
        {
            let db = open();
            let e = db.engine();
            e.append_ns(&ns, "empty", "k", DataValue::Int(1), false)
                .unwrap();
            e.append_ns(&ns, "empty", "k", DataValue::Null, true)
                .unwrap();
            e.write_snapshot().unwrap().unwrap();
        }
        {
            let db = open();
            assert_eq!(db.engine().loaded_snapshot_watermark(), Some(2));
            assert!(db.engine().stream_exists_ns(&ns, "empty"));
            let e = db.engine();
            // A queued write no longer owns its stripe or shared admission.
            let barrier = e.active_file.lock().unwrap();
            let ack = e
                .append_async_ns(&ns, "queued", "k", DataValue::Int(2), false)
                .unwrap();
            let worker = e.clone();
            let purge = std::thread::spawn(move || worker.shred_tenant("tenant"));
            let start = std::time::Instant::now();
            while e.stream_admission.try_read().is_ok() {
                assert!(start.elapsed() < Duration::from_secs(10));
                std::thread::yield_now();
            }
            drop(barrier);
            ack.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
            purge.join().unwrap().unwrap();
            assert!(db.engine().list_streams_ns(&ns).is_empty());
        }
        assert!(open().engine().list_streams_ns(&ns).is_empty());
    }

    #[test]
    fn compacted_last_drop_supersedes_registry_only_snapshot() {
        let dir = tempdir().unwrap();
        {
            let e = snapshot_options(dir.path()).open().unwrap();
            e.append("last", "k", DataValue::Null, false).unwrap();
            e.append("last", "k", DataValue::Null, true).unwrap();
            e.write_snapshot().unwrap().unwrap();
            e.append_drop_marker_ns(&[], "last").unwrap();
            e.force_rollover().unwrap();
            e.compact().unwrap();
        }
        let e = snapshot_options(dir.path()).open().unwrap();
        assert_eq!(e.loaded_snapshot_watermark(), Some(3));
        assert!(e.list_streams().is_empty());
        drop(e);
        // Simulate a missing post-compaction snapshot. The older cut has no
        // primary pointer to reveal that its active segment was compacted.
        fs::remove_file(dir.path().join("snapshots/index-00000000000000000003.snap")).unwrap();
        let e = snapshot_options(dir.path()).open().unwrap();
        assert!(e.loaded_snapshot_watermark().is_none());
        assert!(e.list_streams().is_empty());
    }

    #[test]
    fn snapshot_registry_is_frozen_at_cut_then_tail_replays_in_order() {
        let dir = tempdir().unwrap();
        let open = || {
            snapshot_options(dir.path())
                .max_streams_per_namespace(3)
                .open()
                .unwrap()
        };
        let watermark;
        {
            let e = Arc::new(open());
            for stream in ["gone", "reuse", "removed"] {
                e.append(stream, "k", DataValue::Int(1), false).unwrap();
                e.append(stream, "k", DataValue::Null, true).unwrap();
            }
            e.append_drop_marker_ns(&[], "gone").unwrap();
            watermark = e.last_sequence_id();
            let other = e.clone();
            AFTER_CUT.set(Some(Box::new(move || {
                // Finish these operations before the primary scan/serialization.
                std::thread::spawn(move || {
                    other.append("tail", "k", DataValue::Int(2), false).unwrap();
                    other.append_drop_marker_ns(&[], "removed").unwrap();
                    other.append_drop_marker_ns(&[], "reuse").unwrap();
                    other.replace("reuse", "new", DataValue::Int(3)).unwrap();
                    other.append("reuse", "new", DataValue::Null, true).unwrap();
                })
                .join()
                .unwrap();
            })));
            e.write_snapshot().unwrap().expect("registry at cut");
            let data = e.load_snapshot().unwrap();
            assert_eq!(data.watermark, watermark);
            assert!(data.primary.is_empty());
            let mut names: Vec<_> = data
                .streams
                .iter()
                .map(|key| key.decode_stream().unwrap().1)
                .collect();
            names.sort();
            assert_eq!(names, ["removed", "reuse"]);
        }
        let e = open();
        assert_eq!(e.loaded_snapshot_watermark(), Some(watermark));
        assert_eq!(e.list_streams().len(), 2);
        assert!(e.get("tail", "k").unwrap().is_some());
        assert!(e.stream_exists_ns(&[], "reuse"));
        assert!(e.list_keys("reuse").is_empty());
        assert!(!e.stream_exists_ns(&[], "removed"));
        assert!(!e.stream_exists_ns(&[], "gone"));
        e.append("slot", "k", DataValue::Null, false).unwrap();
        assert!(matches!(
            e.append("excess", "k", DataValue::Null, false),
            Err(LivenError::StreamLimitExceeded { .. })
        ));
    }

    #[test]
    fn snapshot_excludes_admitted_and_rejected_writes() {
        let dir = tempdir().unwrap();
        {
            let e = snapshot_options(dir.path())
                .max_key_bytes(3)
                .open()
                .unwrap();
            e.append("kept", "k", DataValue::Null, false).unwrap();
            // Batch admission reserves names before checking individual keys.
            assert!(
                e.append_batch(vec![("failed".into(), "long".into(), DataValue::Null)])
                    .is_err()
            );
            e.register_stream(&[], "pending", Registration::Admitted)
                .unwrap();
            assert!(e.stream_exists_ns(&[], "failed"));
            e.write_snapshot().unwrap().unwrap();
            assert_eq!(e.load_snapshot().unwrap().streams.len(), 1);
        }
        let e = snapshot_options(dir.path())
            .max_streams_per_namespace(1)
            .open()
            .unwrap();
        assert_eq!(e.loaded_snapshot_watermark(), Some(1));
        assert_eq!(e.list_streams(), ["kept"]);
    }

    #[test]
    fn retention_snapshot_keeps_the_last_expired_stream() {
        let dir = tempdir().unwrap();
        {
            let e = snapshot_options(dir.path()).open().unwrap();
            let frame = e.append("expired", "k", DataValue::Int(1), false).unwrap();
            e.force_rollover().unwrap();
            e.set_stream_retention("expired", Some(1));
            let expiry = SystemTime::UNIX_EPOCH + Duration::from_millis(frame.timestamp as u64 + 2);
            if let Ok(remaining) = expiry.duration_since(SystemTime::now()) {
                std::thread::sleep(remaining);
            }
            assert_eq!(e.enforce_retention().unwrap().deleted_keys, 1);
            assert!(e.skipmap.is_empty());
        }
        let e = snapshot_options(dir.path()).open().unwrap();
        assert_eq!(e.loaded_snapshot_watermark(), Some(1));
        assert_eq!(e.list_streams(), ["expired"]);
        assert!(e.get("expired", "k").unwrap().is_none());
    }

    #[test]
    fn snapshot_preserves_empty_streams_and_namespace_slots() {
        let dir = tempdir().unwrap();
        let open = || {
            snapshot_options(dir.path())
                .max_streams_per_namespace(2)
                .open()
        };
        let ns = vec!["tenant".to_string()];
        {
            let e = open().unwrap();
            e.append("live", "k", DataValue::Int(1), false).unwrap();
            e.append("empty", "k", DataValue::Int(2), false).unwrap();
            e.append("empty", "k", DataValue::Null, true).unwrap();
            e.replace_ns(&ns, "empty", "k", DataValue::Int(3)).unwrap();
            e.append_tombstone_batch_ns(&ns, "empty", &["k".into()])
                .unwrap();
            e.write_snapshot().unwrap().expect("mixed snapshot");
        }
        let e = open().unwrap();
        assert_eq!(e.loaded_snapshot_watermark(), Some(5));
        assert!(e.get("live", "k").unwrap().is_some());
        assert!(e.stream_exists_ns(&[], "empty"));
        assert_eq!(e.list_streams_ns(&ns), ["empty"]);
        assert!(e.get("empty", "k").unwrap().is_none());
        assert!(matches!(
            e.append("third", "k", DataValue::Null, false),
            Err(LivenError::StreamLimitExceeded { .. })
        ));
        e.append_ns(&ns, "second", "k", DataValue::Null, false)
            .unwrap();
        assert_eq!(e.list_streams_ns(&ns).len(), 2);
    }

    #[test]
    fn snapshot_preserves_registry_without_any_live_keys() {
        let dir = tempdir().unwrap();
        {
            let e = snapshot_options(dir.path()).open().unwrap();
            e.append_batch(vec![("empty".into(), "k".into(), DataValue::Int(1))])
                .unwrap();
            e.append("empty", "k", DataValue::Null, true).unwrap();
            assert!(e.skipmap.is_empty());
            e.write_snapshot().unwrap().expect("registry-only snapshot");
        }
        let e = snapshot_options(dir.path()).open().unwrap();
        assert_eq!(e.loaded_snapshot_watermark(), Some(2));
        assert_eq!(e.list_streams(), ["empty"]);
        assert!(e.skipmap.is_empty());
    }

    #[test]
    fn stream_exists_ns_matches_namespace_listing() {
        let dir = tempdir().unwrap();
        let e = engine(dir.path());
        let default: Vec<String> = Vec::new();
        let nested = vec!["org".to_string(), "team".to_string()];
        let other = vec!["other".to_string()];

        assert!(!e.stream_exists_ns(&[], "s"));
        assert!(e.list_streams_ns(&[]).is_empty());

        e.append_ns(&[], "s", "k", DataValue::Null, false).unwrap();
        e.append_ns(&nested, "s", "k", DataValue::Null, false)
            .unwrap();
        e.append_ns(&other, "s", "k", DataValue::Null, false)
            .unwrap();
        assert!(e.stream_exists_ns(&[], "s"));
        assert!(e.stream_exists_ns(&nested, "s"));
        assert!(e.stream_exists_ns(&other, "s"));
        assert!(!e.stream_exists_ns(&[], "s2"));
        assert!(!e.stream_exists_ns(&nested, "s2"));

        // A stream existing only in a nested namespace is invisible elsewhere.
        e.append_ns(&nested, "only_nested", "k", DataValue::Null, false)
            .unwrap();
        assert!(e.stream_exists_ns(&nested, "only_nested"));
        assert!(!e.stream_exists_ns(&[], "only_nested"));
        assert!(!e.stream_exists_ns(&other, "only_nested"));

        // Empty (all-tombstone) streams remain registered.
        e.append_ns(&[], "empty", "k", DataValue::Null, true)
            .unwrap();
        assert!(e.stream_exists_ns(&[], "empty"));

        // Dropped streams vanish and recreated ones reappear.
        e.remove_stream_ns(&[], "s");
        assert!(!e.stream_exists_ns(&[], "s"));
        e.append_ns(&[], "s", "k", DataValue::Null, false).unwrap();
        assert!(e.stream_exists_ns(&[], "s"));

        // Invalid input matches list_streams_ns (which returns empty).
        let too_deep: Vec<String> = (0..=crate::storage::key::MAX_NAMESPACE_DEPTH)
            .map(|i| format!("n{i}"))
            .collect();
        assert!(!e.stream_exists_ns(&too_deep, "s"));
        assert!(e.list_streams_ns(&too_deep).is_empty());
        let too_long = "x".repeat(crate::storage::key::MAX_ENCODED_COMPONENT_BYTES + 1);
        assert!(!e.stream_exists_ns(&[], &too_long));
        assert!(!e.stream_exists_ns(&nested, &too_long));

        // The registered auth stream uses the same registry lookup; query-layer
        // authorization remains the access-control gate.
        let auth = crate::security::AUTH_SYSTEM_STREAM;
        e.append_ns(&[], auth, "admin", DataValue::Null, false)
            .unwrap();
        assert!(e.stream_exists_ns(&[], auth));
        assert!(e.list_streams_ns(&[]).contains(&auth.to_string()));

        for ns in [default, nested, other] {
            let listed = e.list_streams_ns(&ns);
            for name in ["s", "s2", "only_nested", "empty", auth] {
                assert_eq!(
                    e.stream_exists_ns(&ns, name),
                    listed.iter().any(|x| x == name),
                    "mismatch for namespace {ns:?} stream {name:?}"
                );
            }
        }
    }

    #[test]
    fn stream_exists_ns_is_isolated_across_concurrent_namespaces() {
        let dir = tempdir().unwrap();
        let e = Arc::new(engine(dir.path()));
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let mut handles = Vec::new();
        for t in 0..4 {
            let e = e.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                let ns = vec![format!("ns{t}")];
                barrier.wait();
                for i in 0..50 {
                    let stream = format!("s{i}");
                    e.append_ns(&ns, &stream, "k", DataValue::Null, false)
                        .unwrap();
                    assert!(e.stream_exists_ns(&ns, &stream));
                }
                barrier.wait();
                for i in 0..50 {
                    let stream = format!("s{i}");
                    e.remove_stream_ns(&ns, &stream);
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        for t in 0..4 {
            let ns = vec![format!("ns{t}")];
            for i in 0..50 {
                assert!(!e.stream_exists_ns(&ns, &format!("s{i}")));
            }
        }

        let a = vec!["a".to_string()];
        let b = vec!["b".to_string()];
        e.append_ns(&a, "shared", "k", DataValue::Null, false)
            .unwrap();
        assert!(e.stream_exists_ns(&a, "shared"));
        assert!(!e.stream_exists_ns(&b, "shared"));
    }
}

#[cfg(test)]
mod durable_replay_tests {
    use super::*;
    use tempfile::tempdir;

    fn open(dir: &Path) -> StorageEngine {
        StorageOptions::new(dir)
            .snapshot_interval_secs(0)
            .shutdown_snapshot(false)
            .open()
            .unwrap()
    }

    #[test]
    fn durable_replay_cancels_while_waiting_for_the_backup_pin() {
        let dir = tempdir().unwrap();
        let e = open(dir.path());
        let end = e
            .append("s", "k", DataValue::Null, false)
            .unwrap()
            .sequence_id;
        let cancel = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let exclusive = e.backup_lock.write().unwrap();
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let (engine, cancel_flag) = (&e, &cancel);
            scope.spawn(move || {
                started_tx.send(()).unwrap();
                let result = engine.replay_durable_after(0, end, None, Some(cancel_flag), |_| {
                    panic!("a cancelled replay must not deliver a record")
                });
                done_tx.send(result).unwrap();
            });
            started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            let early = done_rx.recv_timeout(Duration::from_millis(30));
            cancel.store(true, Ordering::Relaxed);
            let cancelled = done_rx.recv_timeout(Duration::from_secs(2));
            drop(exclusive);
            assert!(matches!(
                early,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ));
            cancelled
                .expect("replay must stop before the backup pin is released")
                .unwrap();
        });
    }

    #[test]
    fn durable_replay_cancels_mid_scan_without_reporting_a_gap() {
        let dir = tempdir().unwrap();
        let e = open(dir.path());
        let first = e.append("s", "first", DataValue::Int(1), false).unwrap();
        let last = e.append("s", "last", DataValue::Int(2), false).unwrap();
        let cancel = AtomicBool::new(false);
        let mut seen = Vec::new();

        e.replay_durable_after(0, last.sequence_id, None, Some(&cancel), |record| {
            seen.push(record.sequence_id);
            cancel.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap();

        assert_eq!(seen, [first.sequence_id]);
        assert!(e.backup_lock.try_write().is_ok());
    }

    #[test]
    fn ordinary_append_commits_during_durable_replay_without_extending_its_cut() {
        let dir = tempdir().unwrap();
        let e = open(dir.path());
        let first = e.append("s", "first", DataValue::Int(1), false).unwrap();
        let cut = e.append("s", "cut", DataValue::Int(2), false).unwrap();
        let mut seen = Vec::new();

        std::thread::scope(|scope| {
            e.replay_durable_after(0, cut.sequence_id, None, None, |record| {
                if record.sequence_id == first.sequence_id {
                    let (tx, rx) = std::sync::mpsc::channel();
                    let writer = &e;
                    scope.spawn(move || {
                        let result = writer.append("s", "later", DataValue::Int(3), false);
                        let _ = tx.send(result);
                    });
                    let appended = rx
                        .recv_timeout(Duration::from_secs(10))
                        .expect("append must finish before replay resumes")
                        .unwrap();
                    assert_eq!(appended.sequence_id, cut.sequence_id + 1);
                }
                seen.push(record.sequence_id);
                Ok(())
            })
            .unwrap();
        });

        assert_eq!(seen, [first.sequence_id, cut.sequence_id]);
        assert_eq!(
            e.get("s", "later").unwrap().unwrap().value,
            DataValue::Int(3)
        );
    }

    #[test]
    fn durable_replay_skips_unpublished_compaction_output_before_opening_it() {
        let dir = tempdir().unwrap();
        let e = open(dir.path());
        let record = e.append("s", "live", DataValue::Int(1), false).unwrap();
        let unpublished = COMPACTION_ID_BASE;
        assert!(unpublished > e.max_segment_id);
        assert!(
            !e.history_segments
                .read()
                .unwrap()
                .contains_key(&unpublished)
        );

        // A wrong-id header makes any attempt to inspect this unpublished path observable.
        fs::write(
            e.segment_path(unpublished),
            SegmentHeaderV2::new(unpublished + 1).encode(),
        )
        .unwrap();
        assert!(matches!(
            log_reader::LogReader::open(dir.path(), 0, None),
            Err(LivenError::SegmentIdMismatch { segment_id, .. }) if segment_id == unpublished
        ));

        let mut seen = Vec::new();
        e.replay_durable_after(0, record.sequence_id, None, None, |record| {
            seen.push(record.sequence_id);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, [record.sequence_id]);
    }
}
