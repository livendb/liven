use thiserror::Error;

/// Comprehensive error type for the LIVEN storage engine.
///
/// Every operation that can fail returns `Result<T, LivenError>`, allowing
/// callers to match on specific error conditions rather than parsing strings.
#[derive(Debug, Error)]
pub enum LivenError {
    // ── Storage Engine ────────────────────────────────────────────
    /// Generic storage-level failure, typically wrapping an I/O error.
    #[error("storage error: {0}")]
    Storage(String),

    /// A record pointer referenced an offset past the end of a segment file.
    #[error("pointer offset out of bounds (segment {segment_id}, offset {offset})")]
    PointerOutOfBounds { segment_id: u64, offset: u64 },

    /// The frame payload extended past the end of the file.
    #[error("payload out of bounds (segment {segment_id}, offset {offset})")]
    PayloadOutOfBounds { segment_id: u64, offset: u64 },

    /// CRC32 checksum mismatch — data on disk has been corrupted.
    #[error("CRC32 integrity check failed (segment {segment_id}, offset {offset})")]
    CrcMismatch { segment_id: u64, offset: u64 },

    /// The payload buffer was too short to contain the expected header fields.
    #[error("payload too short for {kind}")]
    PayloadTooShort { kind: &'static str },

    /// The system's disk is full and a write could not be completed.
    #[error("disk full")]
    DiskFull,

    // ── Limits ────────────────────────────────────────────────────
    /// The maximum number of concurrent streams has been reached.
    #[error("stream limit exceeded (max {max})")]
    StreamLimitExceeded { max: usize },

    /// The in-memory index has exceeded its configured RAM budget.
    #[error(
        "Index RAM limit reached ({current_bytes} bytes used of {max_bytes} bytes).\n       To increase: set max_index_ram_mb in liven.toml or remove it to enable auto-allocation."
    )]
    IndexRamLimitExceeded { max_bytes: u64, current_bytes: u64 },

    /// A batch was rejected atomically because one new key would exceed the
    /// index budget. No records in the batch were applied.
    #[error(
        "Index RAM limit reached while inserting key '{key}' ({current_bytes} bytes used of {max_bytes} bytes). Batch rejected; no records applied."
    )]
    BatchIndexRamLimitExceeded {
        key: String,
        max_bytes: u64,
        current_bytes: u64,
    },

    /// A namespace's configured index-RAM quota was exceeded by a new key.
    #[error(
        "Index RAM limit reached for namespace '{namespace}' ({current_bytes} bytes used of {max_bytes} bytes)."
    )]
    NamespaceIndexRamLimitExceeded {
        namespace: String,
        max_bytes: u64,
        current_bytes: u64,
    },

    /// A stream with the given name was not found.
    #[error("stream not found: {name}")]
    StreamNotFound { name: String },

    /// A key already exists in the target stream (insert conflict).
    #[error("key already exists: {key} in stream {stream}")]
    KeyAlreadyExists { key: String, stream: String },

    /// A key or namespace component exceeds the configured (or hard encoding)
    /// maximum length.
    #[error(
        "Key '{{key}}' is {len} bytes but the maximum is {max} bytes.\n   Shorten the key or use a hash of the original value."
    )]
    KeyTooLong { len: usize, key: String, max: usize },

    /// The server configuration is unsafe or unsupported.
    #[error("configuration error: {0}")]
    Config(String),

    /// An at-rest encryption/decryption failure.
    #[error("encryption error: {0}")]
    Encryption(String),

    /// Integrity manifest, anchor or segment-hash verification failure.
    #[error("integrity error: {0}")]
    Integrity(String),

    // ── Query / Pipeline ──────────────────────────────────────────
    /// The query string could not be parsed.
    #[error("parse error: {0}")]
    Parse(String),

    /// A pipeline query had an invalid stage ordering or combination.
    #[error("invalid pipeline: {0}")]
    InvalidPipeline(String),

    /// An action (insert / upsert / delete) was misapplied to a pipeline.
    #[error("query error: {0}")]
    Query(String),

    // ── Network / Protocol ────────────────────────────────────────
    /// An I/O error occurred during network communication.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// The broadcast channel for live subscriptions has lagged or closed.
    #[error("subscription error: {0}")]
    Subscription(String),

    // ── Security / Auth ───────────────────────────────────────────
    /// Authentication via symmetric key or mTLS failed.
    #[error("authentication failed: {reason}")]
    AuthFailed { reason: String },

    /// The client's capabilities do not allow the requested operation.
    #[error("insufficient capabilities")]
    InsufficientCapabilities,

    /// The client's stream rules do not allow access to this stream.
    #[error("permission denied for stream `{stream}`")]
    PermissionDenied { stream: String },

    // ── Serialization ─────────────────────────────────────────────
    /// MessagePack or JSON serialization/deserialization failed.
    #[error("serialization error: {0}")]
    Serialization(String),

    // ── Internal ──────────────────────────────────────────────────
    /// A Tokio join error or async coordination failure.
    #[error("internal error: {0}")]
    Internal(String),

    /// The flusher thread terminated unexpectedly.
    #[error("ring buffer flusher terminated")]
    FlusherTerminated,

    // ── Recovery ──────────────────────────────────────────────────
    /// A segment file could not be locked within the configured timeout.
    #[error("timed out locking segment {segment_id} at {path} (lock held by another process?)")]
    SegmentLockTimeout { segment_id: u64, path: String },

    /// Strict recovery mode: a CRC mismatch was detected and recovery was aborted.
    #[error(
        "strict mode: CRC mismatch in segment {segment_id} at offset {offset} — recovery aborted. Use default mode to auto-truncate or --repair to create a backup first."
    )]
    StrictCrcMismatch { segment_id: u64, offset: u64 },

    /// Normal recovery found valid frames stranded after a torn region. It will
    /// not truncate them; the operator must run offline repair.
    #[error(
        "segment {segment_id} has a torn region at offset {offset} followed by {stranded} valid stranded frame(s). Unrecoverable key(s): {keys}. Refusing to truncate; run `liven start --repair` to salvage them."
    )]
    RecoveryRequired {
        segment_id: u64,
        offset: u64,
        stranded: usize,
        keys: String,
    },

    /// `--repair` would truncate a corrupted frame whose metadata is encrypted,
    /// so the key it belongs to cannot be identified to stop an older version
    /// resurfacing. The operator must opt in explicitly.
    #[error(
        "segment {segment_id} at offset {offset}: the corrupted frame has encrypted metadata, so its key cannot be identified; truncating could leave an older value of that key live. Re-run with --accept-stale-risk to accept this risk."
    )]
    StaleRiskNotAccepted { segment_id: u64, offset: u64 },

    // ── On-disk format ────────────────────────────────────────────
    /// A segment uses an on-disk format this build cannot read. Recovery must
    /// never treat it as a torn v1 tail, or it could truncate valid data.
    #[error(
        "segment {segment_id} uses an unsupported on-disk format ({detail}); refusing to open it"
    )]
    UnsupportedFormatVersion { segment_id: u64, detail: String },

    /// A v2 segment header failed CRC or field validation.
    #[error("segment {segment_id} has a corrupt v2 header; refusing to open it")]
    CorruptSegmentHeader { segment_id: u64 },

    /// A frame carries the encrypted-payload flag, which this build cannot read.
    #[error(
        "segment {segment_id} offset {offset}: payload is encrypted (flag 0x08); open it with a Liven version that supports encryption and provide the segment key"
    )]
    EncryptedPayloadUnsupported { segment_id: u64, offset: u64 },

    /// A v2 segment's embedded id disagrees with its filename.
    #[error(
        "segment file for id {segment_id} declares id {declared_id} in its header; refusing to open it"
    )]
    SegmentIdMismatch { segment_id: u64, declared_id: u64 },
}

pub type Result<T> = std::result::Result<T, LivenError>;

/// A stable, surface-neutral error payload.
///
/// REST, WebSocket and native TCP all derive their response from this type, so
/// the same failure reports the same `code` everywhere. Wire representations
/// stay backward compatible: REST keeps its status code and human-readable
/// body (plus an `x-liven-error-code` header), WebSocket adds an optional
/// `code` field, and native TCP keeps `LivenFrame::Err(String)`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WireError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
}

impl WireError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: impl Into<String>) -> Self {
        self.details = Some(details.into());
        self
    }

    /// Stable machine-readable code for a core error.
    pub fn code_for(err: &LivenError) -> &'static str {
        match err {
            LivenError::Storage(_) => "storage_error",
            LivenError::PointerOutOfBounds { .. } => "pointer_out_of_bounds",
            LivenError::PayloadOutOfBounds { .. } => "payload_out_of_bounds",
            LivenError::CrcMismatch { .. } => "crc_mismatch",
            LivenError::PayloadTooShort { .. } => "payload_too_short",
            LivenError::DiskFull => "disk_full",
            LivenError::StreamLimitExceeded { .. } => "stream_limit_exceeded",
            LivenError::IndexRamLimitExceeded { .. } => "index_ram_limit_exceeded",
            LivenError::BatchIndexRamLimitExceeded { .. } => "batch_index_ram_limit_exceeded",
            LivenError::NamespaceIndexRamLimitExceeded { .. } => {
                "namespace_index_ram_limit_exceeded"
            }
            LivenError::StreamNotFound { .. } => "stream_not_found",
            LivenError::KeyAlreadyExists { .. } => "key_already_exists",
            LivenError::KeyTooLong { .. } => "key_too_long",
            LivenError::Config(_) => "config_error",
            LivenError::Encryption(_) => "encryption_error",
            LivenError::Integrity(_) => "integrity_error",
            LivenError::Parse(_) => "parse_error",
            LivenError::InvalidPipeline(_) => "invalid_pipeline",
            LivenError::Query(_) => "query_error",
            LivenError::Io(_) => "io_error",
            LivenError::Subscription(_) => "subscription_error",
            LivenError::AuthFailed { .. } => "auth_failed",
            LivenError::InsufficientCapabilities => "insufficient_capabilities",
            LivenError::PermissionDenied { .. } => "permission_denied",
            LivenError::Serialization(_) => "serialization_error",
            LivenError::Internal(_) => "internal_error",
            LivenError::FlusherTerminated => "flusher_terminated",
            LivenError::SegmentLockTimeout { .. } => "segment_lock_timeout",
            LivenError::StrictCrcMismatch { .. } => "strict_crc_mismatch",
            LivenError::RecoveryRequired { .. } => "recovery_required",
            LivenError::StaleRiskNotAccepted { .. } => "stale_risk_not_accepted",
            LivenError::UnsupportedFormatVersion { .. } => "unsupported_format_version",
            LivenError::CorruptSegmentHeader { .. } => "corrupt_segment_header",
            LivenError::EncryptedPayloadUnsupported { .. } => "encrypted_payload_unsupported",
            LivenError::SegmentIdMismatch { .. } => "segment_id_mismatch",
        }
    }

    pub fn from_liven(err: &LivenError) -> Self {
        Self::new(Self::code_for(err), err.to_string())
    }

    /// Flatten to the single string used by `LivenFrame::Err`.
    pub fn into_message(self) -> String {
        match self.details {
            Some(details) => format!("{} ({}): {}", self.code, details, self.message),
            None => format!("{}: {}", self.code, self.message),
        }
    }
}

impl From<String> for LivenError {
    fn from(s: String) -> Self {
        LivenError::Storage(s)
    }
}

impl From<crate::storage::ring_buffer::AckError> for LivenError {
    fn from(e: crate::storage::ring_buffer::AckError) -> Self {
        match e {
            crate::storage::ring_buffer::AckError::IndexRam {
                max_bytes,
                current_bytes,
                key,
                namespace,
            } => match (namespace, key) {
                (Some(namespace), _) => LivenError::NamespaceIndexRamLimitExceeded {
                    namespace,
                    max_bytes,
                    current_bytes,
                },
                (None, Some(key)) => LivenError::BatchIndexRamLimitExceeded {
                    key,
                    max_bytes,
                    current_bytes,
                },
                (None, None) => LivenError::IndexRamLimitExceeded {
                    max_bytes,
                    current_bytes,
                },
            },
            crate::storage::ring_buffer::AckError::Message(m) => LivenError::Storage(m),
        }
    }
}

impl From<&str> for LivenError {
    fn from(s: &str) -> Self {
        LivenError::Storage(s.to_string())
    }
}

/// Convenience macro to create a `LivenError::Storage` from a format string.
#[macro_export]
macro_rules! storage_err {
    ($fmt:literal $(, $arg:expr)* $(,)?) => {
        $crate::error::LivenError::Storage(format!($fmt $(, $arg)*))
    };
}

/// Convenience macro to create a `LivenError::Io` from a format string.
#[macro_export]
macro_rules! io_err {
    ($fmt:literal $(, $arg:expr)* $(,)?) => {
        $crate::error::LivenError::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!($fmt $(, $arg)*),
        ))
    };
}
