use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Hard encoding limit for a key (u16 length on disk).
pub const MAX_ENCODED_COMPONENT_BYTES: usize = u16::MAX as usize;
/// Default per-record key cap; overridable via `limits.max_key_bytes`.
pub const DEFAULT_MAX_KEY_BYTES: usize = 1024;

/// A record key. UTF-8, variable length. `Arc<str>` makes clones cheap (the
/// flusher and recovery copy keys frequently) without adding a dependency.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamKey(Arc<str>);

impl Default for StreamKey {
    fn default() -> Self {
        Self(Arc::from(""))
    }
}

impl StreamKey {
    /// Validates only the hard encoding limit. The configured
    /// `max_key_bytes` is enforced by `StorageEngine`.
    pub fn from_str(s: &str) -> crate::error::Result<Self> {
        if s.len() > MAX_ENCODED_COMPONENT_BYTES {
            return Err(crate::error::LivenError::KeyTooLong {
                len: s.len(),
                key: s.chars().take(64).collect(),
            });
        }
        Ok(Self(Arc::from(s)))
    }

    pub fn try_new(s: &str) -> crate::error::Result<Self> {
        Self::from_str(s)
    }

    /// Truncate to 32 bytes safely (UTF-8 aware). Used only for generated
    /// labels such as `status` / `count`, never for caller data.
    pub fn from_str_truncated(s: &str) -> Self {
        let mut bytes = s.as_bytes();
        if bytes.len() > 32 {
            bytes = &bytes[..32];
            while std::str::from_utf8(bytes).is_err() && !bytes.is_empty() {
                bytes = &bytes[..bytes.len() - 1];
            }
        }
        Self(Arc::from(std::str::from_utf8(bytes).unwrap_or("")))
    }

    /// Generate a K-sortable unique 32-byte ASCII key.
    pub fn generate_k_sortable() -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        let ts_hex = format!("{:016x}", now);
        let mut rand_bytes = [0u8; 8];
        use rand::RngCore;
        rand::thread_rng().fill_bytes(&mut rand_bytes);
        let rand_hex = format!("{:016x}", u64::from_be_bytes(rand_bytes));
        Self(Arc::from(format!("{ts_hex}{rand_hex}")))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for StreamKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::fmt::Debug for StreamKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StreamKey({:?})", self.0)
    }
}

impl Serialize for StreamKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for StreamKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        StreamKey::from_str(&s).map_err(serde::de::Error::custom)
    }
}
