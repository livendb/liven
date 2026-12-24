use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Hard encoding limit for a key (u16 length on disk).
pub const MAX_ENCODED_COMPONENT_BYTES: usize = u16::MAX as usize;
/// Default per-record key cap; overridable via `limits.max_key_bytes`.
pub const DEFAULT_MAX_KEY_BYTES: usize = 1024;
/// Default cap for one namespace path component; overridable via
/// `limits.max_namespace_component_bytes`.
pub const DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES: usize = 256;
/// Default number of distinct streams allowed per namespace. The global index
/// RAM budget remains the hard bound; this is a soft per-tenant guard.
pub const DEFAULT_MAX_STREAMS_PER_NAMESPACE: usize = 1024;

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
                max: MAX_ENCODED_COMPONENT_BYTES,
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

/// Maximum namespace depth (`org → user → agent → session`).
pub const MAX_NAMESPACE_DEPTH: usize = 4;

/// Order-preserving, binary-safe primary-index key.
///
/// Layout: `ns_count u8 | (len u16 | component)* | stream_len u16 | stream
/// | key bytes`. The final key component is unprefixed so lexicographic order
/// over the encoded bytes is key order within a (namespace, stream).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct IndexKey(Vec<u8>);

impl IndexKey {
    pub fn new(namespace: &[String], stream: &str, key: &[u8]) -> crate::error::Result<Self> {
        let namespace_len = Self::encoded_namespace_len(namespace)?;
        if stream.len() > MAX_ENCODED_COMPONENT_BYTES {
            return Err(crate::error::LivenError::KeyTooLong {
                len: stream.len(),
                key: stream.chars().take(64).collect(),
                max: MAX_ENCODED_COMPONENT_BYTES,
            });
        }
        let capacity = namespace_len
            .checked_add(2)
            .and_then(|len| len.checked_add(stream.len()))
            .and_then(|len| len.checked_add(key.len()))
            .ok_or_else(|| {
                crate::error::LivenError::Storage(
                    "encoded index key exceeds maximum length".to_string(),
                )
            })?;
        let mut out = Vec::with_capacity(capacity);
        Self::write_namespace(namespace, &mut out);
        out.extend_from_slice(&(stream.len() as u16).to_be_bytes());
        out.extend_from_slice(stream.as_bytes());
        out.extend_from_slice(key);
        Ok(Self(out))
    }

    fn encoded_namespace_len(namespace: &[String]) -> crate::error::Result<usize> {
        if namespace.len() > MAX_NAMESPACE_DEPTH {
            return Err(crate::error::LivenError::Query(format!(
                "namespace depth {} exceeds the maximum of {MAX_NAMESPACE_DEPTH}",
                namespace.len()
            )));
        }
        let mut len = 1usize;
        for component in namespace {
            if component.len() > MAX_ENCODED_COMPONENT_BYTES {
                return Err(crate::error::LivenError::KeyTooLong {
                    len: component.len(),
                    key: component.chars().take(64).collect(),
                    max: MAX_ENCODED_COMPONENT_BYTES,
                });
            }
            len += 2 + component.len();
        }
        Ok(len)
    }

    /// Prefix covering every key in `(namespace, stream)`.
    pub fn stream_prefix(namespace: &[String], stream: &str) -> crate::error::Result<Self> {
        Self::new(namespace, stream, &[])
    }

    /// Prefix covering every stream in `namespace`.
    pub fn namespace_prefix(namespace: &[String]) -> crate::error::Result<Self> {
        Self::encode_namespace(namespace).map(Self)
    }

    /// Encode the `(namespace, stream)` prefix into a reusable buffer. Used by
    /// replay to look up per-stream state without allocating a key per frame.
    pub(crate) fn encode_stream_prefix_into(
        namespace: &[String],
        stream: &str,
        out: &mut Vec<u8>,
    ) -> crate::error::Result<()> {
        if stream.len() > MAX_ENCODED_COMPONENT_BYTES {
            return Err(crate::error::LivenError::KeyTooLong {
                len: stream.len(),
                key: stream.chars().take(64).collect(),
                max: MAX_ENCODED_COMPONENT_BYTES,
            });
        }
        out.clear();
        Self::encode_namespace_into(namespace, out)?;
        out.extend_from_slice(&(stream.len() as u16).to_be_bytes());
        out.extend_from_slice(stream.as_bytes());
        Ok(())
    }

    /// Append caller key bytes to this stream prefix to form a full index key.
    pub(crate) fn append_key(&self, key: &[u8]) -> Self {
        let mut out = Vec::with_capacity(self.0.len() + key.len());
        out.extend_from_slice(&self.0);
        out.extend_from_slice(key);
        Self(out)
    }

    fn encode_namespace(namespace: &[String]) -> crate::error::Result<Vec<u8>> {
        let len = Self::encoded_namespace_len(namespace)?;
        let mut out = Vec::with_capacity(len);
        Self::write_namespace(namespace, &mut out);
        Ok(out)
    }

    fn encode_namespace_into(namespace: &[String], out: &mut Vec<u8>) -> crate::error::Result<()> {
        let len = Self::encoded_namespace_len(namespace)?;
        out.clear();
        out.reserve(len);
        Self::write_namespace(namespace, out);
        Ok(())
    }

    /// Writes an already validated namespace encoding.
    fn write_namespace(namespace: &[String], out: &mut Vec<u8>) {
        out.push(namespace.len() as u8);
        for component in namespace {
            out.extend_from_slice(&(component.len() as u16).to_be_bytes());
            out.extend_from_slice(component.as_bytes());
        }
    }

    /// Rebuild a key from its on-disk encoded bytes. Validates the namespace
    /// and stream framing so a corrupt snapshot cannot manufacture a malformed
    /// index key.
    pub fn from_encoded(bytes: Vec<u8>) -> crate::error::Result<Self> {
        let key = Self(bytes);
        let mut pos = 1usize;
        let Some(&count) = key.0.first() else {
            return Err(crate::error::LivenError::Serialization(
                "empty encoded index key".to_string(),
            ));
        };
        if count as usize > MAX_NAMESPACE_DEPTH {
            return Err(crate::error::LivenError::Serialization(
                "snapshot index key exceeds namespace depth".to_string(),
            ));
        }
        for _ in 0..count as usize {
            let Some(len) = key.0.get(pos..pos + 2) else {
                return Err(crate::error::LivenError::Serialization(
                    "truncated snapshot namespace".to_string(),
                ));
            };
            let len = u16::from_be_bytes([len[0], len[1]]) as usize;
            pos += 2;
            if key.0.get(pos..pos + len).is_none() {
                return Err(crate::error::LivenError::Serialization(
                    "truncated snapshot namespace component".to_string(),
                ));
            }
            pos += len;
        }
        let Some(len) = key.0.get(pos..pos + 2) else {
            return Err(crate::error::LivenError::Serialization(
                "truncated snapshot stream".to_string(),
            ));
        };
        let len = u16::from_be_bytes([len[0], len[1]]) as usize;
        pos += 2;
        if key.0.get(pos..pos + len).is_none() {
            return Err(crate::error::LivenError::Serialization(
                "truncated snapshot stream name".to_string(),
            ));
        }
        Ok(key)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// True when `other` is inside this prefix.
    pub fn is_prefix_of(&self, other: &IndexKey) -> bool {
        other.0.starts_with(&self.0)
    }

    /// Decode `(namespace, stream)` from a full key or a stream prefix.
    pub fn decode_stream(&self) -> Option<(Vec<String>, String)> {
        let mut pos = 0usize;
        let count = *self.0.first()? as usize;
        pos += 1;
        let mut namespace = Vec::with_capacity(count);
        for _ in 0..count {
            let len = u16::from_be_bytes([*self.0.get(pos)?, *self.0.get(pos + 1)?]) as usize;
            pos += 2;
            namespace.push(
                std::str::from_utf8(self.0.get(pos..pos + len)?)
                    .ok()?
                    .to_string(),
            );
            pos += len;
        }
        let len = u16::from_be_bytes([*self.0.get(pos)?, *self.0.get(pos + 1)?]) as usize;
        pos += 2;
        let stream = std::str::from_utf8(self.0.get(pos..pos + len)?)
            .ok()?
            .to_string();
        Some((namespace, stream))
    }

    /// The caller key bytes (after the namespace and stream).
    pub fn key_bytes(&self) -> Option<&[u8]> {
        let mut pos = 0usize;
        let count = *self.0.first()? as usize;
        pos += 1;
        for _ in 0..count {
            let len = u16::from_be_bytes([*self.0.get(pos)?, *self.0.get(pos + 1)?]) as usize;
            pos += 2 + len;
        }
        let len = u16::from_be_bytes([*self.0.get(pos)?, *self.0.get(pos + 1)?]) as usize;
        pos += 2 + len;
        self.0.get(pos..)
    }

    /// The namespace+stream prefix of this full key (everything before the
    /// caller key). Used to key per-stream derived indexes.
    pub fn stream_prefix_of(&self) -> IndexKey {
        let mut pos = 1usize;
        let count = self.0.first().copied().unwrap_or(0) as usize;
        for _ in 0..count {
            if pos + 2 > self.0.len() {
                return Self(self.0[..1].to_vec());
            }
            let len = u16::from_be_bytes([self.0[pos], self.0[pos + 1]]) as usize;
            pos += 2 + len;
        }
        if pos + 2 <= self.0.len() {
            let len = u16::from_be_bytes([self.0[pos], self.0[pos + 1]]) as usize;
            pos += 2 + len;
        }
        Self(self.0[..pos.min(self.0.len())].to_vec())
    }

    /// Collision-free, human-printable identity for in-flight reservations.
    pub fn token(&self) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(self.0.len() * 2);
        for b in &self.0 {
            let _ = write!(out, "{b:02x}");
        }
        out
    }

    /// Human label for logs and recovery reports.
    pub fn label(&self) -> String {
        match self.decode_stream() {
            Some((ns, stream)) => {
                let key = self
                    .key_bytes()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .unwrap_or_default();
                if ns.is_empty() {
                    format!("{stream}:{key}")
                } else {
                    format!("{}/{}:{key}", ns.join("/"), stream)
                }
            }
            None => String::from("<invalid-key>"),
        }
    }
}

impl std::fmt::Debug for IndexKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.decode_stream() {
            Some((ns, stream)) => write!(f, "IndexKey({ns:?}, {stream:?})"),
            None => write!(f, "IndexKey({} bytes)", self.0.len()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_encodes_exact_layout_and_preserves_validation_order() {
        let key = IndexKey::new(&[], "s", b"k").unwrap();
        assert_eq!(key.as_bytes(), &[0, 0, 1, b's', b'k']);

        let nested = vec!["org".to_string(), "user".to_string()];
        let key = IndexKey::new(&nested, "stream", b"key").unwrap();
        let mut expected = vec![2u8];
        expected.extend_from_slice(&[0, 3, b'o', b'r', b'g']);
        expected.extend_from_slice(&[0, 4, b'u', b's', b'e', b'r']);
        expected.extend_from_slice(&[0, 6]);
        expected.extend_from_slice(b"stream");
        expected.extend_from_slice(b"key");
        assert_eq!(key.as_bytes(), expected.as_slice());
        assert_eq!(
            key.decode_stream().unwrap(),
            (nested.clone(), "stream".to_string())
        );
        assert_eq!(key.key_bytes().unwrap(), b"key");

        // Namespace validation still runs before stream validation.
        let too_deep: Vec<String> = (0..=MAX_NAMESPACE_DEPTH).map(|i| format!("n{i}")).collect();
        let too_long_stream = "x".repeat(MAX_ENCODED_COMPONENT_BYTES + 1);
        let err = IndexKey::new(&too_deep, &too_long_stream, b"k").unwrap_err();
        assert!(matches!(err, crate::error::LivenError::Query(_)), "{err:?}");

        let long_component = "c".repeat(MAX_ENCODED_COMPONENT_BYTES + 1);
        let err = IndexKey::new(&[long_component.clone()], &too_long_stream, b"k").unwrap_err();
        match err {
            crate::error::LivenError::KeyTooLong { len, .. } => {
                assert_eq!(len, long_component.len());
            }
            other => panic!("expected component KeyTooLong, got {other:?}"),
        }

        let err = IndexKey::new(&nested, &too_long_stream, b"k").unwrap_err();
        match err {
            crate::error::LivenError::KeyTooLong { len, .. } => {
                assert_eq!(len, too_long_stream.len());
            }
            other => panic!("expected stream KeyTooLong, got {other:?}"),
        }
    }

    #[test]
    fn stream_prefixes_and_ordering_are_unchanged() {
        let ns = vec!["org".to_string()];
        let prefix = IndexKey::stream_prefix(&ns, "s").unwrap();
        let a = IndexKey::new(&ns, "s", b"a").unwrap();
        let b = IndexKey::new(&ns, "s", b"b").unwrap();
        let other = IndexKey::new(&ns, "ss", b"a").unwrap();

        assert!(prefix.is_prefix_of(&a));
        assert!(prefix.is_prefix_of(&b));
        assert!(!prefix.is_prefix_of(&other));
        assert!(a < b);
        assert_eq!(a.stream_prefix_of(), prefix);
        assert_eq!(prefix.stream_prefix_of(), prefix);
        assert_eq!(
            IndexKey::namespace_prefix(&ns).unwrap().as_bytes(),
            &[1, 0, 3, b'o', b'r', b'g']
        );
    }
}
