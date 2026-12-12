//! Encryption abstraction shared by the storage engine.
//!
//! The storage layer is always compiled with this module so it can hold an
//! optional [`Cipher`] and an [`EncryptionMode`] regardless of whether the
//! `crypto` cargo feature is enabled. The concrete cipher lives in
//! [`crate::crypto`] (feature `crypto`).

/// Whether at-rest encryption is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EncryptionMode {
    /// Never encrypt. Encrypted frames cannot be read.
    #[default]
    Off,
    /// Encrypt new writes; read both plaintext and encrypted frames.
    On,
    /// Require a key at startup, encrypt all writes, and report remaining
    /// plaintext frames (but still read them unless strict recovery is set).
    Required,
}

impl EncryptionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            EncryptionMode::Off => "off",
            EncryptionMode::On => "on",
            EncryptionMode::Required => "required",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Some(EncryptionMode::Off),
            "on" => Some(EncryptionMode::On),
            "required" => Some(EncryptionMode::Required),
            _ => None,
        }
    }

    pub fn encrypts_writes(self) -> bool {
        !matches!(self, EncryptionMode::Off)
    }
}

/// The associated data for one frame's AEAD. `crc32` is deliberately excluded
/// (it covers the ciphertext); `segment_id` is excluded too (rollback/reordering
/// is the hash chain's job). `metadata` is the cleartext
/// `stream_len|stream|key_len|key|ns` prefix.
#[derive(Debug, Clone, Copy)]
pub struct AadContext<'a> {
    pub seq_id: u64,
    pub timestamp: i64,
    pub type_tag: u8,
    pub flags: u8,
    pub payload_len: u32,
    pub metadata: &'a [u8],
}

impl AadContext<'_> {
    /// Serialize the AAD bound into the AEAD tag: the frame header without CRC,
    /// then the caller appends suite + key index + metadata.
    pub fn header_bytes(&self) -> [u8; 22] {
        let mut out = [0u8; 22];
        out[..8].copy_from_slice(&self.seq_id.to_be_bytes());
        out[8..16].copy_from_slice(&self.timestamp.to_be_bytes());
        out[16] = self.type_tag;
        out[17] = self.flags;
        out[18..22].copy_from_slice(&self.payload_len.to_be_bytes());
        out
    }
}

/// Ciphertext envelope layout: `suite u8 | key_index u32 BE | nonce[24] | ct`.
pub const ENVELOPE_PREFIX_LEN: usize = 1 + 4 + 24;
/// Authentication tag length for the data AEAD (XChaCha20-Poly1305).
pub const AEAD_TAG_LEN: usize = 16;

/// Sealing supertrait: only types in this crate can implement [`Cipher`].
pub(crate) mod sealed {
    pub trait Sealed {}
}

/// Encrypts/decrypts record values. Implemented by the `crypto` feature and
/// sealed: external crates cannot provide their own implementation.
pub trait Cipher: sealed::Sealed + Send + Sync {
    /// Encrypt `plaintext` for `tenant`. Returns the envelope
    /// `suite | key_index | nonce | ciphertext`.
    fn encrypt(
        &self,
        tenant: &str,
        aad: &AadContext<'_>,
        plaintext: &[u8],
    ) -> crate::error::Result<Vec<u8>>;

    /// Decrypt an envelope produced by [`Cipher::encrypt`].
    fn decrypt(&self, aad: &AadContext<'_>, envelope: &[u8]) -> crate::error::Result<Vec<u8>>;

    /// The key index embedded in an envelope, if parseable.
    fn key_index(&self, envelope: &[u8]) -> Option<u32>;

    /// True when the envelope's key has been shredded (recovery skips it).
    fn key_shredded(&self, envelope: &[u8]) -> bool;

    /// Key-identity token for the sealed-segment footer, computed with the DEK
    /// at `key_index`. Returns `None` when that key is unavailable (for example
    /// after shredding). Implementations derive the token with
    /// `HKDF(DEK, "liven/footer/v1")` so repair can match it to a key by trying
    /// the same DEK. The default is `None` (no footer tokens).
    fn footer_token(&self, key_index: u32, index_key: &[u8]) -> Option<[u8; 16]> {
        let _ = (key_index, index_key);
        None
    }

    /// Destroy the tenant's key material (crypto-shredding). Callers should
    /// drop the tenant's index entries and compact to purge its frames.
    fn shred_tenant(&self, tenant: &str) -> crate::error::Result<()>;

    /// Destroy only the listed keys of `tenant` (restore applies the backup
    /// shred ledger with this). Returns the indices destroyed now and whether
    /// the tenant still has an active key.
    fn shred_key_indices(
        &self,
        tenant: &str,
        indices: &[u32],
    ) -> crate::error::Result<(Vec<u32>, bool)>;

    /// Every `(tenant, key index)` whose key is destroyed. Recorded in the
    /// backup shred ledger so a restore cannot bring those keys back.
    fn shredded_keys(&self) -> Vec<(String, u32)>;

    /// Give `tenant` a new data key for new writes; older keys stay readable.
    /// Returns the new key index.
    fn rotate_tenant_key(&self, tenant: &str) -> crate::error::Result<u32>;

    /// Tenants whose key was destroyed but whose on-disk purge has not been
    /// confirmed complete. Resumed on open.
    fn pending_purges(&self) -> Vec<String>;

    /// Record that the tenant's frames have been purged from disk.
    fn mark_purge_complete(&self, tenant: &str) -> crate::error::Result<()>;
}
