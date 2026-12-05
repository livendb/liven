//! Sealed-segment footer (Phase 2, increment 3).
//!
//! A footer is written at seal, after the frames, for segments whose metadata is
//! encrypted. It records one keyed key-identity token per frame so `--repair`
//! can identify the key of an unreadable frame without decrypting metadata.
//!
//! Layout:
//!
//! ```text
//! body:
//!   magic[8]="LIVFOOT1" | version[u16]=1 | flags[u16] | token_len[u8]=16
//!   | reserved[3] | segment_id[u64] | frame_count[u64] | frames_hash[32]
//!   | entry_count[u64] | entries[entry_count]   (28 bytes each)
//!   | crc32[u32]                                  (over the body above)
//! entry: seq_id[u64] | key_index[u32] | token[16]
//! trailer (last 8 bytes of the file):
//!   footer_len[u32] | trailer_magic[u32]="LFTR"
//! ```
//!
//! `frames_hash` is BLAKE3 over the segment header + frames (not the footer).
//! The integrity manifest's content hash covers the whole file, including the
//! footer, so the footer is tamper-evident through the manifest/anchors. The
//! CRC here detects accidental corruption during recovery and repair.

use crate::error::LivenError;

pub const FOOTER_MAGIC: [u8; 8] = *b"LIVFOOT1";
pub const FOOTER_VERSION: u16 = 1;
pub const FOOTER_FLAG_TOKENS: u16 = 0x0001;
pub const TOKEN_LEN: usize = 16;
pub const TRAILER_MAGIC: [u8; 4] = *b"LFTR";
pub const TRAILER_LEN: usize = 8;

const HEADER_LEN: usize = 8 + 2 + 2 + 1 + 3 + 8 + 8 + 32 + 8;
const ENTRY_LEN: usize = 8 + 4 + TOKEN_LEN;
const CRC_LEN: usize = 4;
const MIN_BODY_LEN: usize = HEADER_LEN + CRC_LEN;

/// Encoded footer length for `entry_count` tokens (body + trailer).
pub fn encoded_len(entry_count: usize) -> usize {
    HEADER_LEN + entry_count * ENTRY_LEN + CRC_LEN + TRAILER_LEN
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FooterEntry {
    pub seq_id: u64,
    pub key_index: u32,
    pub token: [u8; TOKEN_LEN],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Footer {
    pub segment_id: u64,
    pub frame_count: u64,
    pub frames_hash: [u8; 32],
    pub entries: Vec<FooterEntry>,
}

impl Footer {
    /// Encode the body and trailer. `frames_hash` must be the hash over the
    /// header + frames (callers obtain it before the footer is written).
    pub fn encode(&self) -> Vec<u8> {
        let body_len = HEADER_LEN + self.entries.len() * ENTRY_LEN + CRC_LEN;
        let total = body_len + TRAILER_LEN;
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&FOOTER_MAGIC);
        out.extend_from_slice(&FOOTER_VERSION.to_be_bytes());
        out.extend_from_slice(&FOOTER_FLAG_TOKENS.to_be_bytes());
        out.push(TOKEN_LEN as u8);
        out.extend_from_slice(&[0u8; 3]);
        out.extend_from_slice(&self.segment_id.to_be_bytes());
        out.extend_from_slice(&self.frame_count.to_be_bytes());
        out.extend_from_slice(&self.frames_hash);
        out.extend_from_slice(&(self.entries.len() as u64).to_be_bytes());
        for entry in &self.entries {
            out.extend_from_slice(&entry.seq_id.to_be_bytes());
            out.extend_from_slice(&entry.key_index.to_be_bytes());
            out.extend_from_slice(&entry.token);
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        out.extend_from_slice(&(total as u32).to_be_bytes());
        out.extend_from_slice(&TRAILER_MAGIC);
        out
    }

    /// Decode a footer body (without the 8-byte trailer).
    pub fn decode(body: &[u8]) -> crate::error::Result<Self> {
        if body.len() < MIN_BODY_LEN {
            return Err(LivenError::Serialization(
                "segment footer is truncated".to_string(),
            ));
        }
        let crc_at = body.len() - CRC_LEN;
        let declared = u32::from_be_bytes(body[crc_at..].try_into().unwrap());
        if crc32fast::hash(&body[..crc_at]) != declared {
            return Err(LivenError::Serialization(
                "segment footer CRC mismatch".to_string(),
            ));
        }
        if body[..8] != FOOTER_MAGIC {
            return Err(LivenError::Serialization(
                "segment footer magic mismatch".to_string(),
            ));
        }
        let version = u16::from_be_bytes([body[8], body[9]]);
        if version != FOOTER_VERSION {
            return Err(LivenError::Serialization(format!(
                "unsupported segment footer version {version}"
            )));
        }
        let token_len = body[12] as usize;
        if token_len != TOKEN_LEN {
            return Err(LivenError::Serialization(format!(
                "unsupported footer token length {token_len}"
            )));
        }
        let mut cur = Cursor::new(&body[16..crc_at]);
        let segment_id = cur.u64()?;
        let frame_count = cur.u64()?;
        let frames_hash = cur.hash()?;
        let entry_count = cur.u64()? as usize;
        let remaining = (crc_at - HEADER_LEN) / ENTRY_LEN;
        if entry_count != remaining {
            return Err(LivenError::Serialization(
                "segment footer entry count does not match its length".to_string(),
            ));
        }
        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            let seq_id = cur.u64()?;
            let key_index = cur.u32()?;
            let token = cur.token()?;
            entries.push(FooterEntry {
                seq_id,
                key_index,
                token,
            });
        }
        Ok(Self {
            segment_id,
            frame_count,
            frames_hash,
            entries,
        })
    }

    /// Parse a footer from the end of a segment image. `Ok(None)` means the file
    /// has no trailer magic (so it is not a sealed footer-bearing segment).
    pub fn parse_from_end(bytes: &[u8]) -> crate::error::Result<Option<(Self, u64)>> {
        if bytes.len() < TRAILER_LEN {
            return Ok(None);
        }
        let trailer = &bytes[bytes.len() - TRAILER_LEN..];
        if trailer[4..8] != TRAILER_MAGIC {
            return Ok(None);
        }
        let total = u32::from_be_bytes(trailer[..4].try_into().unwrap()) as usize;
        if total < MIN_BODY_LEN + TRAILER_LEN || total > bytes.len() {
            return Err(LivenError::Serialization(
                "segment footer length is invalid".to_string(),
            ));
        }
        let start = bytes.len() - total;
        let body = &bytes[start..bytes.len() - TRAILER_LEN];
        let footer = Self::decode(body)?;
        Ok(Some((footer, start as u64)))
    }

    /// Convenience for callers holding a whole segment image.
    pub fn find(bytes: &[u8]) -> Option<(Self, u64)> {
        Self::parse_from_end(bytes).ok().flatten()
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> crate::error::Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| {
            LivenError::Serialization("segment footer length overflow".to_string())
        })?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| LivenError::Serialization("segment footer is truncated".to_string()))?;
        self.pos = end;
        Ok(slice)
    }

    fn u32(&mut self) -> crate::error::Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> crate::error::Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn hash(&mut self) -> crate::error::Result<[u8; 32]> {
        Ok(self.take(32)?.try_into().unwrap())
    }

    fn token(&mut self) -> crate::error::Result<[u8; TOKEN_LEN]> {
        Ok(self.take(TOKEN_LEN)?.try_into().unwrap())
    }
}
