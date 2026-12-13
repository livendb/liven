//! Sealed-prefix index snapshots (Phase 2).
//!
//! A snapshot stores live primary entries and timestamp-index entries whose
//! `LogPointer` lives in a sealed segment. The active segment is deliberately
//! omitted; recovery replays it after installing the snapshot.

use super::key::IndexKey;
use crate::error::LivenError;
use crate::types::LogPointer;

pub const SNAPSHOT_MAGIC: [u8; 8] = *b"LIVSNAP1";
pub const SNAPSHOT_VERSION: u16 = 2;
pub const SNAPSHOT_FLAG_ENCRYPTED: u8 = 0x01;
pub const SNAPSHOT_HEADER_LEN: usize = 112;

pub type TimestampEntries = Vec<(i64, u64, LogPointer)>;
pub type StreamTimestamps = Vec<(IndexKey, TimestampEntries)>;

#[derive(Debug, Clone, Default)]
pub struct SnapshotData {
    /// Highest log sequence whose effect is fully captured by this snapshot.
    /// Recovery replays frames with `seq_id > watermark`.
    pub watermark: u64,
    /// Segment that was active when the snapshot was taken. Its length is
    /// mutable (it keeps accepting appends), so it is excluded from the
    /// segment-set hash; only its existence is required on load.
    pub active_id: u64,
    pub created_ms: i64,
    pub highest_timestamp: i64,
    pub segment_set_hash: [u8; 32],
    pub primary: Vec<(IndexKey, LogPointer)>,
    pub streams: Vec<IndexKey>,
    pub timestamps: StreamTimestamps,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotHeader {
    pub flags: u8,
    pub suite: u8,
    pub watermark: u64,
    pub created_ms: i64,
    pub highest_timestamp: i64,
    pub segment_set_hash: [u8; 32],
    pub payload_len: u32,
    pub payload_crc32: u32,
    pub payload_hash: [u8; 32],
}

impl SnapshotHeader {
    pub fn encode(&self) -> [u8; SNAPSHOT_HEADER_LEN] {
        let mut buf = [0u8; SNAPSHOT_HEADER_LEN];
        buf[0..8].copy_from_slice(&SNAPSHOT_MAGIC);
        buf[8..10].copy_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
        buf[10] = self.flags;
        buf[11] = self.suite;
        buf[12..20].copy_from_slice(&self.watermark.to_be_bytes());
        buf[20..28].copy_from_slice(&self.created_ms.to_be_bytes());
        buf[28..36].copy_from_slice(&self.highest_timestamp.to_be_bytes());
        buf[36..68].copy_from_slice(&self.segment_set_hash);
        buf[68..72].copy_from_slice(&self.payload_len.to_be_bytes());
        buf[72..76].copy_from_slice(&self.payload_crc32.to_be_bytes());
        buf[76..108].copy_from_slice(&self.payload_hash);
        let crc = crc32fast::hash(&buf[..108]);
        buf[108..112].copy_from_slice(&crc.to_be_bytes());
        buf
    }

    pub fn decode(bytes: &[u8]) -> crate::error::Result<Self> {
        if bytes.len() < SNAPSHOT_HEADER_LEN {
            return Err(LivenError::Serialization(
                "snapshot header is truncated".to_string(),
            ));
        }
        if bytes[..8] != SNAPSHOT_MAGIC {
            return Err(LivenError::Serialization(
                "snapshot magic mismatch".to_string(),
            ));
        }
        let version = u16::from_be_bytes([bytes[8], bytes[9]]);
        if version != SNAPSHOT_VERSION {
            return Err(LivenError::Serialization(format!(
                "unsupported snapshot version {version}"
            )));
        }
        let declared = u32::from_be_bytes([bytes[108], bytes[109], bytes[110], bytes[111]]);
        if crc32fast::hash(&bytes[..108]) != declared {
            return Err(LivenError::Serialization(
                "snapshot header CRC mismatch".to_string(),
            ));
        }
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&bytes[76..108]);
        let mut set_hash = [0u8; 32];
        set_hash.copy_from_slice(&bytes[36..68]);
        Ok(Self {
            flags: bytes[10],
            suite: bytes[11],
            watermark: u64::from_be_bytes(bytes[12..20].try_into().unwrap()),
            created_ms: i64::from_be_bytes(bytes[20..28].try_into().unwrap()),
            highest_timestamp: i64::from_be_bytes(bytes[28..36].try_into().unwrap()),
            segment_set_hash: set_hash,
            payload_len: u32::from_be_bytes(bytes[68..72].try_into().unwrap()),
            payload_crc32: u32::from_be_bytes(bytes[72..76].try_into().unwrap()),
            payload_hash: hash,
        })
    }
}

pub fn encode_payload(data: &SnapshotData) -> Vec<u8> {
    let mut out = Vec::new();
    put_u64(&mut out, data.active_id);
    put_u32(&mut out, data.primary.len() as u32);
    for (key, pointer) in &data.primary {
        put_bytes(&mut out, key.as_bytes());
        put_u64(&mut out, pointer.segment_id);
        put_u64(&mut out, pointer.file_offset);
        put_u64(&mut out, pointer.seq_id);
        put_i64(&mut out, pointer.timestamp);
    }
    put_u32(&mut out, data.streams.len() as u32);
    for stream in &data.streams {
        put_bytes(&mut out, stream.as_bytes());
    }
    put_u32(&mut out, data.timestamps.len() as u32);
    for (stream, entries) in &data.timestamps {
        put_bytes(&mut out, stream.as_bytes());
        put_u32(&mut out, entries.len() as u32);
        for (timestamp, seq_id, pointer) in entries {
            put_i64(&mut out, *timestamp);
            put_u64(&mut out, *seq_id);
            put_u64(&mut out, pointer.segment_id);
            put_u64(&mut out, pointer.file_offset);
        }
    }
    out
}

pub fn decode_payload(payload: &[u8]) -> crate::error::Result<SnapshotData> {
    let mut cur = Cursor {
        bytes: payload,
        pos: 0,
    };
    let active_id = cur.u64()?;
    let primary_count = cur.u32()? as usize;
    let mut primary = Vec::with_capacity(primary_count.min(1_000_000));
    for _ in 0..primary_count {
        let key = IndexKey::from_encoded(cur.bytes()?)?;
        let segment_id = cur.u64()?;
        let file_offset = cur.u64()?;
        let seq_id = cur.u64()?;
        let timestamp = cur.i64()?;
        primary.push((
            key,
            LogPointer {
                segment_id,
                file_offset,
                seq_id,
                timestamp,
            },
        ));
    }
    let stream_count = cur.u32()? as usize;
    let mut streams = Vec::with_capacity(stream_count.min(1_000_000));
    for _ in 0..stream_count {
        streams.push(IndexKey::from_encoded(cur.bytes()?)?);
    }
    let ts_count = cur.u32()? as usize;
    let mut timestamps = Vec::with_capacity(ts_count.min(1_000_000));
    for _ in 0..ts_count {
        let stream = IndexKey::from_encoded(cur.bytes()?)?;
        let entry_count = cur.u32()? as usize;
        let mut entries = Vec::with_capacity(entry_count.min(1_000_000));
        for _ in 0..entry_count {
            let timestamp = cur.i64()?;
            let seq_id = cur.u64()?;
            let segment_id = cur.u64()?;
            let file_offset = cur.u64()?;
            entries.push((
                timestamp,
                seq_id,
                LogPointer {
                    segment_id,
                    file_offset,
                    seq_id,
                    timestamp,
                },
            ));
        }
        timestamps.push((stream, entries));
    }
    if cur.pos != payload.len() {
        return Err(LivenError::Serialization(
            "snapshot payload has trailing bytes".to_string(),
        ));
    }
    Ok(SnapshotData {
        watermark: 0,
        active_id,
        created_ms: 0,
        highest_timestamp: 0,
        segment_set_hash: [0u8; 32],
        primary,
        streams,
        timestamps,
    })
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> crate::error::Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| {
            LivenError::Serialization("snapshot payload length overflow".to_string())
        })?;
        let slice = self.bytes.get(self.pos..end).ok_or_else(|| {
            LivenError::Serialization("snapshot payload is truncated".to_string())
        })?;
        self.pos = end;
        Ok(slice)
    }

    fn u32(&mut self) -> crate::error::Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> crate::error::Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> crate::error::Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn bytes(&mut self) -> crate::error::Result<Vec<u8>> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }
}
