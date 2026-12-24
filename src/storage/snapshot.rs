//! Sealed-prefix index snapshots (Phase 2).
//!
//! A snapshot stores live primary entries and (v2 only) timestamp-index
//! entries. Version 3 groups primary entries by stream prefix, records the
//! sealed segment list with optional per-segment history summaries, records
//! the active segment's committed offset, and rebuilds timestamp entries
//! exactly from the primary entries on install.

use super::key::IndexKey;
use super::summary::SegmentSummary;
use crate::error::LivenError;
use crate::types::LogPointer;

pub const SNAPSHOT_MAGIC: [u8; 8] = *b"LIVSNAP1";
pub const SNAPSHOT_VERSION_V2: u16 = 2;
pub const SNAPSHOT_VERSION: u16 = 3;
pub const SNAPSHOT_FLAG_ENCRYPTED: u8 = 0x01;
pub const SNAPSHOT_HEADER_LEN: usize = 112;

pub type TimestampEntries = Vec<(i64, u64, LogPointer)>;
pub type StreamTimestamps = Vec<(IndexKey, TimestampEntries)>;

#[derive(Debug, Clone)]
pub struct SnapshotSegment {
    pub id: u64,
    pub file_len: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub compacted: bool,
    pub summary: Option<SegmentSummary>,
}

#[derive(Debug, Clone, Default)]
pub struct SnapshotData {
    pub version: u16,
    /// Highest log sequence whose effect is fully captured by this snapshot.
    /// Recovery replays frames with `seq_id > watermark`.
    pub watermark: u64,
    /// Segment that was active when the snapshot was taken. Its length is
    /// mutable (it keeps accepting appends), so it is excluded from the
    /// segment-set hash; only its existence is required on load.
    pub active_id: u64,
    /// End offset of the active segment at the cut (v3+). Recovery starts the
    /// active-segment replay here instead of rescanning the covered prefix.
    pub active_offset: u64,
    pub created_ms: i64,
    pub highest_timestamp: i64,
    pub segment_set_hash: [u8; 32],
    pub primary: Vec<(IndexKey, LogPointer)>,
    pub streams: Vec<IndexKey>,
    pub timestamps: StreamTimestamps,
    pub sealed_segments: Vec<SnapshotSegment>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotHeader {
    pub version: u16,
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
        buf[8..10].copy_from_slice(&self.version.to_be_bytes());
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
        if version != SNAPSHOT_VERSION_V2 && version != SNAPSHOT_VERSION {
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
            version,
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
    if data.version >= SNAPSHOT_VERSION {
        encode_v3_body(data, &mut out);
    } else {
        encode_v2_body(data, &mut out);
    }
    out
}

fn encode_v2_body(data: &SnapshotData, out: &mut Vec<u8>) {
    put_u32(out, data.primary.len() as u32);
    for (key, pointer) in &data.primary {
        put_bytes(out, key.as_bytes());
        put_pointer(out, pointer);
    }
    put_u32(out, data.streams.len() as u32);
    for stream in &data.streams {
        put_bytes(out, stream.as_bytes());
    }
    put_u32(out, data.timestamps.len() as u32);
    for (stream, entries) in &data.timestamps {
        put_bytes(out, stream.as_bytes());
        put_u32(out, entries.len() as u32);
        for (timestamp, seq_id, pointer) in entries {
            put_i64(out, *timestamp);
            put_u64(out, *seq_id);
            put_u64(out, pointer.segment_id);
            put_u64(out, pointer.file_offset);
        }
    }
}

fn encode_v3_body(data: &SnapshotData, out: &mut Vec<u8>) {
    put_u64(out, data.active_offset);
    // Primary entries grouped by stream: the stream prefix is stored once per
    // group and each entry stores only the caller-key suffix.
    let mut groups: Vec<(IndexKey, Vec<(&IndexKey, &LogPointer)>)> = Vec::new();
    for (key, pointer) in &data.primary {
        let stream = key.stream_prefix_of();
        if let Some((last_stream, entries)) = groups.last_mut()
            && *last_stream == stream
        {
            entries.push((key, pointer));
            continue;
        }
        groups.push((stream, vec![(key, pointer)]));
    }
    put_u32(out, groups.len() as u32);
    for (stream, entries) in groups {
        put_bytes(out, stream.as_bytes());
        put_u32(out, entries.len() as u32);
        for (key, pointer) in entries {
            let key_bytes = key.key_bytes().unwrap_or(key.as_bytes());
            put_bytes(out, key_bytes);
            put_pointer(out, pointer);
        }
    }
    put_u32(out, data.streams.len() as u32);
    for stream in &data.streams {
        put_bytes(out, stream.as_bytes());
    }
    put_u32(out, data.sealed_segments.len() as u32);
    for segment in &data.sealed_segments {
        put_u64(out, segment.id);
        put_u64(out, segment.file_len);
        put_u64(out, segment.first_seq);
        put_u64(out, segment.last_seq);
        out.push(u8::from(segment.compacted));
        match &segment.summary {
            Some(summary) => {
                out.push(1);
                summary.encode(out);
            }
            None => out.push(0),
        }
    }
}

fn put_pointer(out: &mut Vec<u8>, pointer: &LogPointer) {
    put_u64(out, pointer.segment_id);
    put_u64(out, pointer.file_offset);
    put_u64(out, pointer.seq_id);
    put_i64(out, pointer.timestamp);
}

#[allow(dead_code)]
pub fn decode_payload(payload: &[u8], version: u16) -> crate::error::Result<SnapshotData> {
    decode_payload_with_watermark(payload, version, 0)
}

pub fn decode_payload_with_watermark(
    payload: &[u8],
    version: u16,
    watermark: u64,
) -> crate::error::Result<SnapshotData> {
    let mut cur = Cursor {
        bytes: payload,
        pos: 0,
    };
    let active_id = cur.u64()?;
    if version >= SNAPSHOT_VERSION {
        decode_v3_body(&mut cur, version, watermark, active_id)
    } else {
        decode_v2_body(&mut cur, version, watermark, active_id)
    }
}

fn decode_v2_body(
    cur: &mut Cursor<'_>,
    version: u16,
    watermark: u64,
    active_id: u64,
) -> crate::error::Result<SnapshotData> {
    let primary_count = cur.u32()? as usize;
    let mut primary = Vec::with_capacity(primary_count.min(1_000_000));
    for _ in 0..primary_count {
        let key = IndexKey::from_encoded(cur.bytes()?)?;
        let pointer = cur.pointer()?;
        primary.push((key, pointer));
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
    if cur.pos != cur.bytes.len() {
        return Err(LivenError::Serialization(
            "snapshot payload has trailing bytes".to_string(),
        ));
    }
    Ok(SnapshotData {
        version,
        watermark,
        active_id,
        active_offset: 0,
        created_ms: 0,
        highest_timestamp: 0,
        segment_set_hash: [0u8; 32],
        primary,
        streams,
        timestamps,
        sealed_segments: Vec::new(),
    })
}

fn decode_v3_body(
    cur: &mut Cursor<'_>,
    version: u16,
    watermark: u64,
    active_id: u64,
) -> crate::error::Result<SnapshotData> {
    let active_offset = cur.u64()?;
    let group_count = cur.u32()? as usize;
    let mut primary = Vec::new();
    for _ in 0..group_count {
        let stream = IndexKey::from_encoded(cur.bytes()?)?;
        let entry_count = cur.u32()? as usize;
        for _ in 0..entry_count {
            let key_suffix = cur.bytes()?;
            let pointer = cur.pointer()?;
            primary.push((stream.append_key(&key_suffix), pointer));
        }
    }
    let stream_count = cur.u32()? as usize;
    let mut streams = Vec::with_capacity(stream_count.min(1_000_000));
    for _ in 0..stream_count {
        streams.push(IndexKey::from_encoded(cur.bytes()?)?);
    }
    let segment_count = cur.u32()? as usize;
    let mut sealed_segments = Vec::with_capacity(segment_count.min(1_000_000));
    for _ in 0..segment_count {
        let id = cur.u64()?;
        let file_len = cur.u64()?;
        let first_seq = cur.u64()?;
        let last_seq = cur.u64()?;
        let compacted = cur.take(1)?[0] != 0;
        let has_summary = cur.take(1)?[0] != 0;
        let summary = if has_summary {
            let (summary, used) = SegmentSummary::decode(&cur.bytes[cur.pos..])?;
            cur.pos += used;
            Some(summary)
        } else {
            None
        };
        sealed_segments.push(SnapshotSegment {
            id,
            file_len,
            first_seq,
            last_seq,
            compacted,
            summary,
        });
    }
    if cur.pos != cur.bytes.len() {
        return Err(LivenError::Serialization(
            "snapshot payload has trailing bytes".to_string(),
        ));
    }
    Ok(SnapshotData {
        version,
        watermark,
        active_id,
        active_offset,
        created_ms: 0,
        highest_timestamp: 0,
        segment_set_hash: [0u8; 32],
        primary,
        streams,
        timestamps: Vec::new(),
        sealed_segments,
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

    fn pointer(&mut self) -> crate::error::Result<LogPointer> {
        let segment_id = self.u64()?;
        let file_offset = self.u64()?;
        let seq_id = self.u64()?;
        let timestamp = self.i64()?;
        Ok(LogPointer {
            segment_id,
            file_offset,
            seq_id,
            timestamp,
        })
    }
}
