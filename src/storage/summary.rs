//! Per-segment history summaries.
//!
//! A summary is small, bounded metadata for one segment: the set of
//! `(namespace, stream)` prefixes, the timestamp range and a bloom filter over
//! full index keys. History queries use it to skip segments that cannot contain
//! matching frames; frames are then read lazily by the log reader.
//!
//! The bloom filter is a small layered implementation (no external crate).
//! Each layer targets a share of the overall 1% false-positive rate; when the
//! current layer fills, a new layer is added without rehashing old keys.

use super::key::IndexKey;
use crate::error::LivenError;
use std::collections::HashSet;

const BLOOM_INITIAL_KEYS: usize = 256;
const BLOOM_TARGET_FP: f64 = 0.01;
const BLOOM_LAYER_OVERHEAD: u64 = 24;
const STREAM_ENTRY_OVERHEAD: u64 = 32;
const SUMMARY_OVERHEAD: u64 = 64;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn hash_bytes(bytes: &[u8]) -> u64 {
    // FNV-1a, deterministic across processes and restarts.
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    splitmix64(h)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BloomLayer {
    bits: Vec<u8>,
    num_bits: u64,
    hashes: u8,
    capacity: usize,
    inserted: usize,
}

impl BloomLayer {
    fn layout(capacity: usize, target_fp: f64) -> (u64, u8) {
        let capacity = capacity.max(1);
        let bits_per_key = (-target_fp.ln() / (std::f64::consts::LN_2 * std::f64::consts::LN_2))
            .ceil()
            .max(1.0);
        let num_bits = ((bits_per_key * capacity as f64).ceil() as u64).max(64);
        let hashes = ((num_bits as f64 / capacity as f64) * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, 16.0) as u8;
        (num_bits, hashes)
    }

    fn new(capacity: usize, target_fp: f64) -> Self {
        let (num_bits, hashes) = Self::layout(capacity, target_fp);
        Self {
            bits: vec![0u8; num_bits.div_ceil(8) as usize],
            num_bits,
            hashes,
            capacity,
            inserted: 0,
        }
    }

    fn set(&mut self, h1: u64, h2: u64) {
        let step = h2 | 1;
        let mut h = h1 % self.num_bits;
        for _ in 0..self.hashes {
            self.bits[(h / 8) as usize] |= 1u8 << (h % 8);
            h = (h.wrapping_add(step)) % self.num_bits;
        }
    }

    fn may_contain(&self, h1: u64, h2: u64) -> bool {
        let step = h2 | 1;
        let mut h = h1 % self.num_bits;
        for _ in 0..self.hashes {
            if self.bits[(h / 8) as usize] & (1u8 << (h % 8)) == 0 {
                return false;
            }
            h = (h.wrapping_add(step)) % self.num_bits;
        }
        true
    }

    fn memory_bytes(&self) -> u64 {
        self.bits.len() as u64 + BLOOM_LAYER_OVERHEAD
    }
}

/// Layered bloom filter over full `IndexKey` bytes. Overall false-positive
/// rate is bounded by `BLOOM_TARGET_FP` (about 1%).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct KeyBloom {
    layers: Vec<BloomLayer>,
}

impl KeyBloom {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn next_layer(&self) -> Option<(usize, f64)> {
        if self.layers.last().is_some_and(|l| l.inserted < l.capacity) {
            return None;
        }
        let capacity = self
            .layers
            .last()
            .map_or(BLOOM_INITIAL_KEYS, |l| l.capacity.saturating_mul(2));
        // Layer i targets FP / 2^(i+1); the geometric sum is FP.
        let target = BLOOM_TARGET_FP / (1u64 << (self.layers.len() as u32 + 1)) as f64;
        Some((capacity, target.max(1e-9)))
    }

    /// Insert a key, returning the bytes added to the heap footprint.
    pub(crate) fn insert(&mut self, key: &[u8]) -> u64 {
        let h1 = hash_bytes(key);
        let h2 = splitmix64(h1 ^ 0xd6e8_feb8_6659_fd93);
        let mut added = 0u64;
        if let Some((capacity, target)) = self.next_layer() {
            let layer = BloomLayer::new(capacity, target);
            added += layer.memory_bytes();
            self.layers.push(layer);
        }
        let layer = self.layers.last_mut().expect("layer inserted");
        layer.set(h1, h2);
        layer.inserted += 1;
        added
    }

    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        if self.layers.is_empty() {
            return false;
        }
        let h1 = hash_bytes(key);
        let h2 = splitmix64(h1 ^ 0xd6e8_feb8_6659_fd93);
        self.layers.iter().any(|layer| layer.may_contain(h1, h2))
    }

    pub(crate) fn memory_bytes(&self) -> u64 {
        self.layers.iter().map(BloomLayer::memory_bytes).sum()
    }

    #[cfg(test)]
    pub(crate) fn force_all_bits(&mut self) {
        for layer in &mut self.layers {
            for b in &mut layer.bits {
                *b = 0xFF;
            }
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.layers.len() as u32).to_be_bytes());
        for layer in &self.layers {
            out.extend_from_slice(&(layer.capacity as u32).to_be_bytes());
            out.extend_from_slice(&(layer.inserted as u32).to_be_bytes());
            out.extend_from_slice(&(layer.num_bits).to_be_bytes());
            out.push(layer.hashes);
            out.extend_from_slice(&(layer.bits.len() as u32).to_be_bytes());
            out.extend_from_slice(&layer.bits);
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> crate::error::Result<(Self, usize)> {
        let mut pos = 0usize;
        let take = |pos: &mut usize, n: usize| -> crate::error::Result<&[u8]> {
            let end = pos
                .checked_add(n)
                .ok_or_else(|| LivenError::Serialization("bloom length overflow".into()))?;
            let slice = bytes
                .get(*pos..end)
                .ok_or_else(|| LivenError::Serialization("bloom is truncated".into()))?;
            *pos = end;
            Ok(slice)
        };
        let layer_count = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
        if layer_count > 64 {
            return Err(LivenError::Serialization(
                "bloom has too many layers".into(),
            ));
        }
        let mut layers = Vec::with_capacity(layer_count);
        for _ in 0..layer_count {
            let capacity = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            let inserted = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            let num_bits = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
            let hashes = take(&mut pos, 1)?[0];
            let bit_len = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            if num_bits == 0 || bit_len as u64 != num_bits.div_ceil(8) || hashes == 0 {
                return Err(LivenError::Serialization("bloom layer is invalid".into()));
            }
            let bits = take(&mut pos, bit_len)?.to_vec();
            layers.push(BloomLayer {
                bits,
                num_bits,
                hashes,
                capacity,
                inserted,
            });
        }
        Ok((Self { layers }, pos))
    }
}

/// Small per-segment summary used to prune history queries.
#[derive(Debug, Clone)]
pub(crate) struct SegmentSummary {
    streams: HashSet<IndexKey>,
    min_timestamp: i64,
    max_timestamp: i64,
    bloom: KeyBloom,
    charged_bytes: u64,
}

impl Default for SegmentSummary {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentSummary {
    pub(crate) fn new() -> Self {
        Self {
            streams: HashSet::new(),
            min_timestamp: i64::MAX,
            max_timestamp: i64::MIN,
            bloom: KeyBloom::new(),
            charged_bytes: SUMMARY_OVERHEAD,
        }
    }

    /// Exact increase under the summary charge model, before allocating a layer.
    pub(super) fn insertion_charge(&self, prefix: &IndexKey) -> u64 {
        let stream = if self.streams.contains(prefix) {
            0
        } else {
            prefix.len() as u64 + STREAM_ENTRY_OVERHEAD
        };
        stream
            + self.bloom.next_layer().map_or(0, |(capacity, target)| {
                BloomLayer::layout(capacity, target).0.div_ceil(8) + BLOOM_LAYER_OVERHEAD
            })
    }

    /// Add one historical frame. Returns the bytes added to the footprint.
    pub(crate) fn insert_frame(
        &mut self,
        key: &IndexKey,
        stream_prefix: &IndexKey,
        timestamp: i64,
    ) -> u64 {
        let mut added = 0u64;
        if self.streams.insert(stream_prefix.clone()) {
            added += stream_prefix.len() as u64 + STREAM_ENTRY_OVERHEAD;
        }
        self.min_timestamp = self.min_timestamp.min(timestamp);
        self.max_timestamp = self.max_timestamp.max(timestamp);
        added += self.bloom.insert(key.as_bytes());
        self.charged_bytes = self.charged_bytes.saturating_add(added);
        added
    }

    pub(crate) fn memory_bytes(&self) -> u64 {
        let streams: u64 = self
            .streams
            .iter()
            .map(|s| s.len() as u64 + STREAM_ENTRY_OVERHEAD)
            .sum();
        SUMMARY_OVERHEAD + streams + self.bloom.memory_bytes()
    }

    pub(crate) fn charged_bytes(&self) -> u64 {
        self.charged_bytes
    }

    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    pub(crate) fn timestamp_overlaps(&self, start: i64, end: i64) -> bool {
        self.min_timestamp <= end && self.max_timestamp >= start
    }

    pub(crate) fn min_timestamp(&self) -> i64 {
        self.min_timestamp
    }

    #[allow(dead_code)]
    pub(crate) fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    #[allow(dead_code)]
    pub(crate) fn contains_stream_prefix(&self, prefix: &IndexKey) -> bool {
        self.streams.contains(prefix)
    }

    pub(crate) fn contains_stream(&self, stream_name: &str, namespace: Option<&[String]>) -> bool {
        self.streams.iter().any(|prefix| {
            let Some((ns, stream)) = prefix.decode_stream() else {
                return false;
            };
            stream == stream_name && namespace.is_none_or(|expected| ns == expected)
        })
    }

    #[allow(dead_code)]
    pub(crate) fn may_contain_key(&self, key: &[u8]) -> bool {
        self.bloom.may_contain(key)
    }

    #[cfg(test)]
    pub(crate) fn force_all_bits(&mut self) {
        self.bloom.force_all_bits();
    }

    /// True when some matching `(namespace, stream)` in this segment may hold
    /// `key` (bloom filter over the full index key). False positives only cause
    /// an extra segment scan, never a wrong result.
    pub(crate) fn may_contain_stream_key(
        &self,
        stream_name: &str,
        namespace: Option<&[String]>,
        key: &str,
    ) -> bool {
        for prefix in &self.streams {
            let Some((ns, stream)) = prefix.decode_stream() else {
                continue;
            };
            if stream != stream_name || namespace.is_some_and(|expected| ns != expected) {
                continue;
            }
            let Ok(full) = IndexKey::new(&ns, &stream, key.as_bytes()) else {
                continue;
            };
            if self.bloom.may_contain(full.as_bytes()) {
                return true;
            }
        }
        false
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.streams.len() as u32).to_be_bytes());
        for stream in &self.streams {
            out.extend_from_slice(&(stream.len() as u32).to_be_bytes());
            out.extend_from_slice(stream.as_bytes());
        }
        out.extend_from_slice(&self.min_timestamp.to_be_bytes());
        out.extend_from_slice(&self.max_timestamp.to_be_bytes());
        self.bloom.encode(out);
    }

    pub(crate) fn decode(bytes: &[u8]) -> crate::error::Result<(Self, usize)> {
        let mut pos = 0usize;
        let take = |pos: &mut usize, n: usize| -> crate::error::Result<&[u8]> {
            let end = pos
                .checked_add(n)
                .ok_or_else(|| LivenError::Serialization("summary length overflow".into()))?;
            let slice = bytes
                .get(*pos..end)
                .ok_or_else(|| LivenError::Serialization("summary is truncated".into()))?;
            *pos = end;
            Ok(slice)
        };
        let stream_count = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
        if stream_count > 1_000_000 {
            return Err(LivenError::Serialization(
                "summary has too many streams".into(),
            ));
        }
        let mut streams = HashSet::with_capacity(stream_count);
        for _ in 0..stream_count {
            let len = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            streams.insert(IndexKey::from_encoded(take(&mut pos, len)?.to_vec())?);
        }
        let min_timestamp = i64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let max_timestamp = i64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let (bloom, used) = KeyBloom::decode(&bytes[pos..])?;
        pos += used;
        let mut summary = Self {
            streams,
            min_timestamp,
            max_timestamp,
            bloom,
            charged_bytes: 0,
        };
        summary.charged_bytes = summary.memory_bytes();
        Ok((summary, pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(stream: &str, k: &str) -> IndexKey {
        IndexKey::new(&[], stream, k.as_bytes()).unwrap()
    }

    #[test]
    fn bloom_false_positive_rate_is_about_one_percent() {
        let mut bloom = KeyBloom::new();
        let inserted: Vec<Vec<u8>> = (0..20_000)
            .map(|i| format!("key-{i:08}").into_bytes())
            .collect();
        for k in &inserted {
            bloom.insert(k);
            assert!(bloom.may_contain(k));
        }
        let mut fps = 0usize;
        let probes = 100_000;
        for i in 0..probes {
            let probe = format!("absent-{i:08}").into_bytes();
            if bloom.may_contain(&probe) {
                fps += 1;
            }
        }
        let rate = fps as f64 / probes as f64;
        assert!(rate < 0.03, "bloom false-positive rate too high: {rate}");
        println!("bloom false-positive rate: {rate:.4}");
    }

    #[test]
    fn summary_tracks_streams_timestamps_and_keys() {
        let mut s = SegmentSummary::new();
        let k1 = key("s1", "a");
        let k2 = key("s2", "b");
        let p1 = k1.stream_prefix_of();
        let p2 = k2.stream_prefix_of();
        s.insert_frame(&k1, &p1, 10);
        s.insert_frame(&k2, &p2, 30);
        assert!(s.contains_stream("s1", None));
        assert!(s.contains_stream("s1", Some(&[])));
        assert!(!s.contains_stream("s1", Some(&["x".to_string()])));
        assert!(s.timestamp_overlaps(10, 30));
        assert!(!s.timestamp_overlaps(31, 40));
        assert!(s.may_contain_key(k1.as_bytes()));
        assert!(s.may_contain_key(k2.as_bytes()));
        assert!(s.charged_bytes() >= s.memory_bytes());
    }

    #[test]
    fn summary_round_trips() {
        let mut s = SegmentSummary::new();
        for i in 0..1000 {
            let k = key(&format!("s{}", i % 7), &format!("k{i}"));
            let p = k.stream_prefix_of();
            s.insert_frame(&k, &p, i as i64);
        }
        let mut buf = Vec::new();
        s.encode(&mut buf);
        let (decoded, used) = SegmentSummary::decode(&buf).unwrap();
        assert_eq!(used, buf.len());
        assert_eq!(decoded.min_timestamp(), 0);
        assert_eq!(decoded.max_timestamp(), 999);
        assert_eq!(decoded.memory_bytes(), s.memory_bytes());
        for i in 0..1000 {
            let k = key(&format!("s{}", i % 7), &format!("k{i}"));
            assert!(decoded.may_contain_key(k.as_bytes()));
        }
    }
}
