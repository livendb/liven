use crate::types::LogPointer;
use crossbeam_skiplist::SkipMap;
use std::ops::Bound;

/// Per-stream sorted index: (timestamp_ms, sequence_id) → LogPointer
///
/// Allows O(log N + K) range scans where K is the result count.
/// The sequence_id acts as a tiebreaker to ensure uniqueness.
pub struct TimestampIndex {
    inner: SkipMap<(i64, u64), LogPointer>,
}

impl Default for TimestampIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampIndex {
    pub fn new() -> Self {
        Self {
            inner: SkipMap::new(),
        }
    }

    pub fn insert(&self, timestamp: i64, seq_id: u64, pointer: LogPointer) {
        self.inner.insert((timestamp, seq_id), pointer);
    }

    /// Removes an entry and reports whether it existed.
    pub fn remove(&self, timestamp: i64, seq_id: u64) -> bool {
        self.inner.remove(&(timestamp, seq_id)).is_some()
    }

    /// Returns the pointer recorded for an exact `(timestamp, seq_id)` entry.
    pub fn get(&self, timestamp: i64, seq_id: u64) -> Option<LogPointer> {
        self.inner.get(&(timestamp, seq_id)).map(|e| *e.value())
    }

    /// Returns all pointers with timestamp in [start_ms, end_ms] inclusive.
    pub fn range(&self, start_ms: i64, end_ms: i64) -> Vec<LogPointer> {
        self.inner
            .range((
                Bound::Included(&(start_ms, u64::MIN)),
                Bound::Included(&(end_ms, u64::MAX)),
            ))
            .map(|e| *e.value())
            .collect()
    }

    /// Snapshot up to `limit` index entries in the range after `after`,
    /// returning their keys for cursor-based chunked scans.
    pub fn range_chunk(
        &self,
        start_ms: i64,
        end_ms: i64,
        after: Option<(i64, u64)>,
        limit: usize,
    ) -> Vec<((i64, u64), LogPointer)> {
        let start_key = after.unwrap_or((start_ms, u64::MIN));
        let end_key = (end_ms, u64::MAX);
        let lower = if after.is_some() {
            Bound::Excluded(&start_key)
        } else {
            Bound::Included(&start_key)
        };
        self.inner
            .range((lower, Bound::Included(&end_key)))
            .take(limit)
            .map(|e| (*e.key(), *e.value()))
            .collect()
    }

    /// Snapshot every `((timestamp, seq_id), pointer)` entry. Used by index
    /// snapshots; not on the read hot path.
    pub fn entries(&self) -> Vec<((i64, u64), LogPointer)> {
        self.inner
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect()
    }

    /// Returns the number of entries in the index.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns true if the index is empty.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}
