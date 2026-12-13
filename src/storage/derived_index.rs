//! Derived secondary indexes.
//!
//! The primary index (the `IndexKey → LogPointer` skipmap) is the source of
//! truth. A [`DerivedIndex`] is any secondary structure that can be rebuilt by
//! replaying the log, and must be kept in sync through a single set of hooks so
//! append, compaction, recovery and retention all maintain it identically.
//!
//! `key` is the full `IndexKey` (namespace + stream + caller key); `stream` is
//! that key's namespace+stream prefix (`IndexKey::stream_prefix_of`), which is
//! what per-stream indexes (like the timestamp index) are keyed by.
//!
//! Deferred (Phase 2): `watermark()` and `rebuild_from(offset)` will be added
//! here so index snapshots can be tied to a log offset. They are intentionally
//! not implemented yet.

use super::key::IndexKey;
use super::timestamp_index::TimestampIndex;
use crate::types::LogPointer;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Hooks every derived (rebuildable) secondary index implements.
pub(crate) trait DerivedIndex: Send + Sync {
    fn on_append(
        &self,
        key: &IndexKey,
        stream: &IndexKey,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    );

    fn on_tombstone(&self, key: &IndexKey, stream: &IndexKey, previous: LogPointer);

    fn on_compaction_move(
        &self,
        key: &IndexKey,
        stream: &IndexKey,
        old: LogPointer,
        new: LogPointer,
    );

    fn on_retention_remove(&self, key: &IndexKey, stream: &IndexKey, previous: LogPointer);

    /// Replay hook used by recovery. Defaults to [`DerivedIndex::on_append`].
    fn on_recover(
        &self,
        key: &IndexKey,
        stream: &IndexKey,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        self.on_append(key, stream, previous, pointer);
    }

    /// Highest log sequence this derived index has applied. Snapshot loading
    /// uses this to decide what tail must be replayed.
    #[allow(dead_code)]
    fn watermark(&self) -> u64 {
        0
    }

    /// Rebuild from a sequence of already-decoded live entries. Callers pass
    /// entries after the snapshot watermark; implementations must be idempotent.
    #[allow(dead_code)]
    fn rebuild_from(&self, entries: &[(IndexKey, LogPointer)]) -> crate::error::Result<()> {
        for (key, pointer) in entries {
            let stream = key.stream_prefix_of();
            self.on_recover(key, &stream, None, *pointer);
        }
        Ok(())
    }
}

/// [`DerivedIndex`] adapter for the per-(namespace, stream) timestamp index
/// `(timestamp_ms, seq_id) → LogPointer`.
pub(crate) struct TimestampIndexAdapter {
    indexes: Arc<Mutex<HashMap<IndexKey, Arc<TimestampIndex>>>>,
    ram: Arc<AtomicU64>,
    ns_ram: Option<Arc<AtomicU64>>,
    applied_seq: Arc<AtomicU64>,
}

impl TimestampIndexAdapter {
    pub(crate) fn new(
        indexes: Arc<Mutex<HashMap<IndexKey, Arc<TimestampIndex>>>>,
        ram: Arc<AtomicU64>,
        ns_ram: Option<Arc<AtomicU64>>,
        applied_seq: Arc<AtomicU64>,
    ) -> Self {
        Self {
            indexes,
            ram,
            ns_ram,
            applied_seq,
        }
    }

    fn charge(&self, delta: i64) {
        if delta >= 0 {
            let d = delta as u64;
            self.ram.fetch_add(d, Ordering::SeqCst);
            if let Some(ns) = &self.ns_ram {
                ns.fetch_add(d, Ordering::SeqCst);
            }
        } else {
            let d = (-delta) as u64;
            self.ram.fetch_sub(d, Ordering::SeqCst);
            if let Some(ns) = &self.ns_ram {
                ns.fetch_sub(d, Ordering::SeqCst);
            }
        }
    }

    fn remove(&self, stream: &IndexKey, pointer: LogPointer) {
        let guard = self.indexes.lock().unwrap();
        if let Some(index) = guard.get(stream)
            && index.remove(pointer.timestamp, pointer.seq_id)
        {
            self.charge(-(super::TIMESTAMP_INDEX_NODE_BYTES as i64));
        }
    }

    fn insert(&self, stream: &IndexKey, pointer: LogPointer, charge: bool) {
        let mut guard = self.indexes.lock().unwrap();
        let entry = guard
            .entry(stream.clone())
            .or_insert_with(|| Arc::new(TimestampIndex::new()));
        entry.insert(pointer.timestamp, pointer.seq_id, pointer);
        if charge {
            self.charge(super::TIMESTAMP_INDEX_NODE_BYTES as i64);
        }
    }
}

impl DerivedIndex for TimestampIndexAdapter {
    fn on_append(
        &self,
        _key: &IndexKey,
        stream: &IndexKey,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        if let Some(prev) = previous {
            self.remove(stream, prev);
        }
        self.insert(stream, pointer, true);
        self.applied_seq.fetch_max(pointer.seq_id, Ordering::SeqCst);
    }

    fn on_tombstone(&self, _key: &IndexKey, stream: &IndexKey, previous: LogPointer) {
        self.remove(stream, previous);
    }

    fn on_compaction_move(
        &self,
        _key: &IndexKey,
        stream: &IndexKey,
        old: LogPointer,
        new: LogPointer,
    ) {
        // The index is keyed by `(timestamp, seq_id)`, which compaction
        // preserves; only the stored pointer changes, so there is no charge
        // adjustment (the logical entry count is unchanged).
        let guard = self.indexes.lock().unwrap();
        if let Some(index) = guard.get(stream) {
            index.insert(old.timestamp, old.seq_id, new);
        }
    }

    fn on_retention_remove(&self, _key: &IndexKey, stream: &IndexKey, previous: LogPointer) {
        self.remove(stream, previous);
    }

    /// Recovery accounts the timestamp-index charge itself (it adds the node to
    /// its primary-index `charge`), so the replay hook removes the superseded
    /// entry but must **not** add a second charge. `on_append` would add one.
    fn on_recover(
        &self,
        _key: &IndexKey,
        stream: &IndexKey,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        if let Some(prev) = previous {
            self.remove(stream, prev);
        }
        self.insert(stream, pointer, false);
        self.applied_seq.fetch_max(pointer.seq_id, Ordering::SeqCst);
    }

    fn watermark(&self) -> u64 {
        self.applied_seq.load(Ordering::SeqCst)
    }

    fn rebuild_from(&self, entries: &[(IndexKey, LogPointer)]) -> crate::error::Result<()> {
        for (key, pointer) in entries {
            let stream = key.stream_prefix_of();
            self.insert(&stream, *pointer, true);
            self.applied_seq.fetch_max(pointer.seq_id, Ordering::SeqCst);
        }
        Ok(())
    }
}
