//! Derived secondary indexes.
//!
//! The primary index (the `IndexKey → LogPointer` skipmap) is the source of
//! truth. A [`DerivedIndex`] is any secondary structure that can be rebuilt by
//! replaying the log, and must be kept in sync through a single set of hooks so
//! append, compaction, recovery and retention all maintain it identically.

use super::key::IndexKey;
use super::timestamp_index::TimestampIndex;
use crate::types::LogPointer;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Hooks every derived (rebuildable) secondary index implements.
///
/// Callers mirror each primary-index mutation through exactly one hook:
///
/// * [`DerivedIndex::on_append`] — a live record (new key or supersede) now
///   lives at `pointer`; `previous` is the superseded pointer, if any.
/// * [`DerivedIndex::on_tombstone`] — the key was deleted; `previous` was its
///   last live pointer.
/// * [`DerivedIndex::on_compaction_move`] — compaction relocated the live frame;
///   the record value, timestamp and seq id are unchanged.
/// * [`DerivedIndex::on_retention_remove`] — retention dropped the segment that
///   held the key's live frame.
///
/// [`DerivedIndex::on_recover`] is the replay path and defaults to `on_append`.
pub(crate) trait DerivedIndex: Send + Sync {
    fn on_append(
        &self,
        key: &IndexKey,
        stream: &str,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    );

    fn on_tombstone(&self, key: &IndexKey, stream: &str, previous: LogPointer);

    fn on_compaction_move(&self, key: &IndexKey, stream: &str, old: LogPointer, new: LogPointer);

    fn on_retention_remove(&self, key: &IndexKey, stream: &str, previous: LogPointer);

    /// Replay hook used by recovery. Defaults to [`DerivedIndex::on_append`].
    fn on_recover(
        &self,
        key: &IndexKey,
        stream: &str,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        self.on_append(key, stream, previous, pointer);
    }
}

/// [`DerivedIndex`] adapter for the per-stream timestamp index
/// `(timestamp_ms, seq_id) → LogPointer`.
pub(crate) struct TimestampIndexAdapter {
    indexes: Arc<Mutex<HashMap<String, Arc<TimestampIndex>>>>,
    ram: Arc<AtomicU64>,
}

impl TimestampIndexAdapter {
    pub(crate) fn new(
        indexes: Arc<Mutex<HashMap<String, Arc<TimestampIndex>>>>,
        ram: Arc<AtomicU64>,
    ) -> Self {
        Self { indexes, ram }
    }

    fn remove(&self, stream: &str, pointer: LogPointer) {
        let guard = self.indexes.lock().unwrap();
        if let Some(index) = guard.get(stream)
            && index.remove(pointer.timestamp, pointer.seq_id)
        {
            self.ram
                .fetch_sub(super::TIMESTAMP_INDEX_NODE_BYTES, Ordering::SeqCst);
        }
    }

    fn insert(&self, stream: &str, pointer: LogPointer) {
        let mut guard = self.indexes.lock().unwrap();
        let entry = guard
            .entry(stream.to_string())
            .or_insert_with(|| Arc::new(TimestampIndex::new()));
        entry.insert(pointer.timestamp, pointer.seq_id, pointer);
        self.ram
            .fetch_add(super::TIMESTAMP_INDEX_NODE_BYTES, Ordering::SeqCst);
    }
}

impl DerivedIndex for TimestampIndexAdapter {
    fn on_append(
        &self,
        _key: &IndexKey,
        stream: &str,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        if let Some(prev) = previous {
            self.remove(stream, prev);
        }
        self.insert(stream, pointer);
    }

    fn on_tombstone(&self, _key: &IndexKey, stream: &str, previous: LogPointer) {
        self.remove(stream, previous);
    }

    fn on_compaction_move(&self, _key: &IndexKey, stream: &str, old: LogPointer, new: LogPointer) {
        // The index is keyed by `(timestamp, seq_id)`, which compaction
        // preserves; only the stored pointer changes, so there is no charge
        // adjustment (the logical entry count is unchanged).
        let guard = self.indexes.lock().unwrap();
        if let Some(index) = guard.get(stream) {
            index.insert(old.timestamp, old.seq_id, new);
        }
    }

    fn on_retention_remove(&self, _key: &IndexKey, stream: &str, previous: LogPointer) {
        self.remove(stream, previous);
    }

    /// Recovery accounts the timestamp-index charge itself (it adds the node to
    /// its primary-index `charge`), so the replay hook removes the superseded
    /// entry but must **not** add a second charge. `on_append` would add one.
    fn on_recover(
        &self,
        _key: &IndexKey,
        stream: &str,
        previous: Option<LogPointer>,
        pointer: LogPointer,
    ) {
        if let Some(prev) = previous {
            self.remove(stream, prev);
        }
        let mut guard = self.indexes.lock().unwrap();
        let entry = guard
            .entry(stream.to_string())
            .or_insert_with(|| Arc::new(TimestampIndex::new()));
        entry.insert(pointer.timestamp, pointer.seq_id, pointer);
    }
}
