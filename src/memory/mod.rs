//! Memory for AI agents: remember, recall by meaning, forget.
//!
//! A [`MemoryStore`] is a stream of memories inside one namespace (for example
//! `["acme", "agent-7"]`). Each memory is a record holding its text, its
//! embedding (stored as an int8 vector), optional JSON metadata, the time it
//! was remembered and an optional expiry. Recall finds the memories closest in
//! meaning to a query embedding through an HNSW index, so it does not score
//! every memory.
//!
//! Everything is an ordinary append-only record, so the rest of LivenDB
//! applies unchanged: `history()` shows how a memory changed, at-rest
//! encryption and integrity cover memories, `shred_tenant` erases them for
//! good, and backups include them.
//!
//! The vector index is a cache kept in memory and rebuilt from the records on
//! first use after a restart. Write memory streams through this API: records
//! added to the stream by other means are not indexed until the index is
//! rebuilt ([`MemoryStore::rebuild_index`]). Records deleted by other means
//! (retention, shredding, deletes) are detected at recall time and skipped.

pub(crate) mod hnsw;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{LivenError, Result};
use crate::storage::StorageEngine;
use crate::storage::key::IndexKey;
use crate::types::{DataValue, Record};

use hnsw::Hnsw;
pub use hnsw::HnswParams;

/// Default stream name for memories inside a namespace.
pub const DEFAULT_MEMORY_STREAM: &str = "memories";

/// Convert an embedding to the stored int8 form: L2-normalise, then scale to
/// `-127..=127`. Cosine similarity is preserved to within quantisation error
/// (typically < 0.01 for real embeddings). Non-finite values count as zero.
pub fn quantize(embedding: &[f32]) -> Vec<i8> {
    let norm = embedding
        .iter()
        .filter(|x| x.is_finite())
        .map(|x| (*x as f64) * (*x as f64))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return vec![0; embedding.len()];
    }
    embedding
        .iter()
        .map(|x| {
            if x.is_finite() {
                ((*x as f64 / norm) * 127.0).round().clamp(-127.0, 127.0) as i8
            } else {
                0
            }
        })
        .collect()
}

/// Per-engine registry of memory indexes, keyed by namespace + stream.
#[derive(Default)]
pub(crate) struct IndexRegistry {
    indexes: Mutex<HashMap<IndexKey, Arc<RwLock<Hnsw>>>>,
}

impl IndexRegistry {
    /// Drop every index under `tenant` (the first namespace component).
    pub(crate) fn forget_tenant(&self, tenant: &str) {
        self.indexes.lock().unwrap().retain(|key, _| {
            key.decode_stream()
                .and_then(|(ns, _)| ns.first().cloned())
                .as_deref()
                != Some(tenant)
        });
    }

    /// Remove one stream's entry from the registry (used by stream drop).
    pub(crate) fn forget_stream(&self, namespace: &[String], stream: &str) {
        if let Ok(key) = IndexKey::stream_prefix(namespace, stream) {
            self.indexes.lock().unwrap().remove(&key);
        }
    }

    /// Snapshot of the registered memory store keys.
    pub(crate) fn keys(&self) -> Vec<IndexKey> {
        self.indexes.lock().unwrap().keys().cloned().collect()
    }
}

/// A memory to store.
#[derive(Debug, Clone)]
pub struct NewMemory {
    pub text: String,
    pub embedding: Vec<f32>,
    pub metadata: Option<serde_json::Value>,
    /// Forget automatically this many milliseconds after it is remembered.
    pub ttl_ms: Option<u64>,
    /// Caller-chosen id (default: a new unique id).
    pub id: Option<String>,
}

impl NewMemory {
    pub fn new(text: impl Into<String>, embedding: Vec<f32>) -> Self {
        Self {
            text: text.into(),
            embedding,
            metadata: None,
            ttl_ms: None,
            id: None,
        }
    }

    pub fn metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_ms = Some(ttl_ms);
        self
    }

    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Convert to the JSON object accepted by the `remember` query action.
    pub(crate) fn to_query_value(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        map.insert(
            "text".to_string(),
            serde_json::Value::String(self.text.clone()),
        );
        map.insert(
            "embedding".to_string(),
            serde_json::Value::Array(
                self.embedding
                    .iter()
                    .map(|v| serde_json::json!(v))
                    .collect(),
            ),
        );
        if let Some(metadata) = &self.metadata {
            map.insert("metadata".to_string(), metadata.clone());
        }
        if let Some(ttl_ms) = self.ttl_ms {
            map.insert("ttl".to_string(), serde_json::json!(ttl_ms));
        }
        if let Some(id) = &self.id {
            map.insert("id".to_string(), serde_json::Value::String(id.clone()));
        }
        serde_json::Value::Object(map)
    }
}

/// A stored memory.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryRecord {
    pub id: String,
    pub text: String,
    pub metadata: Option<serde_json::Value>,
    pub remembered_ms: i64,
    pub expires_ms: Option<i64>,
    /// Log sequence number of this version.
    pub sequence_id: u64,
}

/// A memory returned by recall, with its cosine similarity to the query
/// (`-1.0..=1.0`, higher is closer).
#[derive(Debug, Clone, PartialEq)]
pub struct Recalled {
    pub memory: MemoryRecord,
    pub score: f32,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn new_id() -> String {
    // Time-ordered and unique: millis + 64 random bits.
    format!("m{:013x}{:016x}", now_ms(), rand::random::<u64>())
}

/// Decode a memory record; `None` for records that are not memories.
fn decode(record: &Record) -> Option<(MemoryRecord, Vec<i8>)> {
    let DataValue::Object(obj) = &record.value else {
        return None;
    };
    let text = match obj.get("text") {
        Some(DataValue::String(s)) => s.clone(),
        _ => return None,
    };
    let embedding = match obj.get("embedding") {
        Some(DataValue::Vector(v)) => v.clone(),
        _ => return None,
    };
    let int = |name: &str| match obj.get(name) {
        Some(DataValue::Int(i)) => Some(*i),
        Some(DataValue::UInt(u)) => i64::try_from(*u).ok(),
        _ => None,
    };
    let metadata = match obj.get("metadata") {
        Some(DataValue::String(s)) => serde_json::from_str(s).ok(),
        _ => None,
    };
    Some((
        MemoryRecord {
            id: record.key.to_string(),
            text,
            metadata,
            remembered_ms: int("remembered_ms").unwrap_or(record.timestamp),
            expires_ms: int("expires_ms"),
            sequence_id: record.sequence_id,
        },
        embedding,
    ))
}

fn is_expired(memory: &MemoryRecord, at_ms: i64) -> bool {
    memory.expires_ms.is_some_and(|e| e <= at_ms)
}

/// Memories in one namespace. Cheap to clone; see the module docs.
#[derive(Clone)]
pub struct MemoryStore {
    engine: Arc<StorageEngine>,
    namespace: Vec<String>,
    stream: String,
    params: HnswParams,
}

/// Borrowed view of one memory store, usable without owning an `Arc`.
struct MemoryCore<'a> {
    engine: &'a StorageEngine,
    namespace: &'a [String],
    stream: &'a str,
    params: HnswParams,
}

impl<'a> MemoryCore<'a> {
    fn new(
        engine: &'a StorageEngine,
        namespace: &'a [String],
        stream: &'a str,
        params: HnswParams,
    ) -> Self {
        Self {
            engine,
            namespace,
            stream,
            params,
        }
    }

    fn registry_key(&self) -> Result<IndexKey> {
        IndexKey::stream_prefix(self.namespace, self.stream)
            .map_err(|e| LivenError::Config(format!("memory namespace: {e}")))
    }

    fn index(&self) -> Result<Arc<RwLock<Hnsw>>> {
        let key = self.registry_key()?;
        if let Some(index) = self.engine.memory_indexes.indexes.lock().unwrap().get(&key) {
            return Ok(index.clone());
        }
        let built = Arc::new(RwLock::new(self.build()?));
        let mut map = self.engine.memory_indexes.indexes.lock().unwrap();
        Ok(map.entry(key).or_insert(built).clone())
    }

    fn build(&self) -> Result<Hnsw> {
        let mut index = Hnsw::new(self.params);
        let now = now_ms();
        let mut failure = None;
        self.engine
            .for_each_live_ns(self.namespace, self.stream, |record| {
                if let Some((memory, vector)) = decode(&record)
                    && !is_expired(&memory, now)
                    && let Err(e) = index.insert(&memory.id, vector)
                {
                    failure.get_or_insert(e);
                }
            })?;
        if let Some(e) = failure {
            return Err(LivenError::Query(format!(
                "memory stream has vectors of different dimensions: {e}"
            )));
        }
        Ok(index)
    }

    fn remember(&self, memory: NewMemory) -> Result<String> {
        if memory.embedding.is_empty() {
            return Err(LivenError::Query(
                "a memory needs a non-empty embedding".to_string(),
            ));
        }
        let vector = quantize(&memory.embedding);
        let index = self.index()?;
        if let Some(d) = index.read().unwrap().dimensions()
            && d != vector.len()
        {
            return Err(LivenError::Query(format!(
                "embedding has {} dimensions; this memory store uses {d}",
                vector.len()
            )));
        }
        let id = memory.id.unwrap_or_else(new_id);
        let now = now_ms();
        let mut obj = BTreeMap::new();
        obj.insert("text".to_string(), DataValue::String(memory.text));
        obj.insert("embedding".to_string(), DataValue::Vector(vector.clone()));
        obj.insert("remembered_ms".to_string(), DataValue::Int(now));
        if let Some(ttl) = memory.ttl_ms {
            obj.insert(
                "expires_ms".to_string(),
                DataValue::Int(now.saturating_add(i64::try_from(ttl).unwrap_or(i64::MAX))),
            );
        }
        if let Some(meta) = memory.metadata {
            obj.insert("metadata".to_string(), DataValue::String(meta.to_string()));
        }
        self.engine
            .replace_ns(self.namespace, self.stream, &id, DataValue::Object(obj))?;
        index
            .write()
            .unwrap()
            .insert(&id, vector)
            .map_err(LivenError::Query)?;
        Ok(id)
    }

    fn recall_filtered(
        &self,
        query: &[f32],
        k: usize,
        mut keep: impl FnMut(&MemoryRecord) -> bool,
    ) -> Result<Vec<Recalled>> {
        if k == 0 || query.is_empty() {
            return Ok(Vec::new());
        }
        let q = quantize(query);
        let index = self.index()?;
        let now = now_ms();
        let mut stale = Vec::new();
        let mut found: HashMap<String, MemoryRecord> = HashMap::new();
        let hits = {
            let guard = index.read().unwrap();
            if guard.dimensions().is_some_and(|d| d != q.len()) {
                return Err(LivenError::Query(format!(
                    "query has {} dimensions; this memory store uses {}",
                    q.len(),
                    guard.dimensions().unwrap_or_default()
                )));
            }
            guard.search(&q, k, |id| {
                // Confirm against the record: it may have been deleted,
                // replaced or shredded by another path, or have expired.
                match self.engine.get_ns(self.namespace, self.stream, id) {
                    Ok(Some(record)) => match decode(&record) {
                        Some((memory, _)) if !is_expired(&memory, now) => {
                            let accept = keep(&memory);
                            if accept {
                                found.insert(id.to_string(), memory);
                            }
                            accept
                        }
                        _ => {
                            stale.push(id.to_string());
                            false
                        }
                    },
                    _ => {
                        stale.push(id.to_string());
                        false
                    }
                }
            })
        };
        if !stale.is_empty() {
            let mut guard = index.write().unwrap();
            for id in &stale {
                guard.remove(id);
            }
        }
        Ok(hits
            .into_iter()
            .filter_map(|(id, score)| found.remove(&id).map(|memory| Recalled { memory, score }))
            .collect())
    }

    fn forget(&self, id: &str) -> Result<bool> {
        let existed = self
            .engine
            .get_ns(self.namespace, self.stream, id)?
            .is_some();
        if existed {
            self.engine
                .append_ns(self.namespace, self.stream, id, DataValue::Null, true)?;
        }
        self.index()?.write().unwrap().remove(id);
        Ok(existed)
    }

    fn forget_expired(&self) -> Result<usize> {
        let now = now_ms();
        let mut expired = Vec::new();
        self.engine
            .for_each_live_ns(self.namespace, self.stream, |record| {
                if let Some((memory, _)) = decode(&record)
                    && is_expired(&memory, now)
                {
                    expired.push(memory.id);
                }
            })?;
        for id in &expired {
            self.forget(id)?;
        }
        Ok(expired.len())
    }
}

/// Store a memory in `(namespace, stream)` and return its id.
pub(crate) fn remember(
    engine: &StorageEngine,
    namespace: &[String],
    stream: &str,
    memory: NewMemory,
) -> Result<String> {
    MemoryCore::new(engine, namespace, stream, HnswParams::default()).remember(memory)
}

/// Recall memories in `(namespace, stream)`, keeping those matching `keep`.
pub(crate) fn recall_filtered(
    engine: &StorageEngine,
    namespace: &[String],
    stream: &str,
    query: &[f32],
    k: usize,
    keep: impl FnMut(&MemoryRecord) -> bool,
) -> Result<Vec<Recalled>> {
    MemoryCore::new(engine, namespace, stream, HnswParams::default())
        .recall_filtered(query, k, keep)
}

/// Forget one memory in `(namespace, stream)`, returning whether it existed.
pub(crate) fn forget(
    engine: &StorageEngine,
    namespace: &[String],
    stream: &str,
    id: &str,
) -> Result<bool> {
    MemoryCore::new(engine, namespace, stream, HnswParams::default()).forget(id)
}

/// Delete expired memories from every memory store that has been used since the
/// engine started. Returns how many memories were deleted.
pub fn forget_expired_all(engine: &StorageEngine) -> Result<usize> {
    let mut total = 0;
    for key in engine.memory_indexes.keys() {
        let Some((namespace, stream)) = key.decode_stream() else {
            continue;
        };
        total += memory_core(engine, &namespace, &stream).forget_expired()?;
    }
    Ok(total)
}

fn memory_core<'a>(
    engine: &'a StorageEngine,
    namespace: &'a [String],
    stream: &'a str,
) -> MemoryCore<'a> {
    MemoryCore::new(engine, namespace, stream, HnswParams::default())
}

impl MemoryStore {
    pub(crate) fn new(engine: Arc<StorageEngine>, namespace: Vec<String>, stream: &str) -> Self {
        Self {
            engine,
            namespace,
            stream: stream.to_string(),
            params: HnswParams::default(),
        }
    }

    /// Use non-default index parameters (only affects an index built after this
    /// call, e.g. on first use or [`MemoryStore::rebuild_index`]).
    pub fn with_index_params(mut self, params: HnswParams) -> Self {
        self.params = params;
        self
    }

    pub fn namespace(&self) -> &[String] {
        &self.namespace
    }

    fn core(&self) -> MemoryCore<'_> {
        MemoryCore::new(&self.engine, &self.namespace, &self.stream, self.params)
    }

    fn registry_key(&self) -> Result<IndexKey> {
        self.core().registry_key()
    }

    /// The index for this store, built from the records on first use.
    fn index(&self) -> Result<Arc<RwLock<Hnsw>>> {
        self.core().index()
    }

    /// Rebuild the vector index from the records (after writing the memory
    /// stream by other means, or to drop accumulated tombstones).
    pub fn rebuild_index(&self) -> Result<()> {
        let key = self.registry_key()?;
        let built = Arc::new(RwLock::new(self.core().build()?));
        self.engine
            .memory_indexes
            .indexes
            .lock()
            .unwrap()
            .insert(key, built);
        Ok(())
    }

    /// Store a memory and return its id. Remembering an existing id replaces
    /// that memory (the previous version stays in its history).
    pub fn remember(&self, memory: NewMemory) -> Result<String> {
        self.core().remember(memory)
    }

    /// The current version of a memory (`None` if forgotten or expired).
    pub fn get(&self, id: &str) -> Result<Option<MemoryRecord>> {
        let Some(record) = self.engine.get_ns(&self.namespace, &self.stream, id)? else {
            return Ok(None);
        };
        Ok(decode(&record)
            .map(|(m, _)| m)
            .filter(|m| !is_expired(m, now_ms())))
    }

    /// Up to `k` live memories closest in meaning to `query`, best first.
    pub fn recall(&self, query: &[f32], k: usize) -> Result<Vec<Recalled>> {
        self.recall_filtered(query, k, |_| true)
    }

    /// Like [`MemoryStore::recall`], keeping only memories for which `keep`
    /// returns true. The filter runs inside the index search, so filtered-out
    /// memories do not reduce the number of results.
    pub fn recall_filtered(
        &self,
        query: &[f32],
        k: usize,
        keep: impl FnMut(&MemoryRecord) -> bool,
    ) -> Result<Vec<Recalled>> {
        self.core().recall_filtered(query, k, keep)
    }

    /// Forget one memory (a tombstone; its earlier versions stay in history
    /// until compaction, and for erasure that cannot be undone use
    /// `shred_tenant`). Returns whether it existed.
    pub fn forget(&self, id: &str) -> Result<bool> {
        self.core().forget(id)
    }

    /// Delete every expired memory. Returns how many were deleted.
    pub fn forget_expired(&self) -> Result<usize> {
        self.core().forget_expired()
    }

    /// Every version of a memory, oldest first (`text: ""` marks a forget).
    pub fn history(&self, id: &str) -> Result<Vec<MemoryRecord>> {
        Ok(self
            .versions()?
            .into_iter()
            .filter(|r| r.key.to_string() == id)
            .map(|r| match decode(&r) {
                Some((m, _)) => m,
                None => MemoryRecord {
                    id: r.key.to_string(),
                    text: String::new(),
                    metadata: None,
                    remembered_ms: r.timestamp,
                    expires_ms: None,
                    sequence_id: r.sequence_id,
                },
            })
            .collect())
    }

    fn versions(&self) -> Result<Vec<Record>> {
        let mut records = self.engine.scan_history_stream(&self.stream, usize::MAX)?;
        records.retain(|r| r.namespace == self.namespace);
        records.sort_by_key(|r| r.sequence_id);
        Ok(records)
    }

    /// Recall as the agent would have at time `at_ms` (milliseconds since the
    /// epoch): only memories remembered by then, in the version current then,
    /// not yet forgotten or expired. Scores every candidate (no index), so it
    /// is O(memories) and limited by `max_scan_results` history frames.
    pub fn recall_as_of(&self, query: &[f32], k: usize, at_ms: i64) -> Result<Vec<Recalled>> {
        if k == 0 || query.is_empty() {
            return Ok(Vec::new());
        }
        let q = quantize(query);
        // Latest version per id with timestamp <= at_ms (a tombstone wins).
        let mut current: HashMap<String, Option<(MemoryRecord, Vec<i8>)>> = HashMap::new();
        for record in self.versions()? {
            if record.timestamp > at_ms {
                continue;
            }
            let id = record.key.to_string();
            current.insert(id, decode(&record));
        }
        let mut scored: Vec<Recalled> = current
            .into_values()
            .flatten()
            .filter(|(m, v)| !is_expired(m, at_ms) && v.len() == q.len())
            .map(|(memory, v)| Recalled {
                score: crate::executor::cosine_similarity(&q, &v).unwrap_or(0.0) as f32,
                memory,
            })
            .collect();
        scored.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.memory.id.cmp(&b.memory.id))
        });
        scored.truncate(k);
        Ok(scored)
    }

    /// Number of memories in the index (live, not expired at build time).
    pub fn len(&self) -> Result<usize> {
        Ok(self.index()?.read().unwrap().len())
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantize_preserves_direction() {
        let q = quantize(&[3.0, 4.0]);
        assert_eq!(q, vec![76, 102]);
        assert_eq!(quantize(&[0.0, 0.0]), vec![0, 0]);
        assert_eq!(quantize(&[f32::NAN, 1.0]), vec![0, 127]);
    }
}
