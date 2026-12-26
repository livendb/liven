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
//!
//! A mutation rebuilds its graph in memory when at least 32 nodes and at
//! least half the graph are tombstones. Under successful maintenance this
//! leaves fewer than `max(32, live)` tombstones. The triggering caller builds
//! outside both write locks. Up to 16 mutations can overlap construction;
//! later writers wait without holding the stripe. Graphs, live positions,
//! bounded replay and construction scratch share the existing
//! global and namespace index budgets. If both graphs cannot fit, growth
//! requiring cleanup fails before persistence. Forget can defer cleanup;
//! tombstones stay charged until a later rebuild or the last deletion.
//! Reopening reconstructs lazily; insufficient budget returns a limit error,
//! never a partial index. These conservative estimates are not process RSS.

pub(crate) mod hnsw;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{LivenError, Result};
use crate::storage::key::IndexKey;
use crate::storage::{IndexCharge, StorageEngine};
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

// Drop the graph before releasing its charge. The Arc owns both, so a
// concurrent reader can safely outlive a registry replacement or invalidation.
struct MemoryIndex {
    graph: Hnsw,
    // Appends and tombstones preserve positions. Reset, swap and singleton
    // overwrite invalidate scores kept by an in-flight recall.
    layout: u64,
    charge: IndexCharge,
    metadata: u64,
    compact: u64,
    rebuilding: Option<Rebuild>,
}

// Count operations, not just distinct keys: repeated writes to one hot key
// also append physical nodes. Keep replay below the minimum cleanup threshold.
const MAX_CHANGES: usize = 16;
struct Gate {
    done: OnceLock<()>,
    _charge: IndexCharge,
}
const GATE_BYTES: u64 = (size_of::<Gate>() + 32) as u64;

struct Rebuild {
    gate: Arc<Gate>,
    changes: [u32; MAX_CHANGES],
    count: usize,
    reservation: IndexCharge,
}

struct Candidate {
    graph: Hnsw,
    positions: Vec<u32>,
    retained: u64,
}

impl MemoryIndex {
    fn plan(&self, core: &MemoryCore<'_>, id: &str, dim: usize) -> Result<hnsw::Plan> {
        if let Some(d) = self.graph.dimensions()
            && d != dim
        {
            return Err(LivenError::Query(format!(
                "embedding has {dim} dimensions; this memory store uses {d}"
            )));
        }
        self.mutation_plan(id, Some(dim))
            .ok_or_else(|| core.overflow())
    }

    fn mutation_plan(&self, id: &str, dim: Option<usize>) -> Option<hnsw::Plan> {
        let mut plan = self.graph.plan(id, dim, self.compact)?;
        if self.rebuilding.is_some() {
            if plan.rebuild {
                plan.reserve = plan.reserve.checked_sub(plan.compact)?;
            }
            plan.rebuild = false;
            if let Some(d) = dim {
                plan.reserve = plan.reserve.checked_add(self.graph.replay_bytes(id, d)?)?;
            } else {
                plan.reserve = 0;
            }
        } else if plan.rebuild {
            // Upper bound on live positions after the mutation, plus the gate.
            let capture = (self.graph.len() as u64)
                .checked_add(1)?
                .checked_mul(4)?
                .checked_add(GATE_BYTES)?;
            plan.reserve = plan.reserve.checked_add(capture)?;
        }
        Some(plan)
    }

    fn insert(
        &mut self,
        id: &str,
        vector: Vec<i8>,
        sequence: u64,
        (plan, mut reservation): (hnsw::Plan, IndexCharge),
    ) -> Result<Option<Candidate>> {
        let dim = vector.len();
        self.graph
            .append(id, vector, sequence)
            .map_err(LivenError::Query)?;
        if plan.growth == 0 {
            self.layout += 1;
        }
        self.compact = plan.compact;
        let retained = self
            .charge
            .bytes()
            .checked_add(plan.growth)
            .expect("admitted graph growth");
        self.charge.commit(reservation.split(plan.growth), retained);
        if let Some(owner) = &mut self.rebuilding {
            let replay = self.graph.replay_bytes(id, dim).expect("admitted replay");
            let total = owner
                .reservation
                .bytes()
                .checked_add(replay)
                .expect("admitted replay");
            owner.reservation.commit(reservation.split(replay), total);
            owner.changes[owner.count] = self.graph.position(id).unwrap();
            owner.count += 1;
        } else if plan.rebuild {
            return Ok(self.begin(reservation));
        }
        Ok(None)
    }

    fn begin(&mut self, mut reservation: IndexCharge) -> Option<Candidate> {
        let (graph, positions) = self.graph.capture()?;
        self.rebuilding = Some(Rebuild {
            gate: Arc::new(Gate {
                done: OnceLock::new(),
                _charge: reservation.split(GATE_BYTES),
            }),
            changes: [0; MAX_CHANGES],
            count: 0,
            reservation,
        });
        Some(Candidate {
            graph,
            positions,
            retained: self.compact,
        })
    }

    fn remove(&mut self, core: &MemoryCore<'_>, id: &str) -> Option<Candidate> {
        let pos = self.graph.position(id)?;
        let plan = self.mutation_plan(id, None)?;
        self.compact = plan.compact;
        self.graph.mark_deleted(id);
        if self.graph.len() == 0 {
            self.graph.reset_empty();
            self.layout += 1;
            self.charge.shrink_to(self.metadata);
        } else if let Some(owner) = &mut self.rebuilding {
            owner.changes[owner.count] = pos;
            owner.count += 1;
        } else if plan.rebuild {
            // Deletion can defer maintenance without uncharging tombstones.
            let reservation = core
                .engine
                .reserve_index_bytes(core.namespace, plan.reserve)
                .ok()?;
            return self.begin(reservation);
        }
        None
    }
}

/// Per-engine registry of memory indexes, keyed by namespace + stream.
#[derive(Default)]
pub(crate) struct IndexRegistry {
    indexes: Mutex<HashMap<IndexKey, Arc<RwLock<MemoryIndex>>>>,
}

impl IndexRegistry {
    /// Drop every index under `tenant` (the first namespace component).
    pub(crate) fn forget_tenant(&self, tenant: &str) {
        let mut indexes = self.indexes.lock().unwrap();
        indexes.retain(|key, _| {
            key.decode_stream()
                .and_then(|(ns, _)| ns.first().cloned())
                .as_deref()
                != Some(tenant)
        });
        indexes.shrink_to_fit();
    }

    /// Remove one stream's entry from the registry (used by stream drop).
    pub(crate) fn forget_stream(&self, namespace: &[String], stream: &str) {
        if let Ok(key) = IndexKey::stream_prefix(namespace, stream) {
            let mut indexes = self.indexes.lock().unwrap();
            if indexes.remove(&key).is_some() && indexes.len() <= indexes.capacity() / 4 {
                indexes.shrink_to_fit();
            }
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
fn decode(record: &Record) -> Option<(MemoryRecord, &[i8])> {
    let DataValue::Object(obj) = &record.value else {
        return None;
    };
    let text = match obj.get("text") {
        Some(DataValue::String(s)) => s.clone(),
        _ => return None,
    };
    let embedding = match obj.get("embedding") {
        Some(DataValue::Vector(v)) => v.as_slice(),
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

    fn cached(&self, key: &IndexKey) -> Option<Arc<RwLock<MemoryIndex>>> {
        self.engine
            .memory_indexes
            .indexes
            .lock()
            .unwrap()
            .get(key)
            .cloned()
    }

    fn publish(&self, key: IndexKey, index: Arc<RwLock<MemoryIndex>>) {
        self.engine
            .memory_indexes
            .indexes
            .lock()
            .unwrap()
            .insert(key, index);
    }

    fn index(&self, cancelled: impl Fn() -> bool) -> Result<Arc<RwLock<MemoryIndex>>> {
        let key = self.registry_key()?;
        if let Some(index) = self.cached(&key) {
            return Ok(index);
        }
        let _writer = self.engine.lock_stream_writes(self.namespace, self.stream);
        if let Some(index) = self.cached(&key) {
            return Ok(index);
        }
        let built = self.build(&key, &cancelled)?;
        if cancelled() {
            return Err(LivenError::Query("recall cancelled".into()));
        }
        self.publish(key, built.clone());
        Ok(built)
    }

    fn overflow(&self) -> LivenError {
        LivenError::IndexRamLimitExceeded {
            max_bytes: self.engine.index_usage().limit_bytes,
            current_bytes: u64::MAX,
        }
    }

    fn build(
        &self,
        key: &IndexKey,
        cancelled: impl Fn() -> bool,
    ) -> Result<Arc<RwLock<MemoryIndex>>> {
        if cancelled() {
            return Err(LivenError::Query("recall cancelled".into()));
        }
        // Include Arc/RwLock, registry key, bucket slack and allocation headers.
        let metadata = key
            .as_bytes()
            .len()
            .checked_add(size_of::<RwLock<MemoryIndex>>() + 192)
            .ok_or_else(|| self.overflow())? as u64;
        let mut index = MemoryIndex {
            graph: Hnsw::new(self.params),
            layout: 0,
            charge: self.engine.reserve_index_bytes(self.namespace, metadata)?,
            metadata,
            compact: 0,
            rebuilding: None,
        };
        let now = now_ms();
        self.engine
            .for_each_live_ns(self.namespace, self.stream, |record| {
                if cancelled() {
                    return Err(LivenError::Query("recall cancelled".into()));
                }
                if let Some((memory, vector)) = decode(&record)
                    && !is_expired(&memory, now)
                {
                    let plan = index.plan(self, &memory.id, vector.len())?;
                    let reservation = self
                        .engine
                        .reserve_index_bytes(self.namespace, plan.reserve)?;
                    index.insert(
                        &memory.id,
                        vector.to_vec(),
                        record.sequence_id,
                        (plan, reservation),
                    )?;
                }
                Ok(())
            })?;
        Ok(Arc::new(RwLock::new(index)))
    }

    // Never wait for the owner with the stripe held: it needs the stripe to
    // publish. A reset invalidates every captured position, so no reinsertion
    // is admitted until the old candidate has observed the empty graph.
    fn writer(&self, key: &IndexKey, manual: bool) -> Result<std::sync::MutexGuard<'_, ()>> {
        let mut stripe = self.engine.lock_stream_writes(self.namespace, self.stream);
        let Some(index) = self.cached(key) else {
            return Ok(stripe);
        };
        loop {
            let gate = {
                let guard = index.read().unwrap();
                guard
                    .rebuilding
                    .as_ref()
                    .filter(|r| manual || r.count == MAX_CHANGES || guard.graph.len() == 0)
                    .map(|r| r.gate.clone())
            };
            let Some(gate) = gate else { return Ok(stripe) };
            drop(stripe);
            #[cfg(test)]
            budget_tests::notify_wait();
            gate.done.wait();
            stripe = self.engine.lock_stream_writes(self.namespace, self.stream);
            if !self.cached(key).is_some_and(|i| Arc::ptr_eq(&i, &index)) {
                return Err(LivenError::Query(
                    "memory index invalidated during reconstruction".into(),
                ));
            }
        }
    }

    fn finish(&self, key: &IndexKey, index: &Arc<RwLock<MemoryIndex>>, mut candidate: Candidate) {
        #[cfg(test)]
        budget_tests::pause_rebuild(&mut candidate);
        // Appended nodes never change payloads. Clone one under a short read
        // guard, then do all link construction without either write lock.
        let built = candidate.positions.iter().all(|&pos| {
            let payload = index.read().unwrap().graph.payload(pos);
            payload.is_some_and(|(id, v, seq)| candidate.graph.append(id, v, seq).is_ok())
        });
        let stripe = self.engine.lock_stream_writes(self.namespace, self.stream);
        let current = self.cached(key).is_some_and(|i| Arc::ptr_eq(&i, index));
        let valid = {
            let active = index.read().unwrap();
            let owner = active.rebuilding.as_ref().unwrap();
            built
                && current
                && active.graph.len() != 0
                && owner.changes[..owner.count].iter().all(|&pos| {
                    candidate
                        .graph
                        .replay(&active.graph, pos, &mut candidate.retained)
                        .is_some()
                })
                && candidate.graph.len() == active.graph.len()
                && candidate.retained <= owner.reservation.bytes()
        };
        let mut active = index.write().unwrap();
        let mut owner = active.rebuilding.take().unwrap();
        let mut superseded = None;
        if valid {
            std::mem::swap(&mut active.graph, &mut candidate.graph);
            active.layout += 1;
            // Keep the superseded charge until its graph has been destroyed.
            let old_bytes = active.charge.bytes() - active.metadata;
            superseded = Some(active.charge.split(old_bytes));
            let retained = active.metadata + candidate.retained;
            active
                .charge
                .commit(owner.reservation.split(candidate.retained), retained);
        }
        drop(active);
        drop(stripe);
        drop(candidate);
        drop(superseded);
        drop(owner.reservation);
        let _ = owner.gate.done.set(());
    }

    fn remember(&self, memory: NewMemory) -> Result<String> {
        if memory.embedding.is_empty() {
            return Err(LivenError::Query(
                "a memory needs a non-empty embedding".to_string(),
            ));
        }
        let id = memory.id.unwrap_or_else(new_id);
        self.engine.index_key_ns(self.namespace, self.stream, &id)?;
        // Serialize plans with writers, rebuild and stream/tenant removal.
        // No graph guard is held while waiting for the durable acknowledgement.
        let key = self.registry_key()?;
        let writer = self.writer(&key, false)?;
        let cached = self.cached(&key);
        let publish = cached.is_none();
        let index = match cached {
            Some(index) => index,
            None => self.build(&key, || false)?,
        };
        let plan = index
            .read()
            .unwrap()
            .plan(self, &id, memory.embedding.len())?;
        let reservation = self
            .engine
            .reserve_index_bytes(self.namespace, plan.reserve)?;
        let vector = quantize(&memory.embedding);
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
        let record =
            self.engine
                .replace_ns(self.namespace, self.stream, &id, DataValue::Object(obj))?;
        let mut guard = index.write().unwrap();
        let candidate = if self.current_sequence(&id) == Some(record.sequence_id) {
            guard.insert(&id, vector, record.sequence_id, (plan, reservation))?
        } else {
            None
        };
        drop(guard);
        if publish {
            self.publish(key.clone(), index.clone());
        }
        drop(writer);
        if let Some(candidate) = candidate {
            self.finish(&key, &index, candidate);
        }
        Ok(id)
    }

    fn current_sequence(&self, id: &str) -> Option<u64> {
        self.engine
            .pointer_ns(self.namespace, self.stream, id)
            .map(|p| p.seq_id)
    }

    // A filter may itself write. Recheck all selected versions after the
    // callbacks; this is not a transactional snapshot of concurrent writes.
    fn discard_changed(&self, hits: &mut Vec<Recalled>) -> bool {
        let before = hits.len();
        let now = now_ms();
        hits.retain(|hit| {
            !is_expired(&hit.memory, now)
                && self.current_sequence(&hit.memory.id) == Some(hit.memory.sequence_id)
        });
        hits.len() != before
    }

    fn recall_filtered(
        &self,
        query: &[f32],
        k: usize,
        cancelled: impl Fn() -> bool,
        mut keep: impl FnMut(&MemoryRecord, &Record, f32) -> bool,
    ) -> Result<Vec<Recalled>> {
        if k == 0 || query.is_empty() || cancelled() {
            return Ok(Vec::new());
        }
        let q = quantize(query);
        let key = self.registry_key()?;
        let mut index = self.index(&cancelled)?;
        let mut width = k;
        let mut retried = false;
        let mut hits = Vec::new();
        let mut stale = Vec::new();
        // Keep the existing ordered beam, but own only a small batch of keys
        // at once. Never carry a reference into the graph across a read.
        const BATCH: usize = 16;
        let mut keys = Vec::with_capacity(BATCH);
        loop {
            hits.clear();
            stale.clear();
            let (mut beam, layout) = {
                let guard = index.read().unwrap();
                if let Some(d) = guard.graph.dimensions()
                    && d != q.len()
                {
                    return Err(LivenError::Query(format!(
                        "query has {} dimensions; this memory store uses {d}",
                        q.len()
                    )));
                }
                let mut beam = guard.graph.beam(&q, width, &cancelled);
                if cancelled() {
                    return Ok(Vec::new());
                }
                keys.extend(std::iter::from_fn(|| beam.pop(&guard.graph)).take(BATCH));
                (beam, guard.layout)
            };
            let mut changed = false;
            loop {
                let exhausted = keys.len() < BATCH;
                for (id, sequence, score) in keys.drain(..) {
                    if cancelled() {
                        return Ok(Vec::new());
                    }
                    let record = match self.engine.get_ns(self.namespace, self.stream, &id) {
                        Ok(Some(record)) => record,
                        Ok(None) => {
                            if stale.len() < BATCH {
                                stale.push((id, sequence, None));
                            }
                            continue;
                        }
                        Err(_) => continue, // A read error is not proof of deletion.
                    };
                    if self.current_sequence(&id) != Some(record.sequence_id) {
                        changed = true;
                        continue;
                    }
                    if let Some((memory, vector)) = decode(&record)
                        && !is_expired(&memory, now_ms())
                    {
                        // A direct durable write can restore exactly the indexed
                        // vector with a newer sequence. Never reuse the score for
                        // a different payload, even when the key is unchanged.
                        if record.sequence_id != sequence
                            && !index.read().unwrap().graph.matches(&id, sequence, vector)
                        {
                            changed = true;
                            continue;
                        }
                        if cancelled() {
                            return Ok(Vec::new());
                        }
                        if keep(&memory, &record, score) {
                            hits.push(Recalled { memory, score });
                            if hits.len() == k {
                                // Keep consuming this beam if a callback changed
                                // a selected record, even on the last attempt.
                                if !self.discard_changed(&mut hits) {
                                    break;
                                }
                                changed = true;
                            }
                        }
                    } else if stale.len() < BATCH {
                        // Cleanup is opportunistic. Do not retain every rejected
                        // ID if a selective recall widens to the whole graph.
                        stale.push((id, sequence, Some(record.sequence_id)));
                    }
                }
                if exhausted || hits.len() == k {
                    break;
                }
                let guard = index.read().unwrap();
                if guard.layout != layout {
                    changed = true;
                    break;
                }
                keys.extend(std::iter::from_fn(|| beam.pop(&guard.graph)).take(BATCH));
            }
            if hits.len() < k {
                changed |= self.discard_changed(&mut hits);
            }
            let Some(current) = self.cached(&key) else {
                return Ok(Vec::new());
            };
            if !Arc::ptr_eq(&current, &index) {
                if retried {
                    return Ok(Vec::new());
                }
                index = current;
                retried = true;
                continue;
            }
            if changed && !retried {
                retried = true;
                continue;
            }
            if hits.len() < k
                && let Some(next) = beam.next
            {
                width = next;
                continue;
            }
            break;
        }
        for (id, sequence, observed) in stale {
            if cancelled() {
                return Ok(Vec::new());
            }
            let writer = self.writer(&key, false)?;
            if cancelled() {
                return Ok(Vec::new());
            }
            if !self
                .cached(&key)
                .is_some_and(|current| Arc::ptr_eq(&index, &current))
            {
                break;
            }
            if self.current_sequence(&id) == observed {
                let mut guard = index.write().unwrap();
                if guard.graph.sequence(&id) != Some(sequence) {
                    continue;
                }
                let candidate = guard.remove(self, &id);
                drop(guard);
                drop(writer);
                if let Some(candidate) = candidate {
                    self.finish(&key, &index, candidate);
                }
            }
        }
        if cancelled() {
            return Ok(Vec::new());
        }
        self.discard_changed(&mut hits);
        Ok(hits)
    }

    fn forget(&self, id: &str) -> Result<bool> {
        self.forget_version(id, None)
    }

    fn forget_version(&self, id: &str, expected: Option<u64>) -> Result<bool> {
        let key = self.registry_key()?;
        let writer = self.writer(&key, false)?;
        let existed = match expected {
            // The sweep observed expiry on this version, not on a later replacement.
            Some(sequence) if self.current_sequence(id) == Some(sequence) => true,
            Some(_) => return Ok(false),
            None => self
                .engine
                .get_ns(self.namespace, self.stream, id)?
                .is_some(),
        };
        if existed {
            self.engine
                .append_ns(self.namespace, self.stream, id, DataValue::Null, true)?;
        }
        if let Some(index) = self.cached(&self.registry_key()?)
            && self.current_sequence(id).is_none()
        {
            let candidate = index.write().unwrap().remove(self, id);
            drop(writer);
            if let Some(candidate) = candidate {
                self.finish(&key, &index, candidate);
            }
        }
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
                    expired.push((memory.id, memory.sequence_id));
                }
                Ok(())
            })?;
        let mut forgotten = 0;
        for (id, sequence) in expired {
            forgotten += usize::from(self.forget_version(&id, Some(sequence))?);
        }
        Ok(forgotten)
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

/// Recall memories in `(namespace, stream)`, evaluating the predicate against
/// the same durable record version and score as the validated candidate.
pub(crate) fn recall_filtered(
    engine: &StorageEngine,
    namespace: &[String],
    stream: &str,
    query: &[f32],
    k: usize,
    cancelled: impl Fn() -> bool,
    mut keep: impl FnMut(&Record, f32) -> bool,
) -> Result<Vec<Recalled>> {
    MemoryCore::new(engine, namespace, stream, HnswParams::default()).recall_filtered(
        query,
        k,
        cancelled,
        |_, record, score| keep(record, score),
    )
}

/// Revalidate the selected version after the query executor rereads the payload.
pub(crate) fn recall_hit_is_current(
    engine: &StorageEngine,
    namespace: &[String],
    stream: &str,
    memory: &MemoryRecord,
) -> bool {
    !is_expired(memory, now_ms())
        && engine
            .pointer_ns(namespace, stream, &memory.id)
            .is_some_and(|pointer| pointer.seq_id == memory.sequence_id)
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
    fn index(&self) -> Result<Arc<RwLock<MemoryIndex>>> {
        self.core().index(|| false)
    }

    /// Rebuild the vector index from the records (after writing the memory
    /// stream by other means, or to drop accumulated tombstones).
    /// Waits for automatic cleanup and serializes memory API writers. Direct
    /// storage writes are not a transactional snapshot: quiesce them during
    /// the scan, or rebuild again after they have completed.
    pub fn rebuild_index(&self) -> Result<()> {
        let key = self.registry_key()?;
        let core = self.core();
        let _writer = core.writer(&key, true)?;
        let built = core.build(&key, || false)?;
        core.publish(key, built);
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
    /// returns true. Filters run outside the graph lock and may run again
    /// when the search widens or retries a changed candidate. Recall is not
    /// a transactional snapshot of concurrent writes.
    pub fn recall_filtered(
        &self,
        query: &[f32],
        k: usize,
        mut keep: impl FnMut(&MemoryRecord) -> bool,
    ) -> Result<Vec<Recalled>> {
        self.core()
            .recall_filtered(query, k, || false, |memory, _, _| keep(memory))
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
        let records = self.engine.scan_history_stream_key_ns(
            &self.namespace,
            &self.stream,
            id,
            usize::MAX,
        )?;
        Ok(records
            .into_iter()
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
        let records = self.engine.scan_history_stream_latest_at_ns(
            &self.namespace,
            &self.stream,
            at_ms,
            usize::MAX,
        )?;
        for record in records {
            let id = record.key.to_string();
            current.insert(id, decode(&record).map(|(m, v)| (m, v.to_vec())));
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
        Ok(self.index()?.read().unwrap().graph.len())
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

#[cfg(test)]
mod budget_tests;
