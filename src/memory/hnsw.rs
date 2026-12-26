//! A small HNSW (hierarchical navigable small world) index over int8 vectors
//! with cosine similarity.
//!
//! Approximate nearest-neighbour search in roughly O(log n) instead of scoring
//! every vector. Deletions are tombstones: a deleted node stays in the graph
//! until cleanup (so the graph stays connected) but is never returned. A
//! caller can widen the beam after verifying candidates outside the lock.
//!
//! The index is a cache: it can always be rebuilt from the records it points
//! at, so it is not persisted.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

// One default base-layer neighbourhood. Avoid rebuilding tiny graphs for
// each deletion; larger graphs also require at least half the nodes dead.
const MIN_TOMBSTONES: usize = 32;

/// Index parameters. The defaults suit embeddings up to a few thousand
/// dimensions and up to millions of vectors.
#[derive(Debug, Clone, Copy)]
pub struct HnswParams {
    /// Links per node on upper layers (layer 0 keeps `2 * m`).
    pub m: usize,
    /// Candidate list size while inserting.
    pub ef_construction: usize,
    /// Minimum candidate list size while searching (raised to `k`).
    pub ef_search: usize,
}

impl Default for HnswParams {
    fn default() -> Self {
        Self {
            m: 16,
            ef_construction: 128,
            ef_search: 64,
        }
    }
}

struct Node {
    // Durable version that supplied this vector, including in-place updates.
    sequence: u64,
    key: String,
    vector: Vec<i8>,
    norm: f32,
    /// `links[level]` = neighbour node ids on that level.
    links: Vec<Vec<u32>>,
    deleted: bool,
}

/// Distance-ordered candidate (smaller distance first via `Reverse` where needed).
#[derive(Clone, Copy, PartialEq)]
struct Candidate {
    distance: f32,
    id: u32,
}

impl Eq for Candidate {}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .partial_cmp(&other.distance)
            .unwrap_or(Ordering::Equal)
            .then(self.id.cmp(&other.id))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// HNSW index keyed by caller strings (memory ids).
pub struct Hnsw {
    params: HnswParams,
    nodes: Vec<Node>,
    by_key: HashMap<String, u32>,
    entry: Option<u32>,
    max_level: usize,
    dimensions: Option<usize>,
    live: usize,
    /// Deterministic level generator (xorshift), seeded per index.
    rng: u64,
}

pub(super) struct Plan {
    pub growth: u64,
    pub compact: u64,
    pub rebuild: bool,
    pub reserve: u64,
}

fn norm(v: &[i8]) -> f32 {
    (v.iter().map(|&x| (x as i32 * x as i32) as i64).sum::<i64>() as f32).sqrt()
}

impl Hnsw {
    pub fn new(params: HnswParams) -> Self {
        Self {
            params,
            nodes: Vec::new(),
            by_key: HashMap::new(),
            entry: None,
            max_level: 0,
            dimensions: None,
            live: 0,
            rng: 0x9E37_79B9_7F4A_7C15,
        }
    }

    /// Live (not deleted) vectors.
    pub fn len(&self) -> usize {
        self.live
    }

    /// Dimension fixed by the first inserted vector.
    pub fn dimensions(&self) -> Option<usize> {
        self.dimensions
    }

    fn distance(&self, query: &[i8], query_norm: f32, id: u32) -> f32 {
        let node = &self.nodes[id as usize];
        if query_norm == 0.0 || node.norm == 0.0 {
            return 1.0;
        }
        let dot: i64 = query
            .iter()
            .zip(&node.vector)
            .map(|(&a, &b)| (a as i32 * b as i32) as i64)
            .sum();
        1.0 - (dot as f32 / (query_norm * node.norm))
    }

    fn random_level(&mut self) -> usize {
        Self::next_level(self.params, &mut self.rng)
    }

    fn next_level(params: HnswParams, rng: &mut u64) -> usize {
        // Geometric distribution with p = 1/m.
        let ml = 1.0 / (params.m.max(2) as f64).ln();
        *rng ^= *rng << 13;
        *rng ^= *rng >> 7;
        *rng ^= *rng << 17;
        let uniform = ((*rng >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0);
        ((-uniform.ln()) * ml).floor().min(16.0) as usize
    }

    fn max_links(&self, level: usize) -> usize {
        if level == 0 {
            self.params.m * 2
        } else {
            self.params.m
        }
    }

    /// Estimate retained capacity rather than logical vector length. Cover Vec
    /// growth (including the first four slots), hash buckets/control bytes,
    /// both key copies, and link growth up to pruning on every assigned layer.
    /// Precharging neighbours' spare links keeps ordinary mutation O(1) here.
    fn node_bytes(&self, key: &str, dim: usize, level: usize) -> Option<usize> {
        let slots = 4 * (size_of::<Node>() + size_of::<(String, u32)>() + 8);
        let links = self
            .params
            .m
            .checked_mul(level + 2)?
            .checked_add(2 * (level + 1))?;
        slots
            .checked_add(key.len().checked_mul(2)?)?
            .checked_add(dim)?
            .checked_add((level + 1) * size_of::<Vec<u32>>())?
            .checked_add(links.checked_mul(2 * size_of::<u32>())?)
    }

    #[cfg(test)]
    pub(super) fn allocated_bytes(&self) -> usize {
        self.nodes.capacity() * size_of::<Node>()
            + self.by_key.capacity() * size_of::<(String, u32)>()
            + self.by_key.keys().map(String::capacity).sum::<usize>()
            + self
                .nodes
                .iter()
                .map(|n| {
                    n.vector.capacity()
                        + n.key.capacity()
                        + n.links.capacity() * size_of::<Vec<u32>>()
                        + n.links
                            .iter()
                            .map(|v| v.capacity() * size_of::<u32>())
                            .sum::<usize>()
                })
                .sum::<usize>()
    }

    #[cfg(test)]
    pub(super) fn physical_len(&self) -> usize {
        self.nodes.len()
    }

    /// `dim == None` means removal. Simulate levels without advancing the
    /// graph RNG. A fresh graph uses the first `live` deterministic levels of
    /// the current one. Link costs are additive and independent of key length,
    /// so adjusting the last level and the changed key predicts a rebuild in
    /// O(1), even after a denied cleanup. `compact` excludes registry metadata.
    pub(super) fn plan(&self, key: &str, dim: Option<usize>, compact: u64) -> Option<Plan> {
        let present = self.by_key.contains_key(key);
        let singleton = self.nodes.len() == 1 && present;
        let mut rng = self.rng;
        let next = Self::next_level(self.params, &mut rng);
        let growth = match dim {
            Some(d) if !singleton => self.node_bytes(key, d, next)?,
            _ => 0,
        };
        let live = self
            .live
            .checked_sub(usize::from(present))?
            .checked_add(usize::from(dim.is_some()))?;
        let physical = self.nodes.len().checked_add(usize::from(growth != 0))?;
        if physical > u32::MAX as usize {
            return None;
        }
        let compact = match (present, dim) {
            (false, Some(d)) => {
                let layer = self
                    .nodes
                    .get(self.live)
                    .map_or(next, |n| n.links.len() - 1);
                compact.checked_add(self.node_bytes(key, d, layer)? as u64)?
            }
            (true, None) => compact.checked_sub(self.node_bytes(
                key,
                self.dimensions?,
                self.nodes[live].links.len() - 1,
            )? as u64)?,
            _ => compact,
        };
        let rebuild = live > 0 && physical - live >= MIN_TOMBSTONES.max(live);
        // Visited set + frontier can span the graph. Candidate heaps, scored
        // links, neighbour buffers and two vector copies are construction-only.
        let scratch = if growth == 0 && !rebuild {
            dim.unwrap_or(0)
        } else {
            let d = dim.or(self.dimensions)?;
            let candidates = physical.min(
                self.params
                    .ef_construction
                    .max(self.params.m.checked_mul(2)?),
            );
            physical
                .checked_mul(64)?
                .checked_add(candidates.checked_mul(128)?)?
                .checked_add(d.checked_mul(3)?)?
                .checked_add(512)?
        };
        let reserve = (growth as u64)
            .checked_add(scratch as u64)?
            .checked_add(if rebuild { compact } else { 0 })?;
        Some(Plan {
            growth: growth as u64,
            compact,
            rebuild,
            reserve,
        })
    }

    /// Insert or replace `key`. Fails if the dimension differs from the
    /// index's.
    #[cfg(test)]
    pub fn insert(&mut self, key: &str, vector: Vec<i8>) -> Result<(), String> {
        self.append(key, vector, 0)?;
        self.compact_if_needed();
        Ok(())
    }

    // MemoryIndex coordinates cleanup after releasing its write guards.
    pub(super) fn append(
        &mut self,
        key: impl AsRef<str> + Into<String>,
        vector: Vec<i8>,
        sequence: u64,
    ) -> Result<(), String> {
        match self.dimensions {
            Some(d) if d != vector.len() => {
                return Err(format!(
                    "vector has {} dimensions, index has {d}",
                    vector.len()
                ));
            }
            None if vector.is_empty() => return Err("empty vector".to_string()),
            None => self.dimensions = Some(vector.len()),
            _ => {}
        }
        // A singleton has no edges to repair. Avoid even a transient empty
        // graph (and a full reset) for repeated writes to one memory.
        if self.nodes.len() == 1 && self.nodes[0].key == key.as_ref() {
            self.nodes[0].sequence = sequence;
            self.nodes[0].norm = norm(&vector);
            self.nodes[0].vector = vector;
            return Ok(());
        }
        let key = key.into();
        self.mark_deleted(&key);
        let level = self.random_level();
        let id = self.nodes.len() as u32;
        let vnorm = norm(&vector);
        self.nodes.push(Node {
            sequence,
            key: key.clone(),
            vector,
            norm: vnorm,
            links: vec![Vec::new(); level + 1],
            deleted: false,
        });
        self.by_key.insert(key, id);
        self.live += 1;

        let Some(mut entry) = self.entry else {
            self.entry = Some(id);
            self.max_level = level;
            return Ok(());
        };
        let query = self.nodes[id as usize].vector.clone();

        // Greedy descent through the layers above the new node's level.
        for layer in (level + 1..=self.max_level).rev() {
            entry = self.greedy(&query, vnorm, entry, layer, || false);
        }
        // Connect on every shared layer.
        let mut entries = vec![entry];
        for layer in (0..=level.min(self.max_level)).rev() {
            let found = self.search_layer(
                &query,
                vnorm,
                &entries,
                self.params.ef_construction,
                layer,
                || false,
            );
            let neighbours: Vec<u32> = found
                .iter()
                .take(self.max_links(layer))
                .map(|c| c.id)
                .collect();
            self.nodes[id as usize].links[layer] = neighbours.clone();
            for &n in &neighbours {
                self.link(n, id, layer);
            }
            entries = found.iter().map(|c| c.id).collect();
        }
        if level > self.max_level {
            self.max_level = level;
            self.entry = Some(id);
        }
        Ok(())
    }

    /// Add `to` to `from`'s links on `layer`, pruning to the closest
    /// `max_links`.
    fn link(&mut self, from: u32, to: u32, layer: usize) {
        let max = self.max_links(layer);
        let node_links = &self.nodes[from as usize].links;
        if layer >= node_links.len() || node_links[layer].contains(&to) {
            return;
        }
        self.nodes[from as usize].links[layer].push(to);
        if self.nodes[from as usize].links[layer].len() > max {
            let base = self.nodes[from as usize].vector.clone();
            let base_norm = self.nodes[from as usize].norm;
            let mut scored: Vec<Candidate> = self.nodes[from as usize].links[layer]
                .iter()
                .map(|&n| Candidate {
                    distance: self.distance(&base, base_norm, n),
                    id: n,
                })
                .collect();
            scored.sort();
            scored.truncate(max);
            self.nodes[from as usize].links[layer] = scored.into_iter().map(|c| c.id).collect();
        }
    }

    fn greedy(
        &self,
        query: &[i8],
        qnorm: f32,
        mut current: u32,
        layer: usize,
        cancelled: impl Fn() -> bool,
    ) -> u32 {
        let mut best = self.distance(query, qnorm, current);
        loop {
            if cancelled() {
                return current;
            }
            let mut improved = false;
            let links = &self.nodes[current as usize].links;
            if layer < links.len() {
                for &n in &links[layer] {
                    let d = self.distance(query, qnorm, n);
                    if d < best {
                        best = d;
                        current = n;
                        improved = true;
                    }
                }
            }
            if !improved {
                return current;
            }
        }
    }

    /// Best-first search on one layer. Returns candidates sorted by distance
    /// (deleted nodes included: they keep the graph connected).
    fn search_layer(
        &self,
        query: &[i8],
        qnorm: f32,
        entries: &[u32],
        ef: usize,
        layer: usize,
        cancelled: impl Fn() -> bool,
    ) -> Vec<Candidate> {
        let mut visited: HashSet<u32> = entries.iter().copied().collect();
        // Min-heap of candidates to expand, max-heap of current results.
        let mut frontier: BinaryHeap<std::cmp::Reverse<Candidate>> = BinaryHeap::new();
        let mut results: BinaryHeap<Candidate> = BinaryHeap::new();
        for &e in entries {
            let c = Candidate {
                distance: self.distance(query, qnorm, e),
                id: e,
            };
            frontier.push(std::cmp::Reverse(c));
            results.push(c);
        }
        while let Some(std::cmp::Reverse(current)) = frontier.pop() {
            if cancelled() {
                return Vec::new();
            }
            if let Some(worst) = results.peek()
                && current.distance > worst.distance
                && results.len() >= ef
            {
                break;
            }
            let links = &self.nodes[current.id as usize].links;
            if layer >= links.len() {
                continue;
            }
            for &n in &links[layer] {
                if !visited.insert(n) {
                    continue;
                }
                let c = Candidate {
                    distance: self.distance(query, qnorm, n),
                    id: n,
                };
                let admit =
                    results.len() < ef || results.peek().is_some_and(|w| c.distance < w.distance);
                if admit {
                    frontier.push(std::cmp::Reverse(c));
                    results.push(c);
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }
        if cancelled() {
            return Vec::new();
        }
        let mut out = results.into_vec();
        out.sort();
        out
    }

    pub(super) fn position(&self, key: &str) -> Option<u32> {
        self.by_key.get(key).copied()
    }

    pub(super) fn reset_empty(&mut self) {
        debug_assert_eq!(self.live, 0);
        let dimensions = self.dimensions;
        *self = Self::new(self.params);
        self.dimensions = dimensions;
    }

    // Positions stay stable across appends and tombstoning until a complete
    // reset. Capture only live positions, in physical insertion order.
    pub(super) fn capture(&self) -> Option<(Self, Vec<u32>)> {
        let mut positions = Vec::new();
        positions.try_reserve_exact(self.live).ok()?;
        for (i, node) in self.nodes.iter().enumerate() {
            if !node.deleted {
                positions.push(i as u32);
            }
        }
        Some((Self::new(self.params), positions))
    }

    pub(super) fn payload(&self, position: u32) -> Option<(String, Vec<i8>, u64)> {
        self.nodes
            .get(position as usize)
            .map(|n| (n.key.clone(), n.vector.clone(), n.sequence))
    }

    // The replay level depends on earlier coalesced writes. Reserve the
    // generator's maximum level plus incremental frontier/heap scratch.
    pub(super) fn replay_bytes(&self, key: &str, dim: usize) -> Option<u64> {
        self.node_bytes(key, dim, 16)?
            .checked_add(64 + 128)
            .map(|n| n as u64)
    }

    pub(super) fn replay(&mut self, source: &Self, pos: u32, retained: &mut u64) -> Option<()> {
        let node = source.nodes.get(pos as usize)?;
        match source.position(&node.key) {
            None => {
                self.mark_deleted(&node.key);
            }
            Some(latest) if latest == pos => {
                let mut rng = self.rng;
                let level = Self::next_level(self.params, &mut rng);
                if self.nodes.len() != 1 || self.position(&node.key).is_none() {
                    *retained = retained.checked_add(self.node_bytes(
                        &node.key,
                        node.vector.len(),
                        level,
                    )? as u64)?;
                }
                self.append(node.key.clone(), node.vector.clone(), node.sequence)
                    .ok()?;
            }
            _ => {} // Superseded: the last append for this key is also tracked.
        }
        Some(())
    }

    /// Tombstone `key`. Returns whether it was present.
    #[cfg(test)]
    pub fn remove(&mut self, key: &str) -> bool {
        if !self.mark_deleted(key) {
            return false;
        }
        self.compact_if_needed();
        true
    }

    // Standalone graph tests drive the same capture and append operations
    // without a storage engine or concurrent writers.
    #[cfg(test)]
    fn compact_if_needed(&mut self) {
        if self.live == 0 {
            self.reset_empty();
        } else if self.nodes.len() - self.live >= MIN_TOMBSTONES.max(self.live)
            && let Some((mut graph, positions)) = self.capture()
        {
            for pos in positions {
                let (key, vector, sequence) = self.payload(pos).unwrap();
                if graph.append(key, vector, sequence).is_err() {
                    return;
                }
            }
            *self = graph;
        }
    }

    pub(super) fn mark_deleted(&mut self, key: &str) -> bool {
        if let Some(id) = self.by_key.remove(key) {
            let node = &mut self.nodes[id as usize];
            if !node.deleted {
                node.deleted = true;
                self.live -= 1;
                return true;
            }
        }
        false
    }

    pub(super) fn matches(&self, key: &str, sequence: u64, vector: &[i8]) -> bool {
        self.position(key).is_some_and(|id| {
            let node = &self.nodes[id as usize];
            node.sequence == sequence && node.vector == vector
        })
    }

    pub(super) fn sequence(&self, key: &str) -> Option<u64> {
        self.position(key)
            .map(|id| self.nodes[id as usize].sequence)
    }

    // One search round. The caller must check the graph layout before
    // resolving positions again after releasing its guard.
    pub(super) fn beam(&self, query: &[i8], width: usize, cancelled: impl Fn() -> bool) -> Beam {
        let ef = self.params.ef_search.max(width);
        let Some(mut entry) = self.entry else {
            return Beam::default();
        };
        let qnorm = norm(query);
        for layer in (1..=self.max_level).rev() {
            if cancelled() {
                return Beam::default();
            }
            entry = self.greedy(query, qnorm, entry, layer, &cancelled);
        }
        let mut found = self.search_layer(query, qnorm, &[entry], ef, 0, &cancelled);
        if cancelled() {
            return Beam::default();
        }
        // Full width must also reach components disconnected by pruning.
        if ef >= self.nodes.len() && found.len() < self.nodes.len() {
            found.clear();
            for &id in self.by_key.values() {
                if cancelled() {
                    return Beam::default();
                }
                found.push(Candidate {
                    distance: self.distance(query, qnorm, id),
                    id,
                });
            }
            found.sort();
        }
        Beam {
            found: found.into_iter(),
            next: (ef < self.nodes.len()).then(|| ef.saturating_mul(2).min(self.nodes.len())),
        }
    }

    #[cfg(test)]
    fn search(
        &self,
        query: &[i8],
        k: usize,
        mut keep: impl FnMut(&str) -> bool,
    ) -> Vec<(String, f32)> {
        if k == 0 || Some(query.len()) != self.dimensions {
            return Vec::new();
        }
        let mut width = k;
        loop {
            let mut beam = self.beam(query, width, || false);
            let mut out = Vec::new();
            while let Some((id, _, score)) = beam.pop(self) {
                if keep(&id) {
                    out.push((id, score));
                }
                if out.len() == k {
                    return out;
                }
            }
            let Some(next) = beam.next else { return out };
            width = next;
        }
    }
}

#[derive(Default)]
pub(super) struct Beam {
    found: std::vec::IntoIter<Candidate>,
    pub(super) next: Option<usize>,
}

impl Beam {
    pub(super) fn pop(&mut self, graph: &Hnsw) -> Option<(String, u64, f32)> {
        self.found.find_map(|candidate| {
            let node = &graph.nodes[candidate.id as usize];
            (!node.deleted).then(|| (node.key.clone(), node.sequence, 1.0 - candidate.distance))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rand_vec(seed: &mut u64, dim: usize) -> Vec<i8> {
        (0..dim)
            .map(|_| {
                *seed ^= *seed << 13;
                *seed ^= *seed >> 7;
                *seed ^= *seed << 17;
                (*seed % 255) as i64 as i8
            })
            .collect()
    }

    fn brute(nodes: &[(String, Vec<i8>)], q: &[i8], k: usize) -> Vec<String> {
        let qn = norm(q);
        let mut scored: Vec<(f32, &String)> = nodes
            .iter()
            .map(|(key, v)| {
                let dot: i64 = q
                    .iter()
                    .zip(v)
                    .map(|(&a, &b)| (a as i32 * b as i32) as i64)
                    .sum();
                (dot as f32 / (qn * norm(v)), key)
            })
            .collect();
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap());
        scored.into_iter().take(k).map(|(_, k)| k.clone()).collect()
    }

    #[test]
    fn recall_matches_brute_force_closely() {
        let mut seed = 42u64;
        let dim = 64;
        let mut index = Hnsw::new(HnswParams::default());
        let mut all = Vec::new();
        for i in 0..3000 {
            let v = rand_vec(&mut seed, dim);
            index.insert(&format!("k{i}"), v.clone()).unwrap();
            all.push((format!("k{i}"), v));
        }
        let mut hits = 0;
        let queries = 50;
        for _ in 0..queries {
            let q = rand_vec(&mut seed, dim);
            let truth = brute(&all, &q, 10);
            let got: Vec<String> = index
                .search(&q, 10, |_| true)
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            hits += got.iter().filter(|k| truth.contains(k)).count();
        }
        let recall = hits as f64 / (queries * 10) as f64;
        assert!(recall > 0.9, "recall@10 = {recall}");
    }

    #[test]
    fn deletes_and_filters_are_respected() {
        let mut seed = 7u64;
        let mut index = Hnsw::new(HnswParams::default());
        for i in 0..500 {
            index
                .insert(&format!("k{i}"), rand_vec(&mut seed, 16))
                .unwrap();
        }
        for i in 0..250 {
            assert!(index.remove(&format!("k{i}")));
        }
        assert_eq!(index.len(), 250);
        let q = rand_vec(&mut seed, 16);
        let got = index.search(&q, 20, |k| k.ends_with('7'));
        assert!(!got.is_empty());
        for (k, _) in &got {
            let n: usize = k[1..].parse().unwrap();
            assert!(n >= 250 && k.ends_with('7'), "{k}");
        }
        assert!(index.insert("bad", vec![1; 15]).is_err());
    }

    #[test]
    fn churn_single_key_keeps_latest_vector() {
        let mut index = Hnsw::new(HnswParams::default());
        for n in 0..=400 {
            index.insert("hot", vec![1, (n % 99) as i8, 1]).unwrap();
        }
        assert_eq!(index.len(), 1);
        assert_eq!(index.nodes.len(), 1, "physical nodes for one live key");
        assert_eq!(index.nodes[0].vector, [1, 4, 1]);
        assert!(index.search(&[1, 4, 1], 1, |_| true)[0].1 > 0.999);
    }

    #[test]
    fn churn_mixed_bounded_cardinality() {
        let mut seed = 42;
        let mut index = Hnsw::new(HnswParams::default());
        for i in 0..32 {
            index
                .insert(&i.to_string(), rand_vec(&mut seed, 8))
                .unwrap();
        }
        for i in 0..256 {
            assert!(index.remove(&i.to_string()));
            assert!(index.nodes.len() - index.len() < 32);
            index
                .insert(&(i + 32).to_string(), rand_vec(&mut seed, 8))
                .unwrap();
        }
        assert_eq!(index.len(), 32);
        assert!(
            index.nodes.len() <= 64,
            "physical nodes: {}",
            index.nodes.len()
        );
        assert!(
            index
                .search(&[1; 8], 32, |_| true)
                .iter()
                .all(|(k, _)| k.parse::<usize>().unwrap() >= 256)
        );
    }

    #[test]
    fn churn_empty_releases_graph_and_retains_dimensions() {
        let mut index = Hnsw::new(HnswParams::default());
        for i in 0..12 {
            index.insert(&i.to_string(), vec![i, 1]).unwrap();
        }
        for i in 0..12 {
            assert!(index.remove(&i.to_string()));
        }
        assert_eq!(index.len(), 0);
        assert!(
            index.entry.is_none(),
            "stale entry {:?}, {} nodes",
            index.entry,
            index.nodes.len()
        );
        assert_eq!(index.nodes.capacity(), 0);
        assert_eq!(index.by_key.capacity(), 0);
        assert_eq!(index.max_level, 0);
        assert_eq!(index.dimensions(), Some(2));
        assert!(index.insert("bad", vec![1]).is_err());
        index.insert("new", vec![0, 1]).unwrap();
        assert_eq!(index.search(&[0, 1], 1, |_| true)[0].0, "new");
    }

    #[test]
    fn churn_thresholds_and_recall_quality() {
        let mut seed = 42;
        for n in [8, 160] {
            let params = HnswParams {
                m: 12,
                ef_construction: 96,
                ef_search: 48,
            };
            let mut h = Hnsw::new(params);
            let mut all = Vec::new();
            for i in 0..n {
                let key = format!("k{i}");
                let v = rand_vec(&mut seed, 32);
                h.insert(&key, v.clone()).unwrap();
                all.push((key, v));
            }
            let threshold = n.max(32);
            for i in 1..=threshold * 3 {
                let (key, v) = &mut all[i % n];
                *v = rand_vec(&mut seed, 32);
                h.insert(key, v.clone()).unwrap();
                assert_eq!(h.len(), n);
                assert_eq!(h.nodes.len(), n + i % threshold);
            }
            assert_eq!(h.params.m, params.m);
            assert_eq!(h.params.ef_search, params.ef_search);
            assert_eq!(h.params.ef_construction, params.ef_construction);
            assert_eq!(
                h.nodes[h.entry.unwrap() as usize].links.len(),
                h.max_level + 1
            );
            for (key, v) in &all {
                let node = &h.nodes[h.by_key[key] as usize];
                assert_eq!(&node.vector, v);
                assert!(!node.deleted);
                assert_eq!(node.norm, norm(v));
            }
            let mut hits = 0;
            for _ in 0..30 {
                let q = rand_vec(&mut seed, 32);
                let truth = brute(&all, &q, 5);
                let got = h.search(&q, 5, |_| true);
                hits += got.iter().filter(|(key, _)| truth.contains(key)).count();
            }
            assert!(hits >= 135, "recall@5: {hits}/150");
        }
    }

    #[test]
    fn churn_delete_threshold_preserves_connectivity_and_filtering() {
        let mut h = Hnsw::new(Default::default());
        let mut seed = 7;
        for i in 0..80 {
            h.insert(&i.to_string(), rand_vec(&mut seed, 16)).unwrap();
        }
        let entry = h.nodes[h.entry.unwrap() as usize].key.clone();
        let mut removed = HashSet::from([entry.clone()]);
        assert!(h.remove(&entry));
        for i in 0..80 {
            if removed.len() == 40 {
                break;
            }
            if removed.insert(i.to_string()) {
                assert!(h.remove(&i.to_string()));
            }
            if removed.len() == 39 {
                assert_eq!(h.nodes.len(), 80);
            }
        }
        assert_eq!(h.nodes.len(), 40);
        let hits = h.search(&[1; 16], 80, |key| !key.ends_with('9'));
        assert_eq!(
            hits.len(),
            h.by_key.keys().filter(|k| !k.ends_with('9')).count()
        );
        assert!(
            hits.iter()
                .all(|(key, _)| !removed.contains(key) && !key.ends_with('9'))
        );
    }

    #[test]
    fn churn_failed_validation_never_publishes_partial_graph() {
        let mut h = Hnsw::new(Default::default());
        h.insert("anchor", vec![1, 0]).unwrap();
        for _ in 0..32 {
            h.insert("hot", vec![0, 1]).unwrap();
        }
        // Deliberately inject a malformed second live vector at the rebuild
        // boundary; normal insertion would reject it before graph mutation.
        let hot = h.by_key["hot"] as usize;
        h.nodes[hot].vector.push(0);
        h.insert("anchor", vec![-1, 0]).unwrap();
        assert_eq!(h.len(), 2);
        assert_eq!(h.nodes.len(), 34);
        assert_eq!(h.by_key["hot"] as usize, hot);
        h.nodes[hot].vector.pop();
        h.compact_if_needed();
        assert_eq!(h.nodes.len(), 2);
        assert_eq!(h.search(&[-1, 0], 1, |_| true)[0].0, "anchor");
    }

    #[test]
    fn full_width_search_includes_live_keys_without_inbound_links() {
        let mut h = Hnsw::new(Default::default());
        h.insert("anchor", vec![1, 0]).unwrap();
        h.insert("hot", vec![0, 1]).unwrap();
        h.insert("hot", vec![0, -1]).unwrap();
        // Reproduce the directed component observed just before cleanup.
        let anchor = h.by_key["anchor"];
        h.entry = Some(h.by_key["hot"]);
        for node in &mut h.nodes {
            for layer in &mut node.links {
                layer.retain(|&id| id != anchor);
            }
        }
        let hits = h.search(&[1, 0], 10, |_| true);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].0, "anchor");
        assert_eq!(
            h.search(&[1, 0], 10, |id| id != "anchor"),
            [("hot".into(), 0.0)]
        );
    }

    #[test]
    fn replacing_a_key_keeps_one_live_copy() {
        let mut index = Hnsw::new(HnswParams::default());
        index.insert("a", vec![1, 0, 0]).unwrap();
        index.insert("a", vec![0, 1, 0]).unwrap();
        assert_eq!(index.len(), 1);
        let got = index.search(&[0, 1, 0], 5, |_| true);
        assert_eq!(got.len(), 1);
        assert!(got[0].1 > 0.99);
    }
}
