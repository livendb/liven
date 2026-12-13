//! A small HNSW (hierarchical navigable small world) index over int8 vectors
//! with cosine similarity.
//!
//! Approximate nearest-neighbour search in roughly O(log n) instead of scoring
//! every vector. Deletions are tombstones: a deleted node stays in the graph
//! (so the graph stays connected) but is never returned. A filter predicate is
//! applied *inside* the search, so results that fail it do not use up `k`.
//!
//! The index is a cache: it can always be rebuilt from the records it points
//! at, so it is not persisted.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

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
        // Geometric distribution with p = 1/m.
        let ml = 1.0 / (self.params.m.max(2) as f64).ln();
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        let uniform = ((self.rng >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0);
        ((-uniform.ln()) * ml).floor().min(16.0) as usize
    }

    fn max_links(&self, level: usize) -> usize {
        if level == 0 {
            self.params.m * 2
        } else {
            self.params.m
        }
    }

    /// Insert or replace `key`. Fails if the dimension differs from the
    /// index's.
    pub fn insert(&mut self, key: &str, vector: Vec<i8>) -> Result<(), String> {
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
        self.remove(key);
        let level = self.random_level();
        let id = self.nodes.len() as u32;
        let vnorm = norm(&vector);
        self.nodes.push(Node {
            key: key.to_string(),
            vector,
            norm: vnorm,
            links: vec![Vec::new(); level + 1],
            deleted: false,
        });
        self.by_key.insert(key.to_string(), id);
        self.live += 1;

        let Some(mut entry) = self.entry else {
            self.entry = Some(id);
            self.max_level = level;
            return Ok(());
        };
        let query = self.nodes[id as usize].vector.clone();

        // Greedy descent through the layers above the new node's level.
        for layer in (level + 1..=self.max_level).rev() {
            entry = self.greedy(&query, vnorm, entry, layer);
        }
        // Connect on every shared layer.
        let mut entries = vec![entry];
        for layer in (0..=level.min(self.max_level)).rev() {
            let found =
                self.search_layer(&query, vnorm, &entries, self.params.ef_construction, layer);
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

    fn greedy(&self, query: &[i8], qnorm: f32, mut current: u32, layer: usize) -> u32 {
        let mut best = self.distance(query, qnorm, current);
        loop {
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
        let mut out = results.into_vec();
        out.sort();
        out
    }

    /// Tombstone `key`. Returns whether it was present.
    pub fn remove(&mut self, key: &str) -> bool {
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

    /// Up to `k` nearest live vectors that pass `keep`, best first, as
    /// `(key, cosine similarity)`.
    pub fn search(
        &self,
        query: &[i8],
        k: usize,
        mut keep: impl FnMut(&str) -> bool,
    ) -> Vec<(String, f32)> {
        let Some(mut entry) = self.entry else {
            return Vec::new();
        };
        if k == 0 || Some(query.len()) != self.dimensions {
            return Vec::new();
        }
        let qnorm = norm(query);
        for layer in (1..=self.max_level).rev() {
            entry = self.greedy(query, qnorm, entry, layer);
        }
        // Widen the beam until enough live, accepted results are found (or
        // the whole graph has been considered).
        let mut ef = self.params.ef_search.max(k);
        loop {
            let found = self.search_layer(query, qnorm, &[entry], ef, 0);
            let mut out = Vec::with_capacity(k);
            for c in &found {
                let node = &self.nodes[c.id as usize];
                if node.deleted || !keep(&node.key) {
                    continue;
                }
                out.push((node.key.clone(), 1.0 - c.distance));
                if out.len() == k {
                    return out;
                }
            }
            if ef >= self.nodes.len() {
                return out;
            }
            ef = (ef * 2).min(self.nodes.len());
        }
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
