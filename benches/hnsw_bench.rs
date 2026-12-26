//! Embedded HNSW baseline. See `benches/README.md` for reproducible commands.

use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group,
    measurement::WallTime,
};
use liven::embed::{Liven, LivenConfig};
use liven::memory::{
    DEFAULT_MEMORY_STREAM, HnswParams, MemoryRecord, MemoryStore, NewMemory, Recalled, quantize,
};
use liven::types::DataValue;
use ordered_float::OrderedFloat;
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::json;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BinaryHeap, HashSet};
use std::hint::black_box;
use std::path::Path;
use std::sync::{
    Barrier,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::TempDir;

mod common;

const QUERY_COUNT: usize = 128;
const LOAD_BATCH: usize = 256;
const INSERT_BATCH: u64 = 64;

struct Workload {
    size: usize,
    dim: usize,
    k: usize,
    filter_pct: usize,
    threads: usize,
    seed: u64,
}

impl Workload {
    fn from_env() -> Self {
        fn read<T: std::str::FromStr>(name: &str, default: T) -> T {
            match std::env::var(name) {
                Ok(value) => value
                    .parse()
                    .unwrap_or_else(|_| panic!("invalid {name}: {value}")),
                Err(std::env::VarError::NotPresent) => default,
                Err(err) => panic!("invalid {name}: {err}"),
            }
        }
        let case = Self {
            size: read("LIVEN_HNSW_SIZE", 1_000),
            dim: read("LIVEN_HNSW_DIM", 384),
            k: read("LIVEN_HNSW_K", 10),
            filter_pct: read("LIVEN_HNSW_FILTER_PCT", 10),
            threads: read("LIVEN_HNSW_THREADS", 4),
            seed: read("LIVEN_HNSW_SEED", 42),
        };
        assert!(
            [1_000, 10_000, 100_000, 1_000_000].contains(&case.size),
            "LIVEN_HNSW_SIZE must be 1000, 10000, 100000 or 1000000"
        );
        assert!(
            [384, 768, 1536].contains(&case.dim),
            "LIVEN_HNSW_DIM must be 384, 768 or 1536"
        );
        assert!(
            [5, 10, 50].contains(&case.k),
            "LIVEN_HNSW_K must be 5, 10 or 50"
        );
        assert!(
            case.filter_pct <= 100,
            "LIVEN_HNSW_FILTER_PCT must be 0..=100"
        );
        assert!(
            (2..=64).contains(&case.threads),
            "LIVEN_HNSW_THREADS must be 2..=64"
        );
        case
    }

    fn label(&self) -> String {
        format!(
            "n{}-d{}-k{}-f{}-t{}-s{}",
            self.size, self.dim, self.k, self.filter_pct, self.threads, self.seed
        )
    }

    fn open(&self, path: &Path) -> Liven {
        let config = LivenConfig {
            // Budget only, not preallocated. Leave headroom for graph construction.
            max_index_ram_mb: (self.size * (self.dim + 4096)).div_ceil(1 << 20).max(64),
            max_segment_mb: 128,
            snapshot_interval_secs: 0,
            ..LivenConfig::default()
        };
        Liven::open_with_config(path, config).expect("open HNSW benchmark database")
    }

    fn vector(&self, rng: &mut StdRng) -> Vec<f32> {
        (0..self.dim).map(|_| rng.gen_range(-1.0..=1.0)).collect()
    }

    fn selected(&self, row: usize) -> bool {
        row % 100 < self.filter_pct
    }

    fn fixture(&self) -> TempDir {
        let dir = tempfile::tempdir().expect("create HNSW fixture directory");
        let db = self.open(dir.path());
        let engine = db.engine();
        let mut rng = StdRng::seed_from_u64(self.seed);
        for start in (0..self.size).step_by(LOAD_BATCH) {
            // Bulk-load the current MemoryStore record representation. No graph
            // is built here; measured writes still go through MemoryStore::remember.
            let batch = (start..(start + LOAD_BATCH).min(self.size))
                .map(|row| {
                    let fields = BTreeMap::from([
                        ("text".into(), DataValue::String("benchmark memory".into())),
                        (
                            "embedding".into(),
                            DataValue::Vector(quantize(&self.vector(&mut rng))),
                        ),
                        (
                            "metadata".into(),
                            DataValue::String(json!({"selected": self.selected(row)}).to_string()),
                        ),
                        ("remembered_ms".into(), DataValue::Int(0)),
                    ]);
                    (
                        DEFAULT_MEMORY_STREAM.into(),
                        id(row),
                        DataValue::Object(fields),
                    )
                })
                .collect();
            assert_eq!(
                engine.append_batch(batch).expect("load HNSW fixture").len(),
                (self.size - start).min(LOAD_BATCH)
            );
        }
        dir
    }
}

fn id(row: usize) -> String {
    format!("memory-{row:07}")
}

fn selected(memory: &MemoryRecord) -> bool {
    memory
        .metadata
        .as_ref()
        .and_then(|meta| meta["selected"].as_bool())
        == Some(true)
}

fn warm(db: &Liven) -> MemoryStore {
    let store = db.memory(&[]);
    store.rebuild_index().expect("warm HNSW index");
    store
}

fn recall(store: &MemoryStore, query: &[f32], k: usize, filtered: bool) -> Vec<Recalled> {
    if filtered {
        store
            .recall_filtered(query, k, selected)
            .expect("filtered HNSW recall")
    } else {
        store.recall(query, k).expect("HNSW recall")
    }
}

// Compute ground truth from the durable vectors and metadata, not from
// graph candidates or a regenerated random stream.
fn read_corpus(case: &Workload, db: &Liven) -> Vec<(Vec<i8>, bool)> {
    let engine = db.engine();
    (0..case.size)
        .map(|row| {
            let record = engine
                .get(DEFAULT_MEMORY_STREAM, &id(row))
                .expect("read stored ground-truth record")
                .expect("ground-truth record is missing");
            let DataValue::Object(mut fields) = record.value else {
                panic!("unexpected ground-truth record type");
            };
            let Some(DataValue::Vector(vector)) = fields.remove("embedding") else {
                panic!("ground-truth embedding is missing");
            };
            let Some(DataValue::String(metadata)) = fields.remove("metadata") else {
                panic!("ground-truth metadata is missing");
            };
            let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
            let eligible = metadata["selected"].as_bool().expect("selected flag");
            assert_eq!(eligible, case.selected(row));
            assert_eq!(vector.len(), case.dim);
            (vector, eligible)
        })
        .collect()
}

fn norm(vector: &[i8]) -> f32 {
    (vector.iter().map(|&v| i64::from(v).pow(2)).sum::<i64>() as f32).sqrt()
}

fn cosine_distance(a: &[i8], an: f32, b: &[i8], bn: f32) -> f32 {
    if an == 0.0 || bn == 0.0 {
        return 1.0;
    }
    let dot: i64 = a
        .iter()
        .zip(b)
        .map(|(&v, &q)| i64::from(v) * i64::from(q))
        .sum();
    1.0 - dot as f32 / (an * bn)
}

// Keep just top k per query, ordering equal distances by fixture key.
fn exact_neighbors(
    case: &Workload,
    corpus: &[(Vec<i8>, bool)],
    queries: &[Vec<f32>],
) -> Vec<[Vec<usize>; 2]> {
    let queries: Vec<_> = queries
        .iter()
        .map(|q| {
            let q = quantize(q);
            let n = norm(&q);
            (q, n)
        })
        .collect();
    let mut nearest = vec![[BinaryHeap::new(), BinaryHeap::new()]; queries.len()];
    for (row, (vector, eligible)) in corpus.iter().enumerate() {
        let n = norm(vector);
        for ((q, qn), heaps) in queries.iter().zip(&mut nearest) {
            let candidate = (OrderedFloat(cosine_distance(vector, n, q, *qn)), row);
            for heap in heaps.iter_mut().take(if *eligible { 2 } else { 1 }) {
                if heap.len() < case.k {
                    heap.push(candidate);
                } else if candidate < *heap.peek().unwrap() {
                    *heap.peek_mut().unwrap() = candidate;
                }
            }
        }
    }
    nearest
        .into_iter()
        .map(|heaps| {
            heaps.map(|heap| {
                heap.into_sorted_vec()
                    .into_iter()
                    .map(|(_, row)| row)
                    .collect()
            })
        })
        .collect()
}

fn queries(case: &Workload) -> Vec<Vec<f32>> {
    let mut rng = StdRng::seed_from_u64(case.seed ^ 0xd1b5_4a32_d192_ed03);
    (0..QUERY_COUNT).map(|_| case.vector(&mut rng)).collect()
}

fn verify_hits(
    hits: &[Recalled],
    query: &[f32],
    expected: &[usize],
    corpus: &[(Vec<i8>, bool)],
    filtered: bool,
) -> usize {
    assert_eq!(
        hits.len(),
        expected.len(),
        "recall returned too few or too many results"
    );
    let q = quantize(query);
    let qn = norm(&q);
    let mut seen = HashSet::with_capacity(hits.len());
    let mut previous = f32::INFINITY;
    for hit in hits {
        let row: usize = hit
            .memory
            .id
            .strip_prefix("memory-")
            .unwrap()
            .parse()
            .unwrap();
        assert!(seen.insert(row), "duplicate HNSW hit");
        let (vector, eligible) = &corpus[row];
        assert!(
            !filtered || (*eligible && selected(&hit.memory)),
            "filter mismatch"
        );
        let score = 1.0 - cosine_distance(vector, norm(vector), &q, qn);
        assert!((hit.score - score).abs() <= 1e-6, "cosine score mismatch");
        assert!(hit.score <= previous, "hits not ordered by score");
        previous = hit.score;
    }
    expected.iter().filter(|row| seen.contains(row)).count()
}

// RSS sampling is separate from the sequential accuracy/latency measurements.
// The delta is a process-level proxy: stacks, allocator caches and other
// mappings are included; short-lived search allocations may escape sampling.
fn concurrent_search(
    case: &Workload,
    store: &MemoryStore,
    queries: &[Vec<f32>],
    filtered: bool,
) -> serde_json::Value {
    let before = common::rss_bytes();
    let gate = Barrier::new(case.threads + 1);
    let finished = AtomicUsize::new(0);
    struct WorkerDone<'a>(&'a AtomicUsize);
    impl Drop for WorkerDone<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Release);
        }
    }
    let expected = if filtered {
        (case.size * case.filter_pct / 100).min(case.k)
    } else {
        case.k
    };
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..case.threads)
            .map(|worker| {
                let gate = &gate;
                let finished = &finished;
                scope.spawn(move || {
                    let _done = WorkerDone(finished);
                    gate.wait();
                    let mut histogram = hdrhistogram::Histogram::<u64>::new(3).unwrap();
                    let start = Instant::now();
                    let mut next = worker;
                    while start.elapsed() < Duration::from_secs(2) {
                        let query = &queries[next % queries.len()];
                        let begin = Instant::now();
                        let hits = recall(store, query, case.k, filtered);
                        histogram
                            .record((begin.elapsed().as_nanos() as u64).max(1))
                            .unwrap();
                        assert_eq!(hits.len(), expected);
                        assert!(!filtered || hits.iter().all(|hit| selected(&hit.memory)));
                        next += case.threads;
                    }
                    (histogram, start.elapsed())
                })
            })
            .collect();
        gate.wait();
        let mut peak = before;
        let mut samples = 0;
        while finished.load(Ordering::Acquire) != case.threads {
            let rss = common::rss_bytes();
            if rss > 0 {
                samples += 1;
                peak = peak.max(rss);
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        let mut hist = hdrhistogram::Histogram::<u64>::new(3).unwrap();
        let mut elapsed = Duration::ZERO;
        for worker in workers {
            let (worker_hist, wall) = worker.join().unwrap();
            hist.add(worker_hist).unwrap();
            elapsed = elapsed.max(wall);
        }
        json!({"filtered": filtered, "threads": case.threads, "operations": hist.len(),
            "ops_per_s": hist.len() as f64 / elapsed.as_secs_f64(),
            "p50_ns": hist.value_at_quantile(0.50), "p95_ns": hist.value_at_quantile(0.95),
            "p99_ns": hist.value_at_quantile(0.99), "rss_samples": samples,
            "rss_before_bytes": before, "rss_sampled_peak_bytes": peak,
            "rss_sampled_delta_bytes": (before != 0 && samples > 0).then(|| peak - before)})
    })
}

// Single-case mode for the accuracy matrix. A separate process per parameter
// case keeps peak RSS comparable; the warm query timers exclude validation.
fn accuracy() {
    assert!(
        !cfg!(feature = "test-hooks"),
        "accuracy must use the production manifest"
    );
    let case = Workload::from_env();
    let read = |name, default| match std::env::var(name) {
        Ok(value) => value.parse::<usize>().expect("invalid HNSW parameter"),
        Err(std::env::VarError::NotPresent) => default,
        Err(err) => panic!("{err}"),
    };
    let defaults = HnswParams::default();
    let params = HnswParams {
        m: read("LIVEN_HNSW_M", defaults.m),
        ef_construction: read("LIVEN_HNSW_EF_CONSTRUCTION", defaults.ef_construction),
        ef_search: read("LIVEN_HNSW_EF_SEARCH", defaults.ef_search),
    };
    assert!((2..=64).contains(&params.m));
    assert!((2 * params.m..=case.size).contains(&params.ef_construction));
    assert!((case.k..=case.size).contains(&params.ef_search));

    // Hand-check the oracle metric before comparing the production traversal.
    for (b, expected) in [([1, 0], 0.0), ([0, 1], 1.0), ([-1, 0], 2.0), ([0, 0], 1.0)] {
        assert_eq!(cosine_distance(&[1, 0], 1.0, &b, norm(&b)), expected);
    }
    let dir = case.fixture();
    let db = case.open(dir.path());
    let before = db.index_usage().used_bytes;
    let rss = common::rss_bytes();
    let cpu = common::cpu_time_ns();
    let start = Instant::now();
    let store = db.memory(&[]).with_index_params(params);
    store.rebuild_index().expect("construct HNSW graph");
    let build = common::sample_resources(cpu, start, rss);
    let index_bytes = db.index_usage().used_bytes.checked_sub(before).unwrap();
    assert!(index_bytes > 0);
    let queries = queries(&case);
    let concurrent =
        [false, true].map(|filtered| concurrent_search(&case, &store, &queries, filtered));
    let corpus = read_corpus(&case, &db);
    let truth = exact_neighbors(&case, &corpus, &queries);
    let modes: Vec<_> = [false, true]
        .into_iter()
        .map(|filtered| {
            // Sample scores, misses and individual latencies for reproducible aggregation.
            let mut ns = Vec::with_capacity(queries.len());
            let mut overlap = Vec::with_capacity(queries.len());
            let mut total = 0;
            for (query, answers) in queries.iter().zip(&truth) {
                let expected = &answers[usize::from(filtered)];
                let start = Instant::now();
                let hits = recall(&store, query, case.k, filtered);
                ns.push(start.elapsed().as_nanos() as u64);
                let matched = verify_hits(&hits, query, expected, &corpus, filtered);
                if params.ef_search == case.size {
                    assert_eq!(
                        matched,
                        expected.len(),
                        "full-width traversal disagrees with exhaustive search"
                    );
                }
                overlap.push(matched);
                total += expected.len();
            }
            let matched = overlap.iter().sum::<usize>();
            json!({"filtered": filtered, "matched": matched, "total": total,
            "recall": (total != 0).then(|| matched as f64 / total as f64),
            "latency": common::lat_from_values(&ns), "query_ns": ns, "query_matches": overlap,
            "timed_ops_per_s": ns.len() as f64 * 1e9 / ns.iter().sum::<u64>() as f64})
        })
        .collect();
    // Observe predicate-visible candidates without instrumenting timed queries.
    // Repeated IDs show that a candidate was rechecked in a wider round;
    // this is not a count of graph traversal visits or distances computed.
    let filter_checks: Vec<_> = queries.iter().map(|query| {
        let mut checked = 0;
        let mut seen = HashSet::new();
        let hits = store.recall_filtered(query, case.k, |record| {
            checked += 1;
            seen.insert(record.id.clone());
            selected(record)
        }).expect("filtered candidate observation");
        assert!(hits.iter().all(|hit| selected(&hit.memory)));
        json!({"predicate_calls": checked, "unique_ids": seen.len(), "rechecks": checked - seen.len()})
    }).collect();
    println!(
        "{}",
        json!({"records": case.size, "dimensions": case.dim, "k": case.k,
        "filter_pct": case.filter_pct, "seed": case.seed, "queries_per_mode": queries.len(),
        "m": params.m, "ef_construction": params.ef_construction, "ef_search": params.ef_search,
        "build": build, "index_estimated_bytes": index_bytes, "disk_bytes": common::dir_bytes(dir.path()),
        "peak_process_rss_bytes": common::peak_rss_bytes(), "test_hooks": cfg!(feature = "test-hooks"),
        "modes": modes, "concurrent_search": concurrent, "filtered_candidate_checks": filter_checks})
    );
}

fn report_accuracy(
    case: &Workload,
    store: &MemoryStore,
    queries: &[Vec<f32>],
    truth: &[[Vec<usize>; 2]],
    filtered: bool,
) {
    let (mut matched, mut total) = (0, 0);
    for (query, answers) in queries.iter().zip(truth) {
        let expected = &answers[usize::from(filtered)];
        let hits = recall(store, query, case.k, filtered);
        assert!(hits.len() <= expected.len());
        assert!(!filtered || hits.iter().all(|hit| selected(&hit.memory)));
        matched += expected
            .iter()
            .filter(|&&row| hits.iter().any(|hit| hit.memory.id == id(row)))
            .count();
        total += expected.len();
    }
    let mode = if filtered { "filtered" } else { "unfiltered" };
    if total == 0 {
        eprintln!("{mode} recall@{}: n/a (no eligible neighbors)", case.k);
    } else {
        eprintln!(
            "{mode} recall@{}: {:.4} ({matched}/{total} across {} queries)",
            case.k,
            matched as f64 / total as f64,
            queries.len()
        );
    }
}

fn rss_kib() -> Option<i64> {
    if cfg!(target_os = "linux") {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        return status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))?
            .split_whitespace()
            .next()?
            .parse()
            .ok();
    }
    if cfg!(target_os = "macos") {
        let result = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()?;
        return String::from_utf8_lossy(&result.stdout).trim().parse().ok();
    }
    None
}

fn report_memory(before: u64, after: u64, rss_before: Option<i64>, rss_after: Option<i64>) {
    let charged = after
        .checked_sub(before)
        .expect("index charge decreased during reconstruction");
    assert!(
        charged > 0,
        "opening the database must leave the HNSW graph uninitialized"
    );
    eprintln!("index charge before={before} B, after={after} B, HNSW estimated delta={charged} B");
    if let (Some(before), Some(after)) = (rss_before, rss_after) {
        eprintln!(
            "process RSS before={before} KiB, after={after} KiB, delta={} KiB (not HNSW-only)",
            after - before
        );
    } else {
        eprintln!("process RSS unavailable on this platform");
    }
}

fn bench_warm(
    group: &mut BenchmarkGroup<'_, WallTime>,
    case: &Workload,
    fixture: &impl Fn() -> Liven,
    queries: &[Vec<f32>],
) {
    let state = OnceCell::new();
    for (name, filtered) in [("warm_recall", false), ("filtered_recall", true)] {
        let reported = OnceCell::new();
        let mut next = 0;
        group.bench_function(BenchmarkId::new(name, case.label()), |b| {
            let (store, truth) = state.get_or_init(|| {
                let db = fixture();
                let before = db.index_usage().used_bytes;
                let rss_before = rss_kib();
                let store = warm(&db);
                report_memory(before, db.index_usage().used_bytes, rss_before, rss_kib());
                let truth = exact_neighbors(case, &read_corpus(case, &db), queries);
                (store, truth)
            });
            reported.get_or_init(|| report_accuracy(case, store, queries, truth, filtered));
            b.iter(|| {
                let query = &queries[next % queries.len()];
                next += 1;
                black_box(recall(store, query, case.k, filtered));
            });
        });
    }
}

fn insert_sample(case: &Workload, mut remaining: u64) -> Duration {
    let mut rng = StdRng::seed_from_u64(case.seed);
    let mut elapsed = Duration::ZERO;
    while remaining > 0 {
        let dir = tempfile::tempdir().expect("create insertion benchmark directory");
        let db = case.open(dir.path());
        let store = warm(&db);
        let count = remaining.min(INSERT_BATCH);
        let inputs: Vec<_> = (0..count)
            .map(|row| {
                NewMemory::new("benchmark memory", case.vector(&mut rng))
                    .id(id(row as usize))
                    .metadata(json!({"selected": case.selected(row as usize)}))
            })
            .collect();
        let start = Instant::now();
        for memory in inputs {
            black_box(store.remember(memory).expect("insert memory"));
        }
        elapsed += start.elapsed();
        remaining -= count;
    }
    elapsed
}

fn mixed_sample(
    case: &Workload,
    store: &MemoryStore,
    queries: &[Vec<f32>],
    iterations: u64,
    measure_writes: bool,
) -> Duration {
    let start_gate = Barrier::new(case.threads + 1);
    let stop = AtomicBool::new(false);
    let writer_input = NewMemory::new(
        "benchmark memory",
        case.vector(&mut StdRng::seed_from_u64(case.seed)),
    )
    .id(id(0))
    .metadata(json!({"selected": case.selected(0)}));
    std::thread::scope(|scope| {
        let mut measured_workers = Vec::new();
        for worker in 0..case.threads {
            let (start_gate, stop, writer_input) = (&start_gate, &stop, &writer_input);
            let measured = (worker == 0) == measure_writes;
            let thread = scope.spawn(move || {
                let mut next = worker;
                let mut operation = || {
                    if worker == 0 {
                        black_box(
                            store
                                .remember(writer_input.clone())
                                .expect("concurrent memory write"),
                        );
                    } else {
                        black_box(recall(store, &queries[next % queries.len()], case.k, false));
                        next += 1;
                    }
                };
                start_gate.wait();
                if measured {
                    for _ in 0..iterations {
                        operation();
                    }
                } else {
                    loop {
                        operation();
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                }
            });
            if measured {
                measured_workers.push(thread);
            }
        }
        let start = Instant::now();
        start_gate.wait();
        let mut failed = false;
        for worker in measured_workers {
            failed |= worker.join().is_err();
        }
        let elapsed = start.elapsed();
        stop.store(true, Ordering::Relaxed);
        assert!(!failed, "mixed benchmark worker failed");
        elapsed
    })
}

fn hnsw_bench(c: &mut Criterion) {
    let case = Workload::from_env();
    let queries = queries(&case);
    let dir = OnceCell::new();
    let fixture = || case.open(dir.get_or_init(|| case.fixture()).path());
    let mut group = c.benchmark_group("hnsw");
    group.sample_size(10);
    group.throughput(Throughput::Elements(1));
    bench_warm(&mut group, &case, &fixture, &queries);
    group.sampling_mode(SamplingMode::Flat);
    let mut next = 0;
    group.bench_function(BenchmarkId::new("cold_recall", case.label()), |b| {
        b.iter_batched_ref(
            || fixture().memory(&[]),
            |store| {
                black_box(recall(store, &queries[next % queries.len()], case.k, false));
                next += 1;
            },
            BatchSize::PerIteration,
        );
    });
    group.throughput(Throughput::Elements(case.size as u64));
    group.bench_function(BenchmarkId::new("reconstruct", case.label()), |b| {
        b.iter_batched_ref(
            || fixture().memory(&[]),
            |store| store.rebuild_index().expect("reconstruct HNSW from disk"),
            BatchSize::PerIteration,
        );
    });
    group.sampling_mode(SamplingMode::Auto);
    group.throughput(Throughput::Elements(1));
    group.bench_function(BenchmarkId::new("insert", case.label()), |b| {
        b.iter_custom(|iterations| insert_sample(&case, iterations));
    });

    // Insertion into an already-warmed full-size graph. The reconstruction is
    // in setup (excluded); the timed operation is one durable remember() into
    // the full graph. Skip 1M to avoid 10 multi-second reconstructions.
    if case.size <= 100_000 {
        let next_id = AtomicU64::new(case.size as u64);
        group.sampling_mode(SamplingMode::Flat);
        group.sample_size(10);
        group.throughput(Throughput::Elements(1));
        group.bench_function(BenchmarkId::new("insert_full_graph", case.label()), |b| {
            b.iter_batched(
                || {
                    let db = case.open(dir.get_or_init(|| case.fixture()).path());
                    let store = warm(&db);
                    (store, db)
                },
                |(store, _db)| {
                    let row = next_id.fetch_add(1, Ordering::Relaxed) as usize;
                    let memory = NewMemory::new(
                        "benchmark memory",
                        case.vector(&mut StdRng::seed_from_u64(case.seed ^ row as u64)),
                    )
                    .id(id(row))
                    .metadata(json!({"selected": case.selected(row)}));
                    black_box(store.remember(memory).expect("insert into full graph"));
                },
                BatchSize::PerIteration,
            );
        });
        group.sampling_mode(SamplingMode::Auto);
    }
    group.sample_size(10);
    for (name, measure_writes) in [("mixed_recall", false), ("mixed_write", true)] {
        // An independent working directory per case keeps the restart fixture immutable.
        let working = OnceCell::new();
        group.throughput(Throughput::Elements(if measure_writes {
            1
        } else {
            (case.threads - 1) as u64
        }));
        group.bench_function(BenchmarkId::new(name, case.label()), |b| {
            let (store, _) = working.get_or_init(|| {
                let workdir = case.fixture();
                let store = warm(&case.open(workdir.path()));
                (store, workdir)
            });
            b.iter_custom(|iterations| {
                mixed_sample(&case, store, &queries, iterations, measure_writes)
            });
        });
    }
    group.finish();
}

criterion_group!(benches, hnsw_bench);
fn main() {
    if std::env::args().any(|arg| arg == "--accuracy") {
        accuracy();
    } else {
        benches();
        Criterion::default().configure_from_args().final_summary();
    }
}
