//! Embedded HNSW baseline. See `benches/README.md` for reproducible commands.

use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group,
    criterion_main, measurement::WallTime,
};
use liven::embed::{Liven, LivenConfig};
use liven::memory::{
    DEFAULT_MEMORY_STREAM, MemoryRecord, MemoryStore, NewMemory, Recalled, quantize,
};
use liven::types::DataValue;
use ordered_float::OrderedFloat;
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::json;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BinaryHeap};
use std::hint::black_box;
use std::path::Path;
use std::sync::{
    Barrier,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const QUERY_COUNT: usize = 8;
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
        let mut config = LivenConfig {
            // Budget only, not preallocated. Leave headroom for graph construction.
            max_index_ram_mb: (self.size * (self.dim + 4096)).div_ceil(1 << 20).max(64),
            max_segment_mb: 128,
            snapshot_interval_secs: 0,
            ..LivenConfig::default()
        };
        config.integrity.enabled = false;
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

// Return exact unfiltered and filtered top-k for each query, using the same
// quantized cosine distance as HNSW. Keep only top-k, even for 1M rows.
fn exact_neighbors(case: &Workload, queries: &[Vec<f32>]) -> Vec<[Vec<String>; 2]> {
    fn norm(vector: &[i8]) -> f32 {
        (vector
            .iter()
            .map(|&v| i64::from(v) * i64::from(v))
            .sum::<i64>() as f32)
            .sqrt()
    }
    let queries: Vec<_> = queries
        .iter()
        .map(|q| {
            let q = quantize(q);
            let n = norm(&q);
            (q, n)
        })
        .collect();
    let mut nearest = vec![[BinaryHeap::new(), BinaryHeap::new()]; queries.len()];
    let mut rng = StdRng::seed_from_u64(case.seed);
    for row in 0..case.size {
        let vector = quantize(&case.vector(&mut rng));
        let n = norm(&vector);
        for ((q, qn), heaps) in queries.iter().zip(&mut nearest) {
            let dot: i64 = vector
                .iter()
                .zip(q)
                .map(|(&v, &q)| i64::from(v) * i64::from(q))
                .sum();
            let distance = if n == 0.0 || *qn == 0.0 {
                1.0
            } else {
                1.0 - dot as f32 / (n * qn)
            };
            let candidate = (OrderedFloat(distance), row);
            for heap in heaps
                .iter_mut()
                .take(if case.selected(row) { 2 } else { 1 })
            {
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
        .map(|heaps| heaps.map(|heap| heap.into_iter().map(|(_, row)| id(row)).collect()))
        .collect()
}

fn report_accuracy(
    case: &Workload,
    store: &MemoryStore,
    queries: &[Vec<f32>],
    truth: &[[Vec<String>; 2]],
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
            .filter(|id| hits.iter().any(|hit| &hit.memory.id == *id))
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
    let store = OnceCell::new();
    let truth = OnceCell::new();
    for (name, filtered) in [("warm_recall", false), ("filtered_recall", true)] {
        let reported = OnceCell::new();
        let mut next = 0;
        group.bench_function(BenchmarkId::new(name, case.label()), |b| {
            let store = store.get_or_init(|| {
                let db = fixture();
                let before = db.index_usage().used_bytes;
                let rss_before = rss_kib();
                let store = warm(&db);
                report_memory(before, db.index_usage().used_bytes, rss_before, rss_kib());
                store
            });
            reported.get_or_init(|| {
                report_accuracy(
                    case,
                    store,
                    queries,
                    truth.get_or_init(|| exact_neighbors(case, queries)),
                    filtered,
                )
            });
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
    let mut rng = StdRng::seed_from_u64(case.seed ^ 0xd1b5_4a32_d192_ed03);
    let queries: Vec<_> = (0..QUERY_COUNT).map(|_| case.vector(&mut rng)).collect();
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
criterion_main!(benches);
