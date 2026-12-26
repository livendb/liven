// Engine benchmarks.
//
// Warm point-lookup layers:
//   * storage engine: `point_lookup/existing_key` (direct `StorageEngine::get`)
//   * executor (typed): `point_lookup/executor_typed` (prebuilt `Query`)
//   * executor (parse + run): `point_lookup/executor_parse`
//   * embedded API: `point_lookup/embedded_liven` (`Liven::get`)
//   * codec: `codec/encode_query`
//   * native TCP: `cargo bench --features full --bench load_bench -- \
//     --mode tcp --auth-key --records 50000 --reads 100000 \
//     --threads 4 --clients 4`
//
// Filter with, for example: `cargo bench --features full --bench engine_bench -- point_lookup`

use criterion::{
    BatchSize, BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main,
};

use liven::embed::{Liven, LivenConfig};
use liven::executor::execute_query;
use liven::parser::{parse_pipeline, parse_query};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{AggregateStrategy, DataValue, FilterExpr, Op, PipelineStage, Query};
use std::sync::Arc;
use std::time::Duration;

// ── Helpers ───────────────────────────────────────────────────────────────────

fn make_engine(suffix: &str, segment_mb: u64) -> (StorageEngine, tempfile::TempDir) {
    make_engine_bytes(suffix, segment_mb * 1024 * 1024)
}

fn make_engine_bytes(suffix: &str, segment_bytes: u64) -> (StorageEngine, tempfile::TempDir) {
    let dir = tempfile::Builder::new()
        .prefix(&format!("liven_bench_{}_", suffix))
        .tempdir()
        .expect("tempdir");
    // The legacy StorageEngine::new default of a 16 MiB primary-index budget
    // made long append benchmarks start failing once the key count grew past
    // the budget; errors were previously swallowed by `let _ =`. Use an
    // explicit budget and fail loudly on any write error.
    let engine = StorageOptions::new(dir.path())
        .segment_size(segment_bytes)
        .max_index_ram_bytes(2 * 1024 * 1024 * 1024)
        .max_fds(256)
        .max_streams_per_namespace(64)
        .snapshot_interval_secs(0)
        .open()
        .expect("StorageOptions::open");
    (engine, dir)
}

/// Populate via batched acknowledgements. Setup is untimed; this keeps the
/// Criterion run focused on the measured operation instead of spending most of
/// its wall time fsyncing fixture rows one by one.
fn populate_batch(engine: &StorageEngine, stream: &str, count: usize) {
    const BATCH: usize = 1_000;
    let mut start = 0;
    while start < count {
        let end = (start + BATCH).min(count);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                (
                    stream.to_string(),
                    format!("key_{:08}", i),
                    DataValue::String(format!(r#"{{"index":{},"msg":"log {}" }}"#, i, i)),
                )
            })
            .collect();
        let expected = batch.len();
        let written = engine.append_batch(batch).expect("populate batch");
        assert_eq!(written.len(), expected, "short populate batch");
        start = end;
    }
}

fn populate_query_fixture(engine: &StorageEngine, stream: &str, count: usize) {
    const BATCH: usize = 1_000;
    let mut start = 0;
    while start < count {
        let end = (start + BATCH).min(count);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                let status = if i % 10 == 0 { "error" } else { "ok" };
                (
                    stream.to_string(),
                    format!("key_{:08}", i),
                    DataValue::String(format!(
                        r#"{{"index":{},"status":"{}","value":{}}}"#,
                        i, status, i
                    )),
                )
            })
            .collect();
        let expected = batch.len();
        assert_eq!(
            engine.append_batch(batch).expect("query fixture").len(),
            expected
        );
        start = end;
    }
}

// Tuned criterion config for laptop — fewer samples, shorter measurement time
fn fast_config() -> Criterion {
    Criterion::default()
        .sample_size(20) // default is 100 — 5x faster
        .measurement_time(Duration::from_secs(3)) // default is 5s
        .warm_up_time(Duration::from_secs(1)) // default is 3s
}

// ── Parser ────────────────────────────────────────────────────────────────────

fn bench_parser(c: &mut Criterion) {
    let mut group = c.benchmark_group("parser");
    // Parser benchmarks are pure CPU — default sample size is fine
    // but keep them grouped so they finish together

    let simple = r#"from("logs") | filter(status == "error") | limit(10)"#;
    let complex = r#"from("telemetry") | filter(voltage > 12.5) | window(5000, average) | enrich("customers", "customer_id") | export(csv)"#;
    // Previously the Result was discarded, so an invalid fixture would have
    // benchmarked only the parser's error path. Fail before timing instead.
    assert!(
        parse_pipeline(simple).is_ok(),
        "simple parser fixture is invalid"
    );
    assert!(
        parse_pipeline(complex).is_ok(),
        "complex parser fixture is invalid"
    );

    group.bench_function("simple", |b| {
        b.iter(|| {
            let _ = black_box(parse_pipeline(black_box(simple)).expect("parse simple"));
        })
    });

    group.bench_function("complex", |b| {
        b.iter(|| {
            let _ = black_box(parse_pipeline(black_box(complex)).expect("parse complex"));
        })
    });

    group.finish();
}

// ── Write Path ────────────────────────────────────────────────────────────────

fn bench_append(c: &mut Criterion) {
    let mut group = c.benchmark_group("append");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(5));

    // Single record append
    {
        let (engine, _dir) = make_engine("append_single", 50);
        let mut idx = 0u64;
        group.throughput(Throughput::Elements(1));
        group.bench_function("single_record", |b| {
            b.iter(|| {
                let key = format!("k_{}", idx);
                idx += 1;
                let _ = black_box(
                    engine
                        .append(
                            "events",
                            &key,
                            DataValue::String(r#"{"type":"click"}"#.to_string()),
                            false,
                        )
                        .expect("single append"),
                );
            })
        });
    }

    // Batch append — reduced sizes for laptop
    for batch_size in [10usize, 100, 500] {
        let (engine, _dir) = make_engine(&format!("append_batch_{}", batch_size), 50);
        let mut counter = 0usize;

        group.throughput(Throughput::Elements(batch_size as u64));
        group.bench_with_input(
            BenchmarkId::new("batch", batch_size),
            &batch_size,
            |b, &size| {
                b.iter(|| {
                    let batch: Vec<(String, String, DataValue)> = (0..size)
                        .map(|i| {
                            (
                                "events".to_string(),
                                format!("bk_{}_{}", counter + i, i),
                                DataValue::String(format!(r#"{{"i":{}}}"#, i)),
                            )
                        })
                        .collect();
                    counter += size;
                    let written = black_box(engine.append_batch(batch).expect("append batch"));
                    assert_eq!(written.len(), size, "short append batch acknowledgement");
                })
            },
        );
    }

    group.finish();
}

fn bench_upsert(c: &mut Criterion) {
    let mut group = c.benchmark_group("upsert");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(3))
        .throughput(Throughput::Elements(1));

    // Upsert on new key
    {
        let (engine, _dir) = make_engine("upsert_new", 50);
        let mut idx = 0u64;
        group.bench_function("new_key", |b| {
            b.iter(|| {
                let key = format!("k_{}", idx);
                idx += 1;
                let _ = black_box(
                    engine
                        .append(
                            "events",
                            &key,
                            DataValue::String(r#"{"v":1}"#.to_string()),
                            false,
                        )
                        .expect("upsert append"),
                );
            })
        });
    }

    // Upsert on existing key — one active replacement frame supersedes the old
    // record in the index (no tombstone is written).
    {
        let (engine, _dir) = make_engine("upsert_existing", 50);
        engine
            .append(
                "events",
                "fixed_key",
                DataValue::String(r#"{"v":0}"#.to_string()),
                false,
            )
            .unwrap();

        let mut version = 1u64;
        group.bench_function("existing_key", |b| {
            b.iter(|| {
                let _ = black_box(
                    engine
                        .replace(
                            "events",
                            "fixed_key",
                            DataValue::String(format!(r#"{{"v":{}}}"#, version)),
                        )
                        .expect("replace"),
                );
                version += 1;
            })
        });
    }

    group.finish();
}

// ── Read Path ─────────────────────────────────────────────────────────────────

fn bench_point_lookup(c: &mut Criterion) {
    let mut group = c.benchmark_group("point_lookup");
    group
        .sample_size(50) // reads are fast, more samples give better stats
        .measurement_time(Duration::from_secs(3))
        .throughput(Throughput::Elements(1));

    // Reduced dataset sizes — 100K takes too long to populate repeatedly
    for key_count in [1_000usize, 10_000] {
        let (engine, _dir) = make_engine(&format!("lookup_{}", key_count), 200);
        populate_batch(&engine, "logs", key_count);

        let mid_key = format!("key_{:08}", key_count / 2);

        group.bench_with_input(
            BenchmarkId::new("existing_key", key_count),
            &key_count,
            |b, _| {
                b.iter(|| {
                    let got = black_box(engine.get("logs", black_box(&mid_key)).expect("get"));
                    assert!(got.is_some(), "existing point lookup missed");
                })
            },
        );

        group.bench_with_input(
            BenchmarkId::new("missing_key", key_count),
            &key_count,
            |b, _| {
                b.iter(|| {
                    let got = black_box(
                        engine
                            .get("logs", black_box("key_not_exists"))
                            .expect("get missing"),
                    );
                    assert!(got.is_none(), "missing point lookup unexpectedly hit");
                })
            },
        );

        // Query executor, bypassing string parsing with a prebuilt typed query.
        let typed_query = Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: "logs".to_string(),
            },
            PipelineStage::Get {
                key: mid_key.clone(),
            },
        ]);
        group.bench_with_input(
            BenchmarkId::new("executor_typed", key_count),
            &key_count,
            |b, _| {
                b.iter(|| {
                    let out = execute_query(&engine, black_box(&typed_query)).expect("typed query");
                    assert_eq!(out.len(), 1, "typed point lookup returned wrong count");
                })
            },
        );

        // Full query executor path: parse plus execute.
        let query_str = format!(r#"from("logs") | get("{mid_key}")"#);
        group.bench_with_input(
            BenchmarkId::new("executor_parse", key_count),
            &key_count,
            |b, _| {
                b.iter(|| {
                    let query = parse_query(black_box(&query_str)).expect("parse");
                    let out = execute_query(&engine, &query).expect("parse+execute query");
                    assert_eq!(
                        out.len(),
                        1,
                        "parse+execute point lookup returned wrong count"
                    );
                })
            },
        );

        // Public embedded API (`Liven::get` builds and executes the query).
        let embedded_dir = tempfile::Builder::new()
            .prefix(&format!("liven_bench_embedded_{}_", key_count))
            .tempdir()
            .expect("tempdir");
        let embedded = Liven::open_with_config(
            embedded_dir.path(),
            LivenConfig {
                max_index_ram_mb: 1024,
                max_segment_mb: 200,
                snapshot_interval_secs: 0,
                ..Default::default()
            },
        )
        .expect("Liven::open_with_config");
        populate_batch(&embedded.engine(), "logs", key_count);
        group.bench_with_input(
            BenchmarkId::new("embedded_liven", key_count),
            &key_count,
            |b, _| {
                b.iter(|| {
                    let out = black_box(
                        embedded
                            .get("logs", black_box(mid_key.as_str()))
                            .expect("embedded get"),
                    );
                    assert_eq!(out.len(), 1, "embedded point lookup returned wrong count");
                })
            },
        );
    }

    group.finish();
}

fn bench_scan(c: &mut Criterion) {
    let mut group = c.benchmark_group("scan");
    group
        .sample_size(10) // scans are slow — minimum samples
        .measurement_time(Duration::from_secs(5));

    // Reduced dataset — 50K was too slow, 10K is representative
    for record_count in [1_000usize, 5_000, 10_000] {
        let (engine, _dir) = make_engine(&format!("scan_{}", record_count), 200);
        populate_batch(&engine, "logs", record_count);

        // Throughput is labelled with the number of records actually processed
        // by each benchmark: a full scan processes record_count, the limited
        // scan returns/processes at most 100, and pipeline limit(50) at most 50.
        group.throughput(Throughput::Elements(record_count as u64));
        group.bench_with_input(
            BenchmarkId::new("full_scan", record_count),
            &record_count,
            |b, _| {
                b.iter(|| {
                    let out = black_box(engine.scan_historical().expect("scan_historical"));
                    assert_eq!(out.len(), record_count, "full scan record count");
                })
            },
        );

        group.throughput(Throughput::Elements(100));
        group.bench_with_input(
            BenchmarkId::new("scan_limited_100", record_count),
            &record_count,
            |b, _| {
                b.iter(|| {
                    let out = black_box(
                        engine
                            .scan_historical_limited(100)
                            .expect("scan_historical_limited"),
                    );
                    assert_eq!(out.len(), record_count.min(100), "limited scan count");
                })
            },
        );

        let query = Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: "logs".to_string(),
            },
            PipelineStage::Limit { count: 50 },
        ]);
        group.throughput(Throughput::Elements(50));
        group.bench_with_input(
            BenchmarkId::new("pipeline_limit_50", record_count),
            &record_count,
            |b, _| {
                b.iter(|| {
                    let out = execute_query(&engine, &query).expect("limit query");
                    assert_eq!(out.len(), record_count.min(50), "limited pipeline count");
                })
            },
        );
    }

    group.finish();
}

fn bench_time_range(c: &mut Criterion) {
    let mut group = c.benchmark_group("time_range");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(3));

    // The old benchmark populated a JSON `ts` field with a 2023 timestamp and
    // queried that range against the engine's record.timestamp (assigned at
    // write time), so every query returned zero rows. Spread fixture writes
    // over a short wall-clock window and query the real timestamps instead.
    let (engine, _dir) = make_engine("time_range", 200);
    for batch in 0..20usize {
        let rows: Vec<(String, String, DataValue)> = (0..500)
            .map(|j| {
                let i = batch * 500 + j;
                (
                    "events".to_string(),
                    format!("key_{:08}", i),
                    DataValue::String(format!(r#"{{"ts":{}}}"#, 1_700_000_000_000i64 + i as i64)),
                )
            })
            .collect();
        assert_eq!(engine.append_batch(rows).expect("time fixture").len(), 500);
        std::thread::sleep(Duration::from_millis(5));
    }

    let records = engine
        .scan_live_stream("events", usize::MAX)
        .expect("collect fixture timestamps");
    assert_eq!(records.len(), 10_000, "time fixture row count");
    let mut stamps: Vec<i64> = records.iter().map(|r| r.timestamp).collect();
    stamps.sort_unstable();
    let min_ts = stamps[0];
    let max_ts = *stamps.last().unwrap();
    let ranges = [
        ("full", min_ts, max_ts),
        ("last_half", stamps[stamps.len() / 2], max_ts),
        ("last_10pct", stamps[stamps.len() * 9 / 10], max_ts),
    ];

    for (label, start, end) in ranges {
        let actual = engine
            .scan_by_time_range("events", start, end)
            .expect("time range check")
            .len();
        assert!(actual > 0, "time range {label} returned no rows");
        group.throughput(Throughput::Elements(actual as u64));
        group.bench_with_input(
            BenchmarkId::new("timestamp_index", format!("{label}_{actual}")),
            &(),
            |b, _| {
                b.iter(|| {
                    let out = black_box(
                        engine
                            .scan_by_time_range("events", start, end)
                            .expect("time range scan"),
                    );
                    assert_eq!(out.len(), actual, "time range result count");
                })
            },
        );
    }

    // Executor fast path for a timestamp range filter (pushdown to the index).
    let start = stamps[stamps.len() / 2];
    let query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "events".to_string(),
        },
        PipelineStage::Filter {
            expr: FilterExpr::And {
                left: Box::new(FilterExpr::Simple {
                    field: "timestamp".to_string(),
                    operator: Op::GtEq,
                    value: DataValue::Int(start),
                }),
                right: Box::new(FilterExpr::Simple {
                    field: "timestamp".to_string(),
                    operator: Op::LtEq,
                    value: DataValue::Int(max_ts),
                }),
            },
        },
    ]);
    let expected = execute_query(&engine, &query)
        .expect("executor time range")
        .len();
    group.throughput(Throughput::Elements(expected as u64));
    group.bench_with_input(
        BenchmarkId::new("executor_timestamp_filter", expected),
        &(),
        |b, _| {
            b.iter(|| {
                let out = execute_query(&engine, &query).expect("executor time range");
                assert_eq!(out.len(), expected, "executor time range count");
            })
        },
    );

    group.finish();
}

// ── Concurrent Reads ──────────────────────────────────────────────────────────

fn bench_concurrent_reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent");
    group
        .sample_size(10)
        .measurement_time(Duration::from_secs(5));

    let (engine, _dir) = make_engine("concurrent", 200);
    populate_batch(&engine, "logs", 10_000);
    let engine = Arc::new(engine);
    let keys: Vec<String> = (0..10_000).map(|i| format!("key_{:08}", i)).collect();
    let keys = Arc::new(keys);
    const OPS_PER_THREAD: usize = 2_000;

    for thread_count in [1usize, 2, 4, 8] {
        // Spawn threads in setup (excluded) and time only the read phase.
        // The previous version spawned a thread per iteration, performed one
        // read per thread, and timed thread creation and joining as if they
        // were read throughput.
        group.throughput(Throughput::Elements((thread_count * OPS_PER_THREAD) as u64));
        group.bench_with_input(
            BenchmarkId::new("read_threads", thread_count),
            &thread_count,
            |b, &n| {
                b.iter_batched(
                    || {
                        let ready = Arc::new(std::sync::Barrier::new(n + 1));
                        let start = Arc::new(std::sync::Barrier::new(n + 1));
                        let handles: Vec<_> = (0..n)
                            .map(|t| {
                                let engine = Arc::clone(&engine);
                                let keys = Arc::clone(&keys);
                                let ready = Arc::clone(&ready);
                                let start = Arc::clone(&start);
                                std::thread::spawn(move || {
                                    ready.wait();
                                    start.wait();
                                    for j in 0..OPS_PER_THREAD {
                                        let idx = (t * 997 + j * 31) % keys.len();
                                        let out =
                                            engine.get("logs", &keys[idx]).expect("concurrent get");
                                        assert!(out.is_some(), "concurrent read missed");
                                    }
                                })
                            })
                            .collect();
                        ready.wait();
                        (handles, start)
                    },
                    |(handles, start)| {
                        start.wait();
                        for h in handles {
                            h.join().expect("reader thread panicked");
                        }
                    },
                    BatchSize::PerIteration,
                )
            },
        );
    }

    group.finish();
}

// ── Concurrent Append (group-commit scaling) ────────────────────────────────

fn bench_concurrent_append(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_append");
    group
        .sample_size(10)
        .measurement_time(Duration::from_secs(5));

    const OPS_PER_WRITER: usize = 64;
    for thread_count in [1usize, 2, 4, 8] {
        group.throughput(Throughput::Elements((thread_count * OPS_PER_WRITER) as u64));
        group.bench_with_input(
            BenchmarkId::new("writers", thread_count),
            &thread_count,
            |b, &n| {
                // Fresh engine and ready-spawned workers are setup (excluded).
                // Timed work is exactly the durable append calls plus join.
                b.iter_batched(
                    || {
                        let (engine, dir) = make_engine("concurrent_append", 50);
                        let engine = Arc::new(engine);
                        let ready = Arc::new(std::sync::Barrier::new(n + 1));
                        let start = Arc::new(std::sync::Barrier::new(n + 1));
                        let handles: Vec<_> = (0..n)
                            .map(|w| {
                                let engine = Arc::clone(&engine);
                                let ready = Arc::clone(&ready);
                                let start = Arc::clone(&start);
                                std::thread::spawn(move || {
                                    ready.wait();
                                    start.wait();
                                    for op in 0..OPS_PER_WRITER {
                                        let key = format!("ck_{w}_{op}");
                                        engine
                                            .append(
                                                "events",
                                                &key,
                                                DataValue::String("{\"v\":1}".to_string()),
                                                false,
                                            )
                                            .expect("concurrent append");
                                    }
                                })
                            })
                            .collect();
                        ready.wait();
                        (handles, start, dir)
                    },
                    |(handles, start, _dir)| {
                        start.wait();
                        for h in handles {
                            h.join().expect("writer thread panicked");
                        }
                    },
                    BatchSize::PerIteration,
                )
            },
        );
    }

    group.finish();
}

// ── Compaction ────────────────────────────────────────────────────────────────

fn segment_ids(dir: &std::path::Path) -> Vec<u64> {
    let mut ids: Vec<u64> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    let path = e.path();
                    if path.extension().and_then(|s| s.to_str()) != Some("liven") {
                        return None;
                    }
                    path.file_stem()?.to_str()?.parse::<u64>().ok()
                })
                .collect()
        })
        .unwrap_or_default();
    ids.sort_unstable();
    ids
}

fn bench_compaction(c: &mut Criterion) {
    let mut group = c.benchmark_group("compaction");
    group
        .sample_size(10)
        .measurement_time(Duration::from_secs(10));

    // The previous fixture used 1 MiB segments for 500/1,000 tiny records, so
    // everything stayed in the active segment and compact() was a no-op. Use
    // 16 KiB segments so multiple inactive segments exist, and replace half
    // the keys to create superseded frames. Scalable compaction is covered by
    // maintenance_bench.
    for record_count in [500usize, 1_000] {
        group.bench_with_input(
            BenchmarkId::new("compact", record_count),
            &record_count,
            |b, &n| {
                b.iter_batched(
                    || {
                        let (engine, dir) = make_engine_bytes("compaction_setup", 16 * 1024);
                        populate_batch(&engine, "logs", n);
                        for i in 0..(n / 2) {
                            engine
                                .replace(
                                    "logs",
                                    &format!("key_{:08}", i),
                                    DataValue::Int(i as i64 + 1),
                                )
                                .expect("compaction replace fixture");
                        }
                        let before = segment_ids(dir.path());
                        assert!(
                            before.len() >= 2,
                            "compaction fixture produced only {} segment(s)",
                            before.len()
                        );
                        (engine, dir, before, n)
                    },
                    |(engine, dir, before, n)| {
                        engine.compact().expect("compact");
                        assert_eq!(
                            engine.live_key_count(),
                            n,
                            "compaction changed live key count"
                        );
                        let after = segment_ids(dir.path());
                        const COMPACTION_ID_BASE: u64 = u64::MAX / 2;
                        assert!(
                            after.iter().any(|id| *id >= COMPACTION_ID_BASE),
                            "compaction produced no compacted output segment"
                        );
                        assert!(
                            after.len() <= before.len(),
                            "compaction increased segment count: {} -> {}",
                            before.len(),
                            after.len()
                        );
                    },
                    BatchSize::PerIteration,
                )
            },
        );
    }

    group.finish();
}

// ── Vector ────────────────────────────────────────────────────────────────────

fn bench_vector(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(3));

    let (engine, _dir) = make_engine("vector", 200);

    // Reduced dimension range — 1536 is slow to clone repeatedly
    for dims in [128usize, 512] {
        let vec_val = DataValue::Vector(vec![127i8; dims]);
        let arr_val = DataValue::Array(vec![DataValue::Int(127); dims]);

        group.throughput(Throughput::Bytes(dims as u64));

        let mut v_idx = 0usize;
        let mut a_idx = 0usize;

        group.bench_with_input(BenchmarkId::new("append_quantized", dims), &dims, |b, _| {
            b.iter(|| {
                let key = format!("v_{}_{}", dims, v_idx);
                v_idx += 1;
                let _ = black_box(
                    engine
                        .append("vecs", &key, vec_val.clone(), false)
                        .expect("append vector"),
                );
            })
        });

        group.bench_with_input(
            BenchmarkId::new("append_msgpack_array", dims),
            &dims,
            |b, _| {
                b.iter(|| {
                    let key = format!("a_{}_{}", dims, a_idx);
                    a_idx += 1;
                    let _ = black_box(
                        engine
                            .append("arrs", &key, arr_val.clone(), false)
                            .expect("append msgpack array"),
                    );
                })
            },
        );
    }

    // Lookup benchmarks use fixed pre-inserted keys
    engine
        .append(
            "vecs",
            "lookup_vec",
            DataValue::Vector(vec![42i8; 512]),
            false,
        )
        .unwrap();
    engine
        .append(
            "arrs",
            "lookup_arr",
            DataValue::Array(vec![DataValue::Int(42); 512]),
            false,
        )
        .unwrap();

    group.throughput(Throughput::Bytes(512));

    group.bench_function("lookup_quantized_512d", |b| {
        b.iter(|| {
            let out = black_box(
                engine
                    .get("vecs", black_box("lookup_vec"))
                    .expect("vector lookup"),
            );
            assert!(out.is_some(), "vector lookup missed");
        })
    });

    group.bench_function("lookup_msgpack_array_512d", |b| {
        b.iter(|| {
            let out = black_box(
                engine
                    .get("arrs", black_box("lookup_arr"))
                    .expect("array lookup"),
            );
            assert!(out.is_some(), "array lookup missed");
        })
    });

    group.finish();
}

// ── Vector search (top-k) ─────────────────────────────────────────────────────

fn bench_vector_search(c: &mut Criterion) {
    let mut group = c.benchmark_group("vector_search");
    group
        .sample_size(10) // one scoped full scan per iteration
        .measurement_time(Duration::from_secs(3));

    for (n, dims) in [
        (1_000usize, 128usize),
        (1_000, 384),
        (10_000, 128),
        (10_000, 384),
    ] {
        let (engine, _dir) = make_engine(&format!("vsearch_{}_{}", n, dims), 200);

        // Populate in a single batch so setup does not fsync per record.
        let batch: Vec<(String, String, DataValue)> = (0..n)
            .map(|i| {
                let v: Vec<i8> = (0..dims)
                    .map(|d| (((i * 31 + d * 17) % 255) as i32 - 128) as i8)
                    .collect();
                (
                    "vecs".to_string(),
                    format!("v_{:08}", i),
                    DataValue::Vector(v),
                )
            })
            .collect();
        engine.append_batch(batch).expect("populate vectors");

        let query: Vec<i8> = (0..dims)
            .map(|d| (((d * 7) % 255) as i32 - 128) as i8)
            .collect();
        let q = Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: "vecs".to_string(),
            },
            PipelineStage::VectorSearch {
                field: "value".to_string(),
                query_vector: query,
                top_k: 10,
            },
        ]);

        // Throughput is over the n vectors scanned by this brute-force path,
        // not the 10 results returned. HNSW recall is benchmarked separately
        // by hnsw_bench and is not comparable to this full scan.
        group.throughput(Throughput::Elements(n as u64));
        let expected = execute_query(&engine, &q).expect("vector search check");
        assert_eq!(expected.len(), 10, "vector search top-k count");
        group.bench_with_input(
            BenchmarkId::new("bruteforce_k10", format!("{}_{}d", n, dims)),
            &(),
            |b, _| {
                b.iter(|| {
                    let out = execute_query(&engine, &q).expect("vector search");
                    assert_eq!(out.len(), 10, "vector search top-k count");
                })
            },
        );
    }

    group.finish();
}

// ── Delete ────────────────────────────────────────────────────────────────────

fn bench_delete(c: &mut Criterion) {
    let mut group = c.benchmark_group("delete");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(3))
        .throughput(Throughput::Elements(1));

    let (engine, _dir) = make_engine("delete", 200);
    populate_batch(&engine, "events", 20_000);
    let keys: Vec<String> = (0..20_000).map(|i| format!("key_{:08}", i)).collect();
    let mut idx = 0usize;
    group.bench_function("tombstone", |b| {
        b.iter(|| {
            let key = &keys[idx % keys.len()];
            idx += 1;
            let _ = black_box(
                engine
                    .append("events", key, DataValue::Null, true)
                    .expect("delete tombstone"),
            );
        })
    });

    group.finish();
}

// ── Query filter and aggregations ────────────────────────────────────────────

fn bench_query_ops(c: &mut Criterion) {
    let mut group = c.benchmark_group("query");
    group
        .sample_size(20)
        .measurement_time(Duration::from_secs(3));

    const ROWS: usize = 10_000;
    let (engine, _dir) = make_engine("query_ops", 200);
    populate_query_fixture(&engine, "logs", ROWS);

    let filter_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "logs".to_string(),
        },
        PipelineStage::Filter {
            expr: FilterExpr::Simple {
                field: "status".to_string(),
                operator: Op::Eq,
                value: DataValue::String("error".to_string()),
            },
        },
    ]);
    let filtered = execute_query(&engine, &filter_query).expect("filter fixture");
    assert_eq!(filtered.len(), ROWS / 10, "filter selectivity");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("filter_scan", |b| {
        b.iter(|| {
            let out = execute_query(&engine, &filter_query).expect("filter scan");
            assert_eq!(out.len(), ROWS / 10, "filter result count");
        })
    });

    let count_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "logs".to_string(),
        },
        PipelineStage::Count,
    ]);
    let counted = execute_query(&engine, &count_query).expect("count fixture");
    assert!(
        matches!(counted.as_slice(), [r] if matches!(&r.value, DataValue::UInt(v) if *v == ROWS as u64)),
        "count aggregation result"
    );
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("aggregate_count", |b| {
        b.iter(|| {
            let out = execute_query(&engine, &count_query).expect("count aggregation");
            assert_eq!(out.len(), 1, "count result shape");
        })
    });

    let group_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "logs".to_string(),
        },
        PipelineStage::Group {
            field: "status".to_string(),
            aggregations: vec!["count()".to_string()],
        },
    ]);
    assert_eq!(
        execute_query(&engine, &group_query)
            .expect("group fixture")
            .len(),
        2,
        "group result count"
    );
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("aggregate_group", |b| {
        b.iter(|| {
            let out = execute_query(&engine, &group_query).expect("group aggregation");
            assert_eq!(out.len(), 2, "group result count");
        })
    });

    let window_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: "logs".to_string(),
        },
        PipelineStage::Window {
            duration_ms: 1_000,
            strategy: AggregateStrategy::Count,
        },
    ]);
    assert!(
        !execute_query(&engine, &window_query)
            .expect("window fixture")
            .is_empty(),
        "window result"
    );
    group.throughput(Throughput::Elements(ROWS as u64));
    group.bench_function("aggregate_window", |b| {
        b.iter(|| {
            let out = execute_query(&engine, &window_query).expect("window aggregation");
            assert!(!out.is_empty(), "window result");
        })
    });

    group.finish();
}

// ── Codec ─────────────────────────────────────────────────────────────────────

fn bench_codec(c: &mut Criterion) {
    use bytes::BytesMut;
    use liven::codec::{LivenCodec, LivenFrame};
    use tokio_util::codec::Encoder;

    let mut group = c.benchmark_group("codec");
    group
        .sample_size(50)
        .measurement_time(Duration::from_secs(3));

    for payload_bytes in [64usize, 1024, 16_384] {
        // Removed 131_072 — large payload clone is slow
        group.throughput(Throughput::Bytes(payload_bytes as u64));

        let frame = LivenFrame::Query("x".repeat(payload_bytes));
        group.bench_with_input(
            BenchmarkId::new("encode_query", payload_bytes),
            &payload_bytes,
            |b, _| {
                // Frame cloning used to run inside the timed loop and dominated
                // large-payload encodes. Clone in setup so only codec encode
                // (including the destination buffer allocation) is timed.
                b.iter_batched(
                    || (frame.clone(), LivenCodec::new(false)),
                    |(frame, mut codec)| {
                        let mut dst = BytesMut::with_capacity(payload_bytes + 16);
                        codec
                            .encode(black_box(frame), &mut dst)
                            .expect("encode query frame");
                        black_box(dst);
                    },
                    BatchSize::SmallInput,
                )
            },
        );
    }

    for dims in [128usize, 512] {
        // Removed 1536 — large vector clone adds clone overhead to measurement
        group.throughput(Throughput::Bytes(dims as u64));
        let frame = LivenFrame::Vector(vec![42i8; dims]);
        group.bench_with_input(BenchmarkId::new("encode_vector", dims), &dims, |b, _| {
            b.iter_batched(
                || (frame.clone(), LivenCodec::new(false)),
                |(frame, mut codec)| {
                    let mut dst = BytesMut::with_capacity(dims + 16);
                    codec
                        .encode(black_box(frame), &mut dst)
                        .expect("encode vector frame");
                    black_box(dst);
                },
                BatchSize::SmallInput,
            )
        });
    }

    group.finish();
}

// ── Groups ────────────────────────────────────────────────────────────────────

criterion_group! {
    name = benches;
    config = fast_config();
    targets =
        bench_parser,
        bench_append,
        bench_upsert,
        bench_point_lookup,
        bench_scan,
        bench_time_range,
        bench_concurrent_reads,
        bench_concurrent_append,
        bench_compaction,
        bench_delete,
        bench_query_ops,
        bench_vector,
        bench_vector_search,
        bench_codec,
}
criterion_main!(benches);
