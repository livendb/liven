//! Subscription delivery, replay, resumption and lag-recovery benchmark.
//!
//! Covers the embedded pipeline subscription stream (the same path the native
//! server uses for `listen`) and the authenticated native TCP `tail`/`listen`
//! path. Publishes durable single-record writes and verifies delivery for gaps,
//! duplicates and value mismatches.
//!
//! Usage:
//!   cargo bench --features full --bench subscription_bench -- \
//!     --subscribers 1,10,100 --records 5000 --mode both --auth-key

#[path = "common/mod.rs"]
mod common;

use common::*;
use futures_util::StreamExt;
use liven::executor::{execute_query_stream, execute_query_stream_after};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{DataValue, PipelineStage};
use serde::Serialize;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const STREAM: &str = "subs_events";
const REPLAY_STREAM: &str = "subs_replay";
const LAG_STREAM: &str = "subs_lag";
#[cfg(feature = "server")]
const BENCH_AUTH_KEY: &str = "liven-bench-subscription-key-0123456789abcdef0123456789ab";

struct Args {
    subscribers: Vec<usize>,
    records: usize,
    value_size: usize,
    runs: usize,
    mode: String,
    auth_key: bool,
    server_threads: usize,
    seed: u64,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            subscribers: vec![1, 10],
            records: 5_000,
            value_size: 64,
            runs: 1,
            mode: "embedded".to_string(),
            auth_key: true,
            server_threads: 0,
            seed: 42,
        }
    }
}

fn parse_list(s: &str) -> Result<Vec<usize>, String> {
    s.split(',')
        .map(|p| {
            p.trim()
                .parse::<usize>()
                .map_err(|e| format!("bad number '{}': {e}", p.trim()))
        })
        .collect()
}

fn parse_args() -> Result<Args, String> {
    let mut a = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut next = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--subscribers" => a.subscribers = parse_list(&next("--subscribers")?)?,
            "--records" => {
                a.records = next("--records")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--value-size" => {
                a.value_size = next("--value-size")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--runs" => {
                a.runs = next("--runs")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--seed" => {
                a.seed = next("--seed")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--mode" => {
                a.mode = next("--mode")?;
                if !matches!(a.mode.as_str(), "embedded" | "tcp" | "both") {
                    return Err("--mode must be embedded, tcp or both".to_string());
                }
            }
            "--auth-key" => a.auth_key = true,
            "--no-auth" => a.auth_key = false,
            "--server-threads" => {
                a.server_threads = next("--server-threads")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--bench" => {}
            "--help" | "-h" => {
                println!(
                    "subscription_bench [--subscribers 1,10,100] [--records 5000] [--runs 1] \
                     [--mode embedded|tcp|both] [--auth-key] [--no-auth] [--server-threads N]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    if a.records == 0 || a.runs == 0 {
        return Err("--records and --runs must be > 0".to_string());
    }
    if a.subscribers.iter().any(|s| *s == 0) {
        return Err("--subscribers values must be > 0".to_string());
    }
    Ok(a)
}

fn key_for(i: usize) -> String {
    format!("k{i:016}")
}

fn value_for(i: usize, size: usize, seed: u64) -> String {
    let mut s = format!("{seed:016x}:{i:016}:");
    if s.len() > size {
        s.truncate(size);
        return s;
    }
    while s.len() < size {
        s.push('x');
    }
    s
}

fn parse_key_index(key: &str) -> Option<usize> {
    key.strip_prefix('k')?.parse::<usize>().ok()
}

fn open_engine(dir: &Path, _args: &Args, broadcast_capacity: usize) -> StorageEngine {
    StorageOptions::new(dir)
        .segment_size(64 * 1024 * 1024)
        .max_index_ram_bytes(4 * 1024 * 1024 * 1024)
        .max_fds(256)
        .max_streams_per_namespace(64)
        .snapshot_interval_secs(0)
        .broadcast_capacity(broadcast_capacity)
        .open()
        .expect("open subscription fixture")
}

fn runtime(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers.max(2))
        .enable_all()
        .build()
        .expect("benchmark runtime")
}

#[derive(Serialize)]
struct DeliveryResult {
    scenario: String,
    mode: String,
    subscribers: usize,
    records: usize,
    value_size: usize,
    seed: u64,
    publisher_ops_per_s: f64,
    delivery_ops_per_s: f64,
    total_deliveries: u64,
    elapsed_s: f64,
    latency: Lat,
    duplicates: u64,
    gaps: u64,
    mismatches: u64,
    failed_subscribers: usize,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    disk_bytes: u64,
    index_ram_bytes: u64,
    setup_s: f64,
}

#[derive(Serialize)]
struct ReplayResult {
    scenario: String,
    mode: String,
    records: usize,
    replay_after_sequence: u64,
    replayed_records: usize,
    live_records: usize,
    replay_s: f64,
    records_per_s: f64,
    live_s: f64,
    duplicates: u64,
    gaps: u64,
    mismatches: u64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    disk_bytes: u64,
    index_ram_bytes: u64,
    setup_s: f64,
}

#[derive(Serialize)]
struct LagResult {
    scenario: String,
    mode: String,
    published: usize,
    received_before_lag: usize,
    lagged_error: bool,
    delivered_before_error: usize,
    resume_cursor: u64,
    replayed_after_resume: usize,
    recovery_s: f64,
    records_per_s: f64,
    duplicates: u64,
    gaps: u64,
    mismatches: u64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    disk_bytes: u64,
    index_ram_bytes: u64,
}

struct SubscriberStats {
    latencies: Vec<u64>,
    duplicates: u64,
    gaps: u64,
    mismatches: u64,
    received: u64,
    error: Option<String>,
}

fn subscriber_outcome(
    stats: SubscriberStats,
    records: usize,
    failed: &mut usize,
) -> (Vec<u64>, u64, u64, u64) {
    if stats.received as usize != records || stats.error.is_some() {
        *failed += 1;
    }
    (
        stats.latencies,
        stats.duplicates,
        stats.gaps,
        stats.mismatches,
    )
}

async fn embedded_delivery_async(args: &Args, subscribers: usize) -> DeliveryResult {
    let dir = tempfile::Builder::new()
        .prefix("liven_subs_embedded_")
        .tempdir()
        .expect("tempdir");
    let setup_started = Instant::now();
    let capacity = args.records.saturating_add(4_096).saturating_mul(2);
    let engine = Arc::new(open_engine(dir.path(), args, capacity));
    // The snapshot-form stream subscription requires the stream to exist.
    // Write a sentinel record (ignored by subscribers) before preparing them.
    engine
        .append(
            STREAM,
            "sentinel",
            DataValue::String("sentinel".to_string()),
            false,
        )
        .expect("write embedded subscription sentinel");
    let stages = vec![PipelineStage::From {
        stream_name: STREAM.to_string(),
    }];
    let mut streams = Vec::with_capacity(subscribers);
    for _ in 0..subscribers {
        let stream = execute_query_stream(engine.clone(), stages.clone())
            .expect("prepare embedded subscription");
        streams.push(Box::pin(stream));
    }
    let setup_s = setup_started.elapsed().as_secs_f64();

    let send_ns: Arc<Vec<AtomicU64>> =
        Arc::new((0..args.records).map(|_| AtomicU64::new(0)).collect());
    let start = Arc::new(Instant::now());
    let ready = Arc::new(tokio::sync::Barrier::new(subscribers + 1));
    let mut tasks = Vec::with_capacity(subscribers);
    for mut stream in streams {
        let send_ns = send_ns.clone();
        let start = start.clone();
        let ready = ready.clone();
        let records = args.records;
        let value_size = args.value_size;
        let seed = args.seed;
        tasks.push(tokio::spawn(async move {
            ready.wait().await;
            let work = async move {
                let mut stats = SubscriberStats {
                    latencies: Vec::with_capacity(records),
                    duplicates: 0,
                    gaps: 0,
                    mismatches: 0,
                    received: 0,
                    error: None,
                };
                let mut next_idx = 0usize;
                while stats.received < records as u64 {
                    match stream.next().await {
                        Some(Ok(rec)) => {
                            if rec.key.as_str() == "sentinel" {
                                continue;
                            }
                            let Some(idx) = parse_key_index(rec.key.as_str()) else {
                                stats.mismatches += 1;
                                continue;
                            };
                            if idx >= records {
                                stats.mismatches += 1;
                                continue;
                            }
                            if idx < next_idx {
                                stats.duplicates += 1;
                            } else if idx > next_idx {
                                stats.gaps += (idx - next_idx) as u64;
                                next_idx = idx;
                            }
                            if idx >= next_idx {
                                next_idx = idx + 1;
                            }
                            let expected = value_for(idx, value_size, seed);
                            if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str()) {
                                stats.mismatches += 1;
                            }
                            let sent = send_ns[idx].load(Ordering::Relaxed);
                            let recv = start.elapsed().as_nanos() as u64;
                            stats.latencies.push(recv.saturating_sub(sent));
                            stats.received += 1;
                        }
                        Some(Err(e)) => {
                            stats.error = Some(e.to_string());
                            break;
                        }
                        None => break,
                    }
                }
                if next_idx < records {
                    stats.gaps += (records - next_idx) as u64;
                }
                stats
            };
            match tokio::time::timeout(Duration::from_secs(120), work).await {
                Ok(stats) => stats,
                Err(_) => SubscriberStats {
                    latencies: Vec::new(),
                    duplicates: 0,
                    gaps: records as u64,
                    mismatches: 0,
                    received: 0,
                    error: Some("timeout waiting for subscription records".to_string()),
                },
            }
        }));
    }

    ready.wait().await;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let write_start = Instant::now();
    let writer = {
        let engine = engine.clone();
        let send_ns = send_ns.clone();
        let start = start.clone();
        let records = args.records;
        let value_size = args.value_size;
        let seed = args.seed;
        tokio::task::spawn_blocking(move || {
            let mut errors = 0u64;
            for i in 0..records {
                let sent = start.elapsed().as_nanos() as u64;
                send_ns[i].store(sent, Ordering::Relaxed);
                let res = engine.append(
                    STREAM,
                    &key_for(i),
                    DataValue::String(value_for(i, value_size, seed)),
                    false,
                );
                if res.is_err() {
                    errors += 1;
                }
            }
            (records, errors)
        })
    };
    let (published, write_errors) = writer.await.expect("writer task");
    let task_results = futures_util::future::join_all(tasks).await;
    let elapsed_s = write_start.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();

    let mut all_lat = Vec::new();
    let mut duplicates = 0u64;
    let mut gaps = 0u64;
    let mut mismatches = write_errors;
    let mut failed = 0usize;
    let mut total_deliveries = 0u64;
    for r in task_results {
        let stats = r.expect("subscriber task panicked");
        total_deliveries += stats.received;
        let (mut l, d, g, m) = subscriber_outcome(stats, args.records, &mut failed);
        all_lat.append(&mut l);
        duplicates += d;
        gaps += g;
        mismatches += m;
    }

    DeliveryResult {
        scenario: "delivery".to_string(),
        mode: "embedded".to_string(),
        subscribers,
        records: args.records,
        value_size: args.value_size,
        seed: args.seed,
        publisher_ops_per_s: published as f64 / elapsed_s.max(1e-9),
        delivery_ops_per_s: total_deliveries as f64 / elapsed_s.max(1e-9),
        total_deliveries,
        elapsed_s,
        latency: lat_from_values(&all_lat),
        duplicates,
        gaps,
        mismatches,
        failed_subscribers: failed,
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        disk_bytes: disk_bytes(dir.path()),
        index_ram_bytes: engine.index_ram_bytes.load(Ordering::Relaxed),
        setup_s,
    }
}

fn preload(engine: &StorageEngine, stream: &str, records: usize, args: &Args) {
    const BATCH: usize = 1_000;
    let mut start = 0;
    while start < records {
        let end = (start + BATCH).min(records);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                (
                    stream.to_string(),
                    key_for(i),
                    DataValue::String(value_for(i, args.value_size, args.seed)),
                )
            })
            .collect();
        assert_eq!(
            engine
                .append_batch(batch)
                .expect("preload replay fixture")
                .len(),
            end - start
        );
        start = end;
    }
}

async fn embedded_replay_async(args: &Args) -> ReplayResult {
    let dir = tempfile::Builder::new()
        .prefix("liven_subs_replay_")
        .tempdir()
        .expect("tempdir");
    let setup_started = Instant::now();
    let engine = Arc::new(open_engine(
        dir.path(),
        args,
        args.records.saturating_add(4_096).saturating_mul(2),
    ));
    preload(&engine, REPLAY_STREAM, args.records, args);
    let last_seq = engine.next_sequence_id().saturating_sub(1);
    let stages = vec![PipelineStage::From {
        stream_name: REPLAY_STREAM.to_string(),
    }];
    let resume_cursor = last_seq.saturating_sub(99);
    let setup_s = setup_started.elapsed().as_secs_f64();

    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let replay_started = Instant::now();
    let stream = execute_query_stream_after(engine.clone(), stages.clone(), resume_cursor)
        .expect("prepare replay stream");
    let mut stream = Box::pin(stream);
    let expected_replay = (last_seq - resume_cursor) as usize;
    let mut replayed = 0usize;
    let mut duplicates = 0u64;
    let mut gaps = 0u64;
    let mut mismatches = 0u64;
    let mut prev_seq = resume_cursor;
    while replayed < expected_replay {
        match stream.next().await {
            Some(Ok(rec)) => {
                if rec.sequence_id <= prev_seq {
                    duplicates += 1;
                } else {
                    gaps += rec.sequence_id - prev_seq - 1;
                    prev_seq = rec.sequence_id;
                }
                let expected_idx = resume_cursor as usize + replayed;
                if rec.key.as_str() == key_for(expected_idx) {
                    let expected = value_for(expected_idx, args.value_size, args.seed);
                    if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str())
                    {
                        mismatches += 1;
                    }
                } else {
                    mismatches += 1;
                }
                replayed += 1;
            }
            Some(Err(_)) | None => {
                mismatches += 1;
                break;
            }
        }
    }
    let replay_s = replay_started.elapsed().as_secs_f64();

    // Live resumption: append ten new records after the replayed window and
    // consume them from the same stream without a gap.
    let live_started = Instant::now();
    let live_count = 10usize;
    let live_base = args.records;
    for j in 0..live_count {
        let idx = live_base + j;
        engine
            .append(
                REPLAY_STREAM,
                &key_for(idx),
                DataValue::String(value_for(idx, args.value_size, args.seed)),
                false,
            )
            .expect("append live resumption record");
    }
    let mut live_received = 0usize;
    while live_received < live_count {
        match stream.next().await {
            Some(Ok(rec)) => {
                if rec.sequence_id <= prev_seq {
                    duplicates += 1;
                } else {
                    gaps += rec.sequence_id - prev_seq - 1;
                    prev_seq = rec.sequence_id;
                }
                let expected_idx = live_base + live_received;
                if rec.key.as_str() != key_for(expected_idx)
                    || !matches!(&rec.value, DataValue::String(s) if s.as_str() == value_for(expected_idx, args.value_size, args.seed))
                {
                    mismatches += 1;
                }
                live_received += 1;
            }
            Some(Err(_)) | None => {
                mismatches += 1;
                break;
            }
        }
    }
    let live_s = live_started.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    let total_s = replay_s + live_s;
    if prev_seq != last_seq + live_count as u64 {
        gaps += (last_seq + live_count as u64).saturating_sub(prev_seq);
    }

    ReplayResult {
        scenario: "replay_resume".to_string(),
        mode: "embedded".to_string(),
        records: args.records,
        replay_after_sequence: resume_cursor,
        replayed_records: replayed,
        live_records: live_received,
        replay_s,
        records_per_s: replayed as f64 / replay_s.max(1e-9),
        live_s,
        duplicates,
        gaps,
        mismatches,
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, total_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        disk_bytes: disk_bytes(dir.path()),
        index_ram_bytes: engine.index_ram_bytes.load(Ordering::Relaxed),
        setup_s,
    }
}

async fn embedded_lag_async(args: &Args) -> LagResult {
    let dir = tempfile::Builder::new()
        .prefix("liven_subs_lag_")
        .tempdir()
        .expect("tempdir");
    // Tiny broadcast buffer so a paused subscriber must observe a lagged error.
    let engine = Arc::new(open_engine(dir.path(), args, 8));
    engine
        .append(
            LAG_STREAM,
            "sentinel",
            DataValue::String("sentinel".to_string()),
            false,
        )
        .expect("write lag sentinel");
    let stages = vec![PipelineStage::From {
        stream_name: LAG_STREAM.to_string(),
    }];
    let mut stream =
        Box::pin(execute_query_stream(engine.clone(), stages.clone()).expect("prepare lag stream"));

    // First two keyed records are consumed normally, establishing a cursor.
    for i in 0..2usize {
        engine
            .append(
                LAG_STREAM,
                &key_for(i),
                DataValue::String(value_for(i, args.value_size, args.seed)),
                false,
            )
            .expect("append lag prefix");
    }
    let mut delivered_before = 0usize;
    let mut resume_cursor = 0u64;
    while delivered_before < 2 {
        match stream.next().await {
            Some(Ok(rec)) => {
                resume_cursor = resume_cursor.max(rec.sequence_id);
                if rec.key.as_str() == "sentinel" {
                    continue;
                }
                delivered_before += 1;
            }
            _ => break,
        }
    }

    // Publish more than the channel capacity without polling the stream.
    let total = 102usize;
    for i in 2..total {
        engine
            .append(
                LAG_STREAM,
                &key_for(i),
                DataValue::String(value_for(i, args.value_size, args.seed)),
                false,
            )
            .expect("append lag records");
    }
    let last_seq = 1 + total as u64;

    let mut lagged_error = false;
    let mut delivered_before_error = 0usize;
    let wait = async {
        loop {
            match stream.next().await {
                Some(Ok(rec)) => {
                    resume_cursor = resume_cursor.max(rec.sequence_id);
                    delivered_before_error += 1;
                }
                Some(Err(_)) => {
                    lagged_error = true;
                    break;
                }
                None => break,
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(10), wait).await;

    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let recovery_started = Instant::now();
    let expected_missing = (last_seq.saturating_sub(resume_cursor)) as usize;
    let mut resumed = Box::pin(
        execute_query_stream_after(engine.clone(), stages, resume_cursor).expect("resume"),
    );
    let mut replayed = 0usize;
    let mut duplicates = 0u64;
    let mut gaps = 0u64;
    let mut mismatches = 0u64;
    let mut prev_seq = resume_cursor;
    while replayed < expected_missing {
        match resumed.next().await {
            Some(Ok(rec)) => {
                if rec.sequence_id <= prev_seq {
                    duplicates += 1;
                } else {
                    gaps += rec.sequence_id - prev_seq - 1;
                    prev_seq = rec.sequence_id;
                }
                match parse_key_index(rec.key.as_str()) {
                    Some(idx) => {
                        let expected = value_for(idx, args.value_size, args.seed);
                        if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str())
                        {
                            mismatches += 1;
                        }
                    }
                    None => mismatches += 1,
                }
                replayed += 1;
            }
            Some(Err(_)) | None => {
                mismatches += 1;
                break;
            }
        }
    }
    let recovery_s = recovery_started.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    if prev_seq < last_seq {
        gaps += last_seq - prev_seq;
    }

    LagResult {
        scenario: "lag_recovery".to_string(),
        mode: "embedded".to_string(),
        published: total,
        received_before_lag: delivered_before + delivered_before_error,
        lagged_error,
        delivered_before_error,
        resume_cursor,
        replayed_after_resume: replayed,
        recovery_s,
        records_per_s: replayed as f64 / recovery_s.max(1e-9),
        duplicates,
        gaps,
        mismatches,
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, recovery_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        disk_bytes: disk_bytes(dir.path()),
        index_ram_bytes: engine.index_ram_bytes.load(Ordering::Relaxed),
    }
}

fn disk_bytes(dir: &Path) -> u64 {
    let (_, bytes) = disk_stats(dir);
    dir_bytes(dir).max(bytes)
}

// ── Native TCP ───────────────────────────────────────────────────────────────

#[cfg(feature = "server")]
struct Server {
    port: u16,
    _dir: tempfile::TempDir,
    engine: Arc<StorageEngine>,
}

#[cfg(feature = "server")]
fn start_tcp_server(args: &Args, preload_stream: Option<&str>) -> Server {
    use liven::config::{
        AppConfig, AuthKeyConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig,
    };
    let dir = tempfile::Builder::new()
        .prefix("liven_subs_tcp_")
        .tempdir()
        .expect("tempdir");
    let data_dir = dir.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("data dir");
    let capacity = args.records.saturating_add(4_096).saturating_mul(2);
    let engine = Arc::new(open_engine(&data_dir, args, capacity));
    if let Some(stream) = preload_stream {
        preload(&engine, stream, args.records, args);
    }
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
        listener.local_addr().expect("local addr").port()
    };
    let security = if args.auth_key {
        SecurityConfig {
            mode: "auth_key".to_string(),
            auth_key: Some(AuthKeyConfig {
                system_stream: "auth_keys".to_string(),
                allow_local_auto_generation: false,
            }),
            master_key: Some(BENCH_AUTH_KEY.to_string()),
            encryption: Default::default(),
            ztna: None,
        }
    } else {
        SecurityConfig {
            mode: "none".to_string(),
            auth_key: None,
            master_key: None,
            encryption: Default::default(),
            ztna: None,
        }
    };
    let config = AppConfig {
        version: env!("CARGO_PKG_VERSION").to_string(),
        server: ServerConfig {
            environment: "development".to_string(),
            host: "127.0.0.1".to_string(),
            db_port: port,
            webui_port: 0,
            max_connections: 10_000,
            broadcast_capacity: capacity.min(usize::MAX),
            max_frame_mb: 64,
            auth_timeout_secs: 10,
            idle_timeout_secs: 0,
            max_pending_connections: 256,
            allow_insecure_transport: false,
            allow_insecure_webui: false,
            cors_allowed_origins: Vec::new(),
        },
        storage: StorageConfig {
            data_directory: data_dir.to_string_lossy().into_owned(),
            max_segment_size_mb: 64,
            sync_mode: "always".to_string(),
            format_version: 2,
            snapshot_interval_secs: 0,
        },
        limits: LimitsConfig {
            max_concurrent_streams: 64,
            max_streams_per_namespace: 0,
            max_key_bytes: 1024,
            max_namespace_component_bytes: 256,
            max_namespace_index_ram_mb: None,
            max_open_file_descriptors: 256,
            max_index_ram_mb: 4096,
            max_segment_size_mb: 64,
            max_scan_results: usize::MAX,
            index_high_water_percent: 90,
            scan_threads: 0,
        },
        security,
        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    };
    let workers = if args.server_threads > 0 {
        args.server_threads
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(2)
    };
    let engine_for_server = engine.clone();
    std::thread::spawn(move || {
        let rt = runtime(workers);
        let _ = rt.block_on(liven::server::run_server(engine_for_server, config, false));
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Server {
        port,
        _dir: dir,
        engine,
    }
}

#[cfg(feature = "server")]
fn auth_mode(args: &Args) -> (&'static str, &'static str) {
    if args.auth_key {
        ("auth_key", BENCH_AUTH_KEY)
    } else {
        ("none", "bench")
    }
}

#[cfg(feature = "server")]
async fn tcp_delivery_async(args: &Args, subscribers: usize) -> DeliveryResult {
    use liven::client::LivenClient;
    let setup_started = Instant::now();
    let server = start_tcp_server(args, None);
    let addr = format!("127.0.0.1:{}", server.port);
    let (mode, token) = auth_mode(args);

    let mut writer = LivenClient::connect_with_auth_mode(&addr, token, mode)
        .await
        .expect("connect tcp writer");
    writer
        .insert(STREAM, "sentinel", serde_json::json!("sentinel"))
        .await
        .expect("write sentinel");

    let mut streams = Vec::with_capacity(subscribers);
    for _ in 0..subscribers {
        let client = LivenClient::connect_with_auth_mode(&addr, token, mode)
            .await
            .expect("connect tcp subscriber");
        let stream = client
            .listen_after(STREAM, 0)
            .await
            .expect("open tcp subscription");
        streams.push(stream);
    }
    let setup_s = setup_started.elapsed().as_secs_f64();

    let send_ns: Arc<Vec<AtomicU64>> =
        Arc::new((0..args.records).map(|_| AtomicU64::new(0)).collect());
    let start = Arc::new(Instant::now());
    let ready = Arc::new(tokio::sync::Barrier::new(subscribers + 1));
    let mut tasks = Vec::with_capacity(subscribers);
    for mut stream in streams {
        let send_ns = send_ns.clone();
        let start = start.clone();
        let ready = ready.clone();
        let records = args.records;
        let value_size = args.value_size;
        let seed = args.seed;
        tasks.push(tokio::spawn(async move {
            // Wait for the sentinel replay to prove the server registered this
            // listener before the timed publication starts.
            let sentinel_wait = async {
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(rec) if rec.key.as_str() == "sentinel" => return true,
                        Ok(_) => continue,
                        Err(_) => return false,
                    }
                }
                false
            };
            let registered = tokio::time::timeout(Duration::from_secs(10), sentinel_wait)
                .await
                .unwrap_or(false);
            ready.wait().await;
            if !registered {
                return SubscriberStats {
                    latencies: Vec::new(),
                    duplicates: 0,
                    gaps: records as u64,
                    mismatches: 1,
                    received: 0,
                    error: Some("sentinel not received".to_string()),
                };
            }
            let work = async move {
                let mut stats = SubscriberStats {
                    latencies: Vec::with_capacity(records),
                    duplicates: 0,
                    gaps: 0,
                    mismatches: 0,
                    received: 0,
                    error: None,
                };
                let mut next_idx = 0usize;
                while stats.received < records as u64 {
                    match stream.next().await {
                        Some(Ok(rec)) => {
                            let Some(idx) = parse_key_index(rec.key.as_str()) else {
                                stats.mismatches += 1;
                                continue;
                            };
                            if idx >= records {
                                stats.mismatches += 1;
                                continue;
                            }
                            if idx < next_idx {
                                stats.duplicates += 1;
                            } else if idx > next_idx {
                                stats.gaps += (idx - next_idx) as u64;
                                next_idx = idx;
                            }
                            if idx >= next_idx {
                                next_idx = idx + 1;
                            }
                            let expected = value_for(idx, value_size, seed);
                            if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str()) {
                                stats.mismatches += 1;
                            }
                            let sent = send_ns[idx].load(Ordering::Relaxed);
                            let recv = start.elapsed().as_nanos() as u64;
                            stats.latencies.push(recv.saturating_sub(sent));
                            stats.received += 1;
                        }
                        Some(Err(e)) => {
                            stats.error = Some(e.to_string());
                            break;
                        }
                        None => break,
                    }
                }
                if next_idx < records {
                    stats.gaps += (records - next_idx) as u64;
                }
                stats
            };
            match tokio::time::timeout(Duration::from_secs(120), work).await {
                Ok(stats) => stats,
                Err(_) => SubscriberStats {
                    latencies: Vec::new(),
                    duplicates: 0,
                    gaps: records as u64,
                    mismatches: 0,
                    received: 0,
                    error: Some("timeout waiting for tcp subscription records".to_string()),
                },
            }
        }));
    }

    ready.wait().await;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let write_start = Instant::now();
    let mut write_errors = 0u64;
    for i in 0..args.records {
        let sent = start.elapsed().as_nanos() as u64;
        send_ns[i].store(sent, Ordering::Relaxed);
        let res = writer
            .insert(
                STREAM,
                &key_for(i),
                serde_json::Value::String(value_for(i, args.value_size, args.seed)),
            )
            .await;
        if res.is_err() {
            write_errors += 1;
        }
    }
    let task_results = futures_util::future::join_all(tasks).await;
    let elapsed_s = write_start.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();

    let mut all_lat = Vec::new();
    let mut duplicates = 0u64;
    let mut gaps = 0u64;
    let mut mismatches = write_errors;
    let mut failed = 0usize;
    let mut total_deliveries = 0u64;
    for r in task_results {
        let stats = r.expect("tcp subscriber task panicked");
        total_deliveries += stats.received;
        let (mut l, d, g, m) = subscriber_outcome(stats, args.records, &mut failed);
        all_lat.append(&mut l);
        duplicates += d;
        gaps += g;
        mismatches += m;
    }

    DeliveryResult {
        scenario: "delivery".to_string(),
        mode: "tcp".to_string(),
        subscribers,
        records: args.records,
        value_size: args.value_size,
        seed: args.seed,
        publisher_ops_per_s: args.records as f64 / elapsed_s.max(1e-9),
        delivery_ops_per_s: total_deliveries as f64 / elapsed_s.max(1e-9),
        total_deliveries,
        elapsed_s,
        latency: lat_from_values(&all_lat),
        duplicates,
        gaps,
        mismatches,
        failed_subscribers: failed,
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        disk_bytes: disk_bytes(server._dir.path()),
        index_ram_bytes: server.engine.index_ram_bytes.load(Ordering::Relaxed),
        setup_s,
    }
}

#[cfg(feature = "server")]
async fn tcp_replay_async(args: &Args) -> ReplayResult {
    use liven::client::LivenClient;
    let setup_started = Instant::now();
    let server = start_tcp_server(args, Some(REPLAY_STREAM));
    let addr = format!("127.0.0.1:{}", server.port);
    let (mode, token) = auth_mode(args);
    // Use the stream's last record sequence, not the engine's global next
    // sequence: auth bootstrap writes an admin record to the auth_keys stream
    // after the replay fixture is loaded.
    let stream_records = server
        .engine
        .scan_live_stream(REPLAY_STREAM, usize::MAX)
        .expect("scan replay fixture");
    let last_seq = stream_records.last().map(|r| r.sequence_id).unwrap_or(0);
    assert_eq!(
        stream_records.len(),
        args.records,
        "replay fixture row count"
    );
    let resume_cursor = last_seq.saturating_sub(99);
    let setup_s = setup_started.elapsed().as_secs_f64();

    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let replay_started = Instant::now();
    let client = LivenClient::connect_with_auth_mode(&addr, token, mode)
        .await
        .expect("connect replay listener");
    let stream = client
        .listen_after(REPLAY_STREAM, resume_cursor)
        .await
        .expect("open replay listener");
    let mut stream = Box::pin(stream);
    let expected_replay = (last_seq - resume_cursor) as usize;
    let mut replayed = 0usize;
    let mut duplicates = 0u64;
    let mut gaps = 0u64;
    let mut mismatches = 0u64;
    let mut next_idx = resume_cursor as usize;
    while replayed < expected_replay {
        match stream.next().await {
            Some(Ok(rec)) => {
                let idx = parse_key_index(rec.key.as_str());
                match idx {
                    Some(i) if rec.key.as_str() == key_for(i) => {
                        if i < next_idx {
                            duplicates += 1;
                        } else if i > next_idx {
                            gaps += (i - next_idx) as u64;
                            next_idx = i;
                        }
                        if i >= next_idx {
                            next_idx = i + 1;
                        }
                        let expected = value_for(i, args.value_size, args.seed);
                        if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str())
                        {
                            mismatches += 1;
                        }
                    }
                    _ => mismatches += 1,
                }
                replayed += 1;
            }
            Some(Err(_)) | None => {
                mismatches += 1;
                break;
            }
        }
    }
    let replay_s = replay_started.elapsed().as_secs_f64();
    if next_idx < last_seq as usize {
        gaps += (last_seq as usize - next_idx) as u64;
    }

    let live_started = Instant::now();
    let live_count = 10usize;
    let live_base = args.records;
    let mut writer = LivenClient::connect_with_auth_mode(&addr, token, mode)
        .await
        .expect("connect replay writer");
    for j in 0..live_count {
        let idx = live_base + j;
        writer
            .insert(
                REPLAY_STREAM,
                &key_for(idx),
                serde_json::Value::String(value_for(idx, args.value_size, args.seed)),
            )
            .await
            .expect("insert live resumption record");
    }
    let mut live_received = 0usize;
    while live_received < live_count {
        match stream.next().await {
            Some(Ok(rec)) => {
                let expected_idx = live_base + live_received;
                match parse_key_index(rec.key.as_str()) {
                    Some(i) if i == expected_idx => {
                        let expected = value_for(i, args.value_size, args.seed);
                        if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str())
                        {
                            mismatches += 1;
                        }
                    }
                    _ => mismatches += 1,
                }
                live_received += 1;
            }
            Some(Err(_)) | None => {
                mismatches += 1;
                break;
            }
        }
    }
    let live_s = live_started.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    let total_s = replay_s + live_s;

    ReplayResult {
        scenario: "replay_resume".to_string(),
        mode: "tcp".to_string(),
        records: args.records,
        replay_after_sequence: resume_cursor,
        replayed_records: replayed,
        live_records: live_received,
        replay_s,
        records_per_s: replayed as f64 / replay_s.max(1e-9),
        live_s,
        duplicates,
        gaps,
        mismatches,
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, total_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        disk_bytes: disk_bytes(server._dir.path()),
        index_ram_bytes: server.engine.index_ram_bytes.load(Ordering::Relaxed),
        setup_s,
    }
}

fn main() {
    let args = parse_args().unwrap_or_else(|e| {
        eprintln!("error: {e}");
        std::process::exit(2);
    });
    println!(
        "subscription_bench: version={} commit={}{} rustc=\"{}\" cpu=\"{}\" cores={} ram_mb={} os=\"{}\" arch={} command=\"{}\"",
        env!("CARGO_PKG_VERSION"),
        git_commit(),
        if git_dirty() { " (dirty)" } else { "" },
        rustc_version(),
        cpu_model(),
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0),
        total_ram_mb(),
        os_version(),
        std::env::consts::ARCH,
        std::env::args().collect::<Vec<_>>().join(" ")
    );
    let rt = runtime(
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .clamp(2, 8),
    );
    let mut failed = false;
    for run in 0..args.runs {
        for &subs in &args.subscribers {
            if args.mode == "embedded" || args.mode == "both" {
                let r = rt.block_on(embedded_delivery_async(&args, subs));
                println!(
                    "DELIVERY embedded subs={} records={} run={} pub/s={:.0} delivery/s={:.0} p50={} p95={} p99={} p99.9={} dups={} gaps={} mismatches={} failed_subs={} cpu={:.1}% rss={}->{} peak={}",
                    r.subscribers,
                    r.records,
                    run + 1,
                    r.publisher_ops_per_s,
                    r.delivery_ops_per_s,
                    fmt_ns(r.latency.p50_ns),
                    fmt_ns(r.latency.p95_ns),
                    fmt_ns(r.latency.p99_ns),
                    fmt_ns(r.latency.p999_ns),
                    r.duplicates,
                    r.gaps,
                    r.mismatches,
                    r.failed_subscribers,
                    r.cpu_utilization_pct,
                    r.rss_before_bytes,
                    r.rss_after_bytes,
                    r.peak_rss_bytes
                );
                println!("JSON {}", serde_json::to_string(&r).unwrap());
                failed |=
                    r.mismatches > 0 || r.gaps > 0 || r.duplicates > 0 || r.failed_subscribers > 0;
            }
            #[cfg(feature = "server")]
            if args.mode == "tcp" || args.mode == "both" {
                let r = rt.block_on(tcp_delivery_async(&args, subs));
                println!(
                    "DELIVERY tcp subs={} records={} run={} pub/s={:.0} delivery/s={:.0} p50={} p95={} p99={} p99.9={} dups={} gaps={} mismatches={} failed_subs={} cpu={:.1}% rss={}->{} peak={}",
                    r.subscribers,
                    r.records,
                    run + 1,
                    r.publisher_ops_per_s,
                    r.delivery_ops_per_s,
                    fmt_ns(r.latency.p50_ns),
                    fmt_ns(r.latency.p95_ns),
                    fmt_ns(r.latency.p99_ns),
                    fmt_ns(r.latency.p999_ns),
                    r.duplicates,
                    r.gaps,
                    r.mismatches,
                    r.failed_subscribers,
                    r.cpu_utilization_pct,
                    r.rss_before_bytes,
                    r.rss_after_bytes,
                    r.peak_rss_bytes
                );
                println!("JSON {}", serde_json::to_string(&r).unwrap());
                failed |=
                    r.mismatches > 0 || r.gaps > 0 || r.duplicates > 0 || r.failed_subscribers > 0;
            }
        }
        if args.mode == "embedded" || args.mode == "both" {
            let r = rt.block_on(embedded_replay_async(&args));
            println!(
                "REPLAY embedded records={} run={} replay_after={} replayed={} live={} replay_s={:.3} {:.0}/s live_s={:.3} dups={} gaps={} mismatches={}",
                r.records,
                run + 1,
                r.replay_after_sequence,
                r.replayed_records,
                r.live_records,
                r.replay_s,
                r.records_per_s,
                r.live_s,
                r.duplicates,
                r.gaps,
                r.mismatches
            );
            println!("JSON {}", serde_json::to_string(&r).unwrap());
            failed |= r.mismatches > 0 || r.gaps > 0 || r.duplicates > 0;

            let lag = rt.block_on(embedded_lag_async(&args));
            println!(
                "LAG embedded records={} run={} lagged={} delivered_before={} cursor={} replayed={} recovery_s={:.3} {:.0}/s dups={} gaps={} mismatches={}",
                lag.published,
                run + 1,
                lag.lagged_error,
                lag.received_before_lag,
                lag.resume_cursor,
                lag.replayed_after_resume,
                lag.recovery_s,
                lag.records_per_s,
                lag.duplicates,
                lag.gaps,
                lag.mismatches
            );
            println!("JSON {}", serde_json::to_string(&lag).unwrap());
            failed |= !lag.lagged_error || lag.mismatches > 0 || lag.gaps > 0 || lag.duplicates > 0;
        }
        #[cfg(feature = "server")]
        if args.mode == "tcp" || args.mode == "both" {
            let r = rt.block_on(tcp_replay_async(&args));
            println!(
                "REPLAY tcp records={} run={} replay_after={} replayed={} live={} replay_s={:.3} {:.0}/s live_s={:.3} dups={} gaps={} mismatches={}",
                r.records,
                run + 1,
                r.replay_after_sequence,
                r.replayed_records,
                r.live_records,
                r.replay_s,
                r.records_per_s,
                r.live_s,
                r.duplicates,
                r.gaps,
                r.mismatches
            );
            println!("JSON {}", serde_json::to_string(&r).unwrap());
            failed |= r.mismatches > 0 || r.gaps > 0 || r.duplicates > 0;
        }
    }
    if failed {
        eprintln!("FAIL: subscription verification failures detected");
        std::process::exit(1);
    }
}
