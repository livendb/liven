//! Reproducible load benchmark for LivenDB.
//!
//! Run with:
//!   cargo bench --bench load_bench -- --records 100000 --reads 100000 --mode embedded --threads 1,4,8,16
//!   cargo bench --features full --bench load_bench -- --records 50000 --reads 100000 \
//!     --mode tcp --auth-key --threads 1,4,8,16 --clients 1,4,8,16
//!
//! This is deliberately not a Criterion benchmark. It uses HdrHistogram and
//! separates insert, reopen/recovery, and point-read phases.

use hdrhistogram::Histogram;
use liven::executor::execute_query;
use liven::storage::{RecoveryMode, StorageEngine};
use liven::types::{DataValue, FilterExpr, Op, PipelineStage, Query, Record};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "server")]
use std::time::Duration;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const STREAM: &str = "bench";
const EMBEDDED_WRITE_STREAM: &str = "bench_writes";
const TCP_WRITE_STREAM: &str = "bench_tcp_writes";

/// Raw admin key used by the benchmark server when `--auth-key` is set.
#[cfg(feature = "server")]
const BENCH_AUTH_RAW_KEY: &str = "liven-bench-auth-key-0123456789abcdef0123456789abcdef";

// ── CLI ──────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Embedded,
    Tcp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadPattern {
    Uniform,
    Zipf,
    Sequential,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Warm {
    Hot,
    Cold,
}

#[derive(Debug, Clone)]
struct Args {
    records: usize,
    reads: usize,
    value_size: usize,
    key_len: usize,
    mode: Mode,
    threads: Vec<usize>,
    clients: Vec<usize>,
    batch: usize,
    read_pattern: ReadPattern,
    warm: Warm,
    seed: u64,
    mixed: bool,
    mixed_ops: usize,
    queries: bool,
    concurrent_writes: usize,
    tcp_writes: usize,
    server_threads: usize,
    segment_mb: u64,
    max_fds: usize,
    max_index_ram_mb: usize,
    data_dir: Option<PathBuf>,
    out_dir: Option<PathBuf>,
    skip_insert: bool,
    keep_data: bool,
    auth_key: bool,
    tag: String,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            records: 100_000,
            reads: 100_000,
            value_size: 128,
            key_len: 16,
            mode: Mode::Embedded,
            threads: vec![1, 4, 8, 16],
            clients: Vec::new(),
            batch: 500,
            read_pattern: ReadPattern::Uniform,
            warm: Warm::Hot,
            seed: 42,
            mixed: false,
            mixed_ops: 0,
            queries: false,
            concurrent_writes: 0,
            tcp_writes: 0,
            server_threads: 0,
            segment_mb: 256,
            max_fds: 64,
            max_index_ram_mb: 1024,
            data_dir: None,
            out_dir: None,
            skip_insert: false,
            keep_data: false,
            auth_key: false,
            tag: String::new(),
        }
    }
}

fn parse_list(s: &str) -> Result<Vec<usize>, String> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let v: usize = part
            .parse()
            .map_err(|_| format!("invalid list value '{part}'"))?;
        if v == 0 {
            return Err("list values must be > 0".to_string());
        }
        out.push(v);
    }
    if out.is_empty() {
        return Err("empty list".to_string());
    }
    Ok(out)
}

fn parse_args() -> Result<Args, String> {
    let mut a = Args::default();
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut next = |name: &str| -> Result<String, String> {
            it.next().ok_or_else(|| format!("{name} requires a value"))
        };
        match arg.as_str() {
            "--records" => a.records = next("--records")?.parse().map_err(|e| format!("{e}"))?,
            "--reads" => a.reads = next("--reads")?.parse().map_err(|e| format!("{e}"))?,
            "--value-size" => {
                a.value_size = next("--value-size")?.parse().map_err(|e| format!("{e}"))?
            }
            "--key-len" => a.key_len = next("--key-len")?.parse().map_err(|e| format!("{e}"))?,
            "--mode" => {
                a.mode = match next("--mode")?.as_str() {
                    "embedded" => Mode::Embedded,
                    "tcp" => Mode::Tcp,
                    other => return Err(format!("unknown mode '{other}'")),
                }
            }
            "--threads" => a.threads = parse_list(&next("--threads")?)?,
            "--clients" => a.clients = parse_list(&next("--clients")?)?,
            "--batch" => a.batch = next("--batch")?.parse().map_err(|e| format!("{e}"))?,
            "--read-pattern" => {
                a.read_pattern = match next("--read-pattern")?.as_str() {
                    "uniform" => ReadPattern::Uniform,
                    "zipf" => ReadPattern::Zipf,
                    "sequential" => ReadPattern::Sequential,
                    other => return Err(format!("unknown read pattern '{other}'")),
                }
            }
            "--warm" => {
                a.warm = match next("--warm")?.as_str() {
                    "hot" => Warm::Hot,
                    "cold" => Warm::Cold,
                    other => return Err(format!("unknown warm mode '{other}'")),
                }
            }
            "--seed" => a.seed = next("--seed")?.parse().map_err(|e| format!("{e}"))?,
            "--segment-mb" => {
                a.segment_mb = next("--segment-mb")?.parse().map_err(|e| format!("{e}"))?
            }
            "--max-fds" => a.max_fds = next("--max-fds")?.parse().map_err(|e| format!("{e}"))?,
            "--max-index-ram-mb" => {
                a.max_index_ram_mb = next("--max-index-ram-mb")?
                    .parse()
                    .map_err(|e| format!("{e}"))?
            }
            "--data-dir" => a.data_dir = Some(PathBuf::from(next("--data-dir")?)),
            "--out-dir" => a.out_dir = Some(PathBuf::from(next("--out-dir")?)),
            "--tag" => a.tag = next("--tag")?,
            "--skip-insert" => a.skip_insert = true,
            "--keep-data" => a.keep_data = true,
            "--auth-key" => a.auth_key = true,
            "--mixed" => a.mixed = true,
            "--mixed-ops" => {
                a.mixed_ops = next("--mixed-ops")?.parse().map_err(|e| format!("{e}"))?
            }
            "--query-phase" => a.queries = true,
            "--concurrent-writes" => {
                a.concurrent_writes = next("--concurrent-writes")?
                    .parse()
                    .map_err(|e| format!("{e}"))?
            }
            "--tcp-writes" => {
                a.tcp_writes = next("--tcp-writes")?.parse().map_err(|e| format!("{e}"))?
            }
            "--server-threads" => {
                a.server_threads = next("--server-threads")?
                    .parse()
                    .map_err(|e| format!("{e}"))?
            }
            // Cargo appends this for `cargo bench`; harness=false does not consume it.
            "--bench" => {}
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument '{other}' (use --help)")),
        }
    }

    if a.records == 0 {
        return Err("--records must be > 0".to_string());
    }
    if a.batch == 0 {
        return Err("--batch must be > 0".to_string());
    }
    if a.key_len == 0 || a.key_len > 32 {
        return Err("--key-len must be in 1..=32 (engine limit)".to_string());
    }
    let digits = format!("{:x}", a.records.saturating_sub(1)).len();
    if a.key_len < digits {
        return Err(format!(
            "--key-len {} is too short for {} unique hex keys (need at least {})",
            a.key_len, a.records, digits
        ));
    }
    if a.clients.is_empty() {
        a.clients = a.threads.clone();
    }
    if a.mode == Mode::Tcp && a.clients.len() != a.threads.len() {
        return Err(
            "--threads and --clients must have the same number of entries in tcp mode".to_string(),
        );
    }
    Ok(a)
}

fn print_help() {
    println!(
        "liven load_bench\n\
         \n\
         --records N            records to insert (default 100000)\n\
         --reads N              point reads per read phase (default 100000)\n\
         --value-size N         value bytes (default 128)\n\
         --key-len N            key bytes, 1..=32 (default 16)\n\
         --mode embedded|tcp    read path (default embedded)\n\
         --threads LIST         embedded threads / TCP runtime threads (default 1,4,8,16)\n\
         --clients LIST         TCP clients (default: same as --threads)\n\
         --batch N              append_batch size (default 500)\n\
         --read-pattern P       uniform|zipf|sequential (default uniform)\n\
         --warm hot|cold        page-cache warmup (default hot)\n\
         --seed N               deterministic seed (default 42)\n\
         --segment-mb N         max segment size (default 256)\n\
         --max-fds N            file-handle cache limit (default 64)\n\
         --max-index-ram-mb N   explicit index budget (default 1024)\n\
         --mixed                run 90/10 mixed phase for every thread/client config\n\
         --mixed-ops N          operations per mixed config (default: --reads)\n\
         --query-phase          run embedded query phase (full scan, filter, time range, count)\n\
         --concurrent-writes N  single-record durable appends per embedded thread config\n\
         --tcp-writes N         single-record durable inserts per TCP thread/client config\n\
         --server-threads N     TCP server runtime worker threads (default: available cores)\n\
         --data-dir PATH        use an existing data dir (for profiling)\n\
         --out-dir PATH         output directory for JSON/Markdown (default bench-results)\n\
         --tag NAME             suffix for output filenames\n\
         --skip-insert          skip insert/recover, use --data-dir\n\
         --keep-data            keep the temporary data dir\n\
         --auth-key             use security.mode=auth_key on the TCP benchmark server\n\
         --help                 show this help\n"
    );
}

// ── Data generation ──────────────────────────────────────────────────────────

fn key_for(i: usize, key_len: usize) -> String {
    format!("{:0width$x}", i, width = key_len)
}

fn value_for(i: usize, size: usize, seed: u64) -> String {
    let mut s = format!("{:016x}:{:016x}:", seed, i);
    if s.len() > size {
        s.truncate(size);
        return s;
    }
    while s.len() < size {
        s.push('x');
    }
    s
}

fn build_zipf_cdf(n: usize) -> Arc<Vec<f64>> {
    let mut cdf = Vec::with_capacity(n);
    let mut sum = 0.0f64;
    for i in 0..n {
        sum += 1.0 / ((i + 1) as f64).powf(1.1);
        cdf.push(sum);
    }
    if sum > 0.0 {
        for v in &mut cdf {
            *v /= sum;
        }
    }
    Arc::new(cdf)
}

fn pick_index(
    rng: &mut StdRng,
    pattern: ReadPattern,
    seq: usize,
    records: usize,
    cdf: Option<&Vec<f64>>,
) -> usize {
    match pattern {
        ReadPattern::Sequential => seq % records,
        ReadPattern::Uniform => rng.gen_range(0..records),
        ReadPattern::Zipf => {
            let cdf = cdf.expect("zipf cdf");
            let u = rng.r#gen::<f64>();
            let idx = cdf.partition_point(|&x| x < u);
            idx.min(records - 1)
        }
    }
}

// ── Measurement helpers ──────────────────────────────────────────────────────

#[derive(Serialize, Clone, Default)]
struct Lat {
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
    max_ns: u64,
}

fn lat_from_values(values: &[u64]) -> Lat {
    if values.is_empty() {
        return Lat::default();
    }
    let mut h = Histogram::<u64>::new(3).expect("histogram");
    for &v in values {
        let _ = h.record(v.max(1));
    }
    Lat {
        p50_ns: h.value_at_quantile(0.50),
        p95_ns: h.value_at_quantile(0.95),
        p99_ns: h.value_at_quantile(0.99),
        p999_ns: h.value_at_quantile(0.999),
        max_ns: h.max(),
    }
}

#[cfg(unix)]
fn cpu_time_ns() -> u64 {
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut ru) != 0 {
            return 0;
        }
        let user = ru.ru_utime.tv_sec as u64 * 1_000_000_000 + ru.ru_utime.tv_usec as u64 * 1000;
        let sys = ru.ru_stime.tv_sec as u64 * 1_000_000_000 + ru.ru_stime.tv_usec as u64 * 1000;
        user + sys
    }
}

#[cfg(not(unix))]
fn cpu_time_ns() -> u64 {
    0
}

#[cfg(unix)]
fn peak_rss_bytes() -> u64 {
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut ru) != 0 {
            return rss_bytes();
        }
        #[cfg(target_os = "macos")]
        {
            ru.ru_maxrss as u64
        }
        #[cfg(not(target_os = "macos"))]
        {
            ru.ru_maxrss as u64 * 1024
        }
    }
}

#[cfg(not(unix))]
fn peak_rss_bytes() -> u64 {
    rss_bytes()
}

fn cpu_utilization(cpu_start: u64, cpu_end: u64, elapsed_s: f64) -> f64 {
    if elapsed_s <= 0.0 {
        return 0.0;
    }
    cpu_end.saturating_sub(cpu_start) as f64 / (elapsed_s * 1e9) * 100.0
}

fn fmt_ns(ns: u64) -> String {
    if ns >= 1_000_000 {
        format!("{:.2}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.2}µs", ns as f64 / 1_000.0)
    } else {
        format!("{}ns", ns)
    }
}

#[cfg(target_os = "linux")]
fn rss_bytes() -> u64 {
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
        && let Some(pages) = statm.split_whitespace().nth(1)
        && let Ok(pages) = pages.parse::<u64>()
    {
        return pages * 4096;
    }
    0
}

#[cfg(target_os = "macos")]
fn rss_bytes() -> u64 {
    if let Ok(out) = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        && let Ok(s) = String::from_utf8(out.stdout)
        && let Ok(kb) = s.trim().parse::<u64>()
    {
        return kb * 1024;
    }
    0
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rss_bytes() -> u64 {
    0
}

fn disk_stats(dir: &Path) -> (u64, u64) {
    let mut count = 0u64;
    let mut bytes = 0u64;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("liven")
                && let Ok(meta) = path.metadata()
            {
                count += 1;
                bytes += meta.len();
            }
        }
    }
    (count, bytes)
}

fn dir_bytes(dir: &Path) -> u64 {
    fn walk(dir: &Path, bytes: &mut u64) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if let Ok(meta) = path.metadata() {
                if meta.is_dir() {
                    walk(&path, bytes);
                } else {
                    *bytes += meta.len();
                }
            }
        }
    }
    let mut bytes = 0;
    walk(dir, &mut bytes);
    bytes
}

fn cmd_stdout(program: &str, args: &[&str]) -> Option<String> {
    std::process::Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
}

fn cpu_model() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Some(v) = cmd_stdout("sysctl", &["-n", "machdep.cpu.brand_string"]) {
            return v;
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(cpuinfo) = std::fs::read_to_string("/proc/cpuinfo") {
            for line in cpuinfo.lines() {
                if let Some(rest) = line.strip_prefix("model name")
                    && let Some((_, v)) = rest.split_once(':')
                {
                    return v.trim().to_string();
                }
            }
        }
    }
    "unverified".to_string()
}

fn total_ram_mb() -> u64 {
    #[cfg(target_os = "macos")]
    {
        if let Some(v) = cmd_stdout("sysctl", &["-n", "hw.memsize"])
            && let Ok(bytes) = v.parse::<u64>()
        {
            return bytes / 1024 / 1024;
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
            for line in meminfo.lines() {
                if let Some(rest) = line.strip_prefix("MemTotal:")
                    && let Some(kb) = rest.split_whitespace().next()
                    && let Ok(kb) = kb.parse::<u64>()
                {
                    return kb / 1024;
                }
            }
        }
    }
    #[allow(unreachable_code)]
    0
}

fn os_version() -> String {
    cmd_stdout("uname", &["-srm"]).unwrap_or_else(|| std::env::consts::OS.to_string())
}

fn fs_type(dir: &Path) -> String {
    let d = dir.to_string_lossy().to_string();
    #[cfg(target_os = "linux")]
    {
        if let Some(v) = cmd_stdout("stat", &["-f", "-c", "%T", &d]) {
            return v;
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(v) = cmd_stdout("stat", &["-f", "%T", &d]) {
            return v;
        }
    }
    "unverified".to_string()
}

fn storage_type() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Some(out) = cmd_stdout("diskutil", &["info", "/"]) {
            for line in out.lines() {
                if line.contains("Device / Media Name")
                    && let Some((_, v)) = line.split_once(':')
                {
                    return v.trim().to_string();
                }
            }
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Some(v) = cmd_stdout("lsblk", &["-ndo", "NAME,ROTA,TRAN"]) {
            return v.lines().next().unwrap_or("unverified").to_string();
        }
    }
    "unverified".to_string()
}

fn git_commit() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    cmd_stdout("git", &["-C", manifest, "rev-parse", "--short", "HEAD"])
        .unwrap_or_else(|| "unknown".to_string())
}

fn git_dirty() -> bool {
    let manifest = env!("CARGO_MANIFEST_DIR");
    std::process::Command::new("git")
        .args(["-C", manifest, "status", "--porcelain"])
        .output()
        .map(|o| !o.stdout.is_empty())
        .unwrap_or(false)
}

// ── Result types ─────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct Meta {
    utc: String,
    date: String,
    commit: String,
    dirty: bool,
    rustc: String,
    profile: String,
    cpu: String,
    cores: usize,
    ram_mb: u64,
    os: String,
    filesystem: String,
    storage: String,
    tag: String,
    args: String,
    command: String,
    version: String,
    arch: String,
    rustflags: String,
    features: String,
    sync_mode: String,
    integrity: String,
    encryption: String,
    server_threads: usize,
}

#[derive(Serialize)]
struct InsertResult {
    records: usize,
    batch: usize,
    elapsed_s: f64,
    ops_per_s: f64,
    logical_mb_per_s: f64,
    disk_mb_per_s: f64,
    batch_latency: Lat,
    disk_segments: u64,
    disk_bytes: u64,
    dir_bytes: u64,
    rss_before_bytes: u64,
    rss_bytes: u64,
    peak_rss_bytes: u64,
    cpu_utilization_pct: f64,
    index_ram_bytes: u64,
    skipmap_len: usize,
}

#[derive(Serialize)]
struct RecoverResult {
    snapshot_open_s: f64,
    snapshot_watermark: Option<u64>,
    snapshot_bytes: u64,
    snapshot_rss_before_bytes: u64,
    snapshot_rss_after_bytes: u64,
    snapshot_peak_rss_bytes: u64,
    log_replay_s: f64,
    log_replay_watermark: Option<u64>,
    log_replay_rss_before_bytes: u64,
    log_replay_rss_after_bytes: u64,
    log_replay_peak_rss_bytes: u64,
    log_replay_cpu_utilization_pct: f64,
    index_ram_bytes: u64,
    disk_segments: u64,
    disk_bytes: u64,
    dir_bytes: u64,
    skipmap_len: usize,
}

#[derive(Serialize, Clone)]
struct PhaseResult {
    phase: String,
    mode: String,
    threads: usize,
    clients: usize,
    pattern: String,
    warm: String,
    ops: u64,
    elapsed_s: f64,
    ops_per_s: f64,
    latency: Lat,
    mismatches: u64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    cpu_utilization_pct: f64,
}

#[derive(Serialize)]
struct MixedResult {
    mode: String,
    threads: usize,
    clients: usize,
    ops: u64,
    reads: u64,
    writes: u64,
    elapsed_s: f64,
    ops_per_s: f64,
    read_latency: Lat,
    write_latency: Lat,
    errors: u64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    cpu_utilization_pct: f64,
}

#[derive(Serialize, Clone)]
struct QueryResult {
    name: String,
    mode: String,
    dataset_records: usize,
    work_kind: String,
    work_records: usize,
    returned_records: usize,
    elapsed_s: f64,
    ops_per_s: f64,
    work_records_per_s: f64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    mismatches: u64,
}

#[derive(Serialize)]
struct RunResult {
    meta: Meta,
    insert: Option<InsertResult>,
    recover: Option<RecoverResult>,
    queries: Vec<QueryResult>,
    reads: Vec<PhaseResult>,
    writes: Vec<PhaseResult>,
    mixed: Vec<MixedResult>,
    notes: Vec<String>,
}

// ── Engine setup and phases ──────────────────────────────────────────────────

fn open_engine(dir: &Path, args: &Args) -> liven::error::Result<StorageEngine> {
    let mut engine = StorageEngine::new_with_limits(
        dir,
        args.segment_mb * 1024 * 1024,
        RecoveryMode::Default,
        64,
        args.max_index_ram_mb as u64 * 1024 * 1024,
        args.max_fds,
    )?;
    // Benchmark datasets intentionally exceed the 100K default scan cap at
    // 500K/1M; otherwise query-phase scans would silently return a truncated
    // subset and report misleading throughput.
    engine.set_max_scan_results(usize::MAX);
    // Background compaction is disabled here; compaction has its own benchmark.
    engine.compaction_threshold_segments = usize::MAX;
    engine.compaction_threshold_bytes = u64::MAX;
    Ok(engine)
}

fn run_insert(
    engine: &StorageEngine,
    data_dir: &Path,
    keys: &[String],
    values: &[String],
    args: &Args,
) -> InsertResult {
    let mut batch_ns = Vec::with_capacity(args.records.div_ceil(args.batch));
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut start = 0usize;
    while start < args.records {
        let end = (start + args.batch).min(args.records);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                (
                    STREAM.to_string(),
                    keys[i].clone(),
                    DataValue::String(values[i].clone()),
                )
            })
            .collect();
        let expected = batch.len();
        let t = Instant::now();
        let written = engine.append_batch(batch).expect("append_batch failed");
        assert_eq!(
            written.len(),
            expected,
            "short append_batch acknowledgement"
        );
        batch_ns.push(t.elapsed().as_nanos() as u64);
        start = end;
    }
    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    let (disk_segments, disk_bytes) = disk_stats(data_dir);
    InsertResult {
        records: args.records,
        batch: args.batch,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: args.records as f64 / elapsed.as_secs_f64(),
        logical_mb_per_s: (args.records * args.value_size) as f64
            / 1_000_000.0
            / elapsed.as_secs_f64(),
        disk_mb_per_s: disk_bytes as f64 / 1_000_000.0 / elapsed.as_secs_f64(),
        batch_latency: lat_from_values(&batch_ns),
        disk_segments,
        disk_bytes,
        dir_bytes: dir_bytes(data_dir),
        rss_before_bytes: rss_before,
        rss_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
        index_ram_bytes: engine.index_ram_bytes.load(Ordering::Relaxed),
        skipmap_len: engine.live_key_count(),
    }
}

fn snapshot_dir_stats(dir: &Path) -> (u64, u64) {
    let snaps = dir.join("snapshots");
    let mut files = 0u64;
    let mut bytes = 0u64;
    if let Ok(entries) = std::fs::read_dir(&snaps) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata()
                && meta.is_file()
            {
                files += 1;
                bytes += meta.len();
            }
        }
    }
    (files, bytes)
}

fn run_recover(
    engine: StorageEngine,
    dir: &Path,
    args: &Args,
) -> liven::error::Result<(StorageEngine, RecoverResult)> {
    // Clean shutdown writes a snapshot, so the first timed open is the
    // snapshot fast path. Previously this was reported simply as "recover"
    // and obscured that log replay/index reconstruction was never measured.
    drop(engine);
    let (_snap_files, snapshot_bytes) = snapshot_dir_stats(dir);
    let snapshot_rss_before = rss_bytes();
    let snapshot_started = Instant::now();
    let snapshot_engine = open_engine(dir, args)?;
    let snapshot_open_s = snapshot_started.elapsed().as_secs_f64();
    let snapshot_watermark = snapshot_engine.loaded_snapshot_watermark();
    let snapshot_rss_after = rss_bytes();
    let snapshot_peak = peak_rss_bytes();
    let snapshot_keys = snapshot_engine.live_key_count();

    // Drop again (writes a snapshot), then remove snapshot files so the next
    // open must recover from the log and rebuild the primary index.
    drop(snapshot_engine);
    let snapshots = dir.join("snapshots");
    if snapshots.exists() {
        std::fs::remove_dir_all(&snapshots).map_err(|e| liven::error::LivenError::Io(e))?;
    }
    let replay_rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let replay_started = Instant::now();
    let engine = open_engine(dir, args)?;
    let replay_elapsed = replay_started.elapsed();
    let cpu_end = cpu_time_ns();
    let replay_watermark = engine.loaded_snapshot_watermark();
    assert_eq!(
        engine.live_key_count(),
        snapshot_keys,
        "log replay and snapshot open disagree on live key count"
    );
    let (disk_segments, disk_bytes) = disk_stats(dir);
    let result = RecoverResult {
        snapshot_open_s,
        snapshot_watermark,
        snapshot_bytes,
        snapshot_rss_before_bytes: snapshot_rss_before,
        snapshot_rss_after_bytes: snapshot_rss_after,
        snapshot_peak_rss_bytes: snapshot_peak,
        log_replay_s: replay_elapsed.as_secs_f64(),
        log_replay_watermark: replay_watermark,
        log_replay_rss_before_bytes: replay_rss_before,
        log_replay_rss_after_bytes: rss_bytes(),
        log_replay_peak_rss_bytes: peak_rss_bytes(),
        log_replay_cpu_utilization_pct: cpu_utilization(
            cpu_start,
            cpu_end,
            replay_elapsed.as_secs_f64(),
        ),
        index_ram_bytes: engine.index_ram_bytes.load(Ordering::Relaxed),
        disk_segments,
        disk_bytes,
        dir_bytes: dir_bytes(dir),
        skipmap_len: engine.live_key_count(),
    };
    Ok((engine, result))
}

fn warmup_embedded(engine: &StorageEngine, keys: &[String]) {
    for key in keys {
        let _ = engine.get(STREAM, key);
    }
}

fn run_embedded_reads(
    engine: &Arc<StorageEngine>,
    keys: &Arc<Vec<String>>,
    values: &Arc<Vec<String>>,
    args: &Args,
    threads: usize,
    cdf: Option<Arc<Vec<f64>>>,
) -> PhaseResult {
    let reads = args.reads;
    let per = reads / threads;
    let rem = reads % threads;
    let mut all = Vec::with_capacity(reads);
    let mut mismatches = 0u64;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let count = per + usize::from(t < rem);
            let engine = engine.clone();
            let keys = keys.clone();
            let values = values.clone();
            let cdf = cdf.clone();
            let pattern = args.read_pattern;
            let seed = args.seed;
            let base_seq = t * per + t.min(rem);
            handles.push(scope.spawn(move || {
                let mut rng =
                    StdRng::seed_from_u64(seed ^ ((t as u64 + 1) * 0x9E37_79B9_7F4A_7C15));
                let mut local = Vec::with_capacity(count);
                let mut mis = 0u64;
                for j in 0..count {
                    let idx =
                        pick_index(&mut rng, pattern, base_seq + j, keys.len(), cdf.as_deref());
                    let t0 = Instant::now();
                    let res = engine.get(STREAM, &keys[idx]);
                    let ns = t0.elapsed().as_nanos() as u64;
                    local.push(ns);
                    match res {
                        Ok(Some(rec)) => {
                            if !matches!(&rec.value, DataValue::String(s) if s == &values[idx]) {
                                mis += 1;
                            }
                        }
                        _ => mis += 1,
                    }
                }
                (local, mis)
            }));
        }
        for h in handles {
            let (mut v, m) = h.join().expect("read worker panicked");
            all.append(&mut v);
            mismatches += m;
        }
    });

    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    PhaseResult {
        phase: "read".to_string(),
        mode: "embedded".to_string(),
        threads,
        clients: 0,
        pattern: format!("{:?}", args.read_pattern).to_lowercase(),
        warm: format!("{:?}", args.warm).to_lowercase(),
        ops: reads as u64,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: reads as f64 / elapsed.as_secs_f64(),
        latency: lat_from_values(&all),
        mismatches,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

// ── TCP ──────────────────────────────────────────────────────────────────────

#[cfg(feature = "server")]
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr").port()
}

#[cfg(feature = "server")]
fn wait_for_port(port: u16, timeout: Duration) -> bool {
    let addr = format!("127.0.0.1:{port}");
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if std::net::TcpStream::connect(&addr).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

#[cfg(feature = "server")]
fn start_tcp_server(
    engine: Arc<StorageEngine>,
    data_dir: &Path,
    args: &Args,
) -> (u16, std::thread::JoinHandle<()>) {
    use liven::config::{AppConfig, LimitsConfig, SecurityConfig, ServerConfig, StorageConfig};
    let port = free_port();
    let security = if args.auth_key {
        SecurityConfig {
            mode: "auth_key".to_string(),
            auth_key: Some(liven::config::AuthKeyConfig {
                system_stream: "auth_keys".to_string(),
                allow_local_auto_generation: false,
            }),
            master_key: Some(BENCH_AUTH_RAW_KEY.to_string()),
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
            broadcast_capacity: 4096,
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
            max_segment_size_mb: args.segment_mb as usize,
            sync_mode: "always".to_string(),
            format_version: 2,
            snapshot_interval_secs: 600,
        },
        limits: LimitsConfig {
            max_concurrent_streams: 64,
            max_streams_per_namespace: 0,
            max_key_bytes: 1024,
            max_namespace_component_bytes: 256,
            max_namespace_index_ram_mb: None,
            max_open_file_descriptors: args.max_fds,
            max_index_ram_mb: args.max_index_ram_mb,
            max_segment_size_mb: args.segment_mb as usize,
            max_scan_results: 100_000,

            index_high_water_percent: 90,
            scan_threads: 0,
        },
        security,

        retention: Default::default(),
        integrity: Default::default(),
        backup: Default::default(),
    };

    let server_workers = if args.server_threads > 0 {
        args.server_threads
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
            .max(2)
    };
    let handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(server_workers)
            .enable_all()
            .build()
            .expect("server runtime");
        let _ = rt.block_on(liven::server::run_server(engine, config, false));
    });

    assert!(
        wait_for_port(port, Duration::from_secs(10)),
        "TCP server did not become reachable on port {port}"
    );
    (port, handle)
}

#[cfg(feature = "server")]
async fn run_tcp_reads_once(
    addr: &str,
    keys: &Arc<Vec<String>>,
    values: &Arc<Vec<String>>,
    args: &Args,
    threads: usize,
    clients: usize,
    cdf: Option<Arc<Vec<f64>>>,
) -> PhaseResult {
    use futures_util::future::join_all;
    use liven::client::LivenClient;

    let (auth_mode, auth_token) = if args.auth_key {
        ("auth_key", BENCH_AUTH_RAW_KEY)
    } else {
        ("none", "bench")
    };
    let mut connected = Vec::with_capacity(clients);
    for _ in 0..clients {
        let client = LivenClient::connect_with_auth_mode(addr, auth_token, auth_mode)
            .await
            .expect("connect client");
        connected.push(client);
    }

    let reads = if args.mixed_ops > 0 {
        args.mixed_ops
    } else {
        args.reads
    };
    let per = reads / clients;
    let rem = reads % clients;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(clients);
    for (t, mut client) in connected.into_iter().enumerate() {
        let count = per + usize::from(t < rem);
        let keys = keys.clone();
        let values = values.clone();
        let cdf = cdf.clone();
        let pattern = args.read_pattern;
        let seed = args.seed;
        let base_seq = t * per + t.min(rem);
        tasks.push(tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(seed ^ ((t as u64 + 1) * 0x9E37_79B9_7F4A_7C15));
            let mut local = Vec::with_capacity(count);
            let mut mis = 0u64;
            for j in 0..count {
                let idx = pick_index(&mut rng, pattern, base_seq + j, keys.len(), cdf.as_deref());
                let t0 = Instant::now();
                let res = client.get(STREAM, &keys[idx]).await;
                let ns = t0.elapsed().as_nanos() as u64;
                local.push(ns);
                match res {
                    Ok(recs) => {
                        if recs.len() != 1
                            || !matches!(&recs[0].value, DataValue::String(s) if s == &values[idx])
                        {
                            mis += 1;
                        }
                    }
                    Err(_) => mis += 1,
                }
            }
            (local, mis)
        }));
    }

    let joined = join_all(tasks).await;
    let mut all = Vec::with_capacity(reads);
    let mut mismatches = 0u64;
    for r in joined {
        let (mut v, m) = r.expect("client task panicked");
        all.append(&mut v);
        mismatches += m;
    }
    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();

    PhaseResult {
        phase: "read".to_string(),
        mode: "tcp".to_string(),
        threads,
        clients,
        pattern: format!("{:?}", args.read_pattern).to_lowercase(),
        warm: format!("{:?}", args.warm).to_lowercase(),
        ops: reads as u64,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: reads as f64 / elapsed.as_secs_f64(),
        latency: lat_from_values(&all),
        mismatches,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

// ── Cache dropping / notes ───────────────────────────────────────────────────

fn try_drop_caches() -> String {
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("sync").status();
        match std::fs::write("/proc/sys/vm/drop_caches", b"3\n") {
            Ok(()) => "cold: dropped Linux page cache (wrote /proc/sys/vm/drop_caches)".to_string(),
            Err(e) => format!("cold: SKIPPED (cannot write /proc/sys/vm/drop_caches: {e})"),
        }
    }
    #[cfg(target_os = "macos")]
    {
        match std::process::Command::new("purge").status() {
            Ok(s) if s.success() => "cold: ran purge".to_string(),
            Ok(_) => "cold: SKIPPED (purge failed; typically requires root)".to_string(),
            Err(e) => format!("cold: SKIPPED (purge unavailable: {e})"),
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        "cold: SKIPPED (unsupported platform)".to_string()
    }
}

fn syscall_note() -> String {
    #[cfg(target_os = "linux")]
    {
        if cmd_stdout("which", &["strace"]).is_some() {
            "syscalls: run separately with `strace -c -f -e trace=openat,newfstatat,pread64 cargo bench --bench load_bench -- ...`; not captured inline.".to_string()
        } else {
            "syscalls: unverified (strace not installed)".to_string()
        }
    }
    #[cfg(target_os = "macos")]
    {
        "syscalls: unverified (dtruss requires root; no strace on macOS)".to_string()
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        "syscalls: unverified (unsupported platform)".to_string()
    }
}

// ── Mixed phase ──────────────────────────────────────────────────────────────

fn run_embedded_mixed(
    engine: &Arc<StorageEngine>,
    keys: &Arc<Vec<String>>,
    values: &Arc<Vec<String>>,
    args: &Args,
    threads: usize,
    cdf: Option<Arc<Vec<f64>>>,
    mix_counter: Arc<AtomicU64>,
) -> MixedResult {
    let reads = if args.mixed_ops > 0 {
        args.mixed_ops
    } else {
        args.reads
    };
    let per = reads / threads;
    let rem = reads % threads;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut read_lat = Vec::new();
    let mut write_lat = Vec::new();
    let mut read_ops = 0u64;
    let mut write_ops = 0u64;
    let mut errors = 0u64;

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let count = per + usize::from(t < rem);
            let engine = engine.clone();
            let keys = keys.clone();
            let values = values.clone();
            let cdf = cdf.clone();
            let counter = mix_counter.clone();
            let pattern = args.read_pattern;
            let seed = args.seed;
            let base_seq = t * per + t.min(rem);
            handles.push(scope.spawn(move || {
                let mut rng =
                    StdRng::seed_from_u64(seed ^ ((t as u64 + 2) * 0x9E37_79B9_7F4A_7C15));
                let mut r_local = Vec::new();
                let mut w_local = Vec::new();
                let mut r_ops = 0u64;
                let mut w_ops = 0u64;
                let mut err = 0u64;
                for j in 0..count {
                    if rng.r#gen::<f64>() < 0.9 {
                        let idx =
                            pick_index(&mut rng, pattern, base_seq + j, keys.len(), cdf.as_deref());
                        let t0 = Instant::now();
                        let res = engine.get(STREAM, &keys[idx]);
                        let ns = t0.elapsed().as_nanos() as u64;
                        r_local.push(ns);
                        match res {
                            Ok(Some(rec)) => {
                                if !matches!(&rec.value, DataValue::String(s) if s == &values[idx])
                                {
                                    err += 1;
                                }
                            }
                            _ => err += 1,
                        }
                        r_ops += 1;
                    } else {
                        let n = counter.fetch_add(1, Ordering::Relaxed);
                        let key = format!(
                            "{:0width$x}",
                            args.records + n as usize,
                            width = args.key_len
                        );
                        let value =
                            value_for(args.records + n as usize, args.value_size, args.seed);
                        let t0 = Instant::now();
                        let res = engine.append(STREAM, &key, DataValue::String(value), false);
                        let ns = t0.elapsed().as_nanos() as u64;
                        w_local.push(ns);
                        if res.is_err() {
                            err += 1;
                        }
                        w_ops += 1;
                    }
                }
                (r_local, w_local, r_ops, w_ops, err)
            }));
        }
        for h in handles {
            let (mut r, mut w, ro, wo, e) = h.join().expect("mixed worker panicked");
            read_lat.append(&mut r);
            write_lat.append(&mut w);
            read_ops += ro;
            write_ops += wo;
            errors += e;
        }
    });

    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    MixedResult {
        mode: "embedded".to_string(),
        threads,
        clients: 0,
        ops: read_ops + write_ops,
        reads: read_ops,
        writes: write_ops,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: (read_ops + write_ops) as f64 / elapsed.as_secs_f64(),
        read_latency: lat_from_values(&read_lat),
        write_latency: lat_from_values(&write_lat),
        errors,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

#[cfg(feature = "server")]
async fn run_tcp_mixed(
    addr: &str,
    keys: &Arc<Vec<String>>,
    values: &Arc<Vec<String>>,
    args: &Args,
    threads: usize,
    clients: usize,
    cdf: Option<Arc<Vec<f64>>>,
    counter: Arc<AtomicU64>,
) -> MixedResult {
    use futures_util::future::join_all;
    use liven::client::LivenClient;

    let (auth_mode, auth_token) = if args.auth_key {
        ("auth_key", BENCH_AUTH_RAW_KEY)
    } else {
        ("none", "bench")
    };
    let mut connected = Vec::with_capacity(clients);
    for _ in 0..clients {
        connected.push(
            LivenClient::connect_with_auth_mode(addr, auth_token, auth_mode)
                .await
                .expect("connect client"),
        );
    }
    let reads = args.reads;
    let per = reads / clients;
    let rem = reads % clients;
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(clients);
    for (t, mut client) in connected.into_iter().enumerate() {
        let count = per + usize::from(t < rem);
        let keys = keys.clone();
        let values = values.clone();
        let cdf = cdf.clone();
        let counter = counter.clone();
        let pattern = args.read_pattern;
        let seed = args.seed;
        let base_seq = t * per + t.min(rem);
        let records = args.records;
        let key_len = args.key_len;
        let value_size = args.value_size;
        tasks.push(tokio::spawn(async move {
            let mut rng =
                StdRng::seed_from_u64(seed ^ ((t as u64 + 2) * 0x9E37_79B9_7F4A_7C15));
            let mut r_local = Vec::new();
            let mut w_local = Vec::new();
            let mut r_ops = 0u64;
            let mut w_ops = 0u64;
            let mut err = 0u64;
            for j in 0..count {
                if rng.r#gen::<f64>() < 0.9 {
                    let idx =
                        pick_index(&mut rng, pattern, base_seq + j, keys.len(), cdf.as_deref());
                    let t0 = Instant::now();
                    let res = client.get(STREAM, &keys[idx]).await;
                    let ns = t0.elapsed().as_nanos() as u64;
                    r_local.push(ns);
                    match res {
                        Ok(recs) => {
                            if recs.len() != 1
                                || !matches!(&recs[0].value, DataValue::String(s) if s == &values[idx])
                            {
                                err += 1;
                            }
                        }
                        Err(_) => err += 1,
                    }
                    r_ops += 1;
                } else {
                    let n = counter.fetch_add(1, Ordering::Relaxed);
                    let key = format!("{:0width$x}", records + n as usize, width = key_len);
                    let value = value_for(records + n as usize, value_size, seed);
                    let t0 = Instant::now();
                    let res = client
                        .insert(STREAM, &key, serde_json::Value::String(value))
                        .await;
                    let ns = t0.elapsed().as_nanos() as u64;
                    w_local.push(ns);
                    if res.is_err() {
                        err += 1;
                    }
                    w_ops += 1;
                }
            }
            (r_local, w_local, r_ops, w_ops, err)
        }));
    }
    let joined = join_all(tasks).await;
    let mut read_lat = Vec::new();
    let mut write_lat = Vec::new();
    let mut read_ops = 0u64;
    let mut write_ops = 0u64;
    let mut errors = 0u64;
    for r in joined {
        let (mut rl, mut wl, ro, wo, e) = r.expect("mixed client task panicked");
        read_lat.append(&mut rl);
        write_lat.append(&mut wl);
        read_ops += ro;
        write_ops += wo;
        errors += e;
    }
    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    MixedResult {
        mode: "tcp".to_string(),
        threads,
        clients,
        ops: read_ops + write_ops,
        reads: read_ops,
        writes: write_ops,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: (read_ops + write_ops) as f64 / elapsed.as_secs_f64(),
        read_latency: lat_from_values(&read_lat),
        write_latency: lat_from_values(&write_lat),
        errors,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

// ── Concurrent embedded writes ────────────────────────────────────────────────

fn run_embedded_writes(
    engine: &Arc<StorageEngine>,
    args: &Args,
    threads: usize,
    write_counter: &Arc<AtomicU64>,
) -> PhaseResult {
    let total = args.concurrent_writes;
    let per = total / threads;
    let rem = total % threads;
    let start_idx = write_counter.load(Ordering::SeqCst);
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut all = Vec::with_capacity(total);
    let mut errors = 0u64;

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let count = per + usize::from(t < rem);
            let engine = engine.clone();
            let args = args.clone();
            let write_counter = write_counter.clone();
            handles.push(scope.spawn(move || {
                let base = if count == 0 {
                    write_counter.load(Ordering::SeqCst)
                } else {
                    write_counter.fetch_add(count as u64, Ordering::SeqCst)
                };
                let mut local = Vec::with_capacity(count);
                let mut err = 0u64;
                for j in 0..count {
                    let idx = base as usize + j;
                    let key = format!("{:0width$x}", idx, width = args.key_len);
                    let value = value_for(idx, args.value_size, args.seed);
                    let t0 = Instant::now();
                    let res =
                        engine.append(EMBEDDED_WRITE_STREAM, &key, DataValue::String(value), false);
                    local.push(t0.elapsed().as_nanos() as u64);
                    if res.is_err() {
                        err += 1;
                    }
                }
                (local, err)
            }));
        }
        for h in handles {
            let (mut v, e) = h.join().expect("write worker panicked");
            all.append(&mut v);
            errors += e;
        }
    });

    // Verify a bounded sample outside the timed window.
    let mut verify_mismatches = 0u64;
    if total > 0 {
        let samples = total.min(64);
        let stride = (total / samples).max(1);
        for i in (0..total).step_by(stride).take(samples) {
            let idx = start_idx as usize + i;
            let key = format!("{:0width$x}", idx, width = args.key_len);
            let expected = value_for(idx, args.value_size, args.seed);
            match engine.get(EMBEDDED_WRITE_STREAM, &key) {
                Ok(Some(rec)) => {
                    if !matches!(&rec.value, DataValue::String(s) if s.as_str() == expected.as_str())
                    {
                        verify_mismatches += 1;
                    }
                }
                _ => verify_mismatches += 1,
            }
        }
    }

    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    PhaseResult {
        phase: "write".to_string(),
        mode: "embedded".to_string(),
        threads,
        clients: 0,
        pattern: "write".to_string(),
        warm: "n/a".to_string(),
        ops: total as u64,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: total as f64 / elapsed.as_secs_f64().max(1e-9),
        latency: lat_from_values(&all),
        mismatches: errors + verify_mismatches,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

// ── Concurrent TCP writes ────────────────────────────────────────────────────

#[cfg(feature = "server")]
async fn run_tcp_writes_once(
    addr: &str,
    args: &Args,
    threads: usize,
    clients: usize,
    write_counter: &Arc<AtomicU64>,
) -> PhaseResult {
    use futures_util::future::join_all;
    use liven::client::LivenClient;

    let (auth_mode, auth_token) = if args.auth_key {
        ("auth_key", BENCH_AUTH_RAW_KEY)
    } else {
        ("none", "bench")
    };
    let mut connected = Vec::with_capacity(clients);
    for _ in 0..clients {
        connected.push(
            LivenClient::connect_with_auth_mode(addr, auth_token, auth_mode)
                .await
                .expect("connect write client"),
        );
    }

    let total = args.tcp_writes;
    let per = total / clients;
    let rem = total % clients;
    let start_idx = write_counter.load(Ordering::SeqCst);
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(clients);
    for (t, mut client) in connected.into_iter().enumerate() {
        let count = per + usize::from(t < rem);
        let args = args.clone();
        let write_counter = write_counter.clone();
        tasks.push(tokio::spawn(async move {
            let base = if count == 0 {
                write_counter.load(Ordering::SeqCst)
            } else {
                write_counter.fetch_add(count as u64, Ordering::SeqCst)
            };
            let mut local = Vec::with_capacity(count);
            let mut err = 0u64;
            for j in 0..count {
                let idx = base as usize + j;
                let key = format!("{:0width$x}", idx, width = args.key_len);
                let value = value_for(idx, args.value_size, args.seed);
                let t0 = Instant::now();
                let res = client
                    .insert(TCP_WRITE_STREAM, &key, serde_json::Value::String(value))
                    .await;
                local.push(t0.elapsed().as_nanos() as u64);
                if res.is_err() {
                    err += 1;
                }
            }
            (local, err)
        }));
    }
    let joined = join_all(tasks).await;
    let mut all = Vec::with_capacity(total);
    let mut errors = 0u64;
    for r in joined {
        let (mut v, e) = r.expect("write client task panicked");
        all.append(&mut v);
        errors += e;
    }
    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();

    // Verify a bounded sample outside the timed window.
    let mut verify_mismatches = 0u64;
    if total > 0 {
        let mut verify = LivenClient::connect_with_auth_mode(addr, auth_token, auth_mode)
            .await
            .expect("connect verify client");
        let samples = total.min(64);
        let stride = (total / samples).max(1);
        for i in (0..total).step_by(stride).take(samples) {
            let idx = start_idx as usize + i;
            let key = format!("{:0width$x}", idx, width = args.key_len);
            let expected = value_for(idx, args.value_size, args.seed);
            match verify.get(TCP_WRITE_STREAM, &key).await {
                Ok(recs) => {
                    if recs.len() != 1
                        || !matches!(&recs[0].value, DataValue::String(s) if s.as_str() == expected.as_str())
                    {
                        verify_mismatches += 1;
                    }
                }
                Err(_) => verify_mismatches += 1,
            }
        }
    }

    PhaseResult {
        phase: "write".to_string(),
        mode: "tcp".to_string(),
        threads,
        clients,
        pattern: "write".to_string(),
        warm: "n/a".to_string(),
        ops: total as u64,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: total as f64 / elapsed.as_secs_f64().max(1e-9),
        latency: lat_from_values(&all),
        mismatches: errors + verify_mismatches,
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
    }
}

// ── Query phase ──────────────────────────────────────────────────────────────

fn measure_query(
    engine: &StorageEngine,
    dataset_records: usize,
    name: &str,
    work_kind: &str,
    work_records: usize,
    query: Query,
    validate: impl Fn(&[Record]) -> bool,
) -> QueryResult {
    // Untimed correctness/expected-shape check.
    let expected = execute_query(engine, &query).expect("query precheck");
    let expected_returned = expected.len();
    let mut mismatches = u64::from(!validate(&expected));
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let result = execute_query(engine, &query);
    let elapsed = started.elapsed();
    let cpu_end = cpu_time_ns();
    match result {
        Ok(rows) => {
            if rows.len() != expected_returned || !validate(&rows) {
                mismatches += 1;
            }
        }
        Err(_) => mismatches += 1,
    }
    QueryResult {
        name: name.to_string(),
        mode: "embedded".to_string(),
        dataset_records,
        work_kind: work_kind.to_string(),
        work_records,
        returned_records: expected_returned,
        elapsed_s: elapsed.as_secs_f64(),
        ops_per_s: 1.0 / elapsed.as_secs_f64().max(1e-9),
        work_records_per_s: work_records as f64 / elapsed.as_secs_f64().max(1e-9),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed.as_secs_f64()),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        mismatches,
    }
}

fn run_query_phase(engine: &Arc<StorageEngine>, args: &Args) -> Vec<QueryResult> {
    let dataset_records = args.records;
    let mut out = Vec::new();

    let full_scan = Query::Pipeline(vec![PipelineStage::From {
        stream_name: STREAM.to_string(),
    }]);
    out.push(measure_query(
        engine,
        dataset_records,
        "full_scan",
        "records_scanned",
        dataset_records,
        full_scan,
        |rows| rows.len() == dataset_records,
    ));

    let filter_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: STREAM.to_string(),
        },
        PipelineStage::Filter {
            expr: FilterExpr::Simple {
                field: "key".to_string(),
                operator: Op::EndsWith,
                value: DataValue::String("a".to_string()),
            },
        },
    ]);
    let pre = execute_query(engine, &filter_query).expect("filter precheck");
    let filter_expected = pre.len();
    assert!(filter_expected > 0, "filter query matched no rows");
    out.push(measure_query(
        engine,
        dataset_records,
        "filter_key_suffix",
        "records_scanned",
        dataset_records,
        filter_query,
        |rows| rows.len() == filter_expected,
    ));

    // Timestamp range query pushed down through the timestamp index. Capture
    // real record timestamps from the fixture (the engine assigns them).
    let fixture = engine
        .scan_live_stream(STREAM, usize::MAX)
        .expect("timestamp fixture scan");
    let mut stamps: Vec<i64> = fixture.iter().map(|r| r.timestamp).collect();
    stamps.sort_unstable();
    let min_ts = stamps[0];
    let max_ts = *stamps.last().unwrap();
    let mid_ts = stamps[stamps.len() / 2];
    let range_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: STREAM.to_string(),
        },
        PipelineStage::Filter {
            expr: FilterExpr::And {
                left: Box::new(FilterExpr::Simple {
                    field: "timestamp".to_string(),
                    operator: Op::GtEq,
                    value: DataValue::Int(mid_ts),
                }),
                right: Box::new(FilterExpr::Simple {
                    field: "timestamp".to_string(),
                    operator: Op::LtEq,
                    value: DataValue::Int(max_ts),
                }),
            },
        },
    ]);
    let range_pre = execute_query(engine, &range_query).expect("range precheck");
    let range_expected = range_pre.len();
    assert!(
        range_expected > 0,
        "time range matched no rows (min={min_ts}, max={max_ts})"
    );
    out.push(measure_query(
        engine,
        dataset_records,
        "time_range",
        "records_returned",
        range_expected,
        range_query,
        |rows| rows.len() == range_expected,
    ));

    let count_query = Query::Pipeline(vec![
        PipelineStage::From {
            stream_name: STREAM.to_string(),
        },
        PipelineStage::Count,
    ]);
    out.push(measure_query(
        engine,
        dataset_records,
        "aggregate_count",
        "records_scanned",
        dataset_records,
        count_query,
        |rows| {
            matches!(rows, [r] if matches!(&r.value, DataValue::UInt(v) if *v as usize == dataset_records))
        },
    ));

    out
}

// ── Output ───────────────────────────────────────────────────────────────────

fn markdown(result: &RunResult) -> String {
    let mut s = String::new();
    s.push_str("# Liven load benchmark\n\n");
    s.push_str(&format!(
        "- utc: `{}`\n- commit: `{}`{}\n- version: `{}`\n- rustc: `{}`\n- profile: `{}`\n- arch: `{}`\n- rustflags: `{}`\n- features: `{}`\n- cpu: `{}` ({} cores)\n- ram_mb: {}\n- os: `{}`\n- filesystem: `{}`\n- storage: `{}`\n- sync_mode: `{}`\n- integrity: `{}`\n- encryption: `{}`\n- tcp_server_threads: {}\n- args: `{}`\n- command: `{}`\n\n",
        result.meta.utc,
        result.meta.commit,
        if result.meta.dirty { " (dirty)" } else { "" },
        result.meta.version,
        result.meta.rustc,
        result.meta.profile,
        result.meta.arch,
        result.meta.rustflags,
        result.meta.features,
        result.meta.cpu,
        result.meta.cores,
        result.meta.ram_mb,
        result.meta.os,
        result.meta.filesystem,
        result.meta.storage,
        result.meta.sync_mode,
        result.meta.integrity,
        result.meta.encryption,
        result.meta.server_threads,
        result.meta.args,
        result.meta.command
    ));

    s.push_str("## Summary\n\n");
    s.push_str(
        "| phase | mode | threads | clients | ops/s | p50 | p95 | p99 | p99.9 | max | CPU % | RSS after (MB) | peak RSS (MB) | mismatches |\n",
    );
    s.push_str("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    let fmt_row = |phase: &str,
                   mode: &str,
                   threads: usize,
                   clients: usize,
                   ops_per_s: f64,
                   lat: &Lat,
                   cpu: f64,
                   rss: u64,
                   peak: u64,
                   mismatches: u64|
     -> String {
        format!(
            "| {phase} | {mode} | {threads} | {clients} | {ops_per_s:.0} | {} | {} | {} | {} | {} | {cpu:.1} | {:.1} | {:.1} | {mismatches} |\n",
            fmt_ns(lat.p50_ns),
            fmt_ns(lat.p95_ns),
            fmt_ns(lat.p99_ns),
            fmt_ns(lat.p999_ns),
            fmt_ns(lat.max_ns),
            rss as f64 / 1_048_576.0,
            peak as f64 / 1_048_576.0
        )
    };
    if let Some(ins) = &result.insert {
        s.push_str(&fmt_row(
            "insert",
            "-",
            0,
            0,
            ins.ops_per_s,
            &ins.batch_latency,
            ins.cpu_utilization_pct,
            ins.rss_bytes,
            ins.peak_rss_bytes,
            0,
        ));
    }
    if let Some(rec) = &result.recover {
        s.push_str(&format!(
            "| recover (snapshot) | - | - | - | - | - | - | - | - | - | - | {:.1} | {:.1} | 0 |\n| recover (log replay) | - | - | - | - | - | - | - | - | - | {:.1} | {:.1} | {:.1} | 0 |\n",
            rec.snapshot_rss_after_bytes as f64 / 1_048_576.0,
            rec.snapshot_peak_rss_bytes as f64 / 1_048_576.0,
            rec.log_replay_cpu_utilization_pct,
            rec.log_replay_rss_after_bytes as f64 / 1_048_576.0,
            rec.log_replay_peak_rss_bytes as f64 / 1_048_576.0
        ));
    }
    for r in result.reads.iter().chain(result.writes.iter()) {
        s.push_str(&fmt_row(
            &r.phase,
            &r.mode,
            r.threads,
            r.clients,
            r.ops_per_s,
            &r.latency,
            r.cpu_utilization_pct,
            r.rss_after_bytes,
            r.peak_rss_bytes,
            r.mismatches,
        ));
    }
    for m in &result.mixed {
        s.push_str(&fmt_row(
            "mixed",
            &m.mode,
            m.threads,
            m.clients,
            m.ops_per_s,
            &m.read_latency,
            m.cpu_utilization_pct,
            m.rss_after_bytes,
            m.peak_rss_bytes,
            m.errors,
        ));
    }

    if !result.queries.is_empty() {
        s.push_str("\n## Queries (embedded)\n\n");
        s.push_str("| query | dataset | dataset records | work | returned | elapsed ms | ops/s | work/s | CPU % | RSS MB | peak RSS MB | mismatches |\n");
        s.push_str("|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
        for q in &result.queries {
            s.push_str(&format!(
                "| {} | {} | {} | {} {} | {} | {:.3} | {:.2} | {:.0} | {:.1} | {:.1} | {:.1} | {}\n",
                q.name,
                q.mode,
                q.dataset_records,
                q.work_records,
                q.work_kind,
                q.returned_records,
                q.elapsed_s * 1000.0,
                q.ops_per_s,
                q.work_records_per_s,
                q.cpu_utilization_pct,
                q.rss_after_bytes as f64 / 1_048_576.0,
                q.peak_rss_bytes as f64 / 1_048_576.0,
                q.mismatches
            ));
        }
    }

    if let Some(ins) = &result.insert {
        s.push_str("\n## Insert\n\n");
        s.push_str(&format!(
            "- records: {}, batch: {}, elapsed: {:.3}s\n- ops/s: {:.0}, logical MB/s: {:.2}, disk MB/s: {:.2}\n- batch p50/p95/p99/p99.9/max: {} / {} / {} / {} / {}\n- segments: {}, segment bytes: {}, dir bytes: {}\n- rss before/after: {} / {} bytes, peak: {} bytes, CPU: {:.1}%, index_ram_bytes: {}, skipmap_len: {}\n",
            ins.records,
            ins.batch,
            ins.elapsed_s,
            ins.ops_per_s,
            ins.logical_mb_per_s,
            ins.disk_mb_per_s,
            fmt_ns(ins.batch_latency.p50_ns),
            fmt_ns(ins.batch_latency.p95_ns),
            fmt_ns(ins.batch_latency.p99_ns),
            fmt_ns(ins.batch_latency.p999_ns),
            fmt_ns(ins.batch_latency.max_ns),
            ins.disk_segments,
            ins.disk_bytes,
            ins.dir_bytes,
            ins.rss_before_bytes,
            ins.rss_bytes,
            ins.peak_rss_bytes,
            ins.cpu_utilization_pct,
            ins.index_ram_bytes,
            ins.skipmap_len
        ));
    }

    if let Some(rec) = &result.recover {
        s.push_str("\n## Recovery\n\n");
        s.push_str(&format!(
            "- snapshot open: {:.3}s (watermark {:?}, snapshot bytes {})\n- snapshot rss before/after/peak: {} / {} / {} bytes\n- log replay + index rebuild: {:.3}s (watermark {:?}, CPU {:.1}%)\n- replay rss before/after/peak: {} / {} / {} bytes\n- index_ram_bytes: {}, segments: {}, segment bytes: {}, dir bytes: {}, skipmap_len: {}\n",
            rec.snapshot_open_s,
            rec.snapshot_watermark,
            rec.snapshot_bytes,
            rec.snapshot_rss_before_bytes,
            rec.snapshot_rss_after_bytes,
            rec.snapshot_peak_rss_bytes,
            rec.log_replay_s,
            rec.log_replay_watermark,
            rec.log_replay_cpu_utilization_pct,
            rec.log_replay_rss_before_bytes,
            rec.log_replay_rss_after_bytes,
            rec.log_replay_peak_rss_bytes,
            rec.index_ram_bytes,
            rec.disk_segments,
            rec.disk_bytes,
            rec.dir_bytes,
            rec.skipmap_len
        ));
    }

    s.push_str("\n## Notes\n\n");
    for n in &result.notes {
        s.push_str(&format!("- {n}\n"));
    }
    s
}

fn print_summary(result: &RunResult) {
    println!(
        "\n{:<10} {:<10} {:>8} {:>8} {:>12} {:>10} {:>10} {:>10} {:>10}",
        "phase", "mode", "threads", "clients", "ops/s", "p50", "p95", "p99", "p99.9"
    );
    if let Some(ins) = &result.insert {
        println!(
            "{:<10} {:<10} {:>8} {:>8} {:>12.0} {:>10} {:>10} {:>10} {:>10}",
            "insert",
            "-",
            "-",
            "-",
            ins.ops_per_s,
            fmt_ns(ins.batch_latency.p50_ns),
            fmt_ns(ins.batch_latency.p95_ns),
            fmt_ns(ins.batch_latency.p99_ns),
            fmt_ns(ins.batch_latency.p999_ns)
        );
    }
    if result.recover.is_some() {
        println!("{:<10} {:<10} {:>8} {:>8}", "recover", "-", "-", "-");
    }
    for r in result.reads.iter().chain(result.writes.iter()) {
        println!(
            "{:<10} {:<10} {:>8} {:>8} {:>12.0} {:>10} {:>10} {:>10} {:>10}",
            r.phase,
            r.mode,
            r.threads,
            r.clients,
            r.ops_per_s,
            fmt_ns(r.latency.p50_ns),
            fmt_ns(r.latency.p95_ns),
            fmt_ns(r.latency.p99_ns),
            fmt_ns(r.latency.p999_ns)
        );
    }
    for m in &result.mixed {
        println!(
            "{:<10} {:<10} {:>8} {:>8} {:>12.0} {:>10} {:>10} {:>10} {:>10}",
            "mixed",
            m.mode,
            m.threads,
            m.clients,
            m.ops_per_s,
            fmt_ns(m.read_latency.p50_ns),
            fmt_ns(m.read_latency.p95_ns),
            fmt_ns(m.read_latency.p99_ns),
            fmt_ns(m.read_latency.p999_ns)
        );
    }
    for q in &result.queries {
        println!(
            "QUERY {:<20} {:>12.0} {}/s (returned {})",
            q.name, q.work_records_per_s, q.work_kind, q.returned_records
        );
    }
}

fn write_outputs(result: &RunResult, out_dir: &Path) -> std::io::Result<(PathBuf, PathBuf)> {
    let dir = if out_dir.is_absolute() {
        out_dir.to_path_buf()
    } else {
        Path::new(env!("CARGO_MANIFEST_DIR")).join(out_dir)
    };
    std::fs::create_dir_all(&dir)?;
    let stem = if result.meta.tag.is_empty() {
        format!("{}-{}", result.meta.date, result.meta.commit)
    } else {
        format!(
            "{}-{}-{}",
            result.meta.date, result.meta.commit, result.meta.tag
        )
    };
    let json_path = dir.join(format!("{stem}.json"));
    let md_path = dir.join(format!("{stem}.md"));
    std::fs::write(&json_path, serde_json::to_string_pretty(result).unwrap())?;
    std::fs::write(&md_path, markdown(result))?;
    Ok((json_path, md_path))
}

// ── Main ─────────────────────────────────────────────────────────────────────

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };

    let date = cmd_stdout("date", &["-u", "+%Y-%m-%d"]).unwrap_or_else(|| "1970-01-01".to_string());
    let utc =
        cmd_stdout("date", &["-u", "+%Y-%m-%dT%H:%M:%SZ"]).unwrap_or_else(|| "unknown".to_string());

    let (run_dir, data_dir) = match &args.data_dir {
        Some(d) => {
            if !d.exists() {
                eprintln!("error: --data-dir does not exist: {}", d.display());
                std::process::exit(2);
            }
            (d.clone(), d.clone())
        }
        None => {
            let dir = std::env::temp_dir().join(format!(
                "liven_load_bench_{}_{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            let data = dir.join("data");
            std::fs::create_dir_all(&data).expect("create temp data dir");
            (dir, data)
        }
    };

    // The server writes liven.status into its cwd; keep it inside the run dir.
    let original_cwd = std::env::current_dir().ok();
    if args.mode == Mode::Tcp && std::env::set_current_dir(&run_dir).is_err() {
        eprintln!("warning: could not chdir to {}", run_dir.display());
    }

    let mut notes = Vec::new();
    notes.push("insert uses StorageEngine::append_batch directly in both modes; TCP measures the read-path overhead on top.".to_string());
    notes.push(format!(
        "background compaction disabled (thresholds: segments={}, bytes={}); segment_mb={}, max_fds={}, max_index_ram_mb={}",
        usize::MAX,
        u64::MAX,
        args.segment_mb,
        args.max_fds,
        args.max_index_ram_mb
    ));
    notes.push(format!(
        "key_len={} value_size={} batch={} seed={}",
        args.key_len, args.value_size, args.batch, args.seed
    ));
    if args.warm == Warm::Cold {
        notes.push("cold: cache-drop attempted before each thread/client run".to_string());
    } else {
        notes.push("hot: one untimed warmup pass over all keys before the read sweep".to_string());
    }
    notes.push("writes use the durable default sync_mode=always, integrity enabled at corruption level, encryption off (unless noted)".to_string());
    notes.push(format!(
        "TCP server runtime worker_threads={} (available cores by default); client runtime threads are recorded per row",
        if args.server_threads > 0 {
            args.server_threads
        } else {
            std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2).max(2)
        }
    ));
    notes.push(syscall_note());
    notes.push("flamegraph: see bench-results/flamegraph-* (generated separately with cargo flamegraph/sample)".to_string());

    let keys: Vec<String> = (0..args.records)
        .map(|i| key_for(i, args.key_len))
        .collect();
    let values: Vec<String> = (0..args.records)
        .map(|i| value_for(i, args.value_size, args.seed))
        .collect();
    let keys = Arc::new(keys);
    let values = Arc::new(values);
    let cdf = if args.read_pattern == ReadPattern::Zipf {
        Some(build_zipf_cdf(args.records))
    } else {
        None
    };

    let mut insert_result = None;
    let mut recover_result = None;
    let mut engine: StorageEngine;

    if args.skip_insert {
        notes.push(
            "skip-insert: using existing --data-dir; insert and recover phases skipped".to_string(),
        );
        engine = match open_engine(&data_dir, &args) {
            Ok(e) => e,
            Err(e) => {
                eprintln!("error: open_engine failed: {e}");
                std::process::exit(1);
            }
        };
    } else {
        engine = match open_engine(&data_dir, &args) {
            Ok(e) => e,
            Err(e) => {
                eprintln!("error: open_engine failed: {e}");
                std::process::exit(1);
            }
        };
        let ins = run_insert(&engine, &data_dir, &keys, &values, &args);
        println!(
            "INSERT: {:.0} ops/s, {:.2} MB/s logical, batch p50 {} p99 {} p99.9 {}, disk {} segments / {} bytes",
            ins.ops_per_s,
            ins.logical_mb_per_s,
            fmt_ns(ins.batch_latency.p50_ns),
            fmt_ns(ins.batch_latency.p99_ns),
            fmt_ns(ins.batch_latency.p999_ns),
            ins.disk_segments,
            ins.disk_bytes
        );
        insert_result = Some(ins);
        match run_recover(engine, &data_dir, &args) {
            Ok((e, rec)) => {
                println!(
                    "RECOVER: snapshot open {:.3}s (watermark {:?}, {} bytes); log replay {:.3}s (watermark {:?}), skipmap_len={}, rss {} -> {}",
                    rec.snapshot_open_s,
                    rec.snapshot_watermark,
                    rec.snapshot_bytes,
                    rec.log_replay_s,
                    rec.log_replay_watermark,
                    rec.skipmap_len,
                    rec.log_replay_rss_before_bytes,
                    rec.log_replay_rss_after_bytes
                );
                recover_result = Some(rec);
                engine = e;
            }
            Err(e) => {
                eprintln!("error: recover failed: {e}");
                std::process::exit(1);
            }
        }
    }

    if args.warm == Warm::Hot {
        warmup_embedded(&engine, &keys);
    }

    let engine = Arc::new(engine);
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    let mut queries = Vec::new();
    let mut mixed = Vec::new();
    let mix_counter = Arc::new(AtomicU64::new(0));
    let write_counter = Arc::new(AtomicU64::new(0));
    let tcp_write_counter = Arc::new(AtomicU64::new(0));

    match args.mode {
        Mode::Embedded => {
            if args.queries {
                queries = run_query_phase(&engine, &args);
                for q in &queries {
                    println!(
                        "QUERY {}: {} rows in {:.3}s, {:.0} {}/s, mismatches {}",
                        q.name,
                        q.returned_records,
                        q.elapsed_s,
                        q.work_records_per_s,
                        q.work_kind,
                        q.mismatches
                    );
                }
            }
            for &threads in &args.threads {
                if args.warm == Warm::Cold {
                    let note = try_drop_caches();
                    if !notes.iter().any(|n| n == &note) {
                        notes.push(note);
                    }
                }
                let r = run_embedded_reads(&engine, &keys, &values, &args, threads, cdf.clone());
                println!(
                    "READ embedded threads={threads}: {:.0} ops/s, p50 {} p95 {} p99 {} p99.9 {}, mismatches {}",
                    r.ops_per_s,
                    fmt_ns(r.latency.p50_ns),
                    fmt_ns(r.latency.p95_ns),
                    fmt_ns(r.latency.p99_ns),
                    fmt_ns(r.latency.p999_ns),
                    r.mismatches
                );
                reads.push(r);
            }

            if args.mixed {
                for &threads in &args.threads {
                    let m = run_embedded_mixed(
                        &engine,
                        &keys,
                        &values,
                        &args,
                        threads,
                        cdf.clone(),
                        mix_counter.clone(),
                    );
                    println!(
                        "MIXED embedded threads={threads}: {:.0} ops/s ({} reads / {} writes), p99 read {} write {}",
                        m.ops_per_s,
                        m.reads,
                        m.writes,
                        fmt_ns(m.read_latency.p99_ns),
                        fmt_ns(m.write_latency.p99_ns)
                    );
                    mixed.push(m);
                }
            }

            if args.concurrent_writes > 0 {
                for &threads in &args.threads {
                    let r = run_embedded_writes(&engine, &args, threads, &write_counter);
                    println!(
                        "WRITE embedded threads={threads}: {:.0} ops/s, p50 {} p95 {} p99 {} p99.9 {}, mismatches {}",
                        r.ops_per_s,
                        fmt_ns(r.latency.p50_ns),
                        fmt_ns(r.latency.p95_ns),
                        fmt_ns(r.latency.p99_ns),
                        fmt_ns(r.latency.p999_ns),
                        r.mismatches
                    );
                    writes.push(r);
                }
            }
        }
        Mode::Tcp => {
            #[cfg(feature = "server")]
            {
                let (port, _server_handle) = start_tcp_server(engine.clone(), &data_dir, &args);
                let addr = format!("127.0.0.1:{port}");

                for (&threads, &clients) in args.threads.iter().zip(args.clients.iter()) {
                    if args.warm == Warm::Cold {
                        let note = try_drop_caches();
                        if !notes.iter().any(|n| n == &note) {
                            notes.push(note);
                        }
                    }
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(threads.max(1))
                        .enable_all()
                        .build()
                        .expect("client runtime");
                    let r = rt.block_on(run_tcp_reads_once(
                        &addr,
                        &keys,
                        &values,
                        &args,
                        threads,
                        clients,
                        cdf.clone(),
                    ));
                    rt.shutdown_timeout(Duration::from_secs(1));
                    println!(
                        "READ tcp threads={threads} clients={clients}: {:.0} ops/s, p50 {} p95 {} p99 {} p99.9 {}, mismatches {}",
                        r.ops_per_s,
                        fmt_ns(r.latency.p50_ns),
                        fmt_ns(r.latency.p95_ns),
                        fmt_ns(r.latency.p99_ns),
                        fmt_ns(r.latency.p999_ns),
                        r.mismatches
                    );
                    reads.push(r);
                }

                if args.mixed {
                    for (&threads, &clients) in args.threads.iter().zip(args.clients.iter()) {
                        let rt = tokio::runtime::Builder::new_multi_thread()
                            .worker_threads(threads.max(1))
                            .enable_all()
                            .build()
                            .expect("client runtime");
                        let m = rt.block_on(run_tcp_mixed(
                            &addr,
                            &keys,
                            &values,
                            &args,
                            threads,
                            clients,
                            cdf.clone(),
                            mix_counter.clone(),
                        ));
                        rt.shutdown_timeout(Duration::from_secs(1));
                        println!(
                            "MIXED tcp threads={threads} clients={clients}: {:.0} ops/s ({} reads / {} writes), p99 read {} write {}",
                            m.ops_per_s,
                            m.reads,
                            m.writes,
                            fmt_ns(m.read_latency.p99_ns),
                            fmt_ns(m.write_latency.p99_ns)
                        );
                        mixed.push(m);
                    }
                }

                if args.tcp_writes > 0 {
                    for (&threads, &clients) in args.threads.iter().zip(args.clients.iter()) {
                        let rt = tokio::runtime::Builder::new_multi_thread()
                            .worker_threads(threads.max(1))
                            .enable_all()
                            .build()
                            .expect("client runtime");
                        let r = rt.block_on(run_tcp_writes_once(
                            &addr,
                            &args,
                            threads,
                            clients,
                            &tcp_write_counter,
                        ));
                        rt.shutdown_timeout(Duration::from_secs(1));
                        println!(
                            "WRITE tcp threads={threads} clients={clients}: {:.0} ops/s, p50 {} p95 {} p99 {} p99.9 {}, mismatches {}",
                            r.ops_per_s,
                            fmt_ns(r.latency.p50_ns),
                            fmt_ns(r.latency.p95_ns),
                            fmt_ns(r.latency.p99_ns),
                            fmt_ns(r.latency.p999_ns),
                            r.mismatches
                        );
                        writes.push(r);
                    }
                }
            }
            #[cfg(not(feature = "server"))]
            {
                eprintln!(
                    "error: tcp mode requires the `server` feature (build with default features)"
                );
                std::process::exit(2);
            }
        }
    }

    let meta = Meta {
        utc,
        date,
        commit: git_commit(),
        dirty: git_dirty(),
        rustc: cmd_stdout("rustc", &["--version"]).unwrap_or_else(|| "unverified".to_string()),
        profile: if cfg!(debug_assertions) {
            "debug".to_string()
        } else {
            "release".to_string()
        },
        cpu: cpu_model(),
        cores: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0),
        ram_mb: total_ram_mb(),
        os: os_version(),
        filesystem: fs_type(&data_dir),
        storage: storage_type(),
        tag: args.tag.clone(),
        args: format!("{args:?}"),
        command: std::env::args().collect::<Vec<_>>().join(" "),
        version: env!("CARGO_PKG_VERSION").to_string(),
        arch: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
        rustflags: std::env::var("RUSTFLAGS").unwrap_or_else(|_| "<unset>".to_string()),
        features: format!(
            "server={} tls={} crypto={} pqc={} integrity={} test_hooks={}",
            cfg!(feature = "server"),
            cfg!(feature = "tls"),
            cfg!(feature = "crypto"),
            cfg!(feature = "pqc"),
            cfg!(feature = "integrity"),
            cfg!(feature = "test-hooks")
        ),
        sync_mode: "always (durable default)".to_string(),
        integrity: "enabled (level=corruption, verify_on_open=cheap, default)".to_string(),
        encryption: if args.auth_key {
            "off (auth_key mode enabled for TCP)".to_string()
        } else {
            "off".to_string()
        },
        server_threads: if args.server_threads > 0 {
            args.server_threads
        } else {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
                .max(2)
        },
    };

    let result = RunResult {
        meta,
        insert: insert_result,
        recover: recover_result,
        queries,
        reads,
        writes,
        mixed,
        notes,
    };

    let out_dir = args
        .out_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("bench-results"));
    let (json_path, md_path) = match write_outputs(&result, &out_dir) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: writing results: {e}");
            std::process::exit(1);
        }
    };

    print_summary(&result);
    println!("\nJSON: {}", json_path.display());
    println!("Markdown: {}", md_path.display());

    let failed = result.reads.iter().any(|r| r.mismatches > 0)
        || result.writes.iter().any(|r| r.mismatches > 0)
        || result.queries.iter().any(|q| q.mismatches > 0)
        || result.mixed.iter().any(|m| m.errors > 0);
    if failed {
        eprintln!("FAIL: read verification mismatches detected");
        std::process::exit(1);
    }

    if args.data_dir.is_none() && !args.keep_data {
        // Restore cwd before deleting the run dir when possible.
        if args.mode == Mode::Tcp
            && let Some(cwd) = original_cwd
        {
            let _ = std::env::set_current_dir(cwd);
        }
        let _ = std::fs::remove_dir_all(&run_dir);
    }
}
