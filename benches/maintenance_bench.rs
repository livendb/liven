//! Compaction and retention benchmark at configurable dataset sizes.
//!
//! Usage:
//!   cargo bench --features full --bench maintenance_bench -- \
//!     --records 100000,500000 --runs 1 --segment-mb 4 --value-size 128
//!
//! Emits one JSON document per scenario on stdout (also human-readable lines)
//! so the campaign runner can compute medians across repeated processes.
//! Durability is the default `sync_mode=always`; integrity is enabled.

#[path = "common/mod.rs"]
mod common;

use common::*;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use serde::Serialize;
use std::path::Path;
use std::time::{Duration, Instant};

const STREAM: &str = "maintenance";

struct Args {
    records: Vec<usize>,
    runs: usize,
    segment_mb: u64,
    value_size: usize,
    overwrite_pct: usize,
    delete_pct: usize,
    retention_age_ms: u64,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            records: vec![100_000],
            runs: 1,
            segment_mb: 4,
            value_size: 128,
            overwrite_pct: 25,
            delete_pct: 10,
            retention_age_ms: 100,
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
            "--records" => a.records = parse_list(&next("--records")?)?,
            "--runs" => {
                a.runs = next("--runs")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--segment-mb" => {
                a.segment_mb = next("--segment-mb")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--value-size" => {
                a.value_size = next("--value-size")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--overwrite-pct" => {
                a.overwrite_pct = next("--overwrite-pct")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--delete-pct" => {
                a.delete_pct = next("--delete-pct")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--retention-age-ms" => {
                a.retention_age_ms = next("--retention-age-ms")?
                    .parse()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
            }
            "--bench" => {}
            "--help" | "-h" => {
                println!(
                    "maintenance_bench [--records 100000,500000] [--runs 1] [--segment-mb 4] \
                     [--value-size 128] [--overwrite-pct 25] [--delete-pct 10] \
                     [--retention-age-ms 100]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    if a.runs == 0 {
        return Err("--runs must be > 0".to_string());
    }
    if a.overwrite_pct > 100 || a.delete_pct > 100 {
        return Err("percentages must be 0..=100".to_string());
    }
    Ok(a)
}

fn key_for(i: usize) -> String {
    format!("k{i:016}")
}

fn value_for(i: usize, generation: u8, size: usize) -> String {
    let mut s = format!("g{generation}:{i:016}:");
    while s.len() < size {
        s.push('x');
    }
    s.truncate(size.max(1));
    s
}

fn open_engine(dir: &Path, args: &Args) -> StorageEngine {
    StorageOptions::new(dir)
        .segment_size(args.segment_mb * 1024 * 1024)
        .max_index_ram_bytes(4 * 1024 * 1024 * 1024)
        .max_fds(256)
        .max_streams_per_namespace(64)
        .snapshot_interval_secs(0)
        .open()
        .expect("open maintenance fixture")
}

fn build_fixture(dir: &Path, args: &Args, records: usize) -> StorageEngine {
    let engine = open_engine(dir, args);
    const BATCH: usize = 1_000;
    let mut start = 0;
    while start < records {
        let end = (start + BATCH).min(records);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                (
                    STREAM.to_string(),
                    key_for(i),
                    DataValue::String(value_for(i, 1, args.value_size)),
                )
            })
            .collect();
        let expected = batch.len();
        assert_eq!(
            engine.append_batch(batch).expect("append fixture").len(),
            expected
        );
        start = end;
    }
    engine
}

fn segment_ids(dir: &Path) -> Vec<u64> {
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

#[derive(Serialize)]
struct CompactionResult {
    scenario: String,
    records: usize,
    live_keys_before: usize,
    live_keys_after: usize,
    overwritten: usize,
    deleted: usize,
    segments_before: usize,
    segments_after: usize,
    segment_bytes_before: u64,
    segment_bytes_after: u64,
    dir_bytes_before: u64,
    dir_bytes_after: u64,
    bytes_freed: i64,
    compact_s: f64,
    live_keys_per_s: f64,
    mb_reclaimed_per_s: f64,
    cpu_time_ns: u64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    index_ram_bytes: u64,
    mismatches: u64,
    setup_s: f64,
}

fn run_compaction(args: &Args, records: usize) -> CompactionResult {
    let dir = tempfile::Builder::new()
        .prefix("liven_maint_compact_")
        .tempdir()
        .expect("tempdir");
    let setup_started = Instant::now();
    let engine = build_fixture(dir.path(), args, records);

    let overwrite_count = records * args.overwrite_pct / 100;
    let delete_count = records * args.delete_pct / 100;
    const BATCH: usize = 1_000;
    let mut start = 0;
    while start < overwrite_count {
        let end = (start + BATCH).min(overwrite_count);
        let batch: Vec<(String, String, DataValue)> = (start..end)
            .map(|i| {
                (
                    STREAM.to_string(),
                    key_for(i),
                    DataValue::String(value_for(i, 2, args.value_size)),
                )
            })
            .collect();
        let expected = batch.len();
        assert_eq!(
            engine.append_batch(batch).expect("overwrite fixture").len(),
            expected
        );
        start = end;
    }
    let mut start = 0;
    let deleted_start = records.saturating_sub(delete_count);
    while start < delete_count {
        let end = (start + BATCH).min(delete_count);
        let keys: Vec<String> = (start..end).map(|i| key_for(deleted_start + i)).collect();
        let expected = keys.len();
        assert_eq!(
            engine
                .append_tombstone_batch(STREAM, &keys)
                .expect("delete fixture")
                .len(),
            expected
        );
        start = end;
    }
    let setup_s = setup_started.elapsed().as_secs_f64();

    let live_before = engine.live_key_count();
    let segments_before = segment_ids(dir.path());
    let (_, segment_bytes_before) = disk_stats(dir.path());
    let dir_bytes_before = dir_bytes(dir.path());
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    engine.compact().expect("compact");
    let compact_s = started.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    let live_after = engine.live_key_count();
    let segments_after = segment_ids(dir.path());
    let (_, segment_bytes_after) = disk_stats(dir.path());
    let dir_bytes_after = dir_bytes(dir.path());

    // Verify live and deleted samples.
    let mut mismatches = 0u64;
    let live_end = records.saturating_sub(delete_count);
    let samples: Vec<usize> = [
        0,
        overwrite_count / 2,
        live_end / 2,
        live_end.saturating_sub(1),
    ]
    .into_iter()
    .filter(|i| *i < live_end)
    .collect();
    for i in samples {
        match engine.get(STREAM, &key_for(i)) {
            Ok(Some(rec)) => {
                let generation = if i < overwrite_count { 2 } else { 1 };
                let expected = value_for(i, generation, args.value_size);
                if !matches!(&rec.value, DataValue::String(s) if s == &expected) {
                    mismatches += 1;
                }
            }
            _ => mismatches += 1,
        }
    }
    for i in deleted_start..records {
        if engine
            .get(STREAM, &key_for(i))
            .expect("get deleted")
            .is_some()
        {
            mismatches += 1;
        }
    }
    if live_before != live_after {
        mismatches += 1;
    }

    let bytes_freed = segment_bytes_before as i64 - segment_bytes_after as i64;
    CompactionResult {
        scenario: "compaction".to_string(),
        records,
        live_keys_before: live_before,
        live_keys_after: live_after,
        overwritten: overwrite_count,
        deleted: delete_count,
        segments_before: segments_before.len(),
        segments_after: segments_after.len(),
        segment_bytes_before,
        segment_bytes_after,
        dir_bytes_before,
        dir_bytes_after,
        bytes_freed,
        compact_s,
        live_keys_per_s: live_after as f64 / compact_s.max(1e-9),
        mb_reclaimed_per_s: bytes_freed.max(0) as f64 / 1_000_000.0 / compact_s.max(1e-9),
        cpu_time_ns: cpu_end.saturating_sub(cpu_start),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, compact_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        index_ram_bytes: engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::Relaxed),
        mismatches,
        setup_s,
    }
}

#[derive(Serialize)]
struct RetentionResult {
    scenario: String,
    records: usize,
    retention_age_ms: u64,
    checked_segments: usize,
    deleted_segments: usize,
    deleted_keys: usize,
    freed_bytes_reported: u64,
    segments_before: usize,
    segments_after: usize,
    segment_bytes_before: u64,
    segment_bytes_after: u64,
    dir_bytes_before: u64,
    dir_bytes_after: u64,
    elapsed_s: f64,
    records_per_s: f64,
    cpu_time_ns: u64,
    cpu_utilization_pct: f64,
    rss_before_bytes: u64,
    rss_after_bytes: u64,
    peak_rss_bytes: u64,
    mismatches: u64,
    setup_s: f64,
}

fn run_retention(args: &Args, records: usize) -> RetentionResult {
    let dir = tempfile::Builder::new()
        .prefix("liven_maint_retention_")
        .tempdir()
        .expect("tempdir");
    let setup_started = Instant::now();
    let engine = build_fixture(dir.path(), args, records);
    let live_before = engine.live_key_count();
    // Make every fixture timestamp older than the retention window.
    std::thread::sleep(Duration::from_millis(args.retention_age_ms + 50));
    engine.set_stream_retention(STREAM, Some(args.retention_age_ms));
    let setup_s = setup_started.elapsed().as_secs_f64();

    let segments_before = segment_ids(dir.path());
    let (_, segment_bytes_before) = disk_stats(dir.path());
    let dir_bytes_before = dir_bytes(dir.path());
    let rss_before = rss_bytes();
    let cpu_start = cpu_time_ns();
    let started = Instant::now();
    let report = engine.enforce_retention().expect("enforce_retention");
    let elapsed_s = started.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    let segments_after = segment_ids(dir.path());
    let (_, segment_bytes_after) = disk_stats(dir.path());
    let dir_bytes_after = dir_bytes(dir.path());

    let mut mismatches = 0u64;
    // Oldest inactive segments should expire; the active segment is retained.
    if engine
        .get(STREAM, &key_for(0))
        .expect("get oldest")
        .is_some()
    {
        mismatches += 1;
    }
    if engine
        .get(STREAM, &key_for(records - 1))
        .expect("get newest")
        .is_none()
    {
        mismatches += 1;
    }
    if report.deleted_segments == 0 || report.deleted_keys == 0 {
        mismatches += 1;
    }
    if engine.live_key_count() >= live_before {
        mismatches += 1;
    }
    let deleted_keys = report.deleted_keys;
    RetentionResult {
        scenario: "retention".to_string(),
        records,
        retention_age_ms: args.retention_age_ms,
        checked_segments: report.checked_segments,
        deleted_segments: report.deleted_segments,
        deleted_keys: report.deleted_keys,
        freed_bytes_reported: report.freed_bytes,
        segments_before: segments_before.len(),
        segments_after: segments_after.len(),
        segment_bytes_before,
        segment_bytes_after,
        dir_bytes_before,
        dir_bytes_after,
        elapsed_s,
        records_per_s: deleted_keys as f64 / elapsed_s.max(1e-9),
        cpu_time_ns: cpu_end.saturating_sub(cpu_start),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_bytes(),
        peak_rss_bytes: peak_rss_bytes(),
        mismatches,
        setup_s,
    }
}

fn main() {
    let args = parse_args().unwrap_or_else(|e| {
        eprintln!("error: {e}");
        std::process::exit(2);
    });
    println!(
        "maintenance_bench: version={} commit={}{} rustc=\"{}\" cpu=\"{}\" cores={} ram_mb={} os=\"{}\" arch={} command=\"{}\"",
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

    let mut failed = false;
    for records in &args.records {
        for run in 0..args.runs {
            let compaction = run_compaction(&args, *records);
            println!(
                "COMPACT records={} run={} live={} segments={}->{} bytes={}->{} time={:.3}s keys/s={:.0} cpu={:.1}% rss={}->{} peak={} mismatches={}",
                compaction.records,
                run + 1,
                compaction.live_keys_after,
                compaction.segments_before,
                compaction.segments_after,
                compaction.segment_bytes_before,
                compaction.segment_bytes_after,
                compaction.compact_s,
                compaction.live_keys_per_s,
                compaction.cpu_utilization_pct,
                compaction.rss_before_bytes,
                compaction.rss_after_bytes,
                compaction.peak_rss_bytes,
                compaction.mismatches
            );
            println!("JSON {}", serde_json::to_string(&compaction).unwrap());
            failed |= compaction.mismatches > 0;

            let retention = run_retention(&args, *records);
            println!(
                "RETENTION records={} run={} checked={} deleted_segments={} deleted_keys={} freed={} time={:.3}s keys/s={:.0} cpu={:.1}% rss={}->{} peak={} mismatches={}",
                retention.records,
                run + 1,
                retention.checked_segments,
                retention.deleted_segments,
                retention.deleted_keys,
                retention.freed_bytes_reported,
                retention.elapsed_s,
                retention.records_per_s,
                retention.cpu_utilization_pct,
                retention.rss_before_bytes,
                retention.rss_after_bytes,
                retention.peak_rss_bytes,
                retention.mismatches
            );
            println!("JSON {}", serde_json::to_string(&retention).unwrap());
            failed |= retention.mismatches > 0;
        }
    }
    if failed {
        eprintln!("FAIL: maintenance correctness mismatches detected");
        std::process::exit(1);
    }
}
