//! Backup impact benchmark (Phase 2, increment 5a).
//!
//! Seeds a database of roughly `--mb` megabytes, then measures single-record
//! write latency from `--writers` threads twice: with no backup running, and
//! while one full backup of that data runs. Also reports the backup's cut
//! barrier (the only step that holds locks writes can wait on), its total
//! time and throughput, and a verified restore of the result.
//!
//! cargo bench --bench backup_bench -- [--mb 1024] [--writers 8] [--seconds 10]
//!     [--dir <scratch>] [--out <report.md>]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use liven::backup::BackupOptions;
use liven::restore::{RestoreOptions, restore_backup};
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;

struct Args {
    mb: u64,
    writers: usize,
    seconds: u64,
    dir: Option<PathBuf>,
    out: Option<PathBuf>,
}

fn parse_args() -> Args {
    let mut args = Args {
        mb: 1024,
        writers: 8,
        seconds: 10,
        dir: None,
        out: None,
    };
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--mb" => args.mb = iter.next().and_then(|v| v.parse().ok()).expect("--mb N"),
            "--writers" => {
                args.writers = iter
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--writers N")
            }
            "--seconds" => {
                args.seconds = iter
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--seconds N")
            }
            "--dir" => args.dir = iter.next().map(PathBuf::from),
            "--out" => args.out = iter.next().map(PathBuf::from),
            _ => {} // cargo bench passes --bench
        }
    }
    args
}

#[derive(Default)]
struct Latencies(Vec<u64>);

impl Latencies {
    fn pct(&mut self, p: f64) -> f64 {
        if self.0.is_empty() {
            return 0.0;
        }
        self.0.sort_unstable();
        let idx = ((self.0.len() as f64 - 1.0) * p).round() as usize;
        self.0[idx] as f64 / 1000.0
    }
    fn max(&self) -> f64 {
        self.0.iter().copied().max().unwrap_or(0) as f64 / 1000.0
    }
}

/// Run `writers` threads appending 1 KiB values until `stop` is set; return
/// per-write latencies in microseconds and the number of writes.
fn run_writers(
    engine: &Arc<StorageEngine>,
    writers: usize,
    stop: &Arc<AtomicBool>,
    tag: &str,
) -> Latencies {
    let handles: Vec<_> = (0..writers)
        .map(|w| {
            let engine = engine.clone();
            let stop = stop.clone();
            let tag = tag.to_string();
            std::thread::spawn(move || {
                let value = "w".repeat(1024);
                let mut lat = Vec::new();
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let t = Instant::now();
                    engine
                        .append(
                            "live",
                            &format!("{tag}-{w}-{i}"),
                            DataValue::String(value.clone()),
                            false,
                        )
                        .unwrap();
                    lat.push(t.elapsed().as_micros() as u64);
                    i += 1;
                }
                lat
            })
        })
        .collect();
    let mut all = Latencies::default();
    for h in handles {
        all.0.extend(h.join().unwrap());
    }
    all
}

fn main() {
    let args = parse_args();
    let scratch = match &args.dir {
        Some(d) => {
            std::fs::create_dir_all(d).unwrap();
            tempfile::tempdir_in(d).unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    };
    let data = scratch.path().join("data");
    let target = scratch.path().join("target");
    let restored = scratch.path().join("restored");

    let engine = Arc::new(
        StorageOptions::new(&data)
            .segment_size(64 * 1024 * 1024)
            .max_index_ram_bytes(1 << 30)
            .open()
            .unwrap(),
    );

    // Seed ~args.mb of 16 KiB values in batches (group commit, few fsyncs).
    let value = "s".repeat(16 * 1024);
    let records = args.mb * 1024 / 16;
    let seed_start = Instant::now();
    let mut next = 0u64;
    while next < records {
        let batch: Vec<_> = (next..(next + 256).min(records))
            .map(|i| {
                (
                    "seed".to_string(),
                    format!("k{i}"),
                    DataValue::String(value.clone()),
                )
            })
            .collect();
        next += batch.len() as u64;
        engine.append_batch(batch).unwrap();
    }
    let seed_secs = seed_start.elapsed().as_secs_f64();
    let data_bytes: u64 = std::fs::read_dir(&data)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("liven"))
        .map(|e| e.metadata().unwrap().len())
        .sum();
    eprintln!(
        "seeded {records} records, {:.0} MiB on disk in {seed_secs:.1}s",
        data_bytes as f64 / 1048576.0
    );

    // Baseline: no backup.
    let stop = Arc::new(AtomicBool::new(false));
    let timer = {
        let stop = stop.clone();
        let secs = args.seconds;
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(secs));
            stop.store(true, Ordering::Relaxed);
        })
    };
    let mut base = run_writers(&engine, args.writers, &stop, "base");
    timer.join().unwrap();
    let base_ops = base.0.len() as f64 / args.seconds as f64;

    // During one full backup: writers run until the backup finishes.
    let stop = Arc::new(AtomicBool::new(false));
    let backup = {
        let engine = engine.clone();
        let stop = stop.clone();
        let target = target.clone();
        std::thread::spawn(move || {
            // Let the writers reach steady state first.
            std::thread::sleep(Duration::from_millis(500));
            let report = engine.backup_to(&target, BackupOptions::default()).unwrap();
            stop.store(true, Ordering::Relaxed);
            report
        })
    };
    let during_start = Instant::now();
    let mut during = run_writers(&engine, args.writers, &stop, "during");
    let during_secs = during_start.elapsed().as_secs_f64();
    let report = backup.join().unwrap();
    let during_ops = during.0.len() as f64 / during_secs;

    // Verified restore of the result.
    let restore_start = Instant::now();
    restore_backup(&report.manifest_path, &restored, &RestoreOptions::default()).unwrap();
    let restore_secs = restore_start.elapsed().as_secs_f64();

    let backup_secs = report.total_micros as f64 / 1e6;
    let mib = report.bytes_copied as f64 / 1048576.0;
    let os = std::fs::read_to_string("/etc/os-release")
        .ok()
        .and_then(|s| {
            s.lines().find_map(|l| {
                l.strip_prefix("PRETTY_NAME=")
                    .map(|v| v.trim_matches('"').to_string())
            })
        })
        .unwrap_or_else(|| std::env::consts::OS.to_string());
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(0);

    let md = format!(
        "# Backup impact benchmark\n\n\
         Environment: {os}, {arch}, {cpus} CPUs, Rust {rustc}. Scratch: {scratch}.\n\n\
         Data: {records} records x 16 KiB = {data_mib:.0} MiB on disk (64 MiB segments). \
         Writers: {w} threads, 1 KiB single-record appends, fsync per group commit.\n\n\
         ## Write latency\n\n\
         | phase | writes | ops/s | p50 ms | p99 ms | p99.9 ms | max ms |\n\
         |---|---:|---:|---:|---:|---:|---:|\n\
         | no backup ({bs}s) | {bn} | {bo:.0} | {b50:.2} | {b99:.2} | {b999:.2} | {bmax:.2} |\n\
         | during backup ({ds:.1}s) | {dn} | {do_:.0} | {d50:.2} | {d99:.2} | {d999:.2} | {dmax:.2} |\n\n\
         ## Backup\n\n\
         | metric | value |\n|---|---:|\n\
         | cut barrier (locks writes can wait on) | {barrier:.3} ms |\n\
         | total backup time | {backup_secs:.2} s |\n\
         | bytes copied | {mib:.0} MiB |\n\
         | throughput | {tput:.0} MiB/s |\n\
         | sealed segments | {sealed} |\n\
         | verified restore (hash, copy, strict recovery) | {restore_secs:.2} s |\n",
        arch = std::env::consts::ARCH,
        rustc = option_env!("RUSTC_VERSION").unwrap_or("(see rustc --version)"),
        scratch = scratch.path().display(),
        data_mib = data_bytes as f64 / 1048576.0,
        w = args.writers,
        bs = args.seconds,
        bn = base.0.len(),
        bo = base_ops,
        b50 = base.pct(0.50),
        b99 = base.pct(0.99),
        b999 = base.pct(0.999),
        bmax = base.max(),
        ds = during_secs,
        dn = during.0.len(),
        do_ = during_ops,
        d50 = during.pct(0.50),
        d99 = during.pct(0.99),
        d999 = during.pct(0.999),
        dmax = during.max(),
        barrier = report.barrier_micros as f64 / 1000.0,
        tput = mib / backup_secs.max(1e-9),
        sealed = report.sealed_segments,
    );
    println!("{md}");
    if let Some(out) = &args.out {
        std::fs::write(out, &md).unwrap();
    }
}
