//! Phase 2 integrity benchmarks:
//!
//! ```sh
//! cargo bench --features test-hooks --bench integrity_bench -- --mode hash --mb 512
//! cargo bench --features test-hooks --bench integrity_bench -- --mode append --ops 20000
//! cargo bench --features test-hooks --bench integrity_bench -- --mode open --mb 1024 --verify cheap
//! cargo bench --features test-hooks --bench integrity_bench -- --mode open --mb 10240 --verify full
//! cargo bench --features test-hooks --bench integrity_bench -- --mode recover --records 1000000
//! ```

use liven::integrity::{
    Integrity, IntegrityEvent, IntegrityLevel, IntegrityOptions, VerifyOnOpen, hash_segment_file,
};
use liven::storage::StorageOptions;
use liven::types::DataValue;
use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Instant;

fn arg_value(args: &[String], name: &str, default: &str) -> String {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = arg_value(&args, "--mode", "hash");
    match mode.as_str() {
        "hash" => hash_bench(&args),
        "append" => append_bench(&args),
        "open" => open_bench(&args),
        "recover" => recover_bench(&args),
        "snapshot-latency" => snapshot_latency_bench(&args),
        other => {
            panic!("unknown --mode {other}; use hash, append, open, recover or snapshot-latency")
        }
    }
}

fn integrity_options(verify: VerifyOnOpen, scrub: bool) -> IntegrityOptions {
    IntegrityOptions {
        enabled: true,
        level: IntegrityLevel::Corruption,
        anchor_interval: 1_000_000,
        external_anchor_path: None,
        require_external_anchor: false,
        signing_key_path: None,
        signing_key_env: None,
        vault_signing: None,
        bootstrap: false,
        verify_on_open: verify,
        scrub,
        warn_only_read_only: true,
    }
}

fn hash_bench(args: &[String]) {
    let mb: u64 = arg_value(args, "--mb", "512").parse().unwrap();
    let runs: usize = arg_value(args, "--runs", "3").parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("00000000000000000001.liven");
    let mut file = fs::File::create(&path).unwrap();
    file.set_len(mb * 1024 * 1024).unwrap();
    // A v2 magic makes the scanner skip the 64-byte header. A huge declared
    // payload length stops the frame scan immediately, leaving a pure hash read.
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(b"LIVENv2\0").unwrap();
    file.seek(SeekFrom::Start(82)).unwrap();
    file.write_all(&u32::MAX.to_be_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);

    for run in 0..runs {
        let start = Instant::now();
        let sealed = hash_segment_file(&path, 1).unwrap();
        let secs = start.elapsed().as_secs_f64();
        println!(
            "hash run {}: {} MiB in {:.3}s = {:.1} MiB/s (hash {})",
            run + 1,
            mb,
            secs,
            mb as f64 / secs,
            sealed.content_hash[..4]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
    }
}

fn append_bench(args: &[String]) {
    let ops: usize = arg_value(args, "--ops", "20000").parse().unwrap();
    let integrity = arg_value(args, "--integrity", "on") == "on";
    let dir = tempfile::tempdir().unwrap();
    let mut options = StorageOptions::new(dir.path())
        .segment_size(64 * 1024 * 1024)
        .max_index_ram_bytes(256 * 1024 * 1024);
    #[cfg(feature = "test-hooks")]
    {
        options = options.sync_mode("off");
    }
    if integrity {
        options = options.integrity(integrity_options(VerifyOnOpen::Cheap, false));
    } else {
        options = options.integrity(IntegrityOptions {
            enabled: false,
            ..integrity_options(VerifyOnOpen::Cheap, false)
        });
    }
    let engine = options.open().unwrap();
    let value = DataValue::String("x".repeat(64));
    let start = Instant::now();
    for i in 0..ops {
        engine
            .append("bench", &format!("k{i}"), value.clone(), false)
            .unwrap();
    }
    let secs = start.elapsed().as_secs_f64();
    println!(
        "append: {} ops in {:.3}s = {:.0} ops/s (integrity={})",
        ops,
        secs,
        ops as f64 / secs,
        integrity
    );
}

fn open_bench(args: &[String]) {
    let mb: u64 = arg_value(args, "--mb", "1024").parse().unwrap();
    let verify = match arg_value(args, "--verify", "cheap").as_str() {
        "full" => VerifyOnOpen::Full,
        "off" => VerifyOnOpen::Off,
        _ => VerifyOnOpen::Cheap,
    };
    let target = tempfile::tempdir().unwrap();
    build_synthetic_db(target.path(), mb);
    let start = Instant::now();
    let engine = StorageOptions::new(target.path())
        .segment_size(64 * 1024 * 1024)
        .max_index_ram_bytes(256 * 1024 * 1024)
        .integrity(integrity_options(verify, false))
        .open()
        .unwrap_or_else(|e| panic!("open {} MiB ({verify:?}): {e}", mb));
    let secs = start.elapsed().as_secs_f64();
    println!(
        "open: {} MiB in {:.3}s = {:.1} MiB/s (verify={:?}, keys={})",
        mb,
        secs,
        mb as f64 / secs,
        verify,
        engine.live_key_count()
    );
    drop(engine);
}

fn recover_bench(args: &[String]) {
    let records: usize = arg_value(args, "--records", "1000000").parse().unwrap();
    let dir = tempfile::tempdir().unwrap();

    {
        let engine = recover_options(dir.path()).open().unwrap();
        let value = DataValue::String("x".repeat(64));
        let mut next = 0usize;
        while next < records {
            let end = (next + 10_000).min(records);
            let batch: Vec<(String, String, DataValue)> = (next..end)
                .map(|i| ("bench".to_string(), format!("k{i}"), value.clone()))
                .collect();
            engine.append_batch(batch).unwrap();
            next = end;
        }
    }

    // Clean drop writes a shutdown snapshot; remove it so this baseline truly
    // measures durable log replay + index reconstruction. Previously the
    // baseline reopen silently loaded the snapshot and the assertion below
    // contradicted the actual path being measured.
    let snapshots = dir.path().join("snapshots");
    if snapshots.exists() {
        fs::remove_dir_all(&snapshots).unwrap();
    }
    let start = Instant::now();
    let engine = recover_options(dir.path()).open().unwrap();
    let no_snapshot = start.elapsed().as_secs_f64();
    let keys = engine.live_key_count();
    assert!(
        engine.loaded_snapshot_watermark().is_none(),
        "baseline open must not use a snapshot"
    );
    drop(engine);

    {
        let engine = recover_options(dir.path()).open().unwrap();
        let path = engine.write_snapshot().unwrap().expect("snapshot");
        println!("snapshot written: {}", path.display());
    }

    let start = Instant::now();
    let engine = recover_options(dir.path()).open().unwrap();
    let with_snapshot = start.elapsed().as_secs_f64();
    let watermark = engine
        .loaded_snapshot_watermark()
        .expect("snapshot should load");
    assert_eq!(engine.live_key_count(), keys);
    drop(engine);

    println!(
        "recover: {records} records, {keys} keys: replay {no_snapshot:.3}s vs snapshot(watermark {watermark}) {with_snapshot:.3}s = {:.1}x",
        no_snapshot / with_snapshot
    );
}

fn percentile(latencies: &mut [u128], p: f64) -> u128 {
    latencies.sort_unstable();
    if latencies.is_empty() {
        return 0;
    }
    let idx = ((latencies.len() as f64 * p) as usize).min(latencies.len() - 1);
    latencies[idx]
}

fn measure_writes(engine: &liven::storage::StorageEngine, ops: usize, prefix: &str) -> Vec<u128> {
    let value = DataValue::String("y".repeat(64));
    let mut latencies = Vec::with_capacity(ops);
    for i in 0..ops {
        let start = Instant::now();
        engine
            .append("bench", &format!("{prefix}{i}"), value.clone(), false)
            .unwrap();
        latencies.push(start.elapsed().as_micros());
    }
    latencies
}

/// Measure write latency while a snapshot is taken. `--hold yes` re-enables the
/// old behaviour (holding `active_file` for the whole index scan) through the
/// test-hooks env var, so the two implementations can be compared directly.
fn snapshot_latency_bench(args: &[String]) {
    let records: usize = arg_value(args, "--records", "1000000").parse().unwrap();
    let ops: usize = arg_value(args, "--ops", "20000").parse().unwrap();
    let hold = arg_value(args, "--hold", "no") == "yes";
    if hold {
        // Safe: benchmark harness.
        unsafe { std::env::set_var("LIVEN_SNAPSHOT_HOLD_BARRIER", "1") };
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = recover_options(dir.path()).open().unwrap();
        let value = DataValue::String("x".repeat(64));
        let mut next = 0usize;
        while next < records {
            let end = (next + 10_000).min(records);
            let batch: Vec<(String, String, DataValue)> = (next..end)
                .map(|i| ("bench".to_string(), format!("k{i}"), value.clone()))
                .collect();
            engine.append_batch(batch).unwrap();
            next = end;
        }
    }
    let engine = std::sync::Arc::new(recover_options(dir.path()).open().unwrap());

    let mut control = measure_writes(&engine, ops, "c");
    let control_p50 = percentile(&mut control, 0.50);
    let control_p99 = percentile(&mut control, 0.99);
    let control_max = *control.last().unwrap_or(&0);

    let snapshotter = engine.clone();
    let handle = std::thread::spawn(move || {
        let start = Instant::now();
        let path = snapshotter.write_snapshot().unwrap();
        (start.elapsed(), path)
    });
    std::thread::sleep(std::time::Duration::from_millis(10));
    let mut during = measure_writes(&engine, ops, "d");
    let (snapshot_duration, path) = handle.join().unwrap();
    let during_p50 = percentile(&mut during, 0.50);
    let during_p99 = percentile(&mut during, 0.99);
    let during_max = *during.last().unwrap_or(&0);
    println!(
        "snapshot-latency: {records} keys, {ops} writes; hold_barrier={hold}, snapshot {:?} ({}); control p50 {control_p50}us p99 {control_p99}us max {control_max}us; during p50 {during_p50}us p99 {during_p99}us max {during_max}us",
        snapshot_duration,
        path.map(|p| p.display().to_string())
            .unwrap_or_else(|| "none".to_string())
    );
}

fn recover_options(dir: &Path) -> StorageOptions {
    let options = StorageOptions::new(dir)
        .segment_size(1024 * 1024)
        .max_index_ram_bytes(4 * 1024 * 1024 * 1024)
        .integrity(integrity_options(VerifyOnOpen::Cheap, false));
    #[cfg(feature = "test-hooks")]
    let options = options.sync_mode("off");
    options
}

fn build_synthetic_db(dir: &Path, total_mb: u64) {
    let template_dir = tempfile::tempdir().unwrap();
    let template = {
        let options = StorageOptions::new(template_dir.path())
            .segment_size(32 * 1024 * 1024)
            .max_index_ram_bytes(256 * 1024 * 1024);
        #[cfg(feature = "test-hooks")]
        let options = options.sync_mode("off");
        let engine = options
            .integrity(IntegrityOptions {
                enabled: false,
                ..integrity_options(VerifyOnOpen::Off, false)
            })
            .open()
            .unwrap();
        let big = DataValue::String("x".repeat(16 * 1024 * 1024));
        engine.append("bench", "big-0", big.clone(), false).unwrap();
        engine.append("bench", "big-1", big, false).unwrap();
        let files = segment_files(template_dir.path());
        let path = files
            .iter()
            .max_by_key(|p| fs::metadata(p).unwrap().len())
            .cloned()
            .expect("template segment");
        fs::read(&path).unwrap()
    };

    let copies = total_mb.div_ceil(16).max(1);
    let integrity = Integrity::open(dir, &integrity_options(VerifyOnOpen::Off, false))
        .unwrap()
        .manager
        .expect("integrity manager");
    for id in 1..=copies {
        let path = dir.join(format!("{id:020}.liven"));
        let mut bytes = template.clone();
        bytes[16..24].copy_from_slice(&id.to_be_bytes());
        let crc = crc32fast::hash(&bytes[..52]);
        bytes[52..56].copy_from_slice(&crc.to_be_bytes());
        fs::write(&path, &bytes).unwrap();
        let sealed = hash_segment_file(&path, id).unwrap();
        integrity
            .append_event(IntegrityEvent::SegmentSealed {
                segment_id: id,
                file_len: sealed.file_len,
                content_hash: sealed
                    .content_hash
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect(),
                first_seq: sealed.first_seq,
                last_seq: sealed.last_seq,
                frame_count: sealed.frame_count,
                format_version: sealed.format_version,
                reason: "bench".to_string(),
            })
            .unwrap();
    }
    integrity.anchor_now().unwrap();
}

fn segment_files(dir: &Path) -> Vec<std::path::PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("liven"))
        .collect()
}
