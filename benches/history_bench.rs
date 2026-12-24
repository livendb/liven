//! History scan benchmark: one stream, one key, and a timestamp range.
//!
//! Usage:
//!   cargo bench --bench history_bench -- --records 100000 --streams 10
//!
//! With no arguments it runs the full matrix (100k / 1M records x 1 / 10 / 100
//! streams). Uses `execute_query` so the same benchmark can be run against older
//! implementations for a before/after comparison.

use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::DataValue;
use std::time::{Duration, Instant};

struct Args {
    records: Vec<usize>,
    streams: Vec<usize>,
    runs: usize,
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
    let mut args = Args {
        records: vec![100_000, 1_000_000],
        streams: vec![1, 10, 100],
        runs: 3,
    };
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--records" => {
                args.records = parse_list(&iter.next().ok_or("--records needs a value")?)?
            }
            "--streams" => {
                args.streams = parse_list(&iter.next().ok_or("--streams needs a value")?)?
            }
            "--runs" => {
                args.runs = iter
                    .next()
                    .ok_or("--runs needs a value")?
                    .parse::<usize>()
                    .map_err(|e: std::num::ParseIntError| e.to_string())?
                    .max(1)
            }
            "--bench" => {}
            "--help" | "-h" => {
                println!(
                    "history_bench [--records 100000,1000000] [--streams 1,10,100] [--runs 3]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    Ok(args)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn write_range(
    engine: &StorageEngine,
    start: usize,
    end: usize,
    streams: usize,
    hot_versions: usize,
) {
    let mut written = start;
    while written < end {
        let chunk_end = (written + 1000).min(end);
        let mut batch = Vec::with_capacity(chunk_end - written);
        for i in written..chunk_end {
            let stream = if streams == 1 { 0 } else { i % streams };
            let key = if stream == 0 && i < hot_versions {
                "hot".to_string()
            } else {
                format!("k{i}")
            };
            batch.push((format!("s{stream}"), key, DataValue::String("x".repeat(32))));
        }
        engine.append_batch(batch).expect("append batch");
        written = chunk_end;
    }
}

fn build_engine(records: usize, streams: usize) -> (StorageEngine, tempfile::TempDir, i64) {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_bench_")
        .tempdir()
        .expect("tempdir");
    #[allow(unused_mut)]
    let mut options = StorageOptions::new(dir.path())
        .segment_size(64 * 1024 * 1024)
        .max_streams(streams.max(8))
        .max_index_ram_bytes(4 * 1024 * 1024 * 1024)
        .max_fds(64)
        .commit_drain_window_us(500);
    #[cfg(feature = "test-hooks")]
    {
        options = options.sync_mode("never");
    }
    let mut engine = options.open().expect("open engine");
    engine.set_max_scan_results(usize::MAX);

    let hot_versions = 50usize.min((records / streams).max(1));
    let split_at = records - (records / 10).max(1);
    write_range(&engine, 0, split_at, streams, hot_versions);
    std::thread::sleep(Duration::from_millis(3));
    let range_start = now_ms();
    write_range(&engine, split_at, records, streams, hot_versions);
    (engine, dir, range_start + 1)
}

fn measure(engine: &StorageEngine, query: &str, runs: usize) -> f64 {
    let parsed = parse_query(query).expect("parse query");
    let mut times = Vec::with_capacity(runs);
    for _ in 0..runs {
        let start = Instant::now();
        let result = execute_query(engine, &parsed).expect("execute");
        std::hint::black_box(result.len());
        times.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    times.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    times[times.len() / 2]
}

fn run_case(args: &Args, records: usize, streams: usize) {
    let (engine, _dir, range_start) = build_engine(records, streams);
    let stream_q = r#"from("s0") | history()"#;
    let key_q = r#"from("s0") | history() | filter(key == "hot")"#;
    let time_q = format!(r#"from("s0") | history() | filter(timestamp >= {range_start})"#);
    let stream_ms = measure(&engine, stream_q, args.runs);
    let key_ms = measure(&engine, key_q, args.runs);
    let time_ms = measure(&engine, &time_q, args.runs);
    println!("| {records} | {streams} | {stream_ms:.3} | {key_ms:.3} | {time_ms:.3} |");
}

fn main() {
    let args = parse_args().unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(2);
    });
    println!("| records | streams | history_stream_ms | history_key_ms | history_time_range_ms |");
    println!("|---:|---:|---:|---:|---:|");
    for &records in &args.records {
        for &streams in &args.streams {
            run_case(&args, records, streams);
        }
    }
}
