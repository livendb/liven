//! Shared measurement helpers for the custom (non-Criterion) benchmarks.
//!
//! Kept intentionally dependency-light: only std, serde and libc (already a
//! transitive dependency) for process CPU time and peak RSS on Unix.

#![allow(dead_code)]

use serde::Serialize;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Serialize, Clone, Default, Debug)]
pub struct Lat {
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub max_ns: u64,
}

pub fn lat_from_values(values: &[u64]) -> Lat {
    if values.is_empty() {
        return Lat::default();
    }
    let mut h = hdrhistogram::Histogram::<u64>::new(3).expect("histogram");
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

pub fn fmt_ns(ns: u64) -> String {
    if ns >= 1_000_000_000 {
        format!("{:.2}s", ns as f64 / 1_000_000_000.0)
    } else if ns >= 1_000_000 {
        format!("{:.2}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.2}µs", ns as f64 / 1_000.0)
    } else {
        format!("{}ns", ns)
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(target_os = "linux")]
pub fn rss_bytes() -> u64 {
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
        && let Some(pages) = statm.split_whitespace().nth(1)
        && let Ok(pages) = pages.parse::<u64>()
    {
        return pages * 4096;
    }
    0
}

#[cfg(target_os = "macos")]
pub fn rss_bytes() -> u64 {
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
pub fn rss_bytes() -> u64 {
    0
}

/// Peak resident set size (high-water mark) for the current process.
/// Returns 0 on unsupported platforms.
#[cfg(unix)]
pub fn peak_rss_bytes() -> u64 {
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut ru) != 0 {
            return rss_bytes();
        }
        #[cfg(target_os = "macos")]
        {
            // macOS reports ru_maxrss in bytes.
            ru.ru_maxrss as u64
        }
        #[cfg(not(target_os = "macos"))]
        {
            // Linux and the BSDs report KiB.
            ru.ru_maxrss as u64 * 1024
        }
    }
}

#[cfg(not(unix))]
pub fn peak_rss_bytes() -> u64 {
    rss_bytes()
}

/// Process CPU time (user + system) in nanoseconds. Includes all threads.
#[cfg(unix)]
pub fn cpu_time_ns() -> u64 {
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
pub fn cpu_time_ns() -> u64 {
    0
}

/// CPU utilization as a percentage of one core (100 = one fully busy core,
/// 800 = eight busy cores). Values above 100 are expected for multithreaded
/// phases.
pub fn cpu_utilization(cpu_ns_start: u64, cpu_ns_end: u64, elapsed_s: f64) -> f64 {
    if elapsed_s <= 0.0 {
        return 0.0;
    }
    let cpu_ns = cpu_ns_end.saturating_sub(cpu_ns_start);
    cpu_ns as f64 / (elapsed_s * 1e9) * 100.0
}

/// Snapshot of the resource counters around a measured phase.
#[derive(Serialize, Clone, Debug, Default)]
pub struct ResourceSample {
    pub elapsed_s: f64,
    pub cpu_time_ns: u64,
    pub cpu_utilization_pct: f64,
    pub rss_before_bytes: u64,
    pub rss_after_bytes: u64,
    pub peak_rss_bytes: u64,
}

pub fn sample_resources(
    cpu_start: u64,
    wall_start: std::time::Instant,
    rss_before: u64,
) -> ResourceSample {
    let elapsed_s = wall_start.elapsed().as_secs_f64();
    let cpu_end = cpu_time_ns();
    let rss_after = rss_bytes();
    ResourceSample {
        elapsed_s,
        cpu_time_ns: cpu_end.saturating_sub(cpu_start),
        cpu_utilization_pct: cpu_utilization(cpu_start, cpu_end, elapsed_s),
        rss_before_bytes: rss_before,
        rss_after_bytes: rss_after,
        peak_rss_bytes: peak_rss_bytes(),
    }
}

pub fn disk_stats(dir: &Path) -> (u64, u64) {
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

/// Total size of every regular file under `dir` (segments, snapshots, manifest).
pub fn dir_bytes(dir: &Path) -> u64 {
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

pub fn cmd_stdout(program: &str, args: &[&str]) -> Option<String> {
    std::process::Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn cpu_model() -> String {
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

pub fn total_ram_mb() -> u64 {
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

pub fn os_version() -> String {
    cmd_stdout("uname", &["-srm"]).unwrap_or_else(|| std::env::consts::OS.to_string())
}

pub fn fs_type(dir: &Path) -> String {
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

pub fn storage_type() -> String {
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

pub fn git_commit() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    cmd_stdout("git", &["-C", manifest, "rev-parse", "--short", "HEAD"])
        .unwrap_or_else(|| "unknown".to_string())
}

pub fn git_dirty() -> bool {
    let manifest = env!("CARGO_MANIFEST_DIR");
    std::process::Command::new("git")
        .args(["-C", manifest, "status", "--porcelain"])
        .output()
        .map(|o| !o.stdout.is_empty())
        .unwrap_or(false)
}

pub fn command_line() -> String {
    std::env::args().collect::<Vec<_>>().join(" ")
}

pub fn rustc_version() -> String {
    cmd_stdout("rustc", &["--version"]).unwrap_or_else(|| "unverified".to_string())
}

pub fn git_head_full() -> String {
    let manifest = env!("CARGO_MANIFEST_DIR");
    cmd_stdout("git", &["-C", manifest, "rev-parse", "HEAD"])
        .unwrap_or_else(|| "unknown".to_string())
}
