//! Clean-shutdown snapshots and periodic snapshot scheduling.
use liven::embed::{Liven, LivenConfig};
use liven::storage::StorageOptions;
use liven::types::DataValue;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

fn snapshot_files(dir: &Path) -> Vec<PathBuf> {
    let snapshots = dir.join("snapshots");
    let Ok(entries) = fs::read_dir(snapshots) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("snap"))
        .collect();
    files.sort();
    files
}

fn wait_for_snapshot(dir: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !snapshot_files(dir).is_empty() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn append_many(engine: &liven::storage::StorageEngine, prefix: &str, count: usize) {
    for i in 0..count {
        engine
            .append(
                "events",
                &format!("{prefix}-{i}"),
                DataValue::String(format!("value-{i}-{}", "x".repeat(100))),
                false,
            )
            .unwrap();
    }
}

#[test]
fn clean_close_writes_snapshot_that_loads_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageOptions::new(dir.path())
            .segment_size(512)
            .snapshot_interval_secs(0)
            .open()
            .unwrap();
        append_many(&engine, "clean", 20);
        assert!(snapshot_files(dir.path()).is_empty());
        // Drop is the clean shutdown path and writes the snapshot.
    }
    assert!(
        !snapshot_files(dir.path()).is_empty(),
        "clean close must write a snapshot"
    );

    let engine = StorageOptions::new(dir.path())
        .segment_size(512)
        .snapshot_interval_secs(0)
        .open()
        .unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_some(),
        "reopen must load the shutdown snapshot"
    );
    for i in 0..20 {
        assert!(
            engine
                .get("events", &format!("clean-{i}"))
                .unwrap()
                .is_some(),
            "clean-{i} lost"
        );
    }
}

#[test]
fn crash_child_entrypoint() {
    let Ok(dir) = std::env::var("LIVEN_TEST_CRASH_DIR") else {
        return;
    };
    let engine = StorageOptions::new(&dir)
        .segment_size(512)
        .snapshot_interval_secs(0)
        .open()
        .unwrap();
    append_many(&engine, "crash", 20);
    // Exit without running destructors: simulates a hard crash.
    std::process::exit(0);
}

#[test]
fn crash_without_close_recovers_by_replay() {
    let dir = tempfile::tempdir().unwrap();
    let exe = std::env::current_exe().unwrap();
    let output = Command::new(exe)
        .arg("--exact")
        .arg("crash_child_entrypoint")
        .env("LIVEN_TEST_CRASH_DIR", dir.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "crash child failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        snapshot_files(dir.path()).is_empty(),
        "hard crash must not write a snapshot"
    );

    let engine = StorageOptions::new(dir.path())
        .segment_size(512)
        .snapshot_interval_secs(0)
        .open()
        .unwrap();
    assert!(
        engine.loaded_snapshot_watermark().is_none(),
        "crash recovery must replay, not load a snapshot"
    );
    for i in 0..20 {
        assert!(
            engine
                .get("events", &format!("crash-{i}"))
                .unwrap()
                .is_some(),
            "crash-{i} lost during replay"
        );
    }
}

#[test]
fn embedded_engine_writes_a_periodic_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let config = LivenConfig {
        snapshot_interval_secs: 1,
        max_segment_mb: 1,
        ..Default::default()
    };
    let db = Liven::open_with_config(dir.path(), config).unwrap();
    db.insert("s", "k1", serde_json::json!({"v": 1})).unwrap();
    assert!(
        wait_for_snapshot(dir.path(), Duration::from_secs(5)),
        "periodic snapshot thread did not write a snapshot"
    );
    drop(db);
}

#[test]
fn storage_engine_periodic_snapshot_option() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(512)
        .snapshot_interval_secs(1)
        .open()
        .unwrap();
    append_many(&engine, "periodic", 12);
    assert!(
        wait_for_snapshot(dir.path(), Duration::from_secs(5)),
        "StorageOptions periodic snapshot did not run"
    );
    drop(engine);
}

#[test]
fn interval_zero_disables_only_periodic_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let config = LivenConfig {
        snapshot_interval_secs: 0,
        max_segment_mb: 1,
        ..Default::default()
    };
    let db = Liven::open_with_config(dir.path(), config).unwrap();
    db.insert("s", "k1", serde_json::json!({"v": 1})).unwrap();
    std::thread::sleep(Duration::from_millis(1300));
    assert!(
        snapshot_files(dir.path()).is_empty(),
        "interval 0 must disable the periodic snapshot thread"
    );
    drop(db);
    assert!(
        !snapshot_files(dir.path()).is_empty(),
        "clean shutdown must still write a snapshot when the periodic thread is disabled"
    );
}
