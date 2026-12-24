//! Retention, high-water mark, and timestamp-index accounting tests.

use liven::storage::StorageEngine;
use liven::types::DataValue;
use std::path::Path;
use std::time::Duration;

fn segment_count(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("liven"))
        .count()
}

#[test]
fn timestamp_index_is_included_in_the_index_charge() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    engine
        .append("s", "k0", DataValue::String("v0".to_string()), false)
        .unwrap();
    // IndexKey = 1 (ns count) + 2 (stream len) + 1 ("s") + 2 ("k0") = 6
    // bytes; primary node = 64; timestamp node = 64 = 134, plus the active
    // segment's summary (charged at its actual size, not per frame).
    let used = engine
        .index_ram_bytes
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        used > 134,
        "timestamp index and summary must be charged: {used}"
    );
}

#[test]
fn high_water_mark_flips_before_the_hard_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    // Each new key charges 134 live-index bytes; the per-segment summary is
    // charged once at its actual size. Four keys plus the summary exceed 50%
    // of 2000 (1000) while staying below the hard limit.
    engine.set_max_index_ram_bytes(2000);
    engine.set_index_high_water_percent(50);

    for i in 0..4 {
        engine
            .append(
                "s",
                &format!("k{i}"),
                DataValue::String("v".to_string()),
                false,
            )
            .unwrap();
    }
    let usage = engine.index_usage();
    assert!(
        usage.high_water_reached,
        "50% of 1000 should have been reached"
    );
    assert!(usage.used_bytes > usage.high_water_bytes);
    assert!(usage.used_bytes < usage.limit_bytes);

    let mut last_error = None;
    for i in 4..12 {
        if let Err(e) = engine.append(
            "s",
            &format!("k{i}"),
            DataValue::String("v".to_string()),
            false,
        ) {
            last_error = Some(e.to_string());
            break;
        }
    }
    let error = last_error.expect("the hard limit must reject a new key");
    assert!(
        error.contains("Index RAM limit"),
        "unexpected error: {error}"
    );
}

#[test]
fn retention_deletes_fully_expired_inactive_segments() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), 120).unwrap();
        for i in 0..6 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String(format!("v{i}")),
                    false,
                )
                .unwrap();
        }
        assert!(segment_count(dir.path()) >= 2, "need a rollover");
        engine.set_stream_retention("s", Some(1));
        std::thread::sleep(Duration::from_millis(20));
        let used_before_retention = engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst);

        let report = engine.enforce_retention().unwrap();
        assert!(
            report.deleted_segments >= 1,
            "expected an expired inactive segment to be deleted: {report:?}"
        );
        assert!(report.deleted_keys >= 1);
        // The active segment is never deleted, so the newest keys remain.
        assert!(engine.get("s", "k0").unwrap().is_none());
        assert!(engine.get("s", "k5").unwrap().is_some());
        // The charge covers the live keys that remain plus the history metadata
        // for frames in surviving segments. Refreshing history scans the removed
        // segment out of the cache.
        let remaining = (0..6)
            .filter(|i| engine.get("s", &format!("k{i}")).unwrap().is_some())
            .count();
        assert!(remaining > 0);
        let used_after_retention = engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            used_after_retention < used_before_retention,
            "retention must release deleted live keys and summaries"
        );
        assert!(used_after_retention >= remaining as u64 * 134);
        assert!(
            !engine
                .scan_history_stream("s", usize::MAX)
                .unwrap()
                .is_empty()
        );
    }

    let engine = StorageEngine::new(dir.path(), 120).unwrap();
    assert!(engine.get("s", "k0").unwrap().is_none());
    assert!(engine.get("s", "k5").unwrap().is_some());
}

#[test]
fn retention_disabled_keeps_segments() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 120).unwrap();
    for i in 0..6 {
        engine
            .append(
                "s",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
                false,
            )
            .unwrap();
    }
    std::thread::sleep(Duration::from_millis(10));
    let before = segment_count(dir.path());
    let report = engine.enforce_retention().unwrap();
    assert_eq!(report.deleted_segments, 0);
    assert_eq!(segment_count(dir.path()), before);
    assert!(engine.get("s", "k0").unwrap().is_some());
}
