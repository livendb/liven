//! History summaries are charged to the same index RAM budget as the live
//! index, at their actual size (not per historical frame).

use liven::storage::StorageOptions;
use liven::types::DataValue;
use tempfile::tempdir;

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn active_summary_is_charged_without_a_per_frame_charge() {
    let dir = tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1024 * 1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    // One live key: IndexKey = 1 (ns count) + 2 (stream len) + 1 ("s") + 2 ("k0")
    // = 6 bytes; primary node = 64; timestamp node = 64 = 134 bytes.
    engine.append("s", "k0", DataValue::Int(1), false).unwrap();
    let used_one = engine.index_usage().used_bytes;
    let summary_charge = used_one - 134;
    assert!(
        summary_charge > 0,
        "the active summary must be charged: {used_one}"
    );

    // An update adds no per-frame history charge and no live charge.
    engine.append("s", "k0", DataValue::Int(2), false).unwrap();
    assert_eq!(engine.index_usage().used_bytes, 134 + summary_charge);

    // A tombstone releases the live charge; the summary stays charged (same
    // stream and key, no new bloom layer).
    engine.append("s", "k0", DataValue::Null, true).unwrap();
    assert_eq!(engine.index_usage().used_bytes, summary_charge);

    // A history scan finds the frames and does not change the charge.
    assert_eq!(
        engine.scan_history_stream("s", usize::MAX).unwrap().len(),
        3
    );
    assert_eq!(engine.index_usage().used_bytes, summary_charge);
}

#[test]
fn sealed_summaries_load_from_snapshot_and_count_toward_the_budget() {
    let source = tempdir().unwrap();
    {
        let engine = StorageOptions::new(source.path())
            .segment_size(256)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .snapshot_interval_secs(0)
            .open()
            .unwrap();
        for i in 0..20 {
            engine
                .append(
                    "s",
                    &format!("k{i}"),
                    DataValue::String("x".repeat(40)),
                    false,
                )
                .unwrap();
        }
    }

    // One copy keeps the clean-shutdown snapshot (sealed summaries loaded);
    // the other loses it and rebuilds nothing until a history query.
    let with_snap = tempdir().unwrap();
    let no_snap = tempdir().unwrap();
    copy_dir(source.path(), with_snap.path());
    copy_dir(source.path(), no_snap.path());
    let _ = std::fs::remove_dir_all(no_snap.path().join("snapshots"));

    let open = |dir: &std::path::Path| {
        StorageOptions::new(dir)
            .segment_size(256)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .snapshot_interval_secs(0)
            .open()
            .unwrap()
    };
    let snap_engine = open(with_snap.path());
    assert!(snap_engine.loaded_snapshot_watermark().is_some());
    let snap_used = snap_engine.index_usage().used_bytes;

    let plain_engine = open(no_snap.path());
    assert!(plain_engine.loaded_snapshot_watermark().is_none());
    let plain_used = plain_engine.index_usage().used_bytes;
    assert!(
        snap_used > plain_used,
        "sealed summaries loaded from the snapshot must be charged ({snap_used} vs {plain_used})"
    );

    // Both serve the same history, and building the missing summaries lazily
    // charges the plain copy.
    let a = snap_engine.scan_history_stream("s", usize::MAX).unwrap();
    let b = plain_engine.scan_history_stream("s", usize::MAX).unwrap();
    assert_eq!(a.len(), 20);
    assert_eq!(b.len(), 20);
}
