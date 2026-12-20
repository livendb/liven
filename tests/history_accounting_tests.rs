//! History metadata is charged to the same index RAM budget as the live index.

use liven::error::LivenError;
use liven::storage::{HISTORY_FRAME_BYTES, RecoveryMode, StorageOptions};
use liven::types::DataValue;
use tempfile::tempdir;

#[test]
fn every_historical_frame_is_charged_including_updates_and_tombstones() {
    let dir = tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1024 * 1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();

    // New key: live charge = 1 (ns) + 2+1 ("s") + 2+2 ("k0") = 6 + 64 + 64 = 134,
    // plus one history frame.
    engine.append("s", "k0", DataValue::Int(1), false).unwrap();
    assert_eq!(
        engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        134 + HISTORY_FRAME_BYTES
    );

    // Update of the same key adds a history frame but no live-key charge.
    engine.append("s", "k0", DataValue::Int(2), false).unwrap();
    assert_eq!(
        engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        134 + 2 * HISTORY_FRAME_BYTES
    );

    // Tombstone releases the live-key charge and adds another history frame.
    engine.append("s", "k0", DataValue::Null, true).unwrap();
    assert_eq!(
        engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        3 * HISTORY_FRAME_BYTES
    );

    // A history scan finds the frames and does not change the charge.
    assert_eq!(
        engine.scan_history_stream("s", usize::MAX).unwrap().len(),
        3
    );
    assert_eq!(
        engine
            .index_ram_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        3 * HISTORY_FRAME_BYTES
    );
}

#[test]
fn history_metadata_uses_the_live_index_budget_semantics() {
    let dir = tempdir().unwrap();
    {
        let engine = StorageOptions::new(dir.path())
            .segment_size(1024 * 1024)
            .max_index_ram_bytes(64 * 1024 * 1024)
            .open()
            .unwrap();
        for i in 0..10 {
            engine
                .append("s", &format!("k{i}"), DataValue::Int(i as i64), false)
                .unwrap();
        }
        // 10 live keys (1340 bytes) + 10 history frames (2880 bytes) = 4220.
        assert_eq!(
            engine
                .index_ram_bytes
                .load(std::sync::atomic::Ordering::SeqCst),
            10 * 134 + 10 * HISTORY_FRAME_BYTES
        );
    }

    // A limit between the live index and the combined total: Default recovery
    // loads anyway and warns; Strict recovery refuses.
    let open = |mode: RecoveryMode| {
        StorageOptions::new(dir.path())
            .segment_size(1024 * 1024)
            .recovery_mode(mode)
            .max_index_ram_bytes(3000)
            .open()
    };
    let err = match open(RecoveryMode::Strict) {
        Ok(_) => panic!("history metadata must count toward strict recovery budget"),
        Err(e) => e,
    };
    assert!(
        matches!(err, LivenError::IndexRamLimitExceeded { .. }),
        "unexpected strict error: {err:?}"
    );

    let engine = open(RecoveryMode::Default).expect("default recovery loads anyway");
    let usage = engine.index_usage();
    assert_eq!(usage.limit_bytes, 3000);
    assert_eq!(usage.used_bytes, 4220);
    assert!(usage.high_water_reached);

    // Overwrites and tombstones stay allowed (live index behaviour).
    engine.append("s", "k0", DataValue::Int(99), false).unwrap();
    engine.append("s", "k1", DataValue::Null, true).unwrap();

    // New keys are rejected until usage drops or the limit is raised.
    let err = engine
        .append("s", "brand-new", DataValue::Int(1), false)
        .expect_err("new key over budget must be rejected");
    assert!(
        matches!(err, LivenError::IndexRamLimitExceeded { .. }),
        "unexpected error: {err:?}"
    );
    assert!(engine.get("s", "brand-new").unwrap().is_none());
}
