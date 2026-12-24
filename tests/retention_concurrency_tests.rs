#![cfg(feature = "test-hooks")]
//! Deterministic retention concurrency tests.

use liven::executor::execute_query;
use liven::storage::StorageEngine;
use liven::types::{DataValue, Query};
use std::sync::{Arc, mpsc};
use std::time::Duration;
use tempfile::TempDir;

fn prepare_engine() -> (Arc<StorageEngine>, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 120).unwrap());
    engine
        .append("s", "k", DataValue::String("old".into()), false)
        .unwrap();
    let mut pad = 0;
    while engine.pointer("s", "k").map(|p| p.segment_id) == Some(engine.active_segment_id()) {
        engine
            .append(
                "s",
                &format!("pad{pad}"),
                DataValue::String("p".repeat(24)),
                false,
            )
            .unwrap();
        pad += 1;
        assert!(pad < 100, "failed to roll k into an inactive segment");
    }
    std::thread::sleep(Duration::from_millis(20));
    engine.set_stream_retention("s", Some(1));
    (engine, dir)
}

fn k_records_by_time(engine: &StorageEngine) -> Vec<DataValue> {
    engine
        .scan_by_time_range("s", 0, i64::MAX)
        .unwrap()
        .into_iter()
        .filter(|record| record.key.as_str() == "k")
        .map(|record| record.value)
        .collect()
}

#[test]
fn retention_expires_unchanged_record_and_reopens() {
    let (engine, dir) = prepare_engine();
    let report = engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1, "{report:?}");
    assert!(report.deleted_keys >= 1, "{report:?}");
    assert!(engine.get("s", "k").unwrap().is_none());
    assert!(engine.pointer("s", "k").is_none());
    assert!(k_records_by_time(&engine).is_empty());
    drop(engine);

    let reopened = StorageEngine::new(dir.path(), 120).unwrap();
    assert!(reopened.get("s", "k").unwrap().is_none());
    assert!(k_records_by_time(&reopened).is_empty());
}

fn run_concurrent_write(kind: &str) {
    let (engine, dir) = prepare_engine();
    let old_pointer = engine.pointer("s", "k").expect("k pointer");
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let retention_engine = engine.clone();
    let retention_thread = std::thread::spawn(move || {
        liven::storage::set_retention_test_hook(move || {
            paused_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        retention_engine.enforce_retention()
    });

    paused_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("retention did not reach the test hook");

    let delete = kind == "delete";
    let query = match kind {
        "update" => Query::update("s", "k", serde_json::json!("new")),
        "upsert" => Query::upsert("s", "k", serde_json::json!("new")),
        "delete" => Query::delete("s", "k"),
        other => panic!("unsupported write kind {other}"),
    };
    execute_query(&engine, &query).unwrap();
    resume_tx.send(()).unwrap();

    let report = retention_thread.join().unwrap().unwrap();
    assert!(
        report.deleted_segments >= 1,
        "{kind}: expired segment must still be reclaimed: {report:?}"
    );

    if delete {
        assert!(engine.get("s", "k").unwrap().is_none(), "{kind}");
        assert!(engine.pointer("s", "k").is_none(), "{kind}");
        assert!(k_records_by_time(&engine).is_empty(), "{kind}");
        drop(engine);
        let reopened = StorageEngine::new(dir.path(), 120).unwrap();
        assert!(
            reopened.get("s", "k").unwrap().is_none(),
            "{kind}: deleted record resurrected after reopen"
        );
        assert!(k_records_by_time(&reopened).is_empty(), "{kind}");
        return;
    }

    let got = engine
        .get("s", "k")
        .unwrap()
        .unwrap_or_else(|| panic!("{kind}: newer record was removed by retention"));
    assert_eq!(got.value, DataValue::String("new".into()), "{kind}");
    let pointer = engine.pointer("s", "k").expect("new pointer");
    assert_ne!(
        pointer.segment_id, old_pointer.segment_id,
        "{kind}: pointer still targets the expired segment"
    );
    assert_eq!(pointer.segment_id, engine.active_segment_id(), "{kind}");

    let records = k_records_by_time(&engine);
    assert_eq!(
        records,
        vec![DataValue::String("new".into())],
        "{kind}: timestamp index is inconsistent after retention"
    );

    drop(engine);
    let reopened = StorageEngine::new(dir.path(), 120).unwrap();
    let got = reopened
        .get("s", "k")
        .unwrap()
        .unwrap_or_else(|| panic!("{kind}: newer record lost after reopen"));
    assert_eq!(got.value, DataValue::String("new".into()), "{kind}");
    assert_eq!(
        k_records_by_time(&reopened),
        vec![DataValue::String("new".into())],
        "{kind}: reopened timestamp index is inconsistent"
    );
}

#[test]
fn retention_update_during_selection_preserves_newer_record() {
    run_concurrent_write("update");
}

#[test]
fn retention_upsert_during_selection_preserves_newer_record() {
    run_concurrent_write("upsert");
}

#[test]
fn retention_delete_during_selection_keeps_deleted_record_absent() {
    run_concurrent_write("delete");
}
