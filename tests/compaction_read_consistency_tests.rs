#![cfg(feature = "test-hooks")]
//! F7: concurrent reads must not lose records when compaction relocates
//! index pointers and removes the original segments.

use liven::error::LivenError;
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::{StorageEngine, set_read_test_hook};
use liven::types::{DataValue, Query};
use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tempfile::TempDir;

fn object_value(n: i64, tag: &str) -> DataValue {
    let mut map = BTreeMap::new();
    map.insert("n".to_string(), DataValue::Int(n));
    map.insert("tag".to_string(), DataValue::String(tag.to_string()));
    DataValue::Object(map)
}

fn open_engine() -> (Arc<StorageEngine>, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 256).unwrap());
    (engine, dir)
}

/// Write `(stream, key)` and pad another stream until the record is in an
/// inactive segment that compaction must relocate.
fn seed_inactive(engine: &StorageEngine, stream: &str, key: &str, value: DataValue) {
    engine.append(stream, key, value, false).unwrap();
    let mut pad = 0;
    while engine
        .pointer(stream, key)
        .is_some_and(|p| p.segment_id == engine.active_segment_id())
    {
        engine
            .append(
                "pad",
                &format!("p{pad}"),
                DataValue::String("p".repeat(80)),
                false,
            )
            .unwrap();
        pad += 1;
        assert!(
            pad < 100,
            "failed to roll the record into an inactive segment"
        );
    }
}

struct PausedReader<V> {
    handle: JoinHandle<V>,
    resume: mpsc::Sender<()>,
}

impl<V> PausedReader<V> {
    fn resume_and_join(self) -> V {
        self.resume.send(()).unwrap();
        self.handle.join().unwrap()
    }
}

/// Spawn a reader that pauses after capturing its pointer, before resolving
/// the segment file.
fn spawn_paused_read<V, F>(engine: &Arc<StorageEngine>, op: F) -> PausedReader<V>
where
    V: Send + 'static,
    F: FnOnce(&StorageEngine) -> V + Send + 'static,
{
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let reader_engine = engine.clone();
    let handle = thread::spawn(move || {
        set_read_test_hook(move || {
            paused_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        op(&reader_engine)
    });
    paused_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("reader did not pause after capturing its pointer");
    PausedReader {
        handle,
        resume: resume_tx,
    }
}

fn segment_path(dir: &TempDir, segment_id: u64) -> std::path::PathBuf {
    dir.path().join(format!("{segment_id:020}.liven"))
}

#[test]
fn point_lookup_survives_compaction_relocation() {
    let (engine, dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());
    let old_pointer = engine.pointer("s", "k").unwrap();
    let old_path = segment_path(&dir, old_pointer.segment_id);

    let reader = spawn_paused_read(&engine, |e| e.get("s", "k"));
    engine.compact().unwrap();
    let new_pointer = engine.pointer("s", "k").unwrap();
    assert_ne!(new_pointer.segment_id, old_pointer.segment_id);
    assert!(
        !old_path.exists(),
        "compaction should remove the old segment"
    );

    let record = reader.resume_and_join().unwrap().expect("record visible");
    assert_eq!(record.value, expected);

    drop(engine);
    let reopened = StorageEngine::new(dir.path(), 256).unwrap();
    assert_eq!(reopened.get("s", "k").unwrap().unwrap().value, expected);
}

#[test]
fn timestamp_range_scan_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());
    let old_pointer = engine.pointer("s", "k").unwrap();

    let reader = spawn_paused_read(&engine, |e| e.scan_by_time_range("s", 0, i64::MAX));
    engine.compact().unwrap();
    let new_pointer = engine.pointer("s", "k").unwrap();
    assert_ne!(new_pointer.segment_id, old_pointer.segment_id);

    let records = reader.resume_and_join().unwrap();
    assert_eq!(records.len(), 1, "expected exactly one record: {records:?}");
    assert_eq!(records[0].key.as_str(), "k");
    assert_eq!(records[0].value, expected);
}

#[test]
fn live_full_scan_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());

    let reader = spawn_paused_read(&engine, |e| e.scan_live_stream("s", usize::MAX));
    engine.compact().unwrap();
    let records = reader.resume_and_join().unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].key.as_str(), "k");
    assert_eq!(records[0].value, expected);
}

#[test]
fn filtered_query_and_count_survive_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());

    let reader = spawn_paused_read(&engine, |e| {
        let q = parse_query(r#"from("s") | filter(n == 1)"#).unwrap();
        execute_query(e, &q)
    });
    engine.compact().unwrap();
    let records = reader.resume_and_join().unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].key.as_str(), "k");
    assert_eq!(records[0].value, expected);

    let count_query = parse_query(r#"from("s") | count()"#).unwrap();
    let count = execute_query(&engine, &count_query).unwrap();
    assert_eq!(count[0].value, DataValue::UInt(1));
}

#[test]
fn page_cursor_scan_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());

    let reader = spawn_paused_read(&engine, |e| {
        let q = parse_query(r#"from("s") | page(cursor(""), 10)"#).unwrap();
        execute_query(e, &q)
    });
    engine.compact().unwrap();
    let records = reader.resume_and_join().unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].key.as_str(), "k");
    assert_eq!(records[0].value, expected);
}

#[test]
fn historical_listen_replay_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let expected = object_value(1, "keep");
    seed_inactive(&engine, "s", "k", expected.clone());

    let reader = spawn_paused_read(&engine, |e| {
        let q = parse_query(r#"from("s").listen()"#).unwrap();
        execute_query(e, &q)
    });
    engine.compact().unwrap();
    let records = reader.resume_and_join().unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].key.as_str(), "k");
    assert_eq!(records[0].value, expected);
}

#[test]
fn repeated_compaction_while_reader_is_paused() {
    for kind in ["get", "time_range"] {
        let (engine, _dir) = open_engine();
        let expected = object_value(1, "keep");
        seed_inactive(&engine, "s", "k", expected.clone());

        let reader = spawn_paused_read(&engine, move |e| match kind {
            "get" => e.get("s", "k").map(|r| r.map(|r| r.value)),
            "time_range" => e.scan_by_time_range("s", 0, i64::MAX).map(|records| {
                assert_eq!(records.len(), 1, "{records:?}");
                records.into_iter().next().map(|r| r.value)
            }),
            _ => unreachable!(),
        });
        engine.compact().unwrap();
        engine.compact().unwrap();
        let got = reader.resume_and_join().unwrap();
        assert_eq!(got, Some(expected), "{kind}");
    }
}

#[test]
fn concurrent_update_and_delete_during_relocation() {
    for kind in ["update", "delete"] {
        let (engine, _dir) = open_engine();
        seed_inactive(&engine, "s", "k", object_value(1, "old"));

        let reader = spawn_paused_read(&engine, |e| e.get("s", "k"));
        if kind == "update" {
            execute_query(
                &engine,
                &Query::upsert("s", "k", serde_json::json!({"n": 2, "tag": "new"})),
            )
            .unwrap();
        } else {
            execute_query(&engine, &Query::delete("s", "k")).unwrap();
        }
        engine.compact().unwrap();
        let got = reader.resume_and_join().unwrap();
        if kind == "update" {
            let got = got.expect("updated record must remain visible");
            let DataValue::String(s) = &got.value else {
                panic!("expected JSON string value, got {:?}", got.value);
            };
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(s).unwrap(),
                serde_json::json!({"n": 2, "tag": "new"})
            );
        } else {
            assert!(got.is_none(), "deleted record must not reappear");
        }
    }
}

#[test]
fn memory_recall_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let remember = parse_query(
        r#"from("memories").remember({"id": "m1", "text": "hello", "embedding": [1.0, 0.0, 0.0]})"#,
    )
    .unwrap();
    execute_query(&engine, &remember).unwrap();
    let mut pad = 0;
    while engine
        .pointer("memories", "m1")
        .is_some_and(|p| p.segment_id == engine.active_segment_id())
    {
        engine
            .append(
                "pad",
                &format!("mp{pad}"),
                DataValue::String("p".repeat(80)),
                false,
            )
            .unwrap();
        pad += 1;
        assert!(pad < 100);
    }
    let recall = parse_query(r#"from("memories") | recall([1.0, 0.0, 0.0], 5)"#).unwrap();
    // Build the in-memory vector index before the concurrent recall.
    assert_eq!(execute_query(&engine, &recall).unwrap().len(), 1);

    let reader = spawn_paused_read(&engine, move |e| execute_query(e, &recall));
    engine.compact().unwrap();
    let hits = reader.resume_and_join().unwrap();
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].key.as_str(), "m1");
}

#[test]
fn memory_index_build_survives_compaction_relocation() {
    let (engine, _dir) = open_engine();
    let remember = parse_query(
        r#"from("memories").remember({"id": "m1", "text": "hello", "embedding": [1.0, 0.0, 0.0]})"#,
    )
    .unwrap();
    execute_query(&engine, &remember).unwrap();
    let mut pad = 0;
    while engine
        .pointer("memories", "m1")
        .is_some_and(|p| p.segment_id == engine.active_segment_id())
    {
        engine
            .append(
                "pad",
                &format!("mb{pad}"),
                DataValue::String("p".repeat(80)),
                false,
            )
            .unwrap();
        pad += 1;
        assert!(pad < 100);
    }
    let recall = parse_query(r#"from("memories") | recall([1.0, 0.0, 0.0], 5)"#).unwrap();
    let reader = spawn_paused_read(&engine, move |e| execute_query(e, &recall));
    engine.compact().unwrap();
    let hits = reader.resume_and_join().unwrap();
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0].key.as_str(), "m1");
}

#[test]
fn concurrent_scans_and_lookups_during_compaction_never_omit() {
    const N: usize = 3000;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 64 * 1024).unwrap());
    let mut seeded = 0usize;
    while seeded < N {
        let n = (N - seeded).min(500);
        let batch: Vec<(String, String, DataValue)> = (0..n)
            .map(|i| {
                (
                    "s".to_string(),
                    format!("k{}", seeded + i),
                    object_value(1, "keep"),
                )
            })
            .collect();
        engine.append_batch(batch).unwrap();
        seeded += n;
    }
    assert!(
        engine.pointer("s", "k0").unwrap().segment_id != engine.active_segment_id(),
        "fixture must place keys in inactive segments"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = mpsc::channel();
    let scan_engine = engine.clone();
    let scan_stop = stop.clone();
    let scan_started = started_tx.clone();
    let scan = thread::spawn(move || {
        let mut iterations = 0usize;
        loop {
            let records = scan_engine.scan_live_stream("s", usize::MAX).unwrap();
            assert_eq!(records.len(), N, "scan omitted records during compaction");
            iterations += 1;
            if iterations == 1 {
                scan_started.send(()).unwrap();
            }
            if scan_stop.load(Ordering::Relaxed) {
                break;
            }
        }
        iterations
    });
    let point_engine = engine.clone();
    let point_stop = stop.clone();
    let point = thread::spawn(move || {
        let mut i = 0usize;
        loop {
            let key = format!("k{}", i % N);
            let record = point_engine
                .get("s", &key)
                .unwrap()
                .expect("record visible");
            assert_eq!(record.key.as_str(), key);
            i += 1;
            if i == 1 {
                started_tx.send(()).unwrap();
            }
            if point_stop.load(Ordering::Relaxed) {
                break;
            }
        }
        i
    });

    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    engine.compact().unwrap();
    stop.store(true, Ordering::Relaxed);
    assert!(scan.join().unwrap() >= 1);
    assert!(point.join().unwrap() >= 1);
}

#[test]
fn genuine_missing_segment_is_not_treated_as_relocation() {
    let (engine, dir) = open_engine();
    seed_inactive(&engine, "s", "k", object_value(1, "keep"));
    let pointer = engine.pointer("s", "k").unwrap();
    fs::remove_file(segment_path(&dir, pointer.segment_id)).unwrap();

    let err = engine.get("s", "k").unwrap_err();
    assert!(
        matches!(err, LivenError::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound),
        "expected genuine NotFound error, got {err:?}"
    );
    let err = engine.scan_live_stream("s", usize::MAX).unwrap_err();
    assert!(
        matches!(err, LivenError::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound),
        "scan must propagate genuine storage errors, got {err:?}"
    );
    let err = engine.scan_by_time_range("s", 0, i64::MAX).unwrap_err();
    assert!(
        matches!(err, LivenError::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound),
        "time-range scan must propagate genuine storage errors, got {err:?}"
    );
}

#[test]
fn corrupted_record_is_not_treated_as_relocation() {
    let (engine, dir) = open_engine();
    seed_inactive(&engine, "s", "k", object_value(1, "keep"));
    let pointer = engine.pointer("s", "k").unwrap();
    let path = segment_path(&dir, pointer.segment_id);
    let mut bytes = fs::read(&path).unwrap();
    let frame_start = if bytes.len() >= 64 && &bytes[..8] == b"LIVENv2\0" {
        64
    } else {
        0
    };
    let payload = frame_start + 26;
    bytes[payload] ^= 0xff;
    fs::write(&path, bytes).unwrap();

    assert!(
        engine.get("s", "k").is_err(),
        "corruption must fail closed, not follow a relocation"
    );
    assert!(
        engine.scan_live_stream("s", usize::MAX).is_err(),
        "corrupted scan must error rather than silently skip the record"
    );
    assert!(
        engine.scan_by_time_range("s", 0, i64::MAX).is_err(),
        "corrupted time-range scan must error rather than returning partial results"
    );
}
