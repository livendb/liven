use liven::Liven;
use liven::executor::execute_query;
use liven::memory::NewMemory;
use liven::parser::parse_query;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{DataValue, Record};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::TempDir;

fn open_engine(dir: &TempDir, segment_size: u64) -> StorageEngine {
    StorageOptions::new(dir.path())
        .segment_size(segment_size)
        .max_streams(64)
        .max_index_ram_bytes(256 * 1024 * 1024)
        .open()
        .expect("open engine")
}

fn summary(records: &[Record]) -> Vec<(u64, String, String, u8, DataValue)> {
    let mut out: Vec<_> = records
        .iter()
        .map(|r| {
            (
                r.sequence_id,
                r.stream_name.clone(),
                r.key.to_string(),
                r.flags,
                r.value.clone(),
            )
        })
        .collect();
    out.sort_by_key(|(seq, _, _, _, _)| *seq);
    out
}

#[test]
fn history_stream_skips_unrelated_segments_and_survives_restart() {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_segments_")
        .tempdir()
        .unwrap();
    let mut expected = Vec::new();
    {
        let engine = open_engine(&dir, 4096);
        let filler_value = DataValue::String("f".repeat(180));
        let target_value = DataValue::String("t".repeat(180));
        for round in 0..25 {
            let batch: Vec<(String, String, DataValue)> = (0..5)
                .map(|i| {
                    (
                        format!("filler_{}", i % 3),
                        format!("f{round}-{i}"),
                        filler_value.clone(),
                    )
                })
                .collect();
            engine.append_batch(batch).unwrap();
            let records = engine
                .append_batch(vec![(
                    "target".to_string(),
                    format!("k{round}"),
                    target_value.clone(),
                )])
                .unwrap();
            expected.extend(records);
        }
        for round in (0..25).step_by(5) {
            let key = format!("k{round}");
            expected.push(
                engine
                    .replace("target", &key, target_value.clone())
                    .unwrap(),
            );
            expected.push(
                engine
                    .append("target", &key, DataValue::Null, true)
                    .unwrap(),
            );
        }

        let query = parse_query(r#"from("target") | history()"#).unwrap();
        engine.frames_read.store(0, Ordering::Relaxed);
        let history = execute_query(&engine, &query).unwrap();
        let frames = engine.frames_read.load(Ordering::Relaxed);
        assert_eq!(summary(&history), summary(&expected));
        assert_eq!(
            frames,
            expected.len() as u64,
            "history() should read only target frames, not filler segments"
        );

        // Also verify the key-filtered fast path reads only that key's versions.
        let key_query = parse_query(r#"from("target") | history() | filter(key == "k5")"#).unwrap();
        let key_expected: Vec<Record> = expected
            .iter()
            .filter(|r| r.key.as_str() == "k5")
            .cloned()
            .collect();
        engine.frames_read.store(0, Ordering::Relaxed);
        let key_history = execute_query(&engine, &key_query).unwrap();
        let key_frames = engine.frames_read.load(Ordering::Relaxed);
        assert_eq!(summary(&key_history), summary(&key_expected));
        assert_eq!(key_frames, key_expected.len() as u64);
    }

    // Reopen: metadata is rebuilt on startup and the exact same history is served.
    let engine = open_engine(&dir, 4096);
    let query = parse_query(r#"from("target") | history()"#).unwrap();
    engine.frames_read.store(0, Ordering::Relaxed);
    let history = execute_query(&engine, &query).unwrap();
    let frames = engine.frames_read.load(Ordering::Relaxed);
    assert_eq!(summary(&history), summary(&expected));
    assert_eq!(frames, expected.len() as u64);
}

#[test]
fn history_key_filter_reads_only_that_keys_versions() {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_key_")
        .tempdir()
        .unwrap();
    let engine = open_engine(&dir, 16 * 1024 * 1024);
    let batch: Vec<(String, String, DataValue)> = (0..300)
        .map(|i| {
            (
                "events".to_string(),
                format!("k{i:04}"),
                DataValue::String("x".repeat(64)),
            )
        })
        .collect();
    engine.append_batch(batch).unwrap();
    engine
        .append("events", "hot", DataValue::Int(1), false)
        .unwrap();
    engine.replace("events", "hot", DataValue::Int(2)).unwrap();
    engine.replace("events", "hot", DataValue::Int(3)).unwrap();
    engine
        .append("events", "hot", DataValue::Null, true)
        .unwrap();

    let expected: Vec<Record> = engine
        .scan_history_stream_key("events", "hot", usize::MAX)
        .unwrap();
    assert_eq!(expected.len(), 4);
    let query = parse_query(r#"from("events") | history() | filter(key == "hot")"#).unwrap();
    engine.frames_read.store(0, Ordering::Relaxed);
    let results = execute_query(&engine, &query).unwrap();
    let frames = engine.frames_read.load(Ordering::Relaxed);
    assert_eq!(summary(&results), summary(&expected));
    assert_eq!(
        frames,
        expected.len() as u64,
        "key-filtered history must not scan the other 300 keys"
    );
}

#[test]
fn history_time_range_reads_only_frames_in_range() {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_time_")
        .tempdir()
        .unwrap();
    let engine = open_engine(&dir, 16 * 1024 * 1024);
    let first = engine
        .append_batch(
            (0..50)
                .map(|i| ("s".to_string(), format!("a{i}"), DataValue::Int(i as i64)))
                .collect(),
        )
        .unwrap();
    let first_max = first.iter().map(|r| r.timestamp).max().unwrap();
    std::thread::sleep(Duration::from_millis(15));
    let second = engine
        .append_batch(
            (0..20)
                .map(|i| {
                    (
                        "s".to_string(),
                        format!("b{i}"),
                        DataValue::Int(100 + i as i64),
                    )
                })
                .collect(),
        )
        .unwrap();
    let start = first_max + 1;
    let end = second.iter().map(|r| r.timestamp).max().unwrap();

    let expected: Vec<Record> = first
        .iter()
        .chain(second.iter())
        .filter(|r| r.timestamp >= start && r.timestamp <= end)
        .cloned()
        .collect();
    let query = parse_query(&format!(
        r#"from("s") | history() | filter(timestamp >= {start})"#
    ))
    .unwrap();
    engine.frames_read.store(0, Ordering::Relaxed);
    let results = execute_query(&engine, &query).unwrap();
    let frames = engine.frames_read.load(Ordering::Relaxed);
    assert_eq!(summary(&results), summary(&expected));
    assert_eq!(frames, expected.len() as u64);
    let direct = engine
        .scan_history_stream_time("s", start, end, usize::MAX)
        .unwrap();
    assert_eq!(summary(&direct), summary(&expected));
}

#[test]
fn history_reads_a_legacy_format_one_folder() {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_legacy_")
        .tempdir()
        .unwrap();
    let expected;
    {
        let engine = StorageOptions::new(dir.path())
            .format_version(1)
            .segment_size(4096)
            .open()
            .unwrap();
        expected = engine
            .append_batch(vec![
                ("legacy".to_string(), "k1".to_string(), DataValue::Int(1)),
                ("legacy".to_string(), "k2".to_string(), DataValue::Int(2)),
            ])
            .unwrap();
        engine
            .append("legacy", "k1", DataValue::Int(3), false)
            .unwrap();
        engine
            .append("legacy", "k1", DataValue::Null, true)
            .unwrap();
    }
    let engine = StorageOptions::new(dir.path()).open().unwrap();
    let history = engine.scan_history_stream("legacy", usize::MAX).unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(history.iter().filter(|r| r.key.as_str() == "k1").count(), 3);
    assert!(expected.iter().any(|r| r.key.as_str() == "k2"));
}

#[test]
fn memory_history_and_recall_as_of_use_indexes() {
    let dir = tempfile::Builder::new()
        .prefix("liven_history_memory_")
        .tempdir()
        .unwrap();
    let db = Liven::open(dir.path()).unwrap();
    let mem = db.memory(&["acme"]);
    let embed = |x: f32| vec![x, 0.5, 0.5, 0.5];
    for i in 0..100 {
        mem.remember(NewMemory::new(format!("memory {i}"), embed(0.1)).id(format!("other-{i}")))
            .unwrap();
    }
    mem.remember(NewMemory::new("first", embed(0.9)).id("diet"))
        .unwrap();
    let first_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    std::thread::sleep(Duration::from_millis(10));
    mem.remember(NewMemory::new("second", embed(0.8)).id("diet"))
        .unwrap();
    mem.forget("diet").unwrap();

    db.engine().frames_read.store(0, Ordering::Relaxed);
    let history = mem.history("diet").unwrap();
    let frames = db.engine().frames_read.load(Ordering::Relaxed);
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].text, "first");
    assert_eq!(history[1].text, "second");
    assert_eq!(history[2].text, "");
    assert_eq!(
        frames, 3,
        "memory history must read only that key's versions"
    );

    let past = mem.recall_as_of(&embed(0.9), 5, first_time).unwrap();
    assert!(
        past.iter()
            .any(|h| h.memory.id == "diet" && h.memory.text == "first"),
        "recall_as_of should see the version current at first_time"
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let current = mem.recall_as_of(&embed(0.9), 5, now).unwrap();
    assert!(
        !current.iter().any(|h| h.memory.id == "diet"),
        "forgotten memory must not be recalled as of now"
    );
}
