//! Probes for Step 4b verification: what the skipmap actually holds.
use liven::storage::StorageEngine;
use liven::types::DataValue;
use tempfile::tempdir;

fn count_prefix(e: &StorageEngine, prefix: &str) -> usize {
    e.list_keys(prefix.trim_end_matches(':')).len()
}

#[test]
fn skipmap_holds_only_the_latest_live_pointer_per_key() {
    let dir = tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();

    engine
        .append("s", "k", DataValue::String("v1".into()), false)
        .unwrap();
    assert_eq!(count_prefix(&engine, "s:"), 1);
    assert_eq!(
        engine.get("s", "k").unwrap().unwrap().value,
        DataValue::String("v1".into())
    );

    // upsert == tombstone + append
    engine.append("s", "k", DataValue::Null, true).unwrap();
    engine
        .append("s", "k", DataValue::String("v2".into()), false)
        .unwrap();
    assert_eq!(count_prefix(&engine, "s:"), 1, "still one live pointer");
    assert_eq!(
        engine.get("s", "k").unwrap().unwrap().value,
        DataValue::String("v2".into())
    );

    engine.append("s", "k", DataValue::Null, true).unwrap();
    engine
        .append("s", "k", DataValue::String("v3".into()), false)
        .unwrap();
    assert_eq!(count_prefix(&engine, "s:"), 1);
    assert_eq!(
        engine.get("s", "k").unwrap().unwrap().value,
        DataValue::String("v3".into())
    );

    // delete == tombstone only
    engine.append("s", "k", DataValue::Null, true).unwrap();
    assert_eq!(
        count_prefix(&engine, "s:"),
        0,
        "tombstone removes the entry"
    );
    assert!(engine.get("s", "k").unwrap().is_none());

    println!(
        "PROBE RESULT: skipmap keeps exactly one latest live pointer per key; tombstones remove it"
    );
}

#[test]
fn stream_prefix_is_unambiguous_when_names_contain_colon() {
    let dir = tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
    engine
        .append("a", "k1", DataValue::String("x".into()), false)
        .unwrap();
    engine
        .append("a:b", "k1", DataValue::String("y".into()), false)
        .unwrap();

    let keys = engine.list_keys("a");
    println!("PROBE RESULT: list_keys(\"a\") = {keys:?}");
    assert_eq!(keys, vec!["k1".to_string()]);
    assert!(
        !keys.iter().any(|k| k == "b:k1"),
        "structured keys must not leak stream 'a:b' into stream 'a'"
    );
    assert_eq!(engine.scan_live_stream("a", 10).unwrap().len(), 1);
    assert_eq!(engine.scan_live_stream("a:b", 10).unwrap().len(), 1);
}
