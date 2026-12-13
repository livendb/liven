//! Step 2d: configurable limits — key length, per-namespace stream cap, and the
//! deprecated aliases.

use liven::embed::Liven;
use liven::error::LivenError;
use liven::storage::StorageOptions;
use liven::types::DataValue;

#[test]
fn long_keys_are_accepted_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    // Previously keys were capped at 32 bytes in the executor.
    let key = "k".repeat(200);
    db.insert("events", key.clone(), serde_json::json!({"v": 1}))
        .unwrap();
    let got = db.get("events", key).unwrap();
    assert_eq!(got.len(), 1, "a 200-byte key must round-trip");
}

#[test]
fn max_key_bytes_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1 << 20)
        .max_key_bytes(8)
        .open()
        .unwrap();

    engine
        .append("s", "12345678", DataValue::Null, false)
        .expect("8-byte key is allowed");
    let err = engine
        .append("s", "123456789", DataValue::Null, false)
        .unwrap_err();
    assert!(
        matches!(err, LivenError::KeyTooLong { .. }),
        "9-byte key must be rejected, got {err:?}"
    );
}

#[test]
fn stream_cap_default_is_lifted() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1 << 20)
        .open()
        .unwrap();
    let batch: Vec<(String, String, DataValue)> = (0..200)
        .map(|i| (format!("s{i}"), "k".to_string(), DataValue::Null))
        .collect();
    engine
        .append_batch(batch)
        .expect("200 streams fit under 1024");
    assert_eq!(engine.list_streams().len(), 200);
}

#[test]
fn per_namespace_stream_cap_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageOptions::new(dir.path())
        .segment_size(1 << 20)
        .max_streams_per_namespace(2)
        .open()
        .unwrap();
    let batch: Vec<(String, String, DataValue)> = (0..3)
        .map(|i| (format!("s{i}"), "k".to_string(), DataValue::Null))
        .collect();
    let err = engine.append_batch(batch).unwrap_err();
    assert!(
        matches!(err, LivenError::StreamLimitExceeded { max: 2 }),
        "third stream must be rejected, got {err:?}"
    );
}

#[test]
fn max_concurrent_streams_alias_still_works_in_config() {
    // The deprecated config alias maps onto the per-namespace cap when the new
    // field is unset (0).
    let mut config = liven::config::AppConfig::from_embedded(".", 7, 16, 16, 64, 4096);
    config.limits.max_streams_per_namespace = 0;
    assert_eq!(config.limits.effective_max_streams_per_namespace(), 7);

    // The new field wins when set.
    config.limits.max_streams_per_namespace = 9;
    assert_eq!(config.limits.effective_max_streams_per_namespace(), 9);
}
