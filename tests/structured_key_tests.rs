//! Step 2b: structured index keys must be unambiguous. The old
//! `"stream:key"` encoding mapped `("a", "b:c")` and `("a:b", "c")` to the
//! same string; `IndexKey` must keep them distinct, and prefix scans must not
//! leak across streams.

use liven::storage::StorageEngine;
use liven::types::DataValue;

fn s(v: &str) -> DataValue {
    DataValue::String(v.to_string())
}

#[test]
fn colon_in_stream_name_does_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
        engine.append("a", "b:c", s("v1"), false).unwrap();
        engine.append("a:b", "c", s("v2"), false).unwrap();

        assert_eq!(engine.get("a", "b:c").unwrap().unwrap().value, s("v1"));
        assert_eq!(engine.get("a:b", "c").unwrap().unwrap().value, s("v2"));

        assert_eq!(engine.list_keys("a"), vec!["b:c".to_string()]);
        assert_eq!(engine.list_keys("a:b"), vec!["c".to_string()]);

        let a = engine.scan_live_stream("a", 10).unwrap();
        assert_eq!(a.len(), 1, "stream 'a' must not include 'a:b' records");
        assert_eq!(a[0].key.as_str(), "b:c");

        let ab = engine.scan_live_stream("a:b", 10).unwrap();
        assert_eq!(ab.len(), 1);
        assert_eq!(ab[0].key.as_str(), "c");
    }

    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
    assert_eq!(engine.get("a", "b:c").unwrap().unwrap().value, s("v1"));
    assert_eq!(engine.get("a:b", "c").unwrap().unwrap().value, s("v2"));
}

#[test]
fn stream_prefixes_do_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
    engine.append("s", "k", s("short"), false).unwrap();
    engine.append("stream", "k", s("long"), false).unwrap();
    engine.append("s", "kk", s("key-prefix"), false).unwrap();

    assert_eq!(engine.get("s", "k").unwrap().unwrap().value, s("short"));
    assert_eq!(engine.get("stream", "k").unwrap().unwrap().value, s("long"));
    assert_eq!(
        engine.get("s", "kk").unwrap().unwrap().value,
        s("key-prefix")
    );

    let keys = engine.list_keys("s");
    assert_eq!(keys, vec!["k".to_string(), "kk".to_string()]);
    let stream_keys = engine.list_keys("stream");
    assert_eq!(stream_keys, vec!["k".to_string()]);

    assert_eq!(engine.scan_live_stream("s", 10).unwrap().len(), 2);
    assert_eq!(engine.scan_live_stream("stream", 10).unwrap().len(), 1);
}
