//! Step 2d-2: namespace isolation, per-namespace RAM quota, and model-checked
//! random operations across namespaces.

use liven::error::LivenError;
use liven::storage::StorageOptions;
use liven::types::DataValue;
use proptest::prelude::*;

fn engine(dir: &std::path::Path) -> liven::storage::StorageEngine {
    StorageOptions::new(dir)
        .segment_size(1 << 20)
        .max_streams_per_namespace(1024)
        .open()
        .unwrap()
}

fn s(v: &str) -> DataValue {
    DataValue::String(v.to_string())
}

fn value_of(v: &DataValue) -> String {
    match v {
        DataValue::String(s) => s.clone(),
        DataValue::Int(i) => i.to_string(),
        other => format!("{other:?}"),
    }
}

#[test]
fn cross_tenant_writes_do_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    let root = e.namespace(&[]);

    a.insert("events", "k1", s("a1")).unwrap();
    b.insert("events", "k1", s("b1")).unwrap();
    root.insert("events", "k1", s("root1")).unwrap();

    // The same (stream, key) lives independently in each namespace.
    assert_eq!(
        value_of(&a.get("events", "k1").unwrap().unwrap().value),
        "a1"
    );
    assert_eq!(
        value_of(&b.get("events", "k1").unwrap().unwrap().value),
        "b1"
    );
    assert_eq!(
        value_of(&root.get("events", "k1").unwrap().unwrap().value),
        "root1"
    );

    // Upsert one tenant; the others are untouched.
    a.upsert("events", "k1", s("a2")).unwrap();
    assert_eq!(
        value_of(&a.get("events", "k1").unwrap().unwrap().value),
        "a2"
    );
    assert_eq!(
        value_of(&b.get("events", "k1").unwrap().unwrap().value),
        "b1"
    );

    // Delete one tenant; the others survive.
    a.delete("events", "k1").unwrap();
    assert!(a.get("events", "k1").unwrap().is_none());
    assert_eq!(
        value_of(&b.get("events", "k1").unwrap().unwrap().value),
        "b1"
    );
    assert_eq!(
        value_of(&root.get("events", "k1").unwrap().unwrap().value),
        "root1"
    );

    // Insert uniqueness is per namespace.
    b.insert("events", "k2", s("b2")).unwrap();
    let err = b.insert("events", "k2", s("dup")).unwrap_err();
    assert!(
        matches!(err, LivenError::KeyAlreadyExists { .. }),
        "{err:?}"
    );
    a.insert("events", "k2", s("a2b")).unwrap();
}

#[test]
fn cross_tenant_survives_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let e = StorageOptions::new(dir.path())
        .segment_size(256) // force rollovers so compaction has work
        .open()
        .unwrap();
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    for i in 0..12 {
        a.upsert("events", &format!("k{i}"), s(&format!("a{i}")))
            .unwrap();
        b.upsert("events", &format!("k{i}"), s(&format!("b{i}")))
            .unwrap();
    }
    e.compact().unwrap();
    for i in 0..12 {
        assert_eq!(
            value_of(&a.get("events", &format!("k{i}")).unwrap().unwrap().value),
            format!("a{i}")
        );
        assert_eq!(
            value_of(&b.get("events", &format!("k{i}")).unwrap().unwrap().value),
            format!("b{i}")
        );
    }
}

#[test]
fn cross_tenant_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let e = engine(dir.path());
        let a = e.namespace(&["acme"]);
        let b = e.namespace(&["globex"]);
        a.upsert("events", "k", s("a")).unwrap();
        b.upsert("events", "k", s("b")).unwrap();
    }
    let e = engine(dir.path());
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    assert_eq!(value_of(&a.get("events", "k").unwrap().unwrap().value), "a");
    assert_eq!(value_of(&b.get("events", "k").unwrap().unwrap().value), "b");
}

#[test]
fn cross_tenant_survives_retention() {
    let dir = tempfile::tempdir().unwrap();
    let e = engine(dir.path());
    // Retention disabled for these streams: nothing may be deleted.
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);
    a.upsert("a_events", "k", s("a")).unwrap();
    b.upsert("b_events", "k", s("b")).unwrap();
    e.enforce_retention().unwrap();
    assert_eq!(
        value_of(&a.get("a_events", "k").unwrap().unwrap().value),
        "a"
    );
    assert_eq!(
        value_of(&b.get("b_events", "k").unwrap().unwrap().value),
        "b"
    );
}

#[test]
fn per_namespace_quota_rejects_and_isolates() {
    let dir = tempfile::tempdir().unwrap();
    let mut e = StorageOptions::new(dir.path())
        .segment_size(16 * 1024 * 1024)
        .max_streams_per_namespace(1024)
        .max_index_ram_bytes(64 * 1024 * 1024)
        .open()
        .unwrap();
    // A small per-tenant quota; the global budget is much larger.
    e.set_namespace_index_ram_bytes(Some(1500));
    let a = e.namespace(&["acme"]);
    let b = e.namespace(&["globex"]);

    // Fill "acme" until it is rejected.
    let mut rejected_namespace = None;
    for i in 0..2000 {
        match a.upsert("s", &format!("k{i:05}"), s("v")) {
            Ok(_) => {}
            Err(LivenError::NamespaceIndexRamLimitExceeded { namespace, .. }) => {
                rejected_namespace = Some(namespace);
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(rejected_namespace.as_deref(), Some("acme"));

    // The other tenant is unaffected by acme's quota.
    b.upsert("s", "k0", s("b")).unwrap();
    assert_eq!(value_of(&b.get("s", "k0").unwrap().unwrap().value), "b");

    // acme's already-acknowledged writes remain readable.
    assert_eq!(value_of(&a.get("s", "k00000").unwrap().unwrap().value), "v");
}

#[test]
fn embedded_namespace_handle_isolates_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let db = liven::embed::Liven::open(dir.path()).unwrap();
    let a = db.namespace(&["acme"]);
    let b = db.namespace(&["globex"]);

    a.upsert("events", "k", serde_json::json!({"v": 1}))
        .unwrap();
    b.upsert("events", "k", serde_json::json!({"v": 2}))
        .unwrap();

    let ga = a.get("events", "k").unwrap();
    let gb = b.get("events", "k").unwrap();
    assert_eq!(ga.len(), 1);
    assert_eq!(gb.len(), 1);
    assert_ne!(ga[0].value, gb[0].value);

    a.delete("events", "k").unwrap();
    assert!(a.get("events", "k").unwrap().is_empty());
    assert_eq!(b.get("events", "k").unwrap().len(), 1);

    assert!(b.index_ram_bytes() > 0, "globex still holds a live key");
}

#[test]
fn concurrent_insert_same_key_two_namespaces_both_succeed() {
    use std::sync::{Arc, Barrier};

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(engine(dir.path()));
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for ns in ["acme", "globex"] {
        let engine = Arc::clone(&engine);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let handle = engine.namespace(&[ns]);
            barrier.wait();
            handle.insert("s", "k", s("v")).map(|_| ())
        }));
    }
    for handle in handles {
        handle
            .join()
            .unwrap()
            .expect("the same stream/key in two namespaces must both insert");
    }

    assert!(engine.namespace(&["acme"]).get("s", "k").unwrap().is_some());
    assert!(
        engine
            .namespace(&["globex"])
            .get("s", "k")
            .unwrap()
            .is_some()
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 12, .. ProptestConfig::default() })]

    #[test]
    fn random_ops_across_namespaces_match_model(
        ops in prop::collection::vec(
            (0u8..3, 0u8..6, 0i64..1000, 0u8..4), 1..18
        )
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut model: std::collections::HashMap<(u8, u8), i64> = std::collections::HashMap::new();
        let mut db = Some(engine(dir.path()));

        for (ns, key, value, action) in ops {
            let e = db.as_ref().unwrap();
            let handle = e.namespace(&[match ns { 0 => "org0", 1 => "org1", _ => "org2" }]);
            match action {
                0 | 1 => {
                    handle.upsert("s", &format!("k{key}"), DataValue::Int(value)).unwrap();
                    model.insert((ns, key), value);
                }
                2 => {
                    handle.delete("s", &format!("k{key}")).unwrap();
                    model.remove(&(ns, key));
                }
                _ => {
                    // Reopen (recovery) mid-sequence.
                    drop(db.take());
                    db = Some(engine(dir.path()));
                }
            }
            // Occasionally compact.
            if value % 11 == 0
                && let Some(e) = db.as_ref()
            {
                e.compact().unwrap();
            }
        }

        // Verify every live key in every namespace.
        let e = db.as_ref().unwrap();
        for ns in 0u8..3 {
            let handle = e.namespace(&[match ns { 0 => "org0", 1 => "org1", _ => "org2" }]);
            for key in 0u8..6 {
                let got = handle.get("s", &format!("k{key}")).unwrap();
                match (model.get(&(ns, key)), got) {
                    (Some(v), Some(rec)) => prop_assert_eq!(rec.value, DataValue::Int(*v)),
                    (None, None) => {}
                    (want, got) => prop_assert!(false, "ns {ns} key {key}: model {want:?} engine {:?}", got.map(|r| r.value)),
                }
            }
        }
    }
}
