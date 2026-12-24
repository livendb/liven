use liven::Liven;
use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::StorageEngine;
use liven::types::DataValue;
use serde_json::json;

fn keys(db: &Liven, query: &str) -> Vec<String> {
    db.query(query)
        .unwrap()
        .into_iter()
        .map(|r| r.key.to_string())
        .collect()
}

fn engine_keys(engine: &StorageEngine, query: &str) -> liven::error::Result<Vec<String>> {
    execute_query(engine, &parse_query(query).unwrap())
        .map(|rows| rows.into_iter().map(|r| r.key.to_string()).collect())
}

fn engine_with_limit(limit: usize, count: usize) -> (StorageEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = StorageEngine::new(dir.path(), 16 * 1024 * 1024).unwrap();
    engine.set_max_scan_results(limit);
    for i in 0..count {
        engine
            .append(
                "s",
                &format!("k{i:02}"),
                DataValue::String(format!(r#"{{"x":{i}}}"#)),
                false,
            )
            .unwrap();
    }
    (engine, dir)
}

#[test]
fn cursor_paging_is_key_ordered() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    for (key, x) in [("k3", 3), ("k1", 1), ("k4", 4), ("k2", 2)] {
        db.insert("s", key, json!({"x": x})).unwrap();
    }

    assert_eq!(
        keys(&db, r#"from("s") | page(cursor(""), 2)"#),
        vec!["k1", "k2"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k2"), 2)"#),
        vec!["k3", "k4"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k4"), 2)"#),
        Vec::<String>::new()
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("k1a"), 2)"#),
        vec!["k2", "k3"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | page(cursor("z"), 2)"#),
        Vec::<String>::new()
    );

    // General path (a stage before PageCursor) is also key-ordered.
    assert_eq!(
        keys(&db, r#"from("s") | filter(x >= 0) | page(cursor("k1"), 2)"#),
        vec!["k2", "k3"]
    );
    assert_eq!(
        keys(&db, r#"from("s") | filter(x >= 0) | page(cursor(""), 2)"#),
        vec!["k1", "k2"]
    );
}

#[test]
fn cursor_paging_on_an_empty_stream() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("empty", "only", json!({"x": 1})).unwrap();
    db.delete("empty", "only").unwrap();

    assert!(keys(&db, r#"from("empty") | page(cursor(""), 2)"#).is_empty());
}

#[test]
fn cursor_pagination_respects_max_scan_results() {
    let (engine, _dir) = engine_with_limit(3, 10);

    // Below, equal to and above the configured limit.
    assert_eq!(
        engine_keys(&engine, r#"from("s") | page(cursor(""), 2)"#).unwrap(),
        vec!["k00", "k01"]
    );
    assert_eq!(
        engine_keys(&engine, r#"from("s") | page(cursor(""), 3)"#).unwrap(),
        vec!["k00", "k01", "k02"]
    );
    let err = engine_keys(&engine, r#"from("s") | page(cursor(""), 4)"#).unwrap_err();
    assert!(
        err.to_string()
            .contains("Scan result limit reached (3 records)"),
        "{err}"
    );

    // An extremely large requested page cannot bypass the cap.
    let max_page = format!(r#"from("s") | page(cursor(""), {})"#, usize::MAX);
    let err = engine_keys(&engine, &max_page).unwrap_err();
    assert!(
        err.to_string()
            .contains("Scan result limit reached (3 records)"),
        "{err}"
    );

    // A bounded page near the end of the stream with fewer remaining records
    // than the cap is allowed, matching an ordinary scan.
    assert_eq!(
        engine_keys(&engine, r#"from("s") | page(cursor("k07"), 10)"#).unwrap(),
        vec!["k08", "k09"]
    );
    // Hitting the cap with a request above it fails, matching the ordinary
    // scan semantics (which reject at the cap when asked for more).
    let err = engine_keys(&engine, r#"from("s") | page(cursor("k06"), 10)"#).unwrap_err();
    assert!(
        err.to_string().contains("Scan result limit reached"),
        "{err}"
    );

    // Zero-size page is empty and does not hit the cap.
    assert!(
        engine_keys(&engine, r#"from("s") | page(cursor(""), 0)"#)
            .unwrap()
            .is_empty()
    );

    // A stream shorter than the configured cap can satisfy an oversized page.
    for key in ["a", "b"] {
        engine
            .append("short", key, DataValue::String("v".into()), false)
            .unwrap();
    }
    assert_eq!(
        engine_keys(&engine, r#"from("short") | page(cursor(""), 10)"#).unwrap(),
        vec!["a", "b"]
    );
    assert_eq!(
        engine_keys(
            &engine,
            &format!(r#"from("short") | page(cursor(""), {})"#, usize::MAX)
        )
        .unwrap(),
        vec!["a", "b"]
    );

    // Exact-cap stream with limit == cap is allowed; limit > cap is rejected.
    for i in 0..3 {
        engine
            .append(
                "exact",
                &format!("e{i}"),
                DataValue::String("v".into()),
                false,
            )
            .unwrap();
    }
    assert_eq!(
        engine_keys(&engine, r#"from("exact") | page(cursor(""), 3)"#).unwrap(),
        vec!["e0", "e1", "e2"]
    );
    assert!(engine_keys(&engine, r#"from("exact") | page(cursor(""), 4)"#).is_err());

    // Ordinary scan semantics used for comparison.
    assert_eq!(engine.scan_live_stream("s", 3).unwrap().len(), 3);
    assert!(engine.scan_live_stream("s", 4).is_err());
    assert_eq!(engine.scan_live_stream("short", 10).unwrap().len(), 2);
    assert_eq!(engine.scan_live_stream("exact", 3).unwrap().len(), 3);
    assert!(engine.scan_live_stream("exact", 10).is_err());
}

#[test]
fn cursor_pagination_matches_zero_scan_limit_semantics() {
    let (engine, _dir) = engine_with_limit(0, 2);
    assert!(
        engine_keys(&engine, r#"from("s") | page(cursor(""), 0)"#)
            .unwrap()
            .is_empty()
    );
    let err = engine_keys(&engine, r#"from("s") | page(cursor(""), 1)"#).unwrap_err();
    assert!(
        err.to_string()
            .contains("Scan result limit reached (0 records)"),
        "{err}"
    );
    assert!(engine.scan_live_stream("s", 0).unwrap().is_empty());
    assert!(engine.scan_live_stream("s", 1).is_err());
}

#[test]
fn cursor_pagination_handles_missing_replaced_and_deleted_records() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    let missing = db
        .query(r#"from("missing") | page(cursor(""), 2)"#)
        .unwrap_err();
    assert!(missing.to_string().contains("does not exist"), "{missing}");

    db.insert("s", "k1", json!({"x": 1})).unwrap();
    db.insert("s", "k2", json!({"x": 2})).unwrap();
    db.insert("s", "k3", json!({"x": 3})).unwrap();
    db.upsert("s", "k2", json!({"x": 20})).unwrap();
    db.delete("s", "k3").unwrap();

    let rows = db.query(r#"from("s") | page(cursor(""), 10)"#).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.key.to_string()).collect::<Vec<_>>(),
        vec!["k1", "k2"]
    );
    let replaced = rows.iter().find(|r| r.key.as_str() == "k2").unwrap();
    let rendered = match &replaced.value {
        DataValue::String(s) => s.clone(),
        other => format!("{other:?}"),
    };
    assert!(rendered.contains("20"), "{rendered}");

    // Consecutive pages over an unchanged dataset neither duplicate nor omit.
    for i in 0..7 {
        db.insert("pages", format!("p{i:02}"), json!({"i": i}))
            .unwrap();
    }
    let mut collected = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = db
            .query(&format!(r#"from("pages") | page(cursor("{cursor}"), 3)"#))
            .unwrap();
        if page.is_empty() {
            break;
        }
        for record in page {
            collected.push(record.key.to_string());
        }
        cursor = collected.last().unwrap().clone();
    }
    assert_eq!(
        collected,
        vec!["p00", "p01", "p02", "p03", "p04", "p05", "p06"]
    );
}

#[test]
fn cursor_pagination_stays_within_default_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("s", "k1", json!({"v": "root1"})).unwrap();
    db.insert("s", "k2", json!({"v": "root2"})).unwrap();
    db.namespace(&["tenant"])
        .insert("s", "k0", json!({"v": "a"}))
        .unwrap();
    db.namespace(&["tenant"])
        .insert("s", "k1", json!({"v": "a1"}))
        .unwrap();
    db.namespace(&["tenant", "nested"])
        .insert("s", "k0", json!({"v": "b"}))
        .unwrap();

    let root = db.query(r#"from("s") | page(cursor(""), 10)"#).unwrap();
    assert_eq!(
        root.iter().map(|r| r.key.to_string()).collect::<Vec<_>>(),
        vec!["k1", "k2"]
    );
    assert_eq!(db.namespace(&["tenant"]).scan("s", 10).unwrap().len(), 2);
    assert_eq!(
        db.namespace(&["tenant", "nested"])
            .scan("s", 10)
            .unwrap()
            .len(),
        1
    );
}
