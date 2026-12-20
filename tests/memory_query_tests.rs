//! Agent memory through the query language: `recall`, `.remember`, `.forget`.

use liven::executor::execute_query;
use liven::parser::parse_query;
use liven::storage::StorageEngine;
use liven::types::{DataValue, Record};

fn open(tag: &str) -> (tempfile::TempDir, StorageEngine) {
    let dir = tempfile::Builder::new()
        .prefix(&format!("liven_memquery_{tag}_"))
        .tempdir()
        .expect("tempdir");
    let engine = StorageEngine::new(dir.path(), 1024 * 1024).expect("engine");
    (dir, engine)
}

fn run(engine: &StorageEngine, query: &str) -> Vec<Record> {
    let parsed = parse_query(query).unwrap_or_else(|e| panic!("parse {query}: {e}"));
    execute_query(engine, &parsed).unwrap_or_else(|e| panic!("execute {query}: {e}"))
}

fn value_json(record: &Record) -> serde_json::Value {
    liven::executor::datavalue_to_json(&record.value)
}

fn score(record: &Record) -> f64 {
    value_json(record)["_score"]
        .as_f64()
        .expect("_score present and numeric")
}

#[test]
fn memory_command_and_recall_results_are_objects() {
    let (_dir, engine) = open("objects");
    let remembered = run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}, "ttl": 60000})"#,
    );
    let DataValue::Object(obj) = &remembered[0].value else {
        panic!(
            "remember must return an object, got {:?}",
            remembered[0].value
        );
    };
    assert_eq!(obj.get("id"), Some(&DataValue::String("m1".into())));

    let hits = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 5)"#,
    );
    let DataValue::Object(hit) = &hits[0].value else {
        panic!("recall must return an object, got {:?}", hits[0].value);
    };
    assert_eq!(
        hit.get("text"),
        Some(&DataValue::String("prefers email".into()))
    );
    assert!(matches!(hit.get("embedding"), Some(DataValue::Array(_))));
    assert!(matches!(hit.get("remembered_ms"), Some(DataValue::Int(_))));
    assert!(matches!(hit.get("expires_ms"), Some(DataValue::Int(_))));
    assert!(matches!(hit.get("metadata"), Some(DataValue::Object(_))));
    assert!(matches!(hit.get("_score"), Some(DataValue::Float(_))));

    let forgotten = run(&engine, r#"from("memories").forget("m1")"#);
    let DataValue::Object(obj) = &forgotten[0].value else {
        panic!("forget must return an object, got {:?}", forgotten[0].value);
    };
    assert_eq!(obj.get("id"), Some(&DataValue::String("m1".into())));
    assert_eq!(obj.get("forgotten"), Some(&DataValue::Bool(true)));
}

#[test]
fn remember_then_recall_returns_it_first_with_score() {
    let (_dir, engine) = open("recall");
    let remember = run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})"#,
    );
    assert_eq!(value_json(&remember[0])["id"], "m1");

    let hits = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 5)"#,
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.to_string(), "m1");
    assert!(score(&hits[0]) > 0.99, "score {}", score(&hits[0]));
    assert_eq!(value_json(&hits[0])["text"], "prefers email");
}

#[test]
fn recall_then_filter_and_limit() {
    let (_dir, engine) = open("filter");
    run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})"#,
    );
    for i in 0..3 {
        run(
            &engine,
            &format!(
                r#"from("memories").remember({{"id": "other{i}", "text": "someone else", "embedding": [0.11, -0.39, 0.34], "metadata": {{"user": "u_999"}}}})"#
            ),
        );
    }

    let hits = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 20) | filter(metadata.user == "u_123") | limit(5)"#,
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.to_string(), "m1");

    let limited = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 20) | limit(2)"#,
    );
    assert_eq!(limited.len(), 2);
}

#[test]
fn forget_removes_memory_and_unknown_id_is_false() {
    let (_dir, engine) = open("forget");
    run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33]})"#,
    );

    let forgotten = run(&engine, r#"from("memories").forget("m1")"#);
    assert_eq!(value_json(&forgotten[0])["id"], "m1");
    assert_eq!(value_json(&forgotten[0])["forgotten"], true);

    let hits = run(
        &engine,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 5)"#,
    );
    assert!(hits.is_empty());

    let unknown = run(&engine, r#"from("memories").forget("missing")"#);
    assert_eq!(value_json(&unknown[0])["id"], "missing");
    assert_eq!(value_json(&unknown[0])["forgotten"], false);
}

#[test]
fn recall_position_k_and_dimension_errors() {
    let (_dir, engine) = open("errors");
    run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33]})"#,
    );

    assert!(
        parse_query(r#"from("memories") | filter(key == "m1") | recall([0.12, -0.4, 0.33], 5)"#)
            .is_err()
    );
    assert!(parse_query(r#"from("memories") | limit(5) | recall([0.12, -0.4, 0.33], 5)"#).is_err());

    let k_zero = parse_query(r#"from("memories") | recall([0.12, -0.4, 0.33], 0)"#).unwrap();
    let err = execute_query(&engine, &k_zero).expect_err("k = 0 must error");
    assert!(err.to_string().contains("k must be"), "{err}");

    let wrong_dim = parse_query(r#"from("memories") | recall([0.12, -0.4], 5)"#).unwrap();
    let err = execute_query(&engine, &wrong_dim).expect_err("dimension mismatch must error");
    assert!(err.to_string().contains("dimensions"), "{err}");
}

#[test]
fn history_shows_remember_and_forget_versions() {
    let (_dir, engine) = open("history");
    run(
        &engine,
        r#"from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33]})"#,
    );
    run(&engine, r#"from("memories").forget("m1")"#);

    let history = run(
        &engine,
        r#"from("memories") | history() | filter(key == "m1")"#,
    );
    assert_eq!(history.len(), 2, "remember + forget tombstone");
    assert!(
        history[0].value.to_string().contains("prefers email"),
        "first version keeps the remembered text"
    );
    assert!(
        history[1].flags & 0x02 != 0,
        "second version is a tombstone"
    );
}

#[test]
fn expired_memory_is_deleted_by_the_sweep() {
    let (_dir, engine) = open("sweep");
    run(
        &engine,
        r#"from("memories").remember({"id": "exp", "text": "temporary", "embedding": [0.12, -0.4, 0.33], "ttl": 1})"#,
    );
    std::thread::sleep(std::time::Duration::from_millis(20));

    assert!(engine.get("memories", "exp").unwrap().is_some());
    let deleted = liven::memory::forget_expired_all(&engine).unwrap();
    assert_eq!(deleted, 1);
    assert!(engine.get("memories", "exp").unwrap().is_none());
}
