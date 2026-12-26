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
fn filtered_recall_fills_top_k_beyond_the_initial_beam() {
    let (_dir, engine) = open("filtered_beam");
    // All 96 decoys score higher than the matches and outnumber the default beam (64).
    for i in 0..96 {
        let (y, z) = (i % 12 - 6, i / 12 - 4);
        let routing = if i % 2 == 0 {
            r#"{"team": "other", "priority": 2}"#
        } else {
            r#"{"team": "target"}"#
        };
        run(
            &engine,
            &format!(
                r#"from("memories").remember({{"id": "decoy{i}", "text": "decoy", "embedding": [20, {y}, {z}], "metadata": {{"routing": {routing}}}}})"#
            ),
        );
    }
    let priority = r#"{"team": "target", "priority": 2}"#;
    for (id, x, y, routing) in [
        ("below-threshold", 1, 4, priority),
        ("third", 1, 2, priority),
        ("second", 1, 1, r#"{"team": "target", "pinned": true}"#),
        ("first", 2, 1, priority),
    ] {
        run(
            &engine,
            &format!(
                r#"from("memories").remember({{"id": "{id}", "text": "match", "embedding": [{x}, {y}, 0], "metadata": {{"routing": {routing}}}}})"#
            ),
        );
    }

    let beam = run(&engine, r#"from("memories") | recall([1, 0, 0], 64)"#);
    assert_eq!(beam.len(), 64);
    assert!(beam.iter().all(|hit| hit.key.as_str().starts_with("decoy")));

    let predicate = r#"metadata.routing.team == "target" and (metadata.routing.priority >= 2 or metadata.routing.pinned == true) and _score > 0.4"#;
    for (k, expected) in [
        (2, &["first", "second"][..]),
        (5, &["first", "second", "third"][..]),
    ] {
        let hits = run(
            &engine,
            &format!(r#"from("memories") | recall([1, 0, 0], {k}, {predicate})"#),
        );
        let keys: Vec<_> = hits.iter().map(|hit| hit.key.as_str()).collect();
        assert_eq!(keys.as_slice(), expected);
        assert!(
            hits.windows(2)
                .all(|pair| score(&pair[0]) > score(&pair[1]))
        );
    }

    let post_filter = run(
        &engine,
        &format!(r#"from("memories") | recall([1, 0, 0], 2) | filter({predicate})"#),
    );
    assert!(post_filter.is_empty());
    assert!(
        run(
            &engine,
            r#"from("memories") | recall([1, 0, 0], 2, metadata.routing.absent != "missing")"#,
        )
        .is_empty()
    );
}

#[test]
fn filtered_recall_only_returns_current_live_versions() {
    let (_dir, engine) = open("filtered_versions");
    for query in [
        r#"from("memories").remember({"id": "expired", "text": "keep", "embedding": [1, 0], "ttl": 0})"#,
        r#"from("memories").remember({"id": "deleted", "text": "keep", "embedding": [1, 0]})"#,
        r#"from("memories").remember({"id": "updated", "text": "keep", "embedding": [1, 0]})"#,
        r#"from("memories").remember({"id": "live", "text": "keep", "embedding": [1, 1]})"#,
        r#"from("memories").forget("deleted")"#,
        r#"from("memories").remember({"id": "updated", "text": "replacement", "embedding": [1, 2]})"#,
    ] {
        run(&engine, query);
    }
    // The expired record is still stored; recall must exclude it without a sweep.
    assert!(engine.get("memories", "expired").unwrap().is_some());
    let hits = run(
        &engine,
        r#"from("memories") | recall([1, 0], 5, text == "keep")"#,
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.as_str(), "live");

    let hits = run(
        &engine,
        r#"from("memories") | recall([1, 0], 5, key == "updated" and _score < 0.6)"#,
    );
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.as_str(), "updated");
    assert_eq!(value_json(&hits[0])["text"], "replacement");
}

#[cfg(feature = "test-hooks")]
mod recall_materialization {
    use super::{open, run, score, value_json};
    use liven::storage::{StorageEngine, set_read_test_hook};
    use liven::types::Record;
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    const QUERIES: [&str; 2] = [
        r#"from("memories") | recall([1, 0], 1)"#,
        r#"from("memories") | recall([1, 0], 1, text == "original" and _score > 0.9)"#,
    ];
    const SEED: &str =
        r#"from("memories").remember({"id": "m1", "text": "original", "embedding": [1, 0]})"#;

    fn recall_during_final_read(
        engine: &StorageEngine,
        query: &str,
        on_read: impl FnOnce() + 'static,
    ) -> Vec<Record> {
        let fired = Rc::new(Cell::new(false));
        let fired_in_hook = Rc::clone(&fired);
        // With a warm index and one candidate, the first read validates the
        // scored hit. The second has captured the executor's final read pointer.
        set_read_test_hook(move || {
            set_read_test_hook(move || {
                on_read();
                fired_in_hook.set(true);
            });
        });
        let hits = run(engine, query);
        assert!(fired.get(), "did not reach the final read: {query}");
        hits
    }

    #[test]
    fn replacement_after_final_pointer_capture_drops_the_hit() {
        for query in QUERIES {
            let (_dir, engine) = open("final_replace");
            let engine = Arc::new(engine);
            run(&engine, SEED);
            assert_eq!(run(&engine, query).len(), 1);

            let writer = Arc::clone(&engine);
            let hits = recall_during_final_read(&engine, query, move || {
                std::thread::spawn(move || {
                    run(
                        &writer,
                        r#"from("memories").remember({"id": "m1", "text": "replacement", "embedding": [-1, 0]})"#,
                    );
                })
                .join()
                .unwrap();
            });
            assert!(hits.is_empty(), "returned a replaced hit: {query}");

            let current = run(&engine, QUERIES[0]);
            assert_eq!(current.len(), 1);
            assert_eq!(value_json(&current[0])["text"], "replacement");
            assert!(score(&current[0]) < -0.99);
        }
    }

    #[test]
    fn deletion_after_final_pointer_capture_drops_the_hit() {
        for query in QUERIES {
            let (_dir, engine) = open("final_delete");
            let engine = Arc::new(engine);
            run(&engine, SEED);
            assert_eq!(run(&engine, query).len(), 1);

            let writer = Arc::clone(&engine);
            let hits = recall_during_final_read(&engine, query, move || {
                std::thread::spawn(move || {
                    let forgotten = run(&writer, r#"from("memories").forget("m1")"#);
                    assert_eq!(value_json(&forgotten[0])["forgotten"], true);
                })
                .join()
                .unwrap();
            });
            assert!(hits.is_empty(), "returned a deleted hit: {query}");
        }
    }

    #[test]
    fn expiry_sweep_preserves_a_memory_replaced_after_it_was_scanned() {
        let (_dir, engine) = open("sweep_replacement");
        let engine = Arc::new(engine);
        for id in ["a", "z"] {
            run(
                &engine,
                &format!(
                    r#"from("memories").remember({{"id":"{id}","text":"expired","embedding":[1,0],"ttl":0}})"#
                ),
            );
        }
        let writer = Arc::clone(&engine);
        // The scan has already collected a's expired sequence when it reaches z.
        set_read_test_hook(move || {
            set_read_test_hook(move || {
                run(
                    &writer,
                    r#"from("memories").remember({"id":"a","text":"replacement","embedding":[1,0]})"#,
                );
            });
        });
        assert_eq!(liven::memory::forget_expired_all(&engine).unwrap(), 1);
        let hits = run(
            &engine,
            r#"from("memories") | recall([1,0], 2, text == "replacement")"#,
        );
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key.as_str(), "a");
        assert!(engine.get("memories", "z").unwrap().is_none());
    }

    #[test]
    fn expiry_during_final_read_drops_the_hit_without_a_sweep() {
        for query in QUERIES {
            let (_dir, engine) = open("final_expiry");
            run(
                &engine,
                r#"from("memories").remember({"id": "m1", "text": "original", "embedding": [1, 0], "ttl": 1500})"#,
            );
            let warm = run(&engine, query);
            assert_eq!(warm.len(), 1);
            let expires_ms = value_json(&warm[0])["expires_ms"].as_u64().unwrap();
            let deadline = SystemTime::UNIX_EPOCH + Duration::from_millis(expires_ms);

            let hits = recall_during_final_read(&engine, query, move || {
                let remaining = deadline
                    .duration_since(SystemTime::now())
                    .expect("memory must still be live at the final read");
                std::thread::sleep(remaining.min(Duration::from_millis(1500)));
                assert!(SystemTime::now() >= deadline, "TTL did not elapse");
            });
            assert!(hits.is_empty(), "returned an expired hit: {query}");
            assert!(engine.get("memories", "m1").unwrap().is_some());
        }
    }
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

    for query in [
        r#"from("memories") | recall([0.12, -0.4, 0.33], 0)"#,
        r#"from("memories") | recall([0.12, -0.4, 0.33], 0, key == "m1")"#,
    ] {
        let err =
            execute_query(&engine, &parse_query(query).unwrap()).expect_err("k = 0 must error");
        assert!(err.to_string().contains("k must be"), "{err}");
    }

    for query in [
        r#"from("memories") | recall([0.12, -0.4], 5)"#,
        r#"from("memories") | recall([0.12, -0.4], 5, key == "missing")"#,
    ] {
        let err = execute_query(&engine, &parse_query(query).unwrap())
            .expect_err("dimension mismatch must error even with no matching key");
        assert!(err.to_string().contains("dimensions"), "{err}");
    }
}

#[test]
fn filtered_recall_rejects_invalid_predicates_and_positions() {
    for query in [
        r#"from("memories") | recall([1, 0], 2,)"#,
        r#"from("memories") | recall([1, 0], 2, filter(text == "keep"))"#,
        r#"from("memories") | recall([1, 0], 2, text == "keep" and)"#,
        r#"from("memories") | recall([1, "invalid"], 2, text == "keep")"#,
        r#"from("memories") | limit(2) | recall([1, 0], 2, text == "keep")"#,
        r#"from("memories") | recall([1, 0], 2, text == "keep") | recall([1, 0], 2)"#,
    ] {
        assert!(parse_query(query).is_err(), "accepted {query}");
    }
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
