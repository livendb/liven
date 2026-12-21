//! Queries come from untrusted clients and release builds use `panic = "abort"`,
//! so a panic anywhere on the query path takes the whole process down. These
//! tests pin the inputs that used to panic and fuzz the parser around them.

use std::panic::{AssertUnwindSafe, catch_unwind};

use liven::Liven;
use liven::parser::parse_query;
use liven::query::Pipeline;
use serde_json::json;

fn db() -> (Liven, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("s", "a", json!({"n": 1, "v": [1, 2, 3]}))
        .unwrap();
    db.insert("s", "b", json!({"n": 2, "v": [3, 2, 1]}))
        .unwrap();
    db.insert("t", "a", json!({"n": 3})).unwrap();
    (db, dir)
}

/// Each query must return (Ok or Err) without panicking.
#[test]
fn hostile_queries_never_panic() {
    let (db, _dir) = db();
    let huge = "99999999999999999999999";
    let queries = [
        format!("from(s) | limit({huge})"),
        format!("from(s) | window({huge}, count)"),
        "from(s) | window(0, count)".to_string(),
        "from(s) | window(18446744073709551615, sum)".to_string(),
        "from(s) | window(9223372036854775808, avg)".to_string(),
        format!("from(s) | page({huge}, {huge})"),
        "from(s) | page(18446744073709551615, 18446744073709551615)".to_string(),
        "from(s) | page(3, 9223372036854775807)".to_string(),
        "from(s) | vector_search(v, [1, 2, 3], 18446744073709551615)".to_string(),
        "from(s) | vector_search(v, [1, 2, 3], 1000000000000)".to_string(),
        "explain(\")".to_string(),
        "explain(')".to_string(),
        "explain()".to_string(),
        "from(s) | correlate(t, n, within: 18446744073709551615)".to_string(),
        "from(s) | sequence(n == 1, n == 2, within: 18446744073709551615)".to_string(),
    ];
    for q in &queries {
        let result = catch_unwind(AssertUnwindSafe(|| db.query(q)));
        assert!(result.is_ok(), "query panicked: {q}");
    }
}

#[test]
fn overflowing_numbers_are_parse_errors() {
    assert!(parse_query("from(s) | limit(99999999999999999999999)").is_err());
    assert!(parse_query("from(s) | window(99999999999999999999999, count)").is_err());
    assert!(parse_query("from(s) | window(0, count)").is_err());
    // Page sizes and offsets must not silently fall back to defaults on overflow.
    assert!(parse_query("from(s) | page(cursor(\"\"), 99999999999999999999999)").is_err());
    assert!(parse_query("from(s) | page(99999999999999999999999, 10)").is_err());
    assert!(parse_query("from(s) | page(1, 99999999999999999999999)").is_err());
    assert!(parse_query("from(s) | page(cursor(\"\"), -1)").is_err());
    assert!(parse_query("from(s) | page(cursor(\"\"))").is_err());
    // Values that fit still parse.
    assert!(parse_query("from(s) | limit(10)").is_ok());
    assert!(parse_query("from(s) | window(1000, count)").is_ok());
    assert!(parse_query("from(s) | page(cursor(\"\"), 0)").is_ok());
    assert!(parse_query("from(s) | page(1, 10)").is_ok());
}

#[test]
fn typed_zero_window_is_an_error_not_a_panic() {
    let (db, _dir) = db();
    let pipeline = Pipeline::from("s").window(0, liven::types::AggregateStrategy::Count);
    let result = catch_unwind(AssertUnwindSafe(|| db.run(pipeline.build())));
    let inner = result.expect("typed window(0) panicked");
    assert!(inner.is_err(), "window(0) must be rejected");
}

#[test]
fn huge_vector_k_returns_all_matches() {
    let (db, _dir) = db();
    let records = db
        .query("from(s) | vector_search(v, [1, 2, 3], 1000000000000)")
        .unwrap();
    assert_eq!(records.len(), 2);
}

/// Deterministic mutation fuzz: truncate, splice digits, and insert
/// multi-byte characters at every position of a seed corpus.
#[test]
fn mutated_queries_never_panic() {
    let seeds = [
        r#"from("logs") | filter(status == "error") | limit(5)"#,
        "from(s) | window(1000, count) | page(2, 10)",
        "from(s) | vector_search(v, [1, -2, 3], 4)",
        "from(s) | vector_filter(v, [1, 2], 0.5)",
        "from(s) | correlate(t, n, within: 1000)",
        "from(s) | sequence(n == 1, n == 2, within: 500)",
        "from(s) | page(cursor(\"k\"), 10) | sort(n, desc)",
        "explain(\"from(s) | limit(1)\")",
        "from(s).insert(\"k\", {\"a\": 1})",
        "from(s) | filter(key == \"a\").update({\"n\": 9})",
        "backup(\"nightly\")",
        "streams()",
    ];
    let inserts = [
        "99999999999999999999999",
        "0",
        "-1",
        "\"",
        "'",
        "(",
        ")",
        "|",
        ",",
        "é",
        "日本",
        "\u{1F600}",
        "",
    ];
    let mut seen = 0usize;
    for seed in seeds {
        let chars: Vec<char> = seed.chars().collect();
        for cut in 0..=chars.len() {
            let prefix: String = chars[..cut].iter().collect();
            let suffix: String = chars[cut..].iter().collect();
            for ins in inserts {
                for candidate in [
                    format!("{prefix}{ins}"),
                    format!("{prefix}{ins}{suffix}"),
                    format!("{ins}{suffix}"),
                ] {
                    let r = catch_unwind(|| parse_query(&candidate));
                    assert!(r.is_ok(), "parse_query panicked on: {candidate:?}");
                    seen += 1;
                }
            }
        }
    }
    assert!(seen > 10_000);
}

/// Non-ASCII text before an action used to split the query at a char index
/// instead of a byte index.
#[test]
fn non_ascii_before_action_splits_correctly() {
    let (db, _dir) = db();
    db.insert("people", "jose", json!({"name": "José", "n": 1}))
        .unwrap();
    db.query(r#"from(people) | filter(name == "José").update({"n": 2})"#)
        .unwrap();
    let recs = db.get("people", "jose").unwrap();
    assert_eq!(recs.len(), 1);
    let text = recs[0].value.to_string();
    assert!(text.contains("\"n\":2"), "update was not applied: {text}");
}
