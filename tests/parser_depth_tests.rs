//! Parser recursion-depth protection tests.

use liven::Liven;
use liven::parser::{MAX_QUERY_NESTING_DEPTH, parse_pipeline, parse_query};
use liven::types::{FilterExpr, PipelineStage, Query};
use serde_json::json;

const LIMIT: usize = MAX_QUERY_NESTING_DEPTH;

fn assert_depth_error(err: &str) {
    let lower = err.to_lowercase();
    assert!(
        lower.contains("nesting") && err.contains(&LIMIT.to_string()),
        "expected descriptive nesting-depth error, got: {err}"
    );
}

fn filter_parens(depth: usize) -> String {
    format!(
        "from(s) | filter({}n == 1{})",
        "(".repeat(depth),
        ")".repeat(depth)
    )
}

fn filter_nots(depth: usize) -> String {
    format!("from(s) | filter({}n == 1)", "not ".repeat(depth))
}

fn filter_nested_arrays(depth: usize) -> String {
    format!(
        "from(s) | filter(n == {}1{})",
        "[".repeat(depth),
        "]".repeat(depth)
    )
}

fn insert_nested_objects(depth: usize) -> String {
    let mut value = "1".to_string();
    for _ in 0..depth {
        value = format!("{{a: {value}}}");
    }
    format!("from(s).insert(\"k\", {value})")
}

fn insert_nested_arrays(depth: usize) -> String {
    let value = format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
    format!("from(s).insert(\"k\", {value})")
}

fn nested_explain(depth: usize) -> String {
    let mut query = "streams()".to_string();
    for _ in 0..depth {
        query = format!("explain('{query}')");
    }
    query
}

#[test]
fn normal_and_valid_nested_queries_still_parse() {
    let valid = [
        r#"from("s") | filter(((n == 1 or n == 2) and not n == 3))"#,
        r#"from("s") | filter(key in ["a", "b"]) | limit(5)"#,
        r#"from("s").insert("k", {a: {b: [1, 2, {c: 3}]}})"#,
        r#"from("s") | filter(n == [[1, 2], [3, 4]])"#,
        r#"explain('from("s") | filter((n == 1))')"#,
        r#"from("s") | sequence(n == 1, then: (n == 2 or n == 3), within: 1000)"#,
    ];
    for query in valid {
        assert!(
            parse_query(query).is_ok(),
            "valid query was rejected: {query}"
        );
    }
    assert!(parse_pipeline(r#"from("s") | filter((n == 1 or not n == 2))"#).is_ok());
}

#[test]
fn filter_parentheses_enforce_the_depth_limit() {
    let below = filter_parens(LIMIT - 4);
    let at = filter_parens(LIMIT - 3);
    let above = filter_parens(LIMIT - 2);

    assert!(parse_query(&below).is_ok(), "depth below limit rejected");
    assert!(parse_query(&at).is_ok(), "query at depth limit rejected");
    let err = parse_query(&above).unwrap_err();
    assert_depth_error(&err);

    // Direct parse_pipeline starts one parser frame lower than parse_query.
    assert!(parse_pipeline(&filter_parens(LIMIT - 2)).is_ok());
    let err = parse_pipeline(&filter_parens(LIMIT - 1)).unwrap_err();
    assert_depth_error(&err);
}

#[test]
fn unary_not_chains_enforce_the_depth_limit() {
    assert!(parse_query(&filter_nots(LIMIT - 4)).is_ok());
    assert!(parse_query(&filter_nots(LIMIT - 3)).is_ok());

    let err = parse_query(&filter_nots(LIMIT - 2)).unwrap_err();
    assert_depth_error(&err);

    let err = parse_query(&filter_nots(10_000)).unwrap_err();
    assert_depth_error(&err);
}

#[test]
fn nested_data_value_arrays_enforce_the_depth_limit() {
    assert!(parse_query(&filter_nested_arrays(LIMIT - 4)).is_ok());
    assert!(parse_query(&filter_nested_arrays(LIMIT - 3)).is_ok());

    let err = parse_query(&filter_nested_arrays(LIMIT - 2)).unwrap_err();
    assert_depth_error(&err);

    let err = parse_query(&filter_nested_arrays(10_000)).unwrap_err();
    assert_depth_error(&err);
}

#[test]
fn nested_json_objects_and_arrays_enforce_the_depth_limit() {
    assert!(parse_query(&insert_nested_objects(LIMIT - 3)).is_ok());
    assert!(parse_query(&insert_nested_objects(LIMIT - 2)).is_ok());
    assert_depth_error(&parse_query(&insert_nested_objects(LIMIT - 1)).unwrap_err());

    assert!(parse_query(&insert_nested_arrays(LIMIT - 3)).is_ok());
    assert!(parse_query(&insert_nested_arrays(LIMIT - 2)).is_ok());
    assert_depth_error(&parse_query(&insert_nested_arrays(LIMIT - 1)).unwrap_err());

    let err = parse_query(&insert_nested_objects(5000)).unwrap_err();
    assert_depth_error(&err);

    let mut vec_value = "1".to_string();
    for _ in 0..LIMIT {
        vec_value = format!("vec([{vec_value}])");
    }
    let query = format!("from(s).insert(\"k\", {vec_value})");
    assert_depth_error(&parse_query(&query).unwrap_err());
}

#[test]
fn nested_explain_queries_enforce_the_depth_limit() {
    assert!(parse_query(&nested_explain(LIMIT - 2)).is_ok());
    assert!(parse_query(&nested_explain(LIMIT - 1)).is_ok());

    let err = parse_query(&nested_explain(LIMIT)).unwrap_err();
    assert_depth_error(&err);

    let err = parse_query(&nested_explain(5000)).unwrap_err();
    assert_depth_error(&err);
}

#[test]
fn deeply_nested_logical_expressions_are_rejected() {
    let mut expr = "n == 0".to_string();
    for i in 0..5000 {
        expr = if i % 2 == 0 {
            format!("(n == {i} and {expr})")
        } else {
            format!("(n == {i} or {expr})")
        };
    }
    let query = format!("from(s) | filter({expr})");
    let err = parse_query(&query).unwrap_err();
    assert_depth_error(&err);
}

#[test]
fn malformed_deeply_nested_queries_return_depth_errors_without_panicking() {
    let deep_parens = format!("from(s) | filter({}n == 1", "(".repeat(10_000));
    assert_depth_error(&parse_query(&deep_parens).unwrap_err());

    let deep_arrays = format!("from(s) | filter(n == {}1", "[".repeat(10_000));
    assert_depth_error(&parse_query(&deep_arrays).unwrap_err());

    let mut deep_object = "1".to_string();
    for _ in 0..5000 {
        deep_object = format!("{{a: {deep_object}");
    }
    let query = format!("from(s).insert(\"k\", {deep_object})");
    assert_depth_error(&parse_query(&query).unwrap_err());
}

#[test]
fn sibling_expressions_do_not_consume_the_depth_budget() {
    let terms = (0..1000)
        .map(|i| format!("n == {i}"))
        .collect::<Vec<_>>()
        .join(" or ");
    let query = format!("from(s) | filter({terms})");
    assert!(parse_query(&query).is_ok(), "sibling OR terms rejected");

    let values = (0..1000)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!("from(s) | filter(n in [{values}])");
    assert!(parse_query(&query).is_ok(), "sibling array items rejected");

    let nested = filter_parens(LIMIT - 3);
    let query = format!(
        "{nested} | filter({}n == 2{})",
        "(".repeat(LIMIT - 3),
        ")".repeat(LIMIT - 3)
    );
    assert!(
        parse_query(&query).is_ok(),
        "sibling pipeline stages accumulated depth"
    );
}

fn filter_depth(expr: &FilterExpr) -> usize {
    let mut max_depth = 0;
    let mut stack = vec![(expr, 1usize)];
    while let Some((expr, depth)) = stack.pop() {
        max_depth = max_depth.max(depth);
        match expr {
            FilterExpr::And { left, right } | FilterExpr::Or { left, right } => {
                stack.push((left, depth + 1));
                stack.push((right, depth + 1));
            }
            FilterExpr::Not { expr } => stack.push((expr, depth + 1)),
            FilterExpr::Simple { .. } => {}
        }
    }
    max_depth
}

#[test]
fn long_logical_chains_stay_shallow_and_evaluate_safely() {
    const TERMS: usize = 50_000;
    let terms = (0..TERMS)
        .map(|i| format!("n == {i}"))
        .collect::<Vec<_>>()
        .join(" or ");
    let query = format!("from(s) | filter({terms})");
    let parsed = parse_query(&query).unwrap();
    let Query::Pipeline(stages) = &parsed else {
        panic!("expected pipeline");
    };
    let PipelineStage::Filter { expr } = &stages[1] else {
        panic!("expected filter stage");
    };
    assert!(
        filter_depth(expr) <= 32,
        "sibling chain produced a deep AST: depth {}",
        filter_depth(expr)
    );
    drop(parsed);

    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("s", "a", json!({"n": TERMS - 1})).unwrap();
    let records = db.query(&query).unwrap();
    assert_eq!(records.len(), 1);
}

#[test]
fn recursion_limit_is_safe_on_a_small_thread_stack() {
    let handle = std::thread::Builder::new()
        .name("parser-depth-small-stack".to_string())
        .stack_size(512 * 1024)
        .spawn(|| {
            let at_limit = filter_parens(LIMIT - 3);
            assert!(parse_query(&at_limit).is_ok());
            assert_depth_error(&parse_query(&filter_parens(10_000)).unwrap_err());

            let dir = tempfile::tempdir().unwrap();
            let db = Liven::open(dir.path()).unwrap();
            db.insert("s", "a", json!({"n": 1})).unwrap();
            assert_eq!(db.query(&at_limit).unwrap().len(), 1);
        })
        .unwrap();
    handle.join().unwrap();
}

#[test]
fn embedded_queries_keep_working_after_a_depth_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let db = Liven::open(dir.path()).unwrap();
    db.insert("s", "a", json!({"n": 1})).unwrap();

    let err = db.query(&filter_parens(10_000)).unwrap_err().to_string();
    assert_depth_error(&err);

    let records = db.query("from(s) | filter(n == 1)").unwrap();
    assert_eq!(records.len(), 1);
    let records = db.query("from(s) | filter((n == 1))").unwrap();
    assert_eq!(records.len(), 1);
}
