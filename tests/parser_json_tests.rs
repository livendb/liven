use liven::parser::parse_query;
use liven::types::{DataValue, PipelineStage, Query};

fn number_f64(v: &serde_json::Value) -> f64 {
    v.as_f64().expect("number")
}

#[test]
fn exponent_numbers_parse_in_insert_upsert_update() {
    for action in ["insert", "upsert", "update"] {
        let q = parse_query(&format!(
            r#"from("s").{action}("k", {{"a": 1e-7, "b": 1E+20, "c": -2.5e3}})"#
        ))
        .unwrap_or_else(|e| panic!("{action} failed: {e}"));
        let value = match q {
            Query::Insert { value, .. }
            | Query::Upsert { value, .. }
            | Query::Update { value, .. } => value,
            other => panic!("unexpected query for {action}: {other:?}"),
        };
        assert!((number_f64(&value["a"]) - 1e-7).abs() < 1e-20);
        assert_eq!(number_f64(&value["b"]), 1e20);
        assert_eq!(number_f64(&value["c"]), -2500.0);
    }
}

#[test]
fn exponent_numbers_parse_in_remember_and_recall() {
    let q = parse_query(
        r#"from("memories").remember({"id": "m1", "text": "t", "embedding": [0.12, 1e-7, -2.5e3]})"#,
    )
    .unwrap();
    let Query::Remember { value, .. } = q else {
        panic!("expected Remember");
    };
    let embedding = value["embedding"].as_array().unwrap();
    assert!((embedding[1].as_f64().unwrap() - 1e-7).abs() < 1e-20);
    assert_eq!(embedding[2].as_f64().unwrap(), -2500.0);

    let q = parse_query(r#"from("memories") | recall([0.12, 1e-7, 1E+20, -2.5e3], 5)"#).unwrap();
    let Query::Pipeline(stages) = q else {
        panic!("expected Pipeline");
    };
    let PipelineStage::Recall { query, k } = &stages[1] else {
        panic!("expected Recall");
    };
    assert_eq!(*k, 5);
    assert!((query[1] - 1e-7_f32).abs() < 1e-12);
    assert_eq!(query[2], 1e20_f32);
    assert_eq!(query[3], -2500.0_f32);
}

#[test]
fn malformed_json_is_rejected_with_bad_token() {
    for query in [
        r#"from("s").insert("k", {"x": })"#,
        r#"from("s").insert("k", {"x": @bad})"#,
        r#"from("s").upsert("k", {"x": 1abc})"#,
        r#"from("s").update("k", {"x": 1e})"#,
        r#"from("memories").remember({"embedding": [1e]})"#,
        r#"from("s").insert([["k"]])"#,
    ] {
        let err = parse_query(query).expect_err(query);
        assert!(
            err.contains("invalid") || err.contains("batch entries") || err.contains("trailing"),
            "unexpected error for {query}: {err}"
        );
    }
    let err = parse_query(r#"from("s").insert("k", {"x": @bad})"#).unwrap_err();
    assert!(err.contains("@bad"), "error should name bad token: {err}");
}

#[test]
fn trailing_garbage_is_rejected() {
    for query in [
        r#"from("s").insert("k", {"x": 1} junk)"#,
        r#"from("s").upsert("k", {"x": 1} junk)"#,
        r#"from("s").update("k", {"x": 1} junk)"#,
        r#"from("memories").remember({"text": "t", "embedding": [1]} junk)"#,
        r#"from("s").insert([["k", {"x": 1}]] junk)"#,
    ] {
        let err = parse_query(query).expect_err(query);
        assert!(
            err.contains("trailing input"),
            "unexpected error for {query}: {err}"
        );
    }
}

#[test]
fn single_quoted_literals_are_rejected_but_explain_still_works() {
    for query in [
        r#"from("s").insert("k", {'a': 'b'})"#,
        r#"from("s").insert("k", {"a": 'b'})"#,
        r#"from('s').insert("k", {"a": "b"})"#,
        r#"from("s").delete('k')"#,
    ] {
        let err = parse_query(query).expect_err(query);
        assert!(
            err.contains("invalid") || err.contains("Parse error") || err.contains("single-quoted"),
            "unexpected error for {query}: {err}"
        );
    }

    let q = parse_query(r#"explain('from("s")')"#).unwrap();
    let liven::types::Query::Explain { inner_query } = q else {
        panic!("expected Explain");
    };
    assert!(matches!(*inner_query, liven::types::Query::Pipeline(_)));
}

#[test]
fn bare_keys_still_parse_in_key_actions() {
    let q = parse_query(r#"from("s").delete(a-b)"#).unwrap();
    let Query::DeleteKey { key, .. } = q else {
        panic!("expected DeleteKey");
    };
    assert_eq!(key, "a-b");

    let q = parse_query(r#"from("memories").forget(m-1)"#).unwrap();
    let Query::Forget { key, .. } = q else {
        panic!("expected Forget");
    };
    assert_eq!(key, "m-1");

    let q = parse_query(r#"from("s").insert(a-b, {"x": 1})"#).unwrap();
    let Query::Insert { key, .. } = q else {
        panic!("expected Insert");
    };
    assert_eq!(key, "a-b");

    let q = parse_query(r#"from("s").upsert(a:b, {"x": 1})"#).unwrap();
    let Query::Upsert { key, .. } = q else {
        panic!("expected Upsert");
    };
    assert_eq!(key, "a:b");

    // Quoted keys are still unescaped through the string literal parser.
    let q = parse_query(r#"from("s").delete("a\"b")"#).unwrap();
    let Query::DeleteKey { key, .. } = q else {
        panic!("expected DeleteKey");
    };
    assert_eq!(key, "a\"b");
}

#[test]
fn existing_valid_forms_still_parse() {
    // Unquoted keys and values, single quotes, batches, and pipeline actions.
    parse_query(r#"from("s").insert("k", {name: "Alice", ok: true, n: null})"#).unwrap();
    parse_query(r#"from("s").upsert("k", {name: test})"#).unwrap();
    parse_query(r#"from("s").insert([["k1", {name: "A"}], ["k2", {name: "B"}]])"#).unwrap();
    parse_query(r#"from("s") | filter(status == "old") .update({status: "new"})"#).unwrap();
    parse_query(r#"from("s") | filter(status == "old") .delete()"#).unwrap();

    // Recall and filter values with exponents are also valid data values.
    parse_query(r#"from("s") | filter(x == 1e-7)"#).unwrap();
    let q = parse_query(r#"from("s") | filter(x == 42)"#).unwrap();
    let Query::Pipeline(stages) = q else {
        panic!("expected pipeline");
    };
    let PipelineStage::Filter {
        expr: liven::types::FilterExpr::Simple { value, .. },
    } = &stages[1]
    else {
        panic!("expected filter");
    };
    assert_eq!(*value, DataValue::UInt(42));
}
