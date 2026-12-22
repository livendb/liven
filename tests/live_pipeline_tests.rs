use futures_util::StreamExt;
use liven::executor::{datavalue_to_json, execute_query, execute_query_stream};
use liven::parser::parse_query;
use liven::storage::{StorageEngine, StorageOptions};
use liven::types::{
    AggregateStrategy, DataValue, ExportFormat, FilterExpr, Op, PipelineStage, Query,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn pipeline(query: &str) -> Vec<PipelineStage> {
    match parse_query(query).unwrap() {
        Query::Pipeline(stages) => stages,
        other => panic!("unexpected query: {other:?}"),
    }
}

fn from(stream: &str) -> PipelineStage {
    PipelineStage::From {
        stream_name: stream.to_string(),
    }
}

#[tokio::test]
async fn supported_live_pipeline_replays_history_and_applies_stages() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    engine
        .append(
            "events",
            "h1",
            DataValue::String(r#"{"type":"click","amount":10,"note":"hist"}"#.into()),
            false,
        )
        .unwrap();
    engine
        .append(
            "events",
            "h2",
            DataValue::String(r#"{"type":"other","amount":20}"#.into()),
            false,
        )
        .unwrap();

    let stages = pipeline(r#"from("events") | filter(type == "click") | map(type, amount)"#);
    let stream = execute_query_stream(engine.clone(), stages).unwrap();
    let mut stream = Box::pin(stream);

    let historical = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("historical timeout")
        .expect("historical missing")
        .expect("historical error");
    assert_eq!(historical.key.as_str(), "h1");
    assert_eq!(
        datavalue_to_json(&historical.value),
        json!({"type": "click", "amount": 10})
    );

    engine
        .append(
            "events",
            "l1",
            DataValue::String(r#"{"type":"click","amount":30}"#.into()),
            false,
        )
        .unwrap();
    engine
        .append(
            "events",
            "l2",
            DataValue::String(r#"{"type":"other","amount":40}"#.into()),
            false,
        )
        .unwrap();
    engine
        .append(
            "events",
            "l3",
            DataValue::String(r#"{"type":"click","amount":50}"#.into()),
            false,
        )
        .unwrap();

    for (expected_key, expected_amount) in [("l1", 30), ("l3", 50)] {
        let live = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("live timeout")
            .expect("live missing")
            .expect("live error");
        assert_eq!(live.key.as_str(), expected_key);
        assert_eq!(
            datavalue_to_json(&live.value),
            json!({"type": "click", "amount": expected_amount})
        );
    }
}

fn unsupported_stage_cases() -> Vec<(PipelineStage, &'static str)> {
    let simple = FilterExpr::Simple {
        field: "type".into(),
        operator: Op::Eq,
        value: DataValue::String("click".into()),
    };
    vec![
        (
            PipelineStage::VectorFilter {
                field: "v".into(),
                query_vector: vec![1, 2],
                threshold: ordered_float::OrderedFloat(0.5),
            },
            "vector_filter",
        ),
        (
            PipelineStage::VectorSearch {
                field: "v".into(),
                query_vector: vec![1, 2],
                top_k: 1,
            },
            "vector_search",
        ),
        (
            PipelineStage::Recall {
                query: vec![1.0, 2.0],
                k: 1,
            },
            "recall",
        ),
        (PipelineStage::Count, "count"),
        (
            PipelineStage::Group {
                field: "type".into(),
                aggregations: vec!["count()".into()],
            },
            "group",
        ),
        (
            PipelineStage::Window {
                duration_ms: 1000,
                strategy: AggregateStrategy::Count,
            },
            "window",
        ),
        (
            PipelineStage::Sequence {
                steps: vec![simple.clone(), simple],
                within_ms: 1000,
            },
            "sequence",
        ),
        (PipelineStage::Limit { count: 1 }, "limit"),
        (
            PipelineStage::Sort {
                field: "amount".into(),
                descending: false,
            },
            "sort",
        ),
        (
            PipelineStage::Distinct {
                field: "type".into(),
            },
            "distinct",
        ),
        (
            PipelineStage::Page {
                page_number: 1,
                page_size: 1,
            },
            "page",
        ),
        (
            PipelineStage::PageCursor {
                cursor: String::new(),
                page_size: 1,
            },
            "page_cursor",
        ),
        (
            PipelineStage::Enrich {
                source_stream: "other".into(),
                join_key: "id".into(),
            },
            "enrich",
        ),
        (
            PipelineStage::Chain {
                target_stream: "other".into(),
                join_key: "id".into(),
            },
            "chain",
        ),
        (
            PipelineStage::Correlate {
                source_stream: "other".into(),
                join_key: "id".into(),
                within_ms: 1000,
            },
            "correlate",
        ),
        (PipelineStage::History, "history"),
        (PipelineStage::Delete, "delete"),
        (PipelineStage::Trash, "trash"),
        (
            PipelineStage::Export {
                format: ExportFormat::Jsonl,
            },
            "export",
        ),
    ]
}

#[test]
fn execute_query_stream_rejects_unsupported_live_stages() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    engine
        .append(
            "events",
            "h1",
            DataValue::String(r#"{"type":"click"}"#.into()),
            false,
        )
        .unwrap();

    for (stage, name) in unsupported_stage_cases() {
        let stages = vec![from("events"), stage];
        let direct = Query::Listen {
            pipeline: stages.clone(),
        };
        let error = execute_query(&engine, &direct).unwrap_err().to_string();
        assert!(
            error.contains("not supported") && error.contains(name),
            "{error}"
        );
        let err = match execute_query_stream(engine.clone(), stages) {
            Ok(_) => panic!("stage {name} must be rejected for live subscriptions"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("not supported"), "{name}: {err}");
        assert!(err.contains(name), "{name}: {err}");
        assert_eq!(
            engine.broadcast_subscriber_count(),
            0,
            "rejected {name} must not register a subscriber"
        );
    }
}

#[tokio::test]
async fn get_and_projection_preserve_order_and_drop_releases_receiver() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let put = |key: &str, n: u64| {
        engine
            .append(
                "events",
                key,
                DataValue::String(json!({"n":n,"extra":true}).to_string()),
                false,
            )
            .unwrap();
    };
    put("other", 1);
    put("wanted", 2);
    let stages = pipeline(r#"from("events") | get("wanted") | filter(extra == true) | map(n)"#);
    let mut stream = Box::pin(execute_query_stream(engine.clone(), stages).unwrap());
    assert_eq!(engine.broadcast_subscriber_count(), 1);
    put("other", 3);
    put("wanted", 4);
    for n in [2, 4] {
        let record = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(record.key.as_str(), "wanted");
        assert_eq!(datavalue_to_json(&record.value), json!({"n": n}));
    }
    drop(stream);
    assert_eq!(engine.broadcast_subscriber_count(), 0);
}

#[test]
fn invalid_listen_fails_before_replay() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    assert!(execute_query_stream(engine.clone(), vec![]).is_err());
    assert!(parse_query(r#"from("events").listen(1)"#).is_err());
    assert!(parse_query(r#"from("events").listen() trailing"#).is_err());
    let query = parse_query(r#"from("missing") | count().listen()"#).unwrap();
    assert!(
        execute_query(&engine, &query)
            .unwrap_err()
            .to_string()
            .contains("not supported")
    );
    assert_eq!(engine.broadcast_subscriber_count(), 0);
}

#[test]
fn live_stream_setup_errors_prevent_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let err = match execute_query_stream(engine.clone(), vec![from("missing")]) {
        Ok(_) => panic!("missing stream must fail subscription setup"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("does not exist"), "{err}");
    assert_eq!(engine.broadcast_subscriber_count(), 0);

    let mut limited = StorageOptions::new(dir.path().join("limited"))
        .snapshot_interval_secs(0)
        .open()
        .unwrap();
    limited.set_max_scan_results(2);
    for i in 0..5 {
        limited
            .append(
                "events",
                &format!("k{i}"),
                DataValue::String(r#"{"type":"click"}"#.into()),
                false,
            )
            .unwrap();
    }
    let limited = Arc::new(limited);
    let err = match execute_query_stream(
        limited.clone(),
        vec![
            from("events"),
            PipelineStage::Filter {
                expr: FilterExpr::Simple {
                    field: "type".into(),
                    operator: Op::Eq,
                    value: DataValue::String("click".into()),
                },
            },
        ],
    ) {
        Ok(_) => panic!("historical replay over the scan limit must fail"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("Scan result limit reached (2 records)"),
        "{err}"
    );
    assert_eq!(limited.broadcast_subscriber_count(), 0);
}

#[tokio::test]
async fn live_pipeline_isolates_default_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    engine
        .append(
            "events",
            "historical",
            DataValue::String(r#"{"src":"root"}"#.into()),
            false,
        )
        .unwrap();

    engine
        .namespace(&["tenant"])
        .insert("events", "a", DataValue::UInt(1))
        .unwrap();
    let stages = pipeline(r#"from("events") | map(src)"#);
    let stream = execute_query_stream(engine.clone(), stages).unwrap();
    let mut stream = Box::pin(stream);

    let historical = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("historical timeout")
        .expect("historical missing")
        .expect("historical error");
    assert_eq!(historical.key.as_str(), "historical");

    engine
        .namespace(&["tenant"])
        .insert(
            "events",
            "namespaced",
            DataValue::String(r#"{"src":"tenant"}"#.into()),
        )
        .unwrap();
    engine
        .append(
            "events",
            "default-live",
            DataValue::String(r#"{"src":"root"}"#.into()),
            false,
        )
        .unwrap();

    let live = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("live timeout")
        .expect("live missing")
        .expect("live error");
    assert_eq!(
        live.key.as_str(),
        "default-live",
        "namespaced records must not leak into default-namespace live subscriptions"
    );
}

#[tokio::test]
async fn lagged_subscription_resumes_with_retained_events() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        StorageOptions::new(dir.path())
            .broadcast_capacity(2)
            .open()
            .unwrap(),
    );
    engine
        .append("events", "seed", DataValue::UInt(0), false)
        .unwrap();
    let mut stream = Box::pin(execute_query_stream(engine.clone(), vec![from("events")]).unwrap());
    for i in 1..=4 {
        engine
            .append("events", &i.to_string(), DataValue::UInt(i), false)
            .unwrap();
    }
    for key in ["seed", "3", "4"] {
        let item = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(item.key.as_str(), key);
    }
}

#[test]
fn typed_listen_checks_read_access_before_replay() {
    use liven::executor::execute_query_for_access;
    use liven::security::{AccessPolicy, CAP_READ};
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    for name in ["auth_keys", "events"] {
        engine
            .append(name, name, DataValue::UInt(1), false)
            .unwrap();
    }
    let access = AccessPolicy::from_caps(CAP_READ);
    let protected = Query::Listen {
        pipeline: vec![from("auth_keys")],
    };
    assert!(execute_query_for_access(&engine, &protected, &access).is_err());
    let wildcard = Query::Listen {
        pipeline: pipeline("map(key)"),
    };
    let records = execute_query_for_access(&engine, &wildcard, &access).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "events");
}
