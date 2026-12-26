use futures_util::StreamExt;
use liven::executor::{
    datavalue_to_json, execute_query, execute_query_stream, execute_query_stream_after,
};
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
            after_sequence: None,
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
async fn lagged_subscription_reports_gap_and_resumes_from_durable_log() {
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
    let stages = vec![from("events")];
    let mut stream = Box::pin(execute_query_stream(engine.clone(), stages.clone()).unwrap());
    for i in 1..=4 {
        engine
            .append("events", &i.to_string(), DataValue::UInt(i), false)
            .unwrap();
    }
    let seed = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(seed.key.as_str(), "seed");
    let error = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .expect("lag error missing")
        .expect_err("lag must be reported, not silently skipped");
    let message = error.to_string();
    assert!(message.contains("lagged"), "{message}");
    assert!(message.contains("after sequence 1"), "{message}");
    assert!(message.contains("after(1)"), "{message}");
    assert!(
        stream.next().await.is_none(),
        "subscription must terminate after lag"
    );

    let mut resumed = Box::pin(execute_query_stream_after(engine.clone(), stages, 1).unwrap());
    for i in 1..=4 {
        let item = tokio::time::timeout(Duration::from_secs(2), resumed.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(item.key.as_str(), i.to_string());
    }
    engine
        .append("events", "5", DataValue::UInt(5), false)
        .unwrap();
    let live = tokio::time::timeout(Duration::from_secs(2), resumed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(live.key.as_str(), "5");
}

#[tokio::test]
async fn live_subscription_reports_broadcast_lag_after_transition() {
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
    let seed = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(seed.key.as_str(), "seed");
    engine
        .append("events", "one", DataValue::UInt(1), false)
        .unwrap();
    let one = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(one.key.as_str(), "one");
    // Drain the transition phase and wait for one live event, establishing
    // that subsequent reception is on the live path.
    let writer = engine.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        writer
            .append("events", "two", DataValue::UInt(2), false)
            .unwrap();
    });
    let two = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(two.key.as_str(), "two");
    for i in 3..=6 {
        engine
            .append("events", &i.to_string(), DataValue::UInt(i), false)
            .unwrap();
    }
    let error = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .expect("live lag error missing")
        .expect_err("live lag must be reported");
    let message = error.to_string();
    assert!(message.contains("lagged"), "{message}");
    assert!(message.contains("after sequence 3"), "{message}");
    assert!(message.contains("after(3)"), "{message}");
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn resume_after_sequence_errors_when_compaction_removed_history() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        StorageOptions::new(dir.path())
            .segment_size(512)
            .snapshot_interval_secs(0)
            .open()
            .unwrap(),
    );
    for i in 0..20 {
        engine
            .append("s", &format!("k{i}"), DataValue::Int(i), false)
            .unwrap();
    }
    engine.replace("s", "k5", DataValue::Int(555)).unwrap();
    engine.compact().unwrap();
    let error = execute_query_stream_after(Arc::clone(&engine), vec![from("s")], 5)
        .err()
        .expect("compaction gap must be reported before subscribing");
    let message = error.to_string();
    assert!(message.contains("no longer available"), "{message}");
    assert!(message.contains("retention or compaction"), "{message}");
    assert!(message.contains("after sequence 5"), "{message}");
    assert!(
        message.contains("next available sequence is 7"),
        "{message}"
    );
}

#[tokio::test]
async fn resume_after_sequence_errors_when_retention_removed_history() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 120).unwrap());
    for i in 0..6 {
        engine
            .append(
                "s",
                &format!("k{i}"),
                DataValue::String(format!("v{i}")),
                false,
            )
            .unwrap();
    }
    engine.set_stream_retention("s", Some(1));
    std::thread::sleep(Duration::from_millis(20));
    let report = engine.enforce_retention().unwrap();
    assert!(report.deleted_segments >= 1, "{report:?}");
    let error = execute_query_stream_after(Arc::clone(&engine), vec![from("s")], 0)
        .err()
        .expect("retention gap must be reported before subscribing");
    let message = error.to_string();
    assert!(message.contains("no longer available"), "{message}");
    assert!(message.contains("retention or compaction"), "{message}");
}

#[tokio::test]
async fn resumed_replay_finishes_before_lag_cursor_accounts_for_filtered_history() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        StorageOptions::new(dir.path())
            .broadcast_capacity(2)
            .open()
            .unwrap(),
    );
    let first = engine
        .append("s", "wanted", DataValue::UInt(1), false)
        .unwrap();
    let other = engine
        .append("s", "filtered", DataValue::UInt(2), false)
        .unwrap();
    let stages = vec![
        from("s"),
        PipelineStage::Get {
            key: "wanted".into(),
        },
    ];
    let mut stream =
        Box::pin(execute_query_stream_after(engine.clone(), stages.clone(), 0).unwrap());
    let newer = engine.replace("s", "wanted", DataValue::UInt(3)).unwrap();
    for i in 0..3 {
        engine
            .append("s", &i.to_string(), DataValue::Null, false)
            .unwrap();
    }
    assert_eq!(
        stream.next().await.unwrap().unwrap().sequence_id,
        first.sequence_id
    );
    let error = stream.next().await.unwrap().unwrap_err().to_string();
    assert!(
        error.contains(&format!("after({})", other.sequence_id)),
        "{error}"
    );
    assert!(stream.next().await.is_none());
    let mut recovered =
        Box::pin(execute_query_stream_after(engine, stages, other.sequence_id).unwrap());
    assert_eq!(
        recovered.next().await.unwrap().unwrap().sequence_id,
        newer.sequence_id
    );
}

#[test]
fn durable_result_limit_fails_without_a_partial_replay_or_receiver() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    engine.set_max_scan_results(2);
    for key in ["a", "b", "a", "a"] {
        engine.replace("s", key, DataValue::Null).unwrap();
    }
    let engine = Arc::new(engine);
    let stages = vec![from("s"), PipelineStage::Get { key: "a".into() }];
    let baseline = engine.broadcast_subscriber_count();
    let err = execute_query_stream_after(engine.clone(), stages.clone(), 0)
        .err()
        .unwrap();
    assert!(
        err.to_string().contains("max_scan_results (2 records)"),
        "{err}"
    );
    assert_eq!(engine.broadcast_subscriber_count(), baseline);
    let replay = execute_query(
        &engine,
        &Query::Listen {
            pipeline: stages,
            after_sequence: Some(1),
        },
    )
    .unwrap();
    assert_eq!(
        replay.iter().map(|r| r.sequence_id).collect::<Vec<_>>(),
        [3, 4]
    );
}

#[tokio::test]
async fn fresh_global_snapshot_does_not_resurrect_a_deleted_key_and_resume_works_while_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
    let old = engine.append("s", "k", DataValue::UInt(1), false).unwrap();
    execute_query(
        &engine,
        &Query::Drop {
            stream_name: "s".into(),
        },
    )
    .unwrap();
    let stages = vec![PipelineStage::Get { key: "k".into() }];
    let mut fresh = Box::pin(execute_query_stream(engine.clone(), stages).unwrap());
    assert!(
        futures_util::poll!(fresh.next()).is_pending(),
        "a dropped key is not initial state"
    );
    let mut resumed = Box::pin(
        execute_query_stream_after(engine.clone(), vec![from("s")], old.sequence_id).unwrap(),
    );
    let tombstone = resumed.next().await.unwrap().unwrap();
    assert_eq!(tombstone.sequence_id, old.sequence_id + 1);
    assert_ne!(tombstone.flags & liven::storage::FLAG_TOMBSTONE, 0);
    let recreated = engine.append("s", "k", DataValue::UInt(2), false).unwrap();
    for item in [fresh.next().await, resumed.next().await] {
        assert_eq!(item.unwrap().unwrap().sequence_id, recreated.sequence_id);
    }
}

#[test]
fn execute_query_listen_after_replays_durable_records_only() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
    let a = engine
        .append("events", "a", DataValue::UInt(1), false)
        .unwrap();
    engine
        .append("events", "b", DataValue::UInt(2), false)
        .unwrap();
    engine
        .append("events", "c", DataValue::UInt(3), false)
        .unwrap();
    let query = parse_query(&format!(
        r#"from("events").listen(after({}))"#,
        a.sequence_id
    ))
    .unwrap();
    let records = execute_query(&engine, &query).unwrap();
    let keys: Vec<&str> = records.iter().map(|r| r.key.as_str()).collect();
    assert_eq!(keys, vec!["b", "c"]);
}

#[test]
fn listen_after_syntax_is_parsed_and_validated() {
    let parsed =
        parse_query(r#"from("events") | filter(type == "click") .listen(after(42))"#).unwrap();
    let Query::Listen {
        pipeline,
        after_sequence,
    } = parsed
    else {
        panic!("expected listen query");
    };
    assert_eq!(pipeline.len(), 2);
    assert_eq!(after_sequence, Some(42));
    assert_eq!(
        Query::Listen {
            pipeline,
            after_sequence,
        }
        .to_dsl_string(),
        r#"from("events") | filter(type == "click") .listen(after(42))"#
    );
    for bad in [
        r#"from("events").listen(after(-1))"#,
        r#"from("events").listen(after(abc))"#,
        r#"from("events").listen(after(1), after(2))"#,
        r#"from("events").listen(42)"#,
        r#"from("events").listen(after(1)) trailing"#,
    ] {
        assert!(parse_query(bad).is_err(), "{bad} must be rejected");
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn replay_to_live_transition_is_gap_free_with_concurrent_writes() {
    use liven::storage::{clear_scan_test_hook, set_scan_test_hook};
    use std::sync::{Mutex, mpsc};
    use std::thread;

    struct HookGuard;
    impl Drop for HookGuard {
        fn drop(&mut self) {
            clear_scan_test_hook();
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(
        StorageOptions::new(dir.path())
            .snapshot_interval_secs(0)
            .open()
            .unwrap(),
    );
    engine
        .append("replay_gap_test", "seed", DataValue::UInt(0), false)
        .unwrap();
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    set_scan_test_hook(move |stream| {
        if stream != "replay_gap_test" {
            return;
        }
        paused_tx.send(()).unwrap();
        resume_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
    });
    let _guard = HookGuard;
    let stream_engine = engine.clone();
    let handle = thread::spawn(move || {
        execute_query_stream(stream_engine, vec![from("replay_gap_test")]).unwrap()
    });
    tokio::task::spawn_blocking(move || {
        paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    })
    .await
    .unwrap();
    for i in 1..=20 {
        engine
            .append(
                "replay_gap_test",
                &format!("live{i}"),
                DataValue::UInt(i),
                false,
            )
            .unwrap();
    }
    resume_tx.send(()).unwrap();
    let mut stream = Box::pin(handle.join().unwrap());
    let mut keys = Vec::new();
    for _ in 0..=20 {
        let record = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("transition timed out")
            .expect("stream ended early")
            .expect("subscription error");
        keys.push(record.key.to_string());
    }
    assert_eq!(keys[0], "seed");
    for (i, key) in keys.iter().enumerate().skip(1) {
        assert_eq!(key, &format!("live{i}"));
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
        after_sequence: None,
    };
    assert!(execute_query_for_access(&engine, &protected, &access).is_err());
    let wildcard = Query::Listen {
        pipeline: pipeline("map(key)"),
        after_sequence: None,
    };
    let records = execute_query_for_access(&engine, &wildcard, &access).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "events");
}
