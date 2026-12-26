use liven::parser::parse_query;
use liven::types::{
    AggregateStrategy, DataValue, ExportFormat, FilterExpr, Op, PipelineStage, Query,
};
use ordered_float::OrderedFloat;
use serde_json::json;

fn assert_round_trip(q: Query) {
    let dsl = q.to_dsl_string();
    let parsed = parse_query(&dsl)
        .unwrap_or_else(|e| panic!("to_dsl_string output did not parse: {dsl}\n{e}"));
    assert_eq!(parsed, q, "round-trip mismatch for DSL: {dsl}");
}

fn from(name: &str) -> PipelineStage {
    PipelineStage::From {
        stream_name: name.to_string(),
    }
}

fn simple_filter(field: &str, op: Op, value: DataValue) -> FilterExpr {
    FilterExpr::Simple {
        field: field.to_string(),
        operator: op,
        value,
    }
}

#[test]
fn every_query_variant_round_trips() {
    let pipeline = vec![
        from("s"),
        PipelineStage::Filter {
            expr: simple_filter("status", Op::Eq, DataValue::String("active".into())),
        },
        PipelineStage::Limit { count: 5 },
    ];
    let value = json!({
        "exp": 1e-7,
        "big": 1e20,
        "text": "héllo \"quoted\" \\ slash\nline",
        "arr": [-2.5e3, true, null],
    });
    let queries = vec![
        Query::Pipeline(pipeline.clone()),
        Query::Insert {
            stream_name: "s".into(),
            key: "k".into(),
            value: value.clone(),
        },
        Query::InsertBatch {
            stream_name: "s".into(),
            batch: vec![
                ("k1".into(), value.clone()),
                ("k2".into(), json!({"x": 1e-10})),
            ],
        },
        Query::Upsert {
            stream_name: "s".into(),
            key: "k".into(),
            value: value.clone(),
        },
        Query::UpsertBatch {
            stream_name: "s".into(),
            batch: vec![("k1".into(), value.clone())],
        },
        Query::Update {
            stream_name: "s".into(),
            key: "k".into(),
            value: value.clone(),
        },
        Query::DeleteKey {
            stream_name: "s".into(),
            key: "k".into(),
        },
        Query::Remember {
            stream_name: "memories".into(),
            value: json!({
                "id": "m1",
                "text": "unïcode \"quote\"",
                "embedding": [0.12, 1e-7, -2.5e3],
                "metadata": {"user": "u_123"},
                "ttl": 60000,
            }),
        },
        Query::Forget {
            stream_name: "memories".into(),
            key: "m1".into(),
        },
        Query::Empty {
            stream_name: "s".into(),
        },
        Query::Drop {
            stream_name: "s".into(),
        },
        Query::PipelineUpdate {
            pipeline: pipeline.clone(),
            update_value: json!({"x": 1e-7, "note": "q\"u"}),
        },
        Query::PipelineDelete {
            pipeline: pipeline.clone(),
        },
        Query::ListStreams,
        Query::Status,
        Query::Backup {
            name: "nightly".into(),
        },
        Query::ShredTenant {
            tenant: "acme".into(),
        },
        Query::RotateTenantKey {
            tenant: "acme".into(),
        },
        Query::Listen {
            pipeline: pipeline.clone(),
            after_sequence: None,
        },
        Query::Listen {
            pipeline: pipeline.clone(),
            after_sequence: Some(42),
        },
        Query::Explain {
            inner_query: Box::new(Query::Pipeline(pipeline)),
        },
    ];
    for q in queries {
        assert_round_trip(q);
    }
}

#[test]
fn every_pipeline_stage_round_trips() {
    let filter = simple_filter(
        "name",
        Op::Contains,
        DataValue::String("héllo \"world\" \\ path\nnext".into()),
    );
    let nested_filter = FilterExpr::And {
        left: Box::new(simple_filter("a", Op::Eq, DataValue::UInt(1))),
        right: Box::new(FilterExpr::Or {
            left: Box::new(simple_filter(
                "b",
                Op::In,
                DataValue::Array(vec![DataValue::String("x".into()), DataValue::UInt(2)]),
            )),
            right: Box::new(FilterExpr::Not {
                expr: Box::new(simple_filter("c", Op::Eq, DataValue::Bool(true))),
            }),
        }),
    };
    let stages = vec![
        PipelineStage::Filter { expr: filter },
        PipelineStage::Filter {
            expr: nested_filter,
        },
        PipelineStage::Filter {
            expr: simple_filter("vec_field", Op::Eq, DataValue::Vector(vec![-128, 0, 127])),
        },
        PipelineStage::VectorFilter {
            field: "embedding".into(),
            query_vector: vec![12, -5, 9],
            threshold: OrderedFloat(0.85),
        },
        PipelineStage::VectorSearch {
            field: "embedding".into(),
            query_vector: vec![12, -5, 9],
            top_k: 5,
        },
        PipelineStage::Recall {
            query: vec![0.5, -0.25, 1e-7],
            k: 5,
        },
        PipelineStage::RecallFiltered {
            query: vec![0.5, -0.25, 1e-7],
            k: 5,
            expr: simple_filter("metadata.user", Op::Eq, DataValue::String("u_123".into())),
        },
        PipelineStage::Get { key: "k".into() },
        PipelineStage::Map {
            projections: vec!["a".into(), "b".into()],
        },
        PipelineStage::Window {
            duration_ms: 5000,
            strategy: AggregateStrategy::Average,
        },
        PipelineStage::Limit { count: 10 },
        PipelineStage::Export {
            format: ExportFormat::Jsonl,
        },
        PipelineStage::Export {
            format: ExportFormat::Csv,
        },
        PipelineStage::Export {
            format: ExportFormat::MsgPack,
        },
        PipelineStage::Enrich {
            source_stream: "source".into(),
            join_key: "user_id".into(),
        },
        PipelineStage::Delete,
        PipelineStage::Trash,
        PipelineStage::Count,
        PipelineStage::Sort {
            field: "timestamp".into(),
            descending: true,
        },
        PipelineStage::Page {
            page_number: 2,
            page_size: 25,
        },
        PipelineStage::PageCursor {
            cursor: "cursor_key".into(),
            page_size: 25,
        },
        PipelineStage::Group {
            field: "type".into(),
            aggregations: vec!["count()".into(), "sum(amount)".into()],
        },
        PipelineStage::Correlate {
            source_stream: "sessions".into(),
            join_key: "user_id".into(),
            within_ms: 5000,
        },
        PipelineStage::Sequence {
            steps: vec![
                simple_filter("event", Op::Eq, DataValue::String("login".into())),
                simple_filter("event", Op::Eq, DataValue::String("purchase".into())),
            ],
            within_ms: 60000,
        },
        PipelineStage::Chain {
            target_stream: "target".into(),
            join_key: "order_id".into(),
        },
        PipelineStage::Distinct {
            field: "user_id".into(),
        },
        PipelineStage::History,
    ];

    // From on its own, then every stage in a valid From-leading pipeline.
    assert_round_trip(Query::Pipeline(vec![from("s")]));
    for stage in stages {
        let q = Query::Pipeline(vec![from("s"), stage]);
        assert_round_trip(q);
    }
}

#[test]
fn recall_variants_round_trip_large_finite_components() {
    let query = vec![f32::MAX, f32::MIN];
    for stage in [
        PipelineStage::Recall {
            query: query.clone(),
            k: 3,
        },
        PipelineStage::RecallFiltered {
            query,
            k: 3,
            expr: simple_filter("archived", Op::Eq, DataValue::Bool(false)),
        },
    ] {
        assert_round_trip(Query::Pipeline(vec![from("memories"), stage]));
    }
}

#[test]
fn filtered_recall_parses_a_bare_compound_predicate_and_round_trips() {
    let dsl = r#"from("memories") | recall([1, -0.25, 1e-7], 3, metadata.user == "u_123" and (text contains "email" or not(metadata.archived == true))) | limit(2)"#;
    let expected = Query::Pipeline(vec![
        from("memories"),
        PipelineStage::RecallFiltered {
            query: vec![1.0, -0.25, 1e-7],
            k: 3,
            expr: FilterExpr::And {
                left: Box::new(simple_filter(
                    "metadata.user",
                    Op::Eq,
                    DataValue::String("u_123".into()),
                )),
                right: Box::new(FilterExpr::Or {
                    left: Box::new(simple_filter(
                        "text",
                        Op::Contains,
                        DataValue::String("email".into()),
                    )),
                    right: Box::new(FilterExpr::Not {
                        expr: Box::new(simple_filter(
                            "metadata.archived",
                            Op::Eq,
                            DataValue::Bool(true),
                        )),
                    }),
                }),
            },
        },
        PipelineStage::Limit { count: 2 },
    ]);
    assert_eq!(parse_query(dsl).unwrap(), expected);
    assert_round_trip(expected);
}
