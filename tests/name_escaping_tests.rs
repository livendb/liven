use liven::parser::parse_query;
use liven::types::{PipelineStage, Query};
use serde_json::json;

fn assert_round_trip(q: Query) {
    let dsl = q.to_dsl_string();
    let parsed =
        parse_query(&dsl).unwrap_or_else(|e| panic!("escaped DSL did not parse: {dsl}\n{e}"));
    assert_eq!(parsed, q, "round-trip mismatch for DSL: {dsl}");
}

#[test]
fn names_with_quotes_backslashes_newlines_and_unicode_round_trip() {
    let stream = "st\"r\\eam\nünïcode";
    let key = "k\"e\\y\nünïcode";
    let other = "s\"o\\urce\nü";
    let join = "j\"o\\in\nü";
    let cursor = "c\"u\\rsor\nü";
    let quoted_stream = serde_json::to_string(stream).unwrap();

    assert_eq!(
        PipelineStage::From {
            stream_name: stream.into()
        }
        .to_dsl_string(),
        format!("from({})", quoted_stream)
    );

    let queries = vec![
        Query::Insert {
            stream_name: stream.into(),
            key: key.into(),
            value: json!({"x": 1}),
        },
        Query::Upsert {
            stream_name: stream.into(),
            key: key.into(),
            value: json!({"x": 1}),
        },
        Query::Update {
            stream_name: stream.into(),
            key: key.into(),
            value: json!({"x": 1}),
        },
        Query::InsertBatch {
            stream_name: stream.into(),
            batch: vec![(key.to_string(), json!({"x": 1}))],
        },
        Query::UpsertBatch {
            stream_name: stream.into(),
            batch: vec![(key.to_string(), json!({"x": 1}))],
        },
        Query::DeleteKey {
            stream_name: stream.into(),
            key: key.into(),
        },
        Query::Remember {
            stream_name: stream.into(),
            value: json!({"id": key, "text": "t", "embedding": [0.12]}),
        },
        Query::Forget {
            stream_name: stream.into(),
            key: key.into(),
        },
        Query::Empty {
            stream_name: stream.into(),
        },
        Query::Drop {
            stream_name: stream.into(),
        },
        Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: stream.into(),
            },
            PipelineStage::Get { key: key.into() },
        ]),
        Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: stream.into(),
            },
            PipelineStage::PageCursor {
                cursor: cursor.into(),
                page_size: 10,
            },
        ]),
        Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: stream.into(),
            },
            PipelineStage::Enrich {
                source_stream: other.into(),
                join_key: join.into(),
            },
        ]),
        Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: stream.into(),
            },
            PipelineStage::Correlate {
                source_stream: other.into(),
                join_key: join.into(),
                within_ms: 5000,
            },
        ]),
        Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: stream.into(),
            },
            PipelineStage::Chain {
                target_stream: other.into(),
                join_key: join.into(),
            },
        ]),
    ];
    for q in queries {
        assert_round_trip(q);
    }
}
