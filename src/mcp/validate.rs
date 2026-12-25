//! Policy for verbatim native queries. Server-side stream ACLs still apply;
//! use a non-admin read-only credential. Row limits do not bound scan cost.
use liven::{
    parser::parse_query,
    security::AUTH_SYSTEM_STREAM,
    types::{PipelineStage as Stage, Query},
};

const MAX_QUERY_BYTES: usize = 64 * 1024;
const MAX_STAGES: usize = 16;
const MAX_ROWS: usize = 100;
const MAX_DIMENSIONS: usize = 4096;
const DENIED: &str = "expected a bounded, single-stream read-only query";

pub(super) fn validate(query: &str) -> Result<(), &'static str> {
    if query.len() > MAX_QUERY_BYTES || query.contains('\0') {
        return Err("invalid or oversized query");
    }
    // Parse the exact text sent to the server. Do not forward parser errors:
    // they can contain arbitrary fragments of the submitted query.
    let parsed = parse_query(query).map_err(|_| "invalid query")?;
    check_query(&parsed, 0)
}

fn check_query(query: &Query, depth: usize) -> Result<(), &'static str> {
    match query {
        Query::ListStreams | Query::Status => Ok(()),
        // Native authorization checks streams, not the inner operation, for Explain.
        Query::Explain { inner_query } if depth < 4 => check_query(inner_query, depth + 1),
        Query::Pipeline(stages) if stages.len() <= MAX_STAGES => check_pipeline(stages),
        _ => Err(DENIED),
    }
}

fn check_pipeline(stages: &[Stage]) -> Result<(), &'static str> {
    let [Stage::From { stream_name }, rest @ ..] = stages else {
        return Err(DENIED);
    };
    check_stream(stream_name)?;

    // Only cardinality-preserving or reducing stages may follow a bound.
    // History changes the source to all versions, so get is not a bound there.
    let mut bounded = false;
    for (index, stage) in rest.iter().enumerate() {
        match stage {
            Stage::History if index == 0 => {}
            Stage::Get { key } => {
                check_key(key)?;
                bounded |= index == 0;
            }
            Stage::Recall { query, k } if index == 0 => {
                check_vector(query)?;
                check_limit(*k)?;
                bounded = true;
            }
            Stage::Limit { count } => {
                check_limit(*count)?;
                bounded = true;
            }
            Stage::Page {
                page_number,
                page_size,
            } if *page_number > 0 => {
                check_limit(*page_size)?;
                bounded = true;
            }
            Stage::PageCursor { cursor, page_size } => {
                if !cursor.is_empty() {
                    check_key(cursor)?;
                }
                check_limit(*page_size)?;
                bounded = true;
            }
            Stage::Count => bounded = true,
            Stage::Filter { .. }
            | Stage::Map { .. }
            | Stage::Sort { .. }
            | Stage::Distinct { .. } => {}
            _ => return Err(DENIED),
        }
    }
    if bounded { Ok(()) } else { Err(DENIED) }
}

fn check_stream(stream: &str) -> Result<(), &'static str> {
    if stream.trim().is_empty()
        || stream.len() > 255
        || stream == AUTH_SYSTEM_STREAM
        || stream.contains('*')
        || stream.chars().any(char::is_control)
    {
        return Err("invalid or protected stream");
    }
    Ok(())
}

fn check_key(key: &str) -> Result<(), &'static str> {
    if key.is_empty() || key.len() > 1024 || key.chars().any(char::is_control) {
        return Err("invalid record key");
    }
    Ok(())
}

fn check_limit(limit: usize) -> Result<(), &'static str> {
    if !(1..=MAX_ROWS).contains(&limit) {
        return Err("limit must be between 1 and 100");
    }
    Ok(())
}

fn check_vector(vector: &[f32]) -> Result<(), &'static str> {
    if vector.is_empty() || vector.len() > MAX_DIMENSIONS || !vector.iter().all(|v| v.is_finite()) {
        return Err("expected 1 to 4096 finite vector components");
    }
    Ok(())
}

// With control characters excluded, JSON quoting uses only the escapes
// understood by parse_string_literal (double quote and backslash).
fn quote(value: &str) -> Result<String, &'static str> {
    serde_json::to_string(value).map_err(|_| "invalid string")
}

fn source(stream: &str) -> Result<String, &'static str> {
    check_stream(stream)?;
    Ok(format!("from({})", quote(stream)?))
}

pub(super) fn get_record(stream: &str, key: &str) -> Result<String, &'static str> {
    check_key(key)?;
    Ok(format!("{} | get({})", source(stream)?, quote(key)?))
}

pub(super) fn history(stream: &str, limit: usize) -> Result<String, &'static str> {
    check_limit(limit)?;
    Ok(format!("{} | history() | limit({limit})", source(stream)?))
}

pub(super) fn recall(stream: &str, vector: &[f32], limit: usize) -> Result<String, &'static str> {
    check_limit(limit)?;
    check_vector(vector)?;
    let values = serde_json::to_string(vector).map_err(|_| "invalid vector")?;
    Ok(format!("{} | recall({values}, {limit})", source(stream)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_reads() {
        for query in [
            "streams()",
            "status()",
            "from(events) | count()",
            "from(events) | limit(100)",
            "explain(explain(from(events) | get(id)))",
            r#"from(events) | get(".delete() | trash()")"#,
        ] {
            assert_eq!(validate(query), Ok(()), "{query}");
        }
    }

    #[test]
    fn refuses_actions_subscriptions_and_unsafe_stages() {
        for query in [
            "",
            "from(events) |",
            "tail(\"events\")",
            "from(events).listen()",
            "drop(events)",
            "backup(snap)",
            "rotate_tenant_key(acme)",
            "shred_tenant(acme)",
            "from(events).delete(id)",
            "from(events).empty()",
            "from(events).forget(id)",
            "explain(explain(from(events).delete(id)))",
            "explain('from(events) | trash() | limit(1)')",
            "from(events) | limit(1) | delete()",
            "from(events) | limit(1) | export(csv)",
            "from(events) | from(other) | count()",
            "from(auth_keys) | count()",
            "count()",
        ] {
            assert!(validate(query).is_err(), "{query}");
        }
    }

    #[test]
    fn requires_real_bounds() {
        for query in [
            "from(events)",
            "from(events) | history() | get(id)",
            "from(events) | limit(0)",
            "from(events) | limit(101) | limit(1)",
            "from(events) | recall([1], 101)",
            "from(events) | recall([1e99], 1)",
            "explain(from(events))",
        ] {
            assert!(validate(query).is_err(), "{query}");
        }
        assert!(validate(&format!("from(events){}", " | count()".repeat(MAX_STAGES))).is_err());
        assert!(validate(&format!("status(){}", " ".repeat(MAX_QUERY_BYTES))).is_err());
    }

    #[test]
    fn generated_arguments_round_trip_as_data() {
        let stream = r#"é\").delete() | from("x"#;
        let key = r#"a") | delete() | get("b\"#;
        let query = get_record(stream, key).unwrap();
        let Query::Pipeline(stages) = parse_query(&query).unwrap() else {
            panic!()
        };
        assert!(
            matches!(stages.as_slice(), [Stage::From { stream_name }, Stage::Get { key: got }]
            if stream_name == stream && got == key)
        );
        validate(&history(stream, MAX_ROWS).unwrap()).unwrap();
        validate(&recall(stream, &[0.5, -1.0, 1e-20], 1).unwrap()).unwrap();
        assert!(get_record(AUTH_SYSTEM_STREAM, key).is_err());
        assert!(get_record(stream, "bad\0key").is_err());
        assert!(history(stream, 0).is_err());
        assert!(recall(stream, &[1.0], MAX_ROWS + 1).is_err());
        for vector in [
            vec![],
            vec![f32::NAN],
            vec![f32::INFINITY],
            vec![0.0; MAX_DIMENSIONS + 1],
        ] {
            assert!(recall(stream, &vector, 1).is_err());
        }
    }
}
