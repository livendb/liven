use crate::error::LivenError;
use crate::security::{AccessPolicy, CAP_READ};
use crate::storage::StorageEngine;
use crate::storage::key::IndexKey;
use crate::types::Query;
use crate::types::{AggregateStrategy, DataValue, FilterExpr, Op, PipelineStage, Record};
use futures_util::stream::{self, Stream};
use rayon::prelude::*;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

#[inline]
fn cancel_requested(cancel: Option<&AtomicBool>) -> bool {
    cancel.is_some_and(|flag| flag.load(Ordering::Relaxed))
}

thread_local! {
    /// Marks executes running on a server blocking thread so `run_blocking`
    /// does not call `block_in_place` from inside the blocking pool.
    static IN_BLOCKING_ENGINE_CONTEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(feature = "test-hooks", feature = "server"))]
static GATED_BLOCKING_ACTIVE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
#[cfg(all(feature = "test-hooks", feature = "server"))]
static GATED_BLOCKING_MAX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(all(feature = "test-hooks", feature = "server"))]
pub(crate) fn reset_blocking_probe() {
    GATED_BLOCKING_ACTIVE.store(0, Ordering::SeqCst);
    GATED_BLOCKING_MAX.store(0, Ordering::SeqCst);
}

#[cfg(all(feature = "test-hooks", feature = "server"))]
pub(crate) fn blocking_probe() -> (usize, usize) {
    (
        GATED_BLOCKING_ACTIVE.load(Ordering::SeqCst),
        GATED_BLOCKING_MAX.load(Ordering::SeqCst),
    )
}

#[cfg(feature = "server")]
/// Tracks offloaded blocking engine work for deterministic test probes.
pub(crate) struct BlockingProbeGuard;

#[cfg(feature = "server")]
impl BlockingProbeGuard {
    pub(crate) fn new() -> Self {
        #[cfg(feature = "test-hooks")]
        {
            let active = GATED_BLOCKING_ACTIVE.fetch_add(1, Ordering::SeqCst) + 1;
            GATED_BLOCKING_MAX.fetch_max(active, Ordering::SeqCst);
        }
        Self
    }
}

#[cfg(feature = "server")]
impl Drop for BlockingProbeGuard {
    fn drop(&mut self) {
        #[cfg(feature = "test-hooks")]
        {
            GATED_BLOCKING_ACTIVE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[cfg(feature = "server")]
/// RAII marker for code executing inside a server offloaded blocking closure.
pub(crate) struct EngineBlockingGuard(bool);

#[cfg(feature = "server")]
impl EngineBlockingGuard {
    pub(crate) fn enter() -> Self {
        let prev = IN_BLOCKING_ENGINE_CONTEXT.with(|cell| cell.replace(true));
        Self(prev)
    }
}

#[cfg(feature = "server")]
impl Drop for EngineBlockingGuard {
    fn drop(&mut self) {
        IN_BLOCKING_ENGINE_CONTEXT.with(|cell| cell.set(self.0));
    }
}

/// Map over `items` using the engine's dedicated scan pool. Never touches
/// Rayon's global pool, so scan work cannot starve the flusher or the server.
fn map_with_scan_pool<T, R, F>(engine: &StorageEngine, items: Vec<T>, f: F) -> Vec<R>
where
    T: Send,
    R: Send,
    F: Fn(T) -> R + Sync + Send,
{
    match engine.scan_pool() {
        Some(pool) => pool.install(|| items.into_par_iter().with_min_len(512).map(f).collect()),
        None => items.into_iter().map(f).collect(),
    }
}

/// Clears in-flight insert reservations on every exit path, including errors
/// and unwinding, so a failed insert never leaves a key permanently "pending".
struct PendingInsertGuard<'a> {
    engine: &'a StorageEngine,
    keys: Vec<IndexKey>,
}

impl Drop for PendingInsertGuard<'_> {
    fn drop(&mut self) {
        for key in &self.keys {
            self.engine.clear_insert_pending(key);
        }
    }
}

/// Validates that a key does not exceed the engine's configured `max_key_bytes`.
fn validate_key_length(key: &str, max_bytes: usize) -> crate::error::Result<()> {
    if key.len() > max_bytes {
        return Err(LivenError::KeyTooLong {
            len: key.len(),
            key: key.to_string(),
            max: max_bytes,
        });
    }
    Ok(())
}

fn authorize_stream_access(
    stream: &str,
    required: u8,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<()> {
    if access.is_admin() {
        return Ok(());
    }
    if access.is_protected_stream(stream) {
        return Err(LivenError::PermissionDenied {
            stream: stream.to_string(),
        });
    }
    if access.stream_rules.is_empty() {
        return if (access.capabilities & required) == required {
            Ok(())
        } else {
            Err(LivenError::InsufficientCapabilities)
        };
    }
    if (access.effective_for_stream(stream) & required) == required {
        Ok(())
    } else {
        Err(LivenError::PermissionDenied {
            stream: stream.to_string(),
        })
    }
}

fn push_unique_stream(out: &mut Vec<String>, name: &str) {
    if !out.iter().any(|s| s == name) {
        out.push(name.to_string());
    }
}

fn collect_streams_for_stages(stages: &[PipelineStage], out: &mut Vec<String>) {
    for stage in stages {
        match stage {
            PipelineStage::From { stream_name } => push_unique_stream(out, stream_name),
            PipelineStage::Enrich { source_stream, .. }
            | PipelineStage::Correlate { source_stream, .. } => {
                push_unique_stream(out, source_stream)
            }
            PipelineStage::Chain { target_stream, .. } => push_unique_stream(out, target_stream),
            _ => {}
        }
    }
}

fn collect_streams_for_query(query: &Query, out: &mut Vec<String>) {
    match query {
        Query::Insert { stream_name, .. }
        | Query::InsertBatch { stream_name, .. }
        | Query::Upsert { stream_name, .. }
        | Query::UpsertBatch { stream_name, .. }
        | Query::Update { stream_name, .. }
        | Query::DeleteKey { stream_name, .. }
        | Query::Remember { stream_name, .. }
        | Query::Forget { stream_name, .. }
        | Query::Empty { stream_name }
        | Query::Drop { stream_name } => push_unique_stream(out, stream_name),
        Query::Pipeline(stages)
        | Query::Listen {
            pipeline: stages, ..
        } => collect_streams_for_stages(stages, out),
        Query::PipelineUpdate { pipeline, .. } | Query::PipelineDelete { pipeline } => {
            collect_streams_for_stages(pipeline, out)
        }
        Query::Explain { inner_query } => collect_streams_for_query(inner_query, out),
        Query::ListStreams
        | Query::Status
        | Query::Backup { .. }
        | Query::ShredTenant { .. }
        | Query::RotateTenantKey { .. } => {}
    }
}

fn authorize_pipeline(
    stages: &[PipelineStage],
    required: u8,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<()> {
    if access.is_admin() {
        return Ok(());
    }
    let mut streams = Vec::new();
    collect_streams_for_stages(stages, &mut streams);
    if streams.is_empty() {
        if access.stream_rules.is_empty() {
            return if (access.capabilities & required) == required {
                Ok(())
            } else {
                Err(LivenError::InsufficientCapabilities)
            };
        }
        return authorize_stream_access("*", required, access);
    }
    for stream in &streams {
        authorize_stream_access(stream, required, access)?;
    }
    Ok(())
}

/// Single authorization point for every query operation, including reads,
/// writes, deletes, memory commands, history and listen pipelines.
///
/// A policy with no stream rules keeps the legacy global capability behaviour.
/// A policy with rules denies streams matched by no rule and requires the
/// operation's capability on every stream a multi-stream pipeline touches.
pub fn authorize_query(
    query: &Query,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<()> {
    use crate::security::{CAP_DELETE, CAP_INSERT, CAP_READ};
    if access.is_admin() {
        return Ok(());
    }
    match query {
        Query::Insert { stream_name, .. }
        | Query::InsertBatch { stream_name, .. }
        | Query::Upsert { stream_name, .. }
        | Query::UpsertBatch { stream_name, .. }
        | Query::Update { stream_name, .. }
        | Query::Remember { stream_name, .. } => {
            authorize_stream_access(stream_name, CAP_INSERT, access)
        }
        Query::DeleteKey { stream_name, .. }
        | Query::Empty { stream_name }
        | Query::Forget { stream_name, .. } => {
            authorize_stream_access(stream_name, CAP_DELETE, access)
        }
        Query::Drop { .. }
        | Query::Backup { .. }
        | Query::ShredTenant { .. }
        | Query::RotateTenantKey { .. } => Err(LivenError::InsufficientCapabilities),
        Query::ListStreams | Query::Status => {
            if (access.capabilities & CAP_READ) != 0 {
                Ok(())
            } else {
                Err(LivenError::InsufficientCapabilities)
            }
        }
        Query::PipelineUpdate { pipeline, .. } => authorize_pipeline(pipeline, CAP_INSERT, access),
        Query::PipelineDelete { pipeline } => authorize_pipeline(pipeline, CAP_DELETE, access),
        Query::Pipeline(stages) => {
            let required = if stages
                .iter()
                .any(|s| matches!(s, PipelineStage::Delete | PipelineStage::Trash))
            {
                CAP_DELETE
            } else {
                CAP_READ
            };
            authorize_pipeline(stages, required, access)
        }
        Query::Listen { pipeline, .. } => {
            let required = if pipeline
                .iter()
                .any(|s| matches!(s, PipelineStage::Delete | PipelineStage::Trash))
            {
                CAP_DELETE
            } else {
                CAP_READ
            };
            authorize_pipeline(pipeline, required, access)
        }
        Query::Explain { inner_query } => {
            let mut streams = Vec::new();
            collect_streams_for_query(inner_query, &mut streams);
            if streams.is_empty() {
                if (access.capabilities & CAP_READ) != 0 {
                    Ok(())
                } else {
                    Err(LivenError::InsufficientCapabilities)
                }
            } else {
                for stream in &streams {
                    authorize_stream_access(stream, CAP_READ, access)?;
                }
                Ok(())
            }
        }
    }
}

/// Authorize a raw query string (including `tail("..."[, after(N)])` and `.listen()`).
pub fn authorize_query_str(
    query_str: &str,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<()> {
    if access.is_admin() {
        return Ok(());
    }
    if let Some(tail) = crate::parser::parse_tail_query(query_str) {
        return match tail {
            Ok(tail) => authorize_stream_access(&tail.stream_name, CAP_READ, access),
            Err(_) => Err(LivenError::InsufficientCapabilities),
        };
    }
    match crate::parser::parse_query(query_str) {
        Ok(query) => authorize_query(&query, access),
        Err(_) => Err(LivenError::InsufficientCapabilities),
    }
}

/// Authorize a single stream operation (used by the REST ingest path).
pub fn authorize_stream(
    stream: &str,
    required: u8,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<()> {
    authorize_stream_access(stream, required, access)
}

/// Authorize and execute a query, filtering `streams()` output to streams the
/// caller can read.
pub fn execute_query_for_access(
    engine: &StorageEngine,
    query: &Query,
    access: &crate::security::AccessPolicy,
) -> crate::error::Result<Vec<Record>> {
    execute_query_for_access_inner(engine, query, access, None)
}

/// Cancellable variant used by server transports. Cancellation only aborts
/// read-only pipeline/listen scans; mutations run to completion so durability
/// and index consistency are preserved.
#[cfg(any(feature = "server", test))]
pub(crate) fn execute_query_for_access_cancellable(
    engine: &StorageEngine,
    query: &Query,
    access: &crate::security::AccessPolicy,
    cancel: &AtomicBool,
) -> crate::error::Result<Vec<Record>> {
    execute_query_for_access_inner(engine, query, access, Some(cancel))
}

/// True for bounded, read-only queries that stay cheap enough to execute
/// directly on the async transport task without blocking-pool overhead.
/// Scans, aggregations, history reads, list/explain scans, memory recall,
/// cross-stream correlation and all mutations return false.
#[cfg(any(feature = "server", test))]
pub(crate) fn query_is_cheap(query: &Query) -> bool {
    match query {
        Query::Status => true,
        Query::Pipeline(stages) => {
            !has_history_stage(stages)
                && !stages.iter().any(|stage| {
                    matches!(
                        stage,
                        PipelineStage::Recall { .. }
                            | PipelineStage::RecallFiltered { .. }
                            | PipelineStage::Correlate { .. }
                            | PipelineStage::Enrich { .. }
                            | PipelineStage::Chain { .. }
                            | PipelineStage::VectorFilter { .. }
                            | PipelineStage::VectorSearch { .. }
                    )
                })
                && extract_key_source(stages).is_some()
        }
        _ => false,
    }
}

/// True for queries that perform durable mutations (or admin mutation work)
/// and should use the shared blocking gate without consuming the read-query
/// permit reservation.
#[cfg(any(feature = "server", test))]
pub(crate) fn query_is_mutation(query: &Query) -> bool {
    matches!(
        query,
        Query::Insert { .. }
            | Query::InsertBatch { .. }
            | Query::Upsert { .. }
            | Query::UpsertBatch { .. }
            | Query::Update { .. }
            | Query::DeleteKey { .. }
            | Query::Remember { .. }
            | Query::Forget { .. }
            | Query::Empty { .. }
            | Query::Drop { .. }
            | Query::PipelineUpdate { .. }
            | Query::PipelineDelete { .. }
            | Query::Backup { .. }
            | Query::ShredTenant { .. }
            | Query::RotateTenantKey { .. }
    )
}

fn execute_query_for_access_inner(
    engine: &StorageEngine,
    query: &Query,
    access: &crate::security::AccessPolicy,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    authorize_query(query, access)?;
    let mut records = execute_query_visible(engine, query, Some(access), cancel)?;
    if matches!(query, Query::ListStreams) {
        records.retain(|record| {
            let stream = match &record.value {
                DataValue::String(s) => s.as_str(),
                _ => record.key.as_str(),
            };
            access.allows_stream(stream, crate::security::CAP_READ)
        });
    } else {
        records.retain(|record| !access.is_protected_stream(&record.stream_name));
    }
    Ok(records)
}

/// Finite state machine for ordered event pattern detection within a time window.
/// Processes records sequentially and emits the record that completes each sequence.
pub struct SequenceMatcher {
    steps: Vec<FilterExpr>,
    current_step: usize,
    window_start_ms: i64,
    within_ms: u64,
    partial_matches: Vec<Record>,
}

impl SequenceMatcher {
    /// Creates a new SequenceMatcher for the given steps and time window.
    pub fn new(steps: Vec<FilterExpr>, within_ms: u64) -> Self {
        Self {
            steps,
            current_step: 0,
            window_start_ms: 0,
            within_ms,
            partial_matches: Vec::new(),
        }
    }

    /// Process one record. Returns Some(record) if this record completes the sequence.
    /// Returns None otherwise.
    pub fn process(&mut self, record: &Record) -> Option<Record> {
        if self.current_step == 0 {
            if evaluate_filter_expr(record, &self.steps[0]) {
                self.window_start_ms = record.timestamp;
                self.current_step = 1;
                self.partial_matches.push(record.clone());
                if self.current_step >= self.steps.len() {
                    self.reset();
                }
            }
            None
        } else if self.current_step > 0 {
            // Check window expiry
            if record.timestamp.saturating_sub(self.window_start_ms) > ms_to_i64(self.within_ms) {
                self.reset();
                // Re-process this record from step 1
                if evaluate_filter_expr(record, &self.steps[0]) {
                    self.window_start_ms = record.timestamp;
                    self.current_step = 1;
                    self.partial_matches.push(record.clone());
                }
                return None;
            }

            if evaluate_filter_expr(record, &self.steps[self.current_step]) {
                self.current_step += 1;
                self.partial_matches.push(record.clone());
                if self.current_step >= self.steps.len() {
                    let completed = self.partial_matches.last().cloned();
                    self.reset();
                    return completed;
                }
            }
            None
        } else {
            None
        }
    }

    /// Reset FSM state. Called when window expires or sequence completes.
    pub fn reset(&mut self) {
        self.current_step = 0;
        self.window_start_ms = 0;
        self.partial_matches.clear();
    }
}

/// Merges the value of a target record into the source record value
/// as a nested JSON field named after the target stream.
///
/// Result shape:
/// {
///   "original_field": "value",
///   "target_stream_name": {
///     "target_field": "value"
///   }
/// }
pub fn merge_record_values(source: &Record, target: &Record, target_stream: &str) -> DataValue {
    let source_json = match &source.value {
        DataValue::String(s) => serde_json::from_str::<serde_json::Value>(s)
            .unwrap_or(serde_json::Value::String(s.clone())),
        other => datavalue_to_json(other),
    };

    let target_json = match &target.value {
        DataValue::String(s) => serde_json::from_str::<serde_json::Value>(s)
            .unwrap_or(serde_json::Value::String(s.clone())),
        other => datavalue_to_json(other),
    };

    let mut merged = match source_json {
        serde_json::Value::Object(map) => map,
        other => {
            let mut map = serde_json::Map::new();
            map.insert("value".to_string(), other);
            map
        }
    };

    merged.insert(target_stream.to_string(), target_json);
    DataValue::String(serde_json::Value::Object(merged).to_string())
}

/// Dynamic field extraction from DataValue (supports JSON in DataValue::String and MessagePack in DataValue::Binary).
/// Dotted paths such as `metadata.user` walk nested objects/JSON strings.
pub fn extract_field(value: &DataValue, field: &str) -> Option<DataValue> {
    let mut segments = field.split('.');
    let mut current = extract_field_one(value, segments.next()?)?;
    for segment in segments {
        current = extract_field_one(&current, segment)?;
    }
    Some(current)
}

fn extract_field_one(value: &DataValue, field: &str) -> Option<DataValue> {
    match value {
        DataValue::String(s) => {
            if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(s)
                && let Some(field_val) = json_val.get(field)
            {
                return Some(json_field_to_datavalue(field_val));
            }
        }
        DataValue::Binary(b) => {
            if let Ok(msg_val) = rmp_serde::from_slice::<serde_json::Value>(b)
                && let Some(field_val) = msg_val.get(field)
            {
                return Some(json_field_to_datavalue(field_val));
            }
        }
        DataValue::Object(obj) => {
            return obj.get(field).cloned();
        }
        _ => {}
    }
    None
}

/// Convert a single JSON field value to a `DataValue`.
///
/// Arrays become [`DataValue::Array`] (element types are preserved so an array of
/// floats can be rejected later), and a `{"$vec":[...]}` tagged object becomes
/// [`DataValue::Vector`]. Any other object falls back to its JSON text.
fn json_field_to_datavalue(field_val: &serde_json::Value) -> DataValue {
    match field_val {
        serde_json::Value::Null => DataValue::Null,
        serde_json::Value::Bool(b) => DataValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DataValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                DataValue::UInt(u)
            } else {
                n.as_f64()
                    .map(|f| DataValue::Float(ordered_float::OrderedFloat(f)))
                    .unwrap_or(DataValue::Null)
            }
        }
        serde_json::Value::String(s) => DataValue::String(s.clone()),
        serde_json::Value::Array(arr) => {
            DataValue::Array(arr.iter().map(json_field_to_datavalue).collect())
        }
        serde_json::Value::Object(obj) => {
            if let Some(v) = crate::types::vec_tag_to_vector(obj) {
                DataValue::Vector(v)
            } else {
                DataValue::String(serde_json::Value::Object(obj.clone()).to_string())
            }
        }
    }
}

/// Evaluates a field on a Record, supporting both system fields and nested payload fields.
pub fn evaluate_record_field(record: &Record, field: &str) -> Option<DataValue> {
    match field {
        "key" => Some(DataValue::String(record.key.to_string())),
        "timestamp" => Some(DataValue::Int(record.timestamp)),
        "sequence_id" => Some(DataValue::UInt(record.sequence_id)),
        "stream" => Some(DataValue::String(record.stream_name.clone())),
        "value" => Some(record.value.clone()),
        _ => extract_field(&record.value, field),
    }
}

/// Evaluates recursive FilterExpr boolean trees.
pub fn evaluate_filter_expr(record: &Record, expr: &FilterExpr) -> bool {
    evaluate_filter_with(expr, &|field| evaluate_record_field(record, field))
}

fn evaluate_filter_with(
    expr: &FilterExpr,
    field_value: &impl Fn(&str) -> Option<DataValue>,
) -> bool {
    match expr {
        FilterExpr::Simple {
            field,
            operator,
            value,
        } => {
            if let Some(actual_val) = field_value(field) {
                compare_values(&actual_val, *operator, value)
            } else {
                false
            }
        }
        FilterExpr::And { left, right } => {
            evaluate_filter_with(left, field_value) && evaluate_filter_with(right, field_value)
        }
        FilterExpr::Or { left, right } => {
            evaluate_filter_with(left, field_value) || evaluate_filter_with(right, field_value)
        }
        FilterExpr::Not { expr } => !evaluate_filter_with(expr, field_value),
    }
}

/// Generic converter from DataValue to serde_json::Value
pub fn datavalue_to_json(val: &DataValue) -> serde_json::Value {
    match val {
        DataValue::Null => serde_json::Value::Null,
        DataValue::Bool(b) => serde_json::Value::Bool(*b),
        DataValue::Int(i) => serde_json::Value::Number((*i).into()),
        DataValue::UInt(u) => serde_json::Value::Number((*u).into()),
        DataValue::Float(f) => serde_json::Number::from_f64(f.into_inner())
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        DataValue::String(s) => {
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(s) {
                parsed
            } else {
                serde_json::Value::String(s.clone())
            }
        }
        DataValue::Binary(b) => {
            if let Ok(msg_val) = rmp_serde::from_slice::<serde_json::Value>(b) {
                msg_val
            } else {
                serde_json::Value::String(String::from_utf8_lossy(b).into_owned())
            }
        }
        DataValue::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(datavalue_to_json).collect())
        }
        DataValue::Object(obj) => {
            let mut obj_map = serde_json::Map::new();
            for (k, v) in obj {
                obj_map.insert(k.clone(), datavalue_to_json(v));
            }
            serde_json::Value::Object(obj_map)
        }
        DataValue::Vector(vec) => serde_json::Value::Array(
            vec.iter()
                .map(|&x| serde_json::Value::Number(x.into()))
                .collect(),
        ),
    }
}

/// Evaluates comparisons with cross-type numeric coercion, startsWith, and set-membership (in).
pub fn compare_values(a: &DataValue, op: Op, b: &DataValue) -> bool {
    match op {
        Op::In => {
            if let DataValue::Array(arr) = b {
                arr.iter().any(|item| {
                    if let (Some(a_num), Some(item_num)) = (to_f64(a), to_f64(item)) {
                        ordered_float::OrderedFloat(a_num) == ordered_float::OrderedFloat(item_num)
                    } else {
                        a == item
                    }
                })
            } else {
                false
            }
        }
        Op::StartsWith => {
            if let (DataValue::String(s_a), DataValue::String(s_b)) = (a, b) {
                s_a.starts_with(s_b)
            } else {
                false
            }
        }
        Op::Contains => {
            if let (DataValue::String(s_a), DataValue::String(s_b)) = (a, b) {
                s_a.contains(s_b.as_str())
            } else {
                false
            }
        }
        Op::EndsWith => {
            if let (DataValue::String(s_a), DataValue::String(s_b)) = (a, b) {
                s_a.ends_with(s_b.as_str())
            } else {
                false
            }
        }
        Op::Between => {
            if let DataValue::Array(bounds) = b
                && bounds.len() == 2
                && let (Some(lo), Some(hi)) = (to_f64(&bounds[0]), to_f64(&bounds[1]))
                && let Some(val) = to_f64(a)
            {
                let v = ordered_float::OrderedFloat(val);
                v >= ordered_float::OrderedFloat(lo) && v <= ordered_float::OrderedFloat(hi)
            } else {
                false
            }
        }
        _ => {
            if let (Some(a_num), Some(b_num)) = (to_f64(a), to_f64(b)) {
                let a_ord = ordered_float::OrderedFloat(a_num);
                let b_ord = ordered_float::OrderedFloat(b_num);
                match op {
                    Op::Eq => a_ord == b_ord,
                    Op::NotEq => a_ord != b_ord,
                    Op::Gt => a_ord > b_ord,
                    Op::Lt => a_ord < b_ord,
                    Op::GtEq => a_ord >= b_ord,
                    Op::LtEq => a_ord <= b_ord,
                    _ => false,
                }
            } else {
                match op {
                    Op::Eq => a == b,
                    Op::NotEq => a != b,
                    Op::Gt => a > b,
                    Op::Lt => a < b,
                    Op::GtEq => a >= b,
                    Op::LtEq => a <= b,
                    _ => false,
                }
            }
        }
    }
}

fn to_f64(val: &DataValue) -> Option<f64> {
    match val {
        DataValue::Int(i) => Some(*i as f64),
        DataValue::UInt(u) => Some(*u as f64),
        DataValue::Float(f) => Some(f.into_inner()),
        DataValue::Array(_) => None,
        _ => None,
    }
}

pub fn to_vector(val: &DataValue) -> Option<Vec<i8>> {
    match val {
        DataValue::Vector(v) => Some(v.clone()),
        DataValue::Array(arr) => {
            let mut vec = Vec::with_capacity(arr.len());
            for item in arr {
                match item {
                    DataValue::Int(i) => vec.push(*i as i8),
                    DataValue::UInt(u) => vec.push(*u as i8),
                    DataValue::Float(f) => vec.push(f.into_inner() as i8),
                    _ => return None,
                }
            }
            Some(vec)
        }
        _ => None,
    }
}

/// Strictly convert a `DataValue` to an int8 vector.
///
/// Unlike [`to_vector`], this never silently truncates: floating-point elements,
/// out-of-range integers, strings, and other types are rejected with a message.
///
/// # Input contract
/// * Vectors are **int8** (`-128..=127`). `DataValue::Vector` is the canonical
///   form; an integer `DataValue::Array` is also accepted.
/// * Every vector in a comparison must have the **same dimension** as the query
///   vector; this function does not check that (see the callers).
/// * Converting float embeddings to int8 is intentionally **not** done here —
///   it belongs in the client SDKs.
pub fn to_vector_strict(val: &DataValue) -> Result<Vec<i8>, String> {
    match val {
        DataValue::Vector(v) => Ok(v.clone()),
        DataValue::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let b = match item {
                    DataValue::Int(i) => i8::try_from(*i)
                        .map_err(|_| format!("int8 element {i} out of range -128..=127"))?,
                    DataValue::UInt(u) => i8::try_from(*u)
                        .map_err(|_| format!("int8 element {u} out of range 0..=127"))?,
                    DataValue::Float(f) => {
                        return Err(format!(
                            "floating-point element {} is not supported; vectors must be int8 (quantize in the SDK)",
                            f.into_inner()
                        ));
                    }
                    other => {
                        return Err(format!(
                            "unsupported element type {} (expected int8)",
                            data_value_kind(other)
                        ));
                    }
                };
                out.push(b);
            }
            Ok(out)
        }
        DataValue::String(_) => Err(
            "field is a string, not an int8 vector; write it with vec([...]) or a {\"$vec\":[...]} tag"
                .to_string(),
        ),
        other => Err(format!(
            "unsupported type {}; expected an int8 vector",
            data_value_kind(other)
        )),
    }
}

/// Human-readable name of a `DataValue` variant, for error messages.
pub fn data_value_kind(v: &DataValue) -> &'static str {
    match v {
        DataValue::Null => "null",
        DataValue::Bool(_) => "bool",
        DataValue::Int(_) => "int",
        DataValue::UInt(_) => "uint",
        DataValue::Float(_) => "float",
        DataValue::String(_) => "string",
        DataValue::Binary(_) => "binary",
        DataValue::Array(_) => "array",
        DataValue::Object(_) => "object",
        DataValue::Vector(_) => "vector",
    }
}

/// A candidate in a bounded top-k vector search.
///
/// Ordering is "best is greatest" (higher score wins; ties broken by lower
/// `sequence_id`), so a `BinaryHeap<Reverse<ScoredCandidate>>` acts as a min-heap
/// of the *worst* retained candidates and lets us keep memory at O(k).
#[derive(Debug)]
struct ScoredCandidate {
    score: f64,
    sequence_id: u64,
    record: Record,
}

impl PartialEq for ScoredCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}
impl Eq for ScoredCandidate {}
impl Ord for ScoredCandidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        ordered_float::OrderedFloat(self.score)
            .cmp(&ordered_float::OrderedFloat(other.score))
            .then_with(|| other.sequence_id.cmp(&self.sequence_id))
    }
}
impl PartialOrd for ScoredCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Attach a `_score` field to a result record.
///
/// Object values are merged in place; any other value is wrapped as
/// `{"value": <value>, "_score": <score>}`.
fn attach_score(mut record: Record, score: f64) -> Record {
    let base = datavalue_to_json(&record.value);
    let mut obj = match base {
        serde_json::Value::Object(m) => m,
        other => {
            let mut m = serde_json::Map::new();
            m.insert("value".to_string(), other);
            m
        }
    };
    let score_json = serde_json::Number::from_f64(score)
        .map(serde_json::Value::Number)
        .unwrap_or(serde_json::Value::Null);
    obj.insert("_score".to_string(), score_json);
    record.value = crate::types::json_to_datavalue(serde_json::Value::Object(obj));
    record
}

fn evaluate_recall_filter(record: &Record, score: f32, expr: &FilterExpr) -> bool {
    evaluate_filter_with(expr, &|field| {
        match field {
            "key" | "timestamp" | "sequence_id" | "stream" => {
                return evaluate_record_field(record, field);
            }
            "value" => return Some(attach_score(record.clone(), f64::from(score)).value),
            _ => {}
        }
        let (root, rest) = field
            .split_once('.')
            .map_or((field, None), |(root, rest)| (root, Some(rest)));
        if root == "_score" {
            return rest.is_none().then(|| {
                serde_json::Number::from_f64(f64::from(score)).map_or(DataValue::Null, |n| {
                    crate::types::json_to_datavalue(serde_json::Value::Number(n))
                })
            });
        }
        let DataValue::Object(obj) = &record.value else {
            return None;
        };
        // Match the scored result's field representation without materializing
        // unrelated fields (in particular the embedding) for rejected candidates.
        let field = crate::types::json_to_datavalue(datavalue_to_json(obj.get(root)?));
        match rest {
            Some(path) => extract_field(&field, path),
            None => Some(field),
        }
    })
}

/// Convert a JSON array of numbers (integers or floats) into an `f32` vector.
fn json_number_array_to_f32(value: &serde_json::Value) -> Option<Vec<f32>> {
    let arr = value.as_array()?;
    arr.iter().map(|v| v.as_f64().map(|n| n as f32)).collect()
}

/// Build the single-record result returned by a write command.
fn command_record(stream_name: &str, key: &str, value: serde_json::Value) -> Record {
    let timestamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    Record {
        sequence_id: 1,
        timestamp,
        type_tag: 5,
        flags: 1,
        namespace: Vec::new(),
        stream_name: stream_name.to_string(),
        key: crate::storage::key::StreamKey::from_str_truncated(key),
        value: crate::types::json_to_datavalue(value),
    }
}

/// A millisecond count from a query, clamped into `i64` range so timestamp
/// arithmetic cannot wrap or overflow.
fn ms_to_i64(ms: u64) -> i64 {
    ms.min(i64::MAX as u64) as i64
}

pub fn cosine_similarity(a: &[i8], b: &[i8]) -> Option<f64> {
    if a.len() != b.len() || a.is_empty() {
        return None;
    }
    let mut dot_product: i64 = 0;
    let mut norm_a: i64 = 0;
    let mut norm_b: i64 = 0;

    for (&x, &y) in a.iter().zip(b.iter()) {
        let x_i = x as i64;
        let y_i = y as i64;
        dot_product += x_i * y_i;
        norm_a += x_i * x_i;
        norm_b += y_i * y_i;
    }

    if norm_a == 0 || norm_b == 0 {
        return Some(0.0);
    }

    let sim = (dot_product as f64) / ((norm_a as f64).sqrt() * (norm_b as f64).sqrt());
    Some(sim)
}

/// Dynamic projection mapping for columns.
pub fn project_record(record: &mut Record, projections: &[String]) {
    let mut obj = serde_json::Map::new();

    // Helper to insert field into json map
    let insert_val = |obj: &mut serde_json::Map<String, serde_json::Value>,
                      key_str: &str,
                      dataval: &DataValue| {
        obj.insert(key_str.to_string(), datavalue_to_json(dataval));
    };

    // If source is a JSON-like string, we can project keys from it
    let source_json = match &record.value {
        DataValue::String(s) => serde_json::from_str::<serde_json::Value>(s).ok(),
        DataValue::Object(_) => Some(datavalue_to_json(&record.value)),
        _ => None,
    };

    for proj in projections {
        if proj == "key" {
            obj.insert(
                "key".to_string(),
                serde_json::Value::String(record.key.to_string()),
            );
        } else if proj == "timestamp" {
            obj.insert(
                "timestamp".to_string(),
                serde_json::Value::Number(record.timestamp.into()),
            );
        } else if proj == "sequence_id" {
            obj.insert(
                "sequence_id".to_string(),
                serde_json::Value::Number(record.sequence_id.into()),
            );
        } else if proj == "stream" {
            obj.insert(
                "stream".to_string(),
                serde_json::Value::String(record.stream_name.clone()),
            );
        } else if let Some(json) = &source_json {
            if let Some(val) = json.get(proj) {
                obj.insert(proj.clone(), val.clone());
            }
        } else if proj == "value" {
            insert_val(&mut obj, "value", &record.value);
        }
    }

    record.value = DataValue::String(serde_json::Value::Object(obj).to_string());
}

/// Performs lazy streaming enrichment lookup.
pub fn enrich_record(
    record: &mut Record,
    engine: &StorageEngine,
    source_stream: &str,
    join_key: &str,
) {
    if let Some(join_val) = evaluate_record_field(record, join_key) {
        let lookup_key = match join_val {
            DataValue::String(s) => s,
            DataValue::Int(i) => i.to_string(),
            DataValue::UInt(u) => u.to_string(),
            _ => format!("{:?}", join_val),
        };

        if let Ok(Some(other_record)) = engine.get(source_stream, &lookup_key) {
            let mut main_obj = match &record.value {
                DataValue::String(s) => {
                    serde_json::from_str::<serde_json::Value>(s).unwrap_or(serde_json::Value::Null)
                }
                DataValue::Object(_) => datavalue_to_json(&record.value),
                _ => serde_json::Value::Null,
            };

            let other_obj = match &other_record.value {
                DataValue::String(s) => {
                    serde_json::from_str::<serde_json::Value>(s).unwrap_or(serde_json::Value::Null)
                }
                _ => serde_json::Value::Null,
            };

            if let (Some(m_map), Some(o_map)) = (main_obj.as_object_mut(), other_obj.as_object()) {
                for (k, v) in o_map {
                    m_map.insert(k.clone(), v.clone());
                }
                record.value =
                    DataValue::String(serde_json::Value::Object(m_map.clone()).to_string());
            } else if main_obj.is_null() && other_obj.is_object() {
                record.value = other_record.value;
            }
        }
    }
}

fn extract_unique_key_from_pipeline(stages: &[PipelineStage]) -> Option<&str> {
    extract_key_source(stages).map(|(key, _)| key)
}

/// Returns a key-equality constraint and the stage it came from. The key can
/// only be pushed down to a point lookup before any stage whose result depends
/// on the whole record set or that can synthesize records with different keys.
fn extract_key_source(stages: &[PipelineStage]) -> Option<(&str, usize)> {
    for (idx, stage) in stages.iter().enumerate() {
        match stage {
            PipelineStage::Get { key } => return Some((key.as_str(), idx)),
            PipelineStage::Filter { expr } => {
                if let Some(key) = extract_key_from_filter(expr) {
                    return Some((key, idx));
                }
            }
            PipelineStage::Count
            | PipelineStage::Group { .. }
            | PipelineStage::Window { .. }
            | PipelineStage::Sequence { .. }
            | PipelineStage::Limit { .. }
            | PipelineStage::Page { .. }
            | PipelineStage::PageCursor { .. }
            | PipelineStage::Distinct { .. }
            | PipelineStage::VectorSearch { .. } => return None,
            _ => {}
        }
    }
    None
}

fn extract_key_from_filter(expr: &FilterExpr) -> Option<&str> {
    match expr {
        FilterExpr::Simple {
            field,
            operator,
            value,
        } => {
            if field == "key"
                && *operator == Op::Eq
                && let DataValue::String(k) = value
            {
                return Some(k.as_str());
            }
            None
        }
        FilterExpr::And { left, right } => {
            extract_key_from_filter(left).or_else(|| extract_key_from_filter(right))
        }
        _ => None,
    }
}

/// Converts a JSON Value into its corresponding DataValue type.
pub fn json_to_datavalue(val: serde_json::Value) -> DataValue {
    match val {
        serde_json::Value::Null => DataValue::Null,
        serde_json::Value::Bool(b) => DataValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DataValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                DataValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                DataValue::Float(ordered_float::OrderedFloat(f))
            } else {
                DataValue::Null
            }
        }
        serde_json::Value::String(s) => DataValue::String(s),
        serde_json::Value::Array(arr) => {
            DataValue::Array(arr.into_iter().map(json_to_datavalue).collect())
        }
        serde_json::Value::Object(obj) => {
            if let Some(v) = crate::types::vec_tag_to_vector(&obj) {
                DataValue::Vector(v)
            } else {
                DataValue::String(serde_json::Value::Object(obj).to_string())
            }
        }
    }
}

/// Analyses a parsed Query and returns a structured execution plan as Records.
/// Does not access storage. Does not execute the query.
pub fn execute_explain(engine: &StorageEngine, query: &Query) -> Vec<Record> {
    use crate::storage::key::StreamKey;
    use std::time::SystemTime;

    let timestamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    let mut steps: Vec<serde_json::Value> = Vec::new();

    let total_keys = engine.skipmap.len();

    match query {
        Query::Pipeline(stages)
        | Query::Listen {
            pipeline: stages, ..
        } => {
            let has_key_equality = stages
                .iter()
                .any(|s| matches!(s, PipelineStage::Get { .. }))
                || stages.iter().any(|s| {
                    if let PipelineStage::Filter { expr } = s {
                        is_key_equality_filter(expr)
                    } else {
                        false
                    }
                });

            let has_limit = stages
                .iter()
                .any(|s| matches!(s, PipelineStage::Limit { .. }));

            let stream_name = stages.iter().find_map(|s| {
                if let PipelineStage::From { stream_name } = s {
                    Some(stream_name.as_str())
                } else {
                    None
                }
            });

            let stream_keys = stream_name.map(|sn| {
                let prefix = engine.stream_key_prefix(sn).ok();
                engine
                    .skipmap
                    .iter()
                    .filter(|e| prefix.as_ref().is_some_and(|p| p.is_prefix_of(e.key())))
                    .count()
            });

            if has_key_equality {
                steps.push(make_step(
                    0,
                    "scan",
                    "O(log n)",
                    &format!(
                        "Key equality detected — uses SkipMap point lookup. Total index keys: {}",
                        total_keys
                    ),
                ));
            } else if has_limit {
                let limit_count = stages
                    .iter()
                    .find_map(|s| {
                        if let PipelineStage::Limit { count } = s {
                            Some(*count)
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                steps.push(make_step(
                    0,
                    "scan",
                    "O(n) early-exit",
                    &format!(
                        "Full segment scan with early exit at {} records. Stream '{}' has ~{} indexed keys.",
                        limit_count,
                        stream_name.unwrap_or("unknown"),
                        stream_keys.unwrap_or(total_keys)
                    ),
                ));
            } else {
                steps.push(make_step(
                    0,
                    "scan",
                    "O(n)",
                    &format!(
                        "Full segment scan across all segments. Stream '{}' has ~{} indexed keys. Total index: {}.",
                        stream_name.unwrap_or("unknown"),
                        stream_keys.unwrap_or(0),
                        total_keys
                    ),
                ));
            }

            for (step_idx, stage) in stages.iter().enumerate() {
                let (stage_name, cost, note) = describe_stage(stage, engine);
                steps.push(make_step(step_idx + 1, &stage_name, &cost, &note));
            }
        }

        Query::Remember { .. } => {
            steps.push(make_step(
                0,
                "remember",
                "O(log n)",
                "Writes one memory record and updates the memory index.",
            ));
        }

        Query::Forget { .. } => {
            steps.push(make_step(
                0,
                "forget",
                "O(log n)",
                "Writes a tombstone for one memory and removes it from the memory index.",
            ));
        }

        Query::Insert {
            stream_name, key, ..
        } => {
            steps.push(make_step(
                0,
                "existence_check",
                "O(log n)",
                &format!(
                    "SkipMap lookup for key '{}' in stream '{}'",
                    key, stream_name
                ),
            ));
            steps.push(make_step(
                1,
                "append",
                "O(1)",
                "Enqueue to ring buffer. Single sync_data call via group-commit flusher.",
            ));
            steps.push(make_step(
                2,
                "index_update",
                "O(log n)",
                "SkipMap insert after flusher confirms write.",
            ));
        }

        Query::InsertBatch { stream_name, batch } => {
            steps.push(make_step(
                0,
                "write_lock",
                "O(1)",
                "Acquires the per-stream write lock to prevent concurrent insert races.",
            ));
            steps.push(make_step(
                1,
                "existence_check",
                "O(k log n)",
                &format!(
                    "{} SkipMap lookups for stream '{}'",
                    batch.len(),
                    stream_name
                ),
            ));
            steps.push(make_step(
                2,
                "batch_append",
                "O(k)",
                &format!(
                    "{} records enqueued. Single write_all + sync_data via group-commit.",
                    batch.len()
                ),
            ));
            steps.push(make_step(
                3,
                "index_update",
                "O(k log n)",
                "SkipMap insert for each record after flusher confirms.",
            ));
        }

        Query::Upsert {
            stream_name, key, ..
        }
        | Query::Update {
            stream_name, key, ..
        } => {
            steps.push(make_step(
                0,
                "append",
                "O(1)",
                &format!(
                    "Enqueue write for key '{}' in stream '{}'. No existence check.",
                    key, stream_name
                ),
            ));
            steps.push(make_step(
                1,
                "index_update",
                "O(log n)",
                "SkipMap pointer updated to new segment offset.",
            ));
        }

        Query::UpsertBatch { stream_name, batch } => {
            steps.push(make_step(
                0,
                "batch_append",
                "O(k)",
                &format!(
                    "{} records upserted in stream '{}'. Single write_all + sync_data via group-commit.",
                    batch.len(), stream_name
                ),
            ));
            steps.push(make_step(
                1,
                "index_update",
                "O(k log n)",
                "SkipMap upsert for each record after flusher confirms.",
            ));
        }

        Query::DeleteKey { stream_name, key } => {
            steps.push(make_step(
                0,
                "existence_check",
                "O(log n)",
                &format!("SkipMap lookup for '{}:{}'", stream_name, key),
            ));
            steps.push(make_step(
                1,
                "tombstone",
                "O(1)",
                "Append tombstone frame. SkipMap entry removed.",
            ));
        }

        Query::Empty { stream_name } | Query::Drop { stream_name } => {
            let prefix = engine.stream_key_prefix(stream_name).ok();
            let key_count = engine
                .skipmap
                .iter()
                .filter(|e| prefix.as_ref().is_some_and(|p| p.is_prefix_of(e.key())))
                .count();
            steps.push(make_step(
                0,
                "list_keys",
                "O(k)",
                &format!("{} keys found in stream '{}'", key_count, stream_name),
            ));
            steps.push(make_step(
                1,
                "tombstone_batch",
                "O(k)",
                &format!(
                    "Append {} tombstone frames in one ring buffer call. Single sync_data.",
                    key_count
                ),
            ));
        }

        Query::PipelineDelete { pipeline } | Query::PipelineUpdate { pipeline, .. } => {
            steps.push(make_step(
                0,
                "scan",
                "O(n)",
                "Full historical scan required to identify matching records.",
            ));
            steps.push(make_step(
                1,
                "pipeline_filter",
                "O(n)",
                "Apply pipeline stages in-memory to isolate targets.",
            ));
            steps.push(make_step(
                2,
                "tombstone_or_append",
                "O(k)",
                "Write tombstone or new value for each matched record.",
            ));
            let _ = pipeline;
        }

        Query::ListStreams => {
            steps.push(make_step(
                0,
                "streams_set",
                "O(s)",
                "Reads from in-memory HashSet. No disk access.",
            ));
        }

        Query::Status => {
            steps.push(make_step(
                0,
                "status",
                "O(1)",
                "Reads counters, integrity state and filesystem metrics. May stat data files.",
            ));
        }

        Query::Backup { .. } => {
            steps.push(make_step(
                0,
                "backup",
                "O(n)",
                "Copies every sealed segment and the active prefix into the backup root.",
            ));
        }

        Query::ShredTenant { .. } => {
            steps.push(make_step(
                0,
                "shred_tenant",
                "O(n)",
                "Destroys the tenant's keys, then rolls over and compacts to purge its frames.",
            ));
        }

        Query::RotateTenantKey { .. } => {
            steps.push(make_step(
                0,
                "rotate_tenant_key",
                "O(1)",
                "Creates and activates a new data key for the tenant; old keys stay readable.",
            ));
        }

        Query::Explain { .. } => {
            steps.push(make_step(
                0,
                "explain",
                "O(1)",
                "Cannot explain an explain query.",
            ));
        }
    }

    let has_secondary_scan = steps.iter().any(|s| {
        s.get("note")
            .and_then(|n| n.as_str())
            .map(|n| n.contains("secondary scan"))
            .unwrap_or(false)
    });

    let warnings: Vec<&str> = steps
        .iter()
        .filter_map(|s| {
            s.get("note")
                .and_then(|n| n.as_str())
                .filter(|n| n.contains("WARNING"))
        })
        .collect();

    let plan_json = serde_json::json!({
        "total_steps": steps.len(),
        "has_secondary_scan": has_secondary_scan,
        "warnings": warnings,
        "steps": steps,
    });

    vec![Record {
        sequence_id: 0,
        timestamp,
        type_tag: 5,
        flags: 0,
        namespace: Vec::new(),
        stream_name: "explain".to_string(),
        key: StreamKey::from_str_truncated("plan"),
        value: DataValue::String(plan_json.to_string()),
    }]
}

fn make_step(step: usize, stage: &str, cost: &str, note: &str) -> serde_json::Value {
    serde_json::json!({
        "step": step,
        "stage": stage,
        "cost": cost,
        "note": note,
    })
}

fn describe_stage(stage: &PipelineStage, engine: &StorageEngine) -> (String, String, String) {
    match stage {
        PipelineStage::From { stream_name } => {
            let prefix = engine.stream_key_prefix(stream_name).ok();
            let count = engine
                .skipmap
                .iter()
                .filter(|e| prefix.as_ref().is_some_and(|p| p.is_prefix_of(e.key())))
                .count();
            (
                "from".to_string(),
                "O(n)".to_string(),
                format!(
                    "Retain records for stream '{}'. ~{} indexed keys.",
                    stream_name, count
                ),
            )
        }
        PipelineStage::Filter { .. } => (
            "filter".to_string(),
            "O(n)".to_string(),
            "Evaluate filter expression on each record in-memory.".to_string(),
        ),
        PipelineStage::Get { key } => (
            "get".to_string(),
            "O(n)".to_string(),
            format!(
                "Retain records where key == '{}'. Applied after scan — not index-assisted at this stage.",
                key
            ),
        ),
        PipelineStage::VectorFilter {
            field,
            query_vector,
            threshold,
        } => (
            "vector_filter".to_string(),
            "O(n * d)".to_string(),
            format!(
                "Cosine similarity on field '{}'. Query vector dim: {}. Threshold: {:.3}. No index — full scan comparison.",
                field,
                query_vector.len(),
                threshold.into_inner()
            ),
        ),
        PipelineStage::VectorSearch {
            field,
            query_vector,
            top_k,
        } => (
            "vector_search".to_string(),
            "O(n * d)".to_string(),
            format!(
                "Top-{} cosine similarity on field '{}' (query dim {}), kept in a bounded min-heap of size k. \
No ANN index — full scan comparison. Adds a `_score` field to each result.",
                top_k,
                field,
                query_vector.len()
            ),
        ),
        PipelineStage::RecallFiltered { .. } => (
            "recall (filtered)".to_string(),
            "depends on filter selectivity".to_string(),
            "Approximate HNSW search that widens to find matching memories. Adds `_score`."
                .to_string(),
        ),
        PipelineStage::Recall { .. } => (
            "recall".to_string(),
            "O(log n)".to_string(),
            "Approximate nearest-neighbour search over the memory index (HNSW). Adds `_score`."
                .to_string(),
        ),
        PipelineStage::History => (
            "history".to_string(),
            "O(n) full scan".to_string(),
            "Return every version of every key (tombstones and superseded versions included), \
ordered by ascending sequence_id. Full segment scan: cost is proportional to the whole database."
                .to_string(),
        ),
        PipelineStage::Correlate {
            source_stream,
            join_key,
            within_ms,
        } => (
            "correlate".to_string(),
            "O(n * m) WARNING".to_string(),
            format!(
                "WARNING: Secondary full scan triggered for stream '{}' on join key '{}' within {}ms. \
                This is an O(n*m) nested loop. Place restrictive filters before correlate to reduce n. \
                Avoid on large datasets until stream-scoped index is implemented.",
                source_stream, join_key, within_ms
            ),
        ),
        PipelineStage::Sequence { steps, within_ms } => (
            "sequence".to_string(),
            "O(n)".to_string(),
            format!(
                "FSM with {} steps over time window of {}ms. Records are sorted by timestamp before processing. \
                Only the final completing record of each sequence is emitted.",
                steps.len(),
                within_ms
            ),
        ),
        PipelineStage::Chain {
            target_stream,
            join_key,
        } => (
            "chain".to_string(),
            "O(n log m)".to_string(),
            format!(
                "Left join to stream '{}' on key '{}'. Each record does one SkipMap lookup. No secondary scan.",
                target_stream, join_key
            ),
        ),
        PipelineStage::Enrich {
            source_stream,
            join_key,
        } => (
            "enrich".to_string(),
            "O(n log m)".to_string(),
            format!(
                "Enrich from stream '{}' on key '{}'. One SkipMap point lookup per record. No secondary scan.",
                source_stream, join_key
            ),
        ),
        PipelineStage::Map { projections } => (
            "map".to_string(),
            "O(n)".to_string(),
            format!(
                "Project fields: {}. In-memory transformation.",
                projections.join(", ")
            ),
        ),
        PipelineStage::Sort { field, descending } => (
            "sort".to_string(),
            "O(n log n)".to_string(),
            format!(
                "Sort by '{}' {}. Requires all records in memory before returning results.",
                field,
                if *descending {
                    "descending"
                } else {
                    "ascending"
                }
            ),
        ),
        PipelineStage::Limit { count } => (
            "limit".to_string(),
            "O(1)".to_string(),
            format!("Truncate to {} records. Applied after prior stages.", count),
        ),
        PipelineStage::Window {
            duration_ms,
            strategy,
        } => (
            "window".to_string(),
            "O(n)".to_string(),
            format!(
                "Group records into {}ms buckets. Strategy: {:?}. One output record per window.",
                duration_ms, strategy
            ),
        ),
        PipelineStage::Group {
            field,
            aggregations,
        } => (
            "group".to_string(),
            "O(n)".to_string(),
            format!(
                "Group by '{}'. Aggregations: {}. Requires all records in memory.",
                field,
                aggregations.join(", ")
            ),
        ),
        PipelineStage::Page {
            page_number,
            page_size,
        } => (
            "page".to_string(),
            "O(n)".to_string(),
            format!(
                "Offset page {}. Skips {} records. Full scan still required to reach offset.",
                page_number,
                (page_number.saturating_sub(1)).saturating_mul(*page_size)
            ),
        ),
        PipelineStage::PageCursor { cursor, page_size } => (
            "page_cursor".to_string(),
            "O(n)".to_string(),
            format!(
                "Cursor pagination after key '{}'. Page size {}. Avoids offset scan drift.",
                cursor, page_size
            ),
        ),
        PipelineStage::Count => (
            "count".to_string(),
            "O(n)".to_string(),
            "Count records after prior stages. Full scan required — not metadata-based."
                .to_string(),
        ),
        PipelineStage::Export { format } => (
            "export".to_string(),
            "O(n)".to_string(),
            format!(
                "Serialize results to {:?} format. Applied at transport layer.",
                format
            ),
        ),
        PipelineStage::Delete => (
            "delete".to_string(),
            "O(n)".to_string(),
            "Retain only tombstoned records. Used in pipeline context.".to_string(),
        ),
        PipelineStage::Trash => (
            "trash".to_string(),
            "O(n)".to_string(),
            "Retain only trashed records.".to_string(),
        ),
        PipelineStage::Distinct { field } => (
            "distinct".to_string(),
            "O(n)".to_string(),
            format!(
                "Deduplicate by field '{}'. Uses a HashSet internally.",
                field
            ),
        ),
    }
}

fn is_key_equality_filter(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::Simple {
            field, operator, ..
        } => field == "key" && *operator == Op::Eq,
        FilterExpr::And { left, right } => {
            is_key_equality_filter(left) || is_key_equality_filter(right)
        }
        _ => false,
    }
}

fn is_exact_key_equality_filter(expr: &FilterExpr) -> bool {
    matches!(
        expr,
        FilterExpr::Simple {
            field,
            operator,
            value,
        } if field == "key" && *operator == Op::Eq && matches!(value, DataValue::String(_))
    )
}

/// Check if a filter expression is a time-range comparison on the `timestamp` field.
/// Returns Some((start_ms, end_ms)) if the filter is a simple time range.
fn extract_time_range_filter(expr: &FilterExpr) -> Option<(i64, i64)> {
    match expr {
        FilterExpr::Simple {
            field,
            operator,
            value,
        } if field == "timestamp" => match operator {
            Op::Gt => to_f64(value).map(|n| (n as i64 + 1, i64::MAX)),
            Op::GtEq => to_f64(value).map(|n| (n as i64, i64::MAX)),
            Op::Lt => to_f64(value).map(|n| (i64::MIN, n as i64 - 1)),
            Op::LtEq => to_f64(value).map(|n| (i64::MIN, n as i64)),
            Op::Eq => to_f64(value).map(|n| (n as i64, n as i64)),
            Op::Between => {
                if let DataValue::Array(bounds) = value
                    && bounds.len() == 2
                    && let Some(lo) = to_f64(&bounds[0])
                    && let Some(hi) = to_f64(&bounds[1])
                {
                    Some((lo as i64, hi as i64))
                } else {
                    None
                }
            }
            _ => None,
        },
        FilterExpr::And { left, right } => {
            // Merge conjunctive time ranges
            let left_range = extract_time_range_filter(left);
            let right_range = extract_time_range_filter(right);
            match (left_range, right_range) {
                (Some((l1, r1)), Some((l2, r2))) => Some((l1.min(l2), r1.max(r2))),
                (Some(r), None) | (None, Some(r)) => Some(r),
                (None, None) => None,
            }
        }
        _ => None,
    }
}

/// Check if a pipeline has a leading time-range filter on the `timestamp` field.
/// Returns Some((start_ms, end_ms)) if applicable.
fn has_time_range_filter(stages: &[PipelineStage]) -> Option<(i64, i64)> {
    for stage in stages {
        if let PipelineStage::Filter { expr } = stage {
            return extract_time_range_filter(expr);
        }
    }
    None
}

/// True when a pipeline explicitly asks for the history view (`history()`).
/// History pipelines bypass the live key-index scan and the index-assisted fast
/// paths, because those paths can only ever see live records.
fn has_history_stage(stages: &[PipelineStage]) -> bool {
    stages.iter().any(|s| matches!(s, PipelineStage::History))
}

/// Executes any full parsed Query on the StorageEngine, returning results or execution errors.
#[tracing::instrument(skip(engine, query), fields(query_type = ?query.variant_name()))]
pub fn execute_query(engine: &StorageEngine, query: &Query) -> crate::error::Result<Vec<Record>> {
    execute_query_visible(engine, query, None, None)
}

/// Remove records of streams the caller may not see from a whole-database scan
/// before aggregation stages run, so protected records cannot leak through
/// counters or grouped results.
fn retain_visible_records(
    records: &mut Vec<Record>,
    access: Option<&crate::security::AccessPolicy>,
) {
    if let Some(access) = access {
        records.retain(|record| !access.is_protected_stream(&record.stream_name));
    }
}

fn execute_query_visible(
    engine: &StorageEngine,
    query: &Query,
    visibility: Option<&crate::security::AccessPolicy>,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    match query {
        Query::Pipeline(stages) => {
            if cancel_requested(cancel) {
                return Ok(Vec::new());
            }
            if let Some(PipelineStage::From { stream_name }) = stages.first()
                && !engine.stream_exists_ns(&[], stream_name)
            {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }

            let recall_positions: Vec<usize> = stages
                .iter()
                .enumerate()
                .filter_map(|(i, s)| {
                    matches!(
                        s,
                        PipelineStage::Recall { .. } | PipelineStage::RecallFiltered { .. }
                    )
                    .then_some(i)
                })
                .collect();
            if let Some(&pos) = recall_positions.first() {
                if pos != 1
                    || recall_positions.len() > 1
                    || !matches!(stages.first(), Some(PipelineStage::From { .. }))
                {
                    return Err(LivenError::Query(
                        "recall must come directly after from(...)".to_string(),
                    ));
                }
                let (stream_name, query, k, predicate) = match (&stages[0], &stages[1]) {
                    (PipelineStage::From { stream_name }, PipelineStage::Recall { query, k }) => {
                        (stream_name.as_str(), query.as_slice(), *k, None)
                    }
                    (
                        PipelineStage::From { stream_name },
                        PipelineStage::RecallFiltered { query, k, expr },
                    ) => (stream_name.as_str(), query.as_slice(), *k, Some(expr)),
                    _ => {
                        return Err(LivenError::Query(
                            "recall must come directly after from(...)".to_string(),
                        ));
                    }
                };
                if k == 0 {
                    return Err(LivenError::Query("recall: k must be >= 1".to_string()));
                }
                let hits = crate::memory::recall_filtered(
                    engine,
                    &[],
                    stream_name,
                    query,
                    k,
                    || cancel_requested(cancel),
                    |record, score| {
                        predicate.is_none_or(|expr| evaluate_recall_filter(record, score, expr))
                    },
                );
                if cancel_requested(cancel) {
                    return Ok(Vec::new());
                }
                let hits = hits?;
                let mut records = Vec::with_capacity(hits.len());
                for hit in &hits {
                    if cancel_requested(cancel) {
                        return Ok(Vec::new());
                    }
                    if let Some(record) = engine.get_ns(&[], stream_name, &hit.memory.id)?
                        && record.sequence_id == hit.memory.sequence_id
                    {
                        let scored = attach_score(record, f64::from(hit.score));
                        // The reread may have captured a pointer before a concurrent
                        // delete, replacement or expiry. Never score a newer payload.
                        if crate::memory::recall_hit_is_current(
                            engine,
                            &[],
                            stream_name,
                            &hit.memory,
                        ) {
                            records.push(scored);
                        }
                    }
                }
                try_apply_pipeline_stages_to_vec_inner(&mut records, engine, &stages[2..], cancel)?;
                return if cancel_requested(cancel) {
                    Ok(Vec::new())
                } else {
                    Ok(records)
                };
            }

            // Fast path: From | PageCursor reads directly from the sorted key
            // index, starting just after the cursor key.
            if stages.len() == 2
                && let Some(PipelineStage::From { stream_name }) = stages.first()
                && let PipelineStage::PageCursor { cursor, page_size } = &stages[1]
            {
                return engine.scan_live_stream_after_key(stream_name, cursor, *page_size, cancel);
            }

            // Fast path: if the pipeline resolves to a single key equality
            // (e.g. from("s").get("k") or from("s") | filter(key == "k")),
            // use the skipmap O(log N) point lookup instead of scanning all segments.
            // Skipped for history() pipelines, which must see every version.
            let history = has_history_stage(stages);
            if history && let Some(PipelineStage::From { stream_name }) = stages.first() {
                if let Some(key) = extract_unique_key_from_pipeline(stages) {
                    let mut records =
                        engine.scan_history_stream_key_ns(&[], stream_name, key, usize::MAX)?;
                    try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
                    return if cancel_requested(cancel) {
                        Ok(Vec::new())
                    } else {
                        Ok(records)
                    };
                }
                if let Some((start_ms, end_ms)) = has_time_range_filter(stages) {
                    let mut records = engine.scan_history_stream_time_ns(
                        &[],
                        stream_name,
                        start_ms,
                        end_ms,
                        usize::MAX,
                    )?;
                    try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
                    return if cancel_requested(cancel) {
                        Ok(Vec::new())
                    } else {
                        Ok(records)
                    };
                }
            }
            if !history && let Some((key, key_stage)) = extract_key_source(stages) {
                let stream_name =
                    if let Some(PipelineStage::From { stream_name: sn }) = stages.first() {
                        sn
                    } else {
                        return Err(LivenError::Query(
                            "Pipeline must start with from()".to_string(),
                        ));
                    };
                let mut records = match engine.get(stream_name, key)? {
                    Some(record) => vec![record],
                    None => vec![],
                };
                // Only the leading From and the exact key restriction that drove
                // the point lookup are redundant. Compound filters, later Get or
                // key filters, and all transformations must still run in order.
                let skip_key_stage = matches!(&stages[key_stage], PipelineStage::Get { .. })
                    || matches!(
                        &stages[key_stage],
                        PipelineStage::Filter { expr } if is_exact_key_equality_filter(expr)
                    );
                let remaining = stages.iter().enumerate().filter_map(|(idx, s)| {
                    if idx == 0 && matches!(s, PipelineStage::From { .. }) {
                        return None;
                    }
                    if idx == key_stage && skip_key_stage {
                        return None;
                    }
                    Some(s)
                });
                try_apply_pipeline_stages_iter(&mut records, engine, remaining, cancel)?;
                return if cancel_requested(cancel) {
                    Ok(Vec::new())
                } else {
                    Ok(records)
                };
            }

            // Fast path: time-range filter on timestamp field.
            // Use the per-stream timestamp index for O(log N + K) range scans.
            if !history
                && let Some((start_ms, end_ms)) = has_time_range_filter(stages)
                && let Some(PipelineStage::From { stream_name }) = stages.first()
            {
                let mut records = engine.scan_by_time_range(stream_name, start_ms, end_ms)?;
                try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
                return if cancel_requested(cancel) {
                    Ok(Vec::new())
                } else {
                    Ok(records)
                };
            }

            // Default read path: the live key index (`scan_live_stream`) returns
            // only live records for the FROM stream, in cost proportional to the
            // stream's live key count — not the whole database. Tombstoned and
            // superseded versions are never materialized, so vector_filter /
            // vector_search cannot surface forgotten memories. `history()` opts
            // back into a full segment scan that returns every version.
            let mut records = match stages.first() {
                Some(PipelineStage::From { stream_name }) if history => {
                    engine.scan_history_stream_with_cancel(stream_name, usize::MAX, cancel)?
                }
                Some(PipelineStage::From { stream_name }) => {
                    engine.scan_live_stream_with_cancel(stream_name, usize::MAX, cancel)?
                }
                _ if history => engine.scan_history_all_with_cancel(usize::MAX, cancel)?,
                _ => engine.scan_historical_with_cancel(None, usize::MAX, cancel)?,
            };
            retain_visible_records(&mut records, visibility);
            if cancel_requested(cancel) {
                return Ok(Vec::new());
            }
            try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
            if cancel_requested(cancel) {
                return Ok(Vec::new());
            }
            Ok(records)
        }
        Query::Insert {
            stream_name,
            key,
            value,
        } => {
            // Validate key length at parse layer
            validate_key_length(key, engine.max_key_bytes)?;

            let index_key = engine.index_key_ns(&[], stream_name, key)?;
            // Hold the stream write lock only for validation, sequencing and
            // enqueue. The ack wait happens after the guard is dropped, so
            // concurrent callers can share a group-commit batch. The pending
            // set preserves insert uniqueness while an earlier insert is in
            // flight.
            let (rx, pending) = {
                let _guard = engine.lock_stream_writes(&[], stream_name);
                if engine.get(stream_name, key)?.is_some()
                    || !engine.mark_insert_pending(&index_key)
                {
                    return Err(LivenError::Query(format!(
                        "Key '{}' already exists in stream '{}'.\n   Use upsert to overwrite an existing key or\n   update to merge changes into an existing record.",
                        key, stream_name
                    )));
                }
                let pending = PendingInsertGuard {
                    engine,
                    keys: vec![index_key.clone()],
                };
                let rx = engine.append_async(
                    stream_name,
                    key,
                    json_to_datavalue(value.clone()),
                    false,
                )?;
                (rx, pending)
            };
            let result = rx.recv().map_err(|e| {
                LivenError::Internal(format!("LogRingBuffer coordination error: {}", e))
            })?;
            drop(pending);
            Ok(vec![result?])
        }
        Query::InsertBatch { stream_name, batch } => {
            // Validate all key lengths at parse layer
            for (key, _) in batch {
                validate_key_length(key, engine.max_key_bytes)?;
            }

            // Validate and reserve every key under the lock, enqueue one
            // all-or-nothing batch, then wait for the ack outside the lock.
            let (rx, pending) = {
                let _guard = engine.lock_stream_writes(&[], stream_name);
                let mut pending = PendingInsertGuard {
                    engine,
                    keys: Vec::with_capacity(batch.len()),
                };
                for (key, _) in batch {
                    if engine.get(stream_name, key)?.is_some() {
                        return Err(LivenError::Query(format!(
                            "Key '{}' already exists in stream '{}' (batch insertion aborted)",
                            key, stream_name
                        )));
                    }
                    let index_key = engine.index_key_ns(&[], stream_name, key)?;
                    if !engine.mark_insert_pending(&index_key) {
                        return Err(LivenError::Query(format!(
                            "Key '{}' already exists in stream '{}' (batch insertion aborted)",
                            key, stream_name
                        )));
                    }
                    pending.keys.push(index_key);
                }
                let records: Vec<(String, String, DataValue)> = batch
                    .iter()
                    .map(|(key, val)| {
                        (
                            stream_name.clone(),
                            key.clone(),
                            json_to_datavalue(val.clone()),
                        )
                    })
                    .collect();
                let rx = engine.append_batch_async(records)?;
                (rx, pending)
            };
            let result = rx.recv().map_err(|e| {
                LivenError::Internal(format!("LogRingBuffer coordination error: {}", e))
            })?;
            drop(pending);
            result.map_err(Into::into)
        }
        Query::Upsert {
            stream_name,
            key,
            value,
        } => {
            // Validate key length at parse layer
            validate_key_length(key, engine.max_key_bytes)?;

            // One active frame replaces any previous value atomically. Upsert
            // is last-writer-wins, so it does not need the global write lock.
            let record = engine.replace(stream_name, key, json_to_datavalue(value.clone()))?;
            Ok(vec![record])
        }
        Query::UpsertBatch { stream_name, batch } => {
            // Validate all key lengths at parse layer
            for (key, _) in batch {
                validate_key_length(key, engine.max_key_bytes)?;
            }

            let mut inserted = Vec::new();
            for (key, val) in batch {
                let record = engine.replace(stream_name, key, json_to_datavalue(val.clone()))?;
                inserted.push(record);
            }
            Ok(inserted)
        }
        Query::Update {
            stream_name,
            key,
            value,
        } => {
            // Validate key length at parse layer
            validate_key_length(key, engine.max_key_bytes)?;

            if !engine.stream_exists_ns(&[], stream_name) {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }

            // Lock the stream to prevent concurrent operations on the same key.
            let _guard = engine.lock_stream_writes(&[], stream_name);

            let mut affected_rows = 0;
            if let Some(existing) = engine.get(stream_name, key)? {
                let mut existing_val = match &existing.value {
                    DataValue::String(s) => serde_json::from_str::<serde_json::Value>(s)
                        .unwrap_or_else(|_| serde_json::Value::String(s.clone())),
                    other => serde_json::to_value(other).unwrap_or(serde_json::Value::Null),
                };
                if let serde_json::Value::Object(ref mut existing_map) = existing_val {
                    if let serde_json::Value::Object(update_map) = value {
                        for (k, v) in update_map {
                            existing_map.insert(k.clone(), v.clone());
                        }
                    } else {
                        existing_val = value.clone();
                    }
                } else {
                    existing_val = value.clone();
                }
                let _ = engine.replace(stream_name, key, json_to_datavalue(existing_val))?;
                affected_rows = 1;
            }
            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name: stream_name.clone(),
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::Remember { stream_name, value } => {
            let obj = value.as_object().ok_or_else(|| {
                LivenError::Query("remember: value must be an object".to_string())
            })?;
            let text = match obj.get("text") {
                Some(serde_json::Value::String(s)) => s.clone(),
                _ => {
                    return Err(LivenError::Query(
                        "remember: 'text' is required and must be a string".to_string(),
                    ));
                }
            };
            let embedding = match obj.get("embedding") {
                Some(v) => json_number_array_to_f32(v).ok_or_else(|| {
                    LivenError::Query(
                        "remember: 'embedding' is required and must be a numeric array".to_string(),
                    )
                })?,
                None => {
                    return Err(LivenError::Query(
                        "remember: 'embedding' is required and must be a numeric array".to_string(),
                    ));
                }
            };
            let mut memory = crate::memory::NewMemory::new(text, embedding);
            if let Some(meta) = obj.get("metadata") {
                memory = memory.metadata(meta.clone());
            }
            if let Some(ttl) = obj.get("ttl") {
                let ms = ttl.as_u64().ok_or_else(|| {
                    LivenError::Query(
                        "remember: 'ttl' must be a non-negative integer (milliseconds)".to_string(),
                    )
                })?;
                memory = memory.ttl_ms(ms);
            }
            if let Some(id) = obj.get("id") {
                let id = id.as_str().ok_or_else(|| {
                    LivenError::Query("remember: 'id' must be a string".to_string())
                })?;
                memory = memory.id(id);
            }
            let id = crate::memory::remember(engine, &[], stream_name, memory)?;
            Ok(vec![command_record(
                stream_name,
                "remember",
                serde_json::json!({ "id": id }),
            )])
        }
        Query::Forget { stream_name, key } => {
            let forgotten = crate::memory::forget(engine, &[], stream_name, key)?;
            Ok(vec![command_record(
                stream_name,
                "forget",
                serde_json::json!({ "id": key, "forgotten": forgotten }),
            )])
        }
        Query::DeleteKey { stream_name, key } => {
            // Validate key length at parse layer
            validate_key_length(key, engine.max_key_bytes)?;

            if !engine.stream_exists_ns(&[], stream_name) {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }
            let mut affected_rows = 0;

            // Hold the stream write lock to prevent concurrent Insert/Upsert
            // from racing with this delete.
            let _guard = engine.lock_stream_writes(&[], stream_name);

            if engine.contains_key(stream_name, key) {
                let _ = engine.append_tombstone_batch(stream_name, &[key.clone()])?;
                affected_rows = 1;
            }
            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name: stream_name.clone(),
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::Empty { stream_name } => {
            let _guard = engine.lock_stream_writes(&[], stream_name);
            if !engine.stream_exists_ns(&[], stream_name) {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }
            let keys = engine.list_keys(stream_name);
            let affected_rows = keys.len();
            if !keys.is_empty() {
                let _ = engine.append_tombstone_batch(stream_name, &keys)?;
            }
            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name: stream_name.clone(),
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::Drop { stream_name } => {
            let affected_rows = engine.drop_stream(stream_name)?;
            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name: stream_name.clone(),
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::PipelineUpdate {
            pipeline,
            update_value,
        } => {
            let stream_name = if let Some(PipelineStage::From { stream_name }) = pipeline.first() {
                stream_name.clone()
            } else {
                return Err(LivenError::Query(
                    "Pipeline query must start with a from() stage".to_string(),
                ));
            };
            if !engine.stream_exists_ns(&[], &stream_name) {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }
            // Lock the stream to prevent concurrent inserts from racing between
            // the historical scan and the append of updated records.
            let _guard = engine.lock_stream_writes(&[], &stream_name);
            let mut records = engine.scan_live_stream(&stream_name, usize::MAX)?;
            try_apply_pipeline_stages_to_vec(&mut records, engine, pipeline)?;
            let affected_rows = records.len();
            for r in &records {
                let mut val = match &r.value {
                    DataValue::String(s) => serde_json::from_str::<serde_json::Value>(s)
                        .unwrap_or_else(|_| serde_json::Value::String(s.clone())),
                    other => serde_json::to_value(other).unwrap_or(serde_json::Value::Null),
                };
                if let serde_json::Value::Object(ref mut map) = val {
                    if let serde_json::Value::Object(up_map) = update_value {
                        for (k, v) in up_map {
                            map.insert(k.clone(), v.clone());
                        }
                    } else {
                        val = update_value.clone();
                    }
                } else {
                    val = update_value.clone();
                }
                let _ = engine.replace(&r.stream_name, r.key.as_str(), json_to_datavalue(val))?;
            }
            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name,
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::PipelineDelete { pipeline } => {
            let stream_name = if let Some(PipelineStage::From { stream_name }) = pipeline.first() {
                stream_name.clone()
            } else {
                return Err(LivenError::Query(
                    "Pipeline query must start with a from() stage".to_string(),
                ));
            };
            if !engine.stream_exists_ns(&[], &stream_name) {
                return Err(LivenError::Query(format!(
                    "Stream '{}' does not exist",
                    stream_name
                )));
            }

            let mut affected_rows = 0;

            // Check if there is an index-assisted unique key constraint
            if let Some(key) = extract_unique_key_from_pipeline(pipeline) {
                if let Some(record) = engine.get(&stream_name, key)? {
                    let mut single_rec_vec = vec![record];
                    try_apply_pipeline_stages_to_vec(&mut single_rec_vec, engine, pipeline)?;
                    if !single_rec_vec.is_empty() {
                        let keys = [key.to_string()];
                        let _ = engine.append_tombstone_batch(&stream_name, &keys)?;
                        affected_rows = 1;
                    }
                }
            } else {
                // Lock the stream to prevent concurrent inserts from racing between
                // the historical scan and the tombstone batch.
                let _guard = engine.lock_stream_writes(&[], &stream_name);
                let mut records = engine.scan_live_stream(&stream_name, usize::MAX)?;
                try_apply_pipeline_stages_to_vec(&mut records, engine, pipeline)?;

                let mut unique_keys = std::collections::HashSet::new();
                let mut target_keys = Vec::new();
                for r in &records {
                    let k_str = r.key.to_string();
                    if unique_keys.insert(k_str.clone()) {
                        target_keys.push(k_str);
                    }
                }

                if !target_keys.is_empty() {
                    let _ = engine.append_tombstone_batch(&stream_name, &target_keys)?;
                }
                affected_rows = target_keys.len();
            }

            let timestamp = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            Ok(vec![Record {
                sequence_id: 1,
                timestamp,
                type_tag: 5,
                flags: 1,
                namespace: Vec::new(),
                stream_name,
                key: crate::storage::key::StreamKey::from_str_truncated("status"),
                value: DataValue::String(format!(
                    r#"{{"status": "success", "affected_rows": {}}}"#,
                    affected_rows
                )),
            }])
        }
        Query::ListStreams => {
            let streams = engine.list_streams();
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let records = streams
                .into_iter()
                .map(|stream| Record {
                    sequence_id: 0,
                    timestamp,
                    type_tag: 5,
                    flags: 0,
                    namespace: Vec::new(),
                    stream_name: "streams".to_string(),
                    key: crate::storage::key::StreamKey::from_str_truncated(&stream),
                    value: DataValue::String(stream),
                })
                .collect();
            Ok(records)
        }
        Query::Status => {
            let active_connections =
                engine.max_connections - engine.conn_semaphore.available_permits();
            let broadcast_subscribers = engine.broadcast_subscriber_count();

            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;

            let index = engine.index_usage();
            let (ram_usage, disk_bytes, segment_count, total_streams) =
                engine.metrics().unwrap_or_default();
            let integrity_label = engine.integrity_status().label().to_string();
            let integrity_head_seq = engine.integrity_head().map(|(seq, _)| seq);
            let flush = engine.flush_metrics();
            let sequence_id = engine.next_sequence_id();
            let writes = sequence_id.saturating_sub(1);
            let mut value = serde_json::json!({
                "max_connections": engine.max_connections,
                "broadcast_capacity": engine.broadcast_capacity,
                "active_connections": active_connections,
                "broadcast_subscribers": broadcast_subscribers,
                "index_ram_bytes": index.used_bytes,
                "index_ram_limit_bytes": index.limit_bytes,
                "index_high_water_bytes": index.high_water_bytes,
                "index_high_water_reached": index.high_water_reached,
                "disk_bytes": disk_bytes,
                "segment_count": segment_count,
                "sequence_id": sequence_id,
                "last_sequence": writes,
                "writes": writes,
                "reads": engine.frames_read.load(Ordering::Relaxed),
                "live_keys": engine.live_key_count(),
                "total_streams": total_streams,
                "ram_usage_bytes": ram_usage,
                "sync_mode": engine.sync_mode(),
                "flusher_alive": engine.is_flusher_alive(),
                "integrity_scrub": engine.integrity_scrub_enabled(),
                "integrity_status": integrity_label,
                "integrity_head_seq": integrity_head_seq,
                "compaction_due": engine.should_compact(),
                "compaction_in_progress": engine.compaction_in_progress(),
                "compaction_threshold_segments": engine.compaction_threshold_segments,
                "compaction_threshold_bytes": engine.compaction_threshold_bytes,
                "active_segment_id": engine.active_segment_id(),
                "flush_entries": flush.entries,
                "flush_batches": flush.batches,
                "flush_fsyncs": flush.fsyncs,
            });
            // Detailed engine configuration, integrity and maintenance state is
            // administrative metadata. Non-admin server clients receive the
            // same aggregate counters as the dashboard metrics feed.
            if let Some(policy) = visibility
                && !policy.is_admin()
                && let Some(object) = value.as_object_mut()
            {
                object.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "active_connections"
                            | "sequence_id"
                            | "last_sequence"
                            | "writes"
                            | "reads"
                            | "live_keys"
                            | "total_streams"
                            | "ram_usage_bytes"
                            | "disk_bytes"
                            | "segment_count"
                    )
                });
            }
            let value_str = value.to_string();

            Ok(vec![Record {
                sequence_id: 0,
                timestamp,
                type_tag: 5,
                flags: 0,
                namespace: Vec::new(),
                stream_name: "status".to_string(),
                key: crate::storage::key::StreamKey::from_str_truncated("metrics"),
                value: DataValue::String(value_str),
            }])
        }
        Query::Backup { name } => {
            let report = run_blocking(|| engine.backup_named(name))?;
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let value = serde_json::json!({
                "backup_id": report.backup_id,
                "target": report.target.display().to_string(),
                "cut_seq": report.cut_seq,
                "sealed_segments": report.sealed_segments,
                "active_prefix_bytes": report.active_prefix_bytes,
                "bytes_copied": report.bytes_copied,
                "manifest": report.manifest_path.display().to_string(),
                "signed": report.signed,
            });
            Ok(vec![Record {
                sequence_id: 0,
                timestamp,
                type_tag: 5,
                flags: 0,
                namespace: Vec::new(),
                stream_name: "backup".to_string(),
                key: crate::storage::key::StreamKey::from_str_truncated(name),
                value: DataValue::String(value.to_string()),
            }])
        }
        Query::ShredTenant { tenant } => {
            run_blocking(|| engine.shred_tenant(tenant))?;
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let value = serde_json::json!({ "tenant": tenant, "shredded": true });
            Ok(vec![Record {
                sequence_id: 0,
                timestamp,
                type_tag: 5,
                flags: 0,
                namespace: Vec::new(),
                stream_name: "shred_tenant".to_string(),
                key: crate::storage::key::StreamKey::from_str_truncated(tenant),
                value: DataValue::String(value.to_string()),
            }])
        }
        Query::RotateTenantKey { tenant } => {
            let index = run_blocking(|| engine.rotate_tenant_key(tenant))?;
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let value = serde_json::json!({ "tenant": tenant, "key_index": index });
            Ok(vec![Record {
                sequence_id: 0,
                timestamp,
                type_tag: 5,
                flags: 0,
                namespace: Vec::new(),
                stream_name: "rotate_tenant_key".to_string(),
                key: crate::storage::key::StreamKey::from_str_truncated(tenant),
                value: DataValue::String(value.to_string()),
            }])
        }
        Query::Explain { inner_query } => Ok(execute_explain(engine, inner_query)),
        Query::Listen {
            pipeline,
            after_sequence,
        } => match after_sequence {
            Some(after) => {
                replay_durable_pipeline_records(engine, pipeline, visibility, &[], *after, cancel)
            }
            None => replay_live_pipeline(engine, pipeline, visibility, &[], cancel),
        },
    }
}

/// Executes a pipeline query on static historical database records.
pub fn execute_query_historical(engine: &StorageEngine, stages: &[PipelineStage]) -> Vec<Record> {
    try_execute_query_historical_visible(engine, stages, |_| true, None).unwrap_or_default()
}

fn live_record_visible(record: &Record, access: Option<&AccessPolicy>) -> bool {
    record.namespace.is_empty()
        && access.is_none_or(|a| a.allows_stream(&record.stream_name, CAP_READ))
}

fn record_allowed(record: &Record, access: Option<&AccessPolicy>, allowed_tags: &[u32]) -> bool {
    live_record_visible(record, access)
        && (allowed_tags.is_empty() || allowed_tags.contains(&(record.type_tag as u32)))
}

fn validate_live_subscription(
    engine: &StorageEngine,
    stages: &[PipelineStage],
    access: Option<&AccessPolicy>,
    snapshot: bool,
) -> crate::error::Result<()> {
    validate_live_pipeline(stages)?;
    if let Some(access) = access {
        authorize_pipeline(stages, CAP_READ, access)?;
    }
    if snapshot
        && let Some(PipelineStage::From { stream_name }) = stages.first()
        && !engine.stream_exists_ns(&[], stream_name)
    {
        return Err(LivenError::Query(format!(
            "Stream '{}' does not exist",
            stream_name
        )));
    }
    Ok(())
}

fn scan_live_snapshot(
    engine: &StorageEngine,
    stages: &[PipelineStage],
    access: Option<&AccessPolicy>,
    allowed_tags: &[u32],
    through_sequence: u64,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    if cancel_requested(cancel) {
        return Ok(Vec::new());
    }
    let mut records = match stages.first() {
        Some(PipelineStage::From { stream_name }) => {
            engine.scan_live_stream_with_cancel(stream_name, usize::MAX, cancel)?
        }
        _ => {
            let limit = engine.max_scan_results();
            let mut records = Vec::new();
            for stream in engine.list_streams() {
                if cancel_requested(cancel) {
                    return Ok(Vec::new());
                }
                if access.is_some_and(|policy| !policy.allows_stream(&stream, CAP_READ)) {
                    continue;
                }
                let remaining = limit - records.len();
                let mut rows = engine.scan_live_stream_with_cancel(&stream, remaining, cancel)?;
                if rows.len() == remaining {
                    return Err(LivenError::Query(format!(
                        "Scan result limit reached ({limit} records) for subscription snapshot"
                    )));
                }
                records.append(&mut rows);
            }
            records.sort_unstable_by_key(|record| record.sequence_id);
            records
        }
    };
    // Anything newer belongs to the receiver, even if the scan already saw it.
    // Otherwise a newer snapshot row could hide an unseen update or tombstone.
    records
        .retain(|r| r.sequence_id <= through_sequence && record_allowed(r, access, allowed_tags));
    try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
    if cancel_requested(cancel) {
        return Ok(Vec::new());
    }
    Ok(records)
}

pub(crate) fn replay_live_pipeline(
    engine: &StorageEngine,
    stages: &[PipelineStage],
    access: Option<&AccessPolicy>,
    allowed_tags: &[u32],
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    validate_live_subscription(engine, stages, access, true)?;
    scan_live_snapshot(engine, stages, access, allowed_tags, u64::MAX, cancel)
}

fn replay_durable_pipeline_records(
    engine: &StorageEngine,
    stages: &[PipelineStage],
    access: Option<&AccessPolicy>,
    allowed_tags: &[u32],
    after_sequence: u64,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    validate_live_subscription(engine, stages, access, false)?;
    let spec = SubscriptionSpec::pipeline(stages.to_vec(), access.cloned(), allowed_tags.to_vec());
    collect_durable_subscription_records(
        engine,
        &spec,
        after_sequence,
        engine.last_sequence_id(),
        cancel,
    )
}

fn collect_durable_subscription_records(
    engine: &StorageEngine,
    spec: &SubscriptionSpec,
    after_sequence: u64,
    target: u64,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    if cancel_requested(cancel) {
        return Err(LivenError::Subscription("subscription cancelled".into()));
    }
    if after_sequence > target {
        return Err(LivenError::Subscription(format!(
            "subscription resume sequence {after_sequence} is ahead of current sequence {target}"
        )));
    }
    let limit = engine.max_scan_results();
    let mut records = Vec::new();
    engine.replay_durable_after(
        after_sequence,
        target,
        spec.prefilter_stream(),
        cancel,
        |record| {
            let mut out = spec.process_record(engine, record)?;
            if out.len() > limit - records.len() {
                return Err(LivenError::Subscription(format!(
                    "subscription replay after sequence {after_sequence} exceeds max_scan_results ({limit} records); no replay was delivered"
                )));
            }
            records.append(&mut out);
            Ok(())
        },
    )?;
    if cancel_requested(cancel) {
        return Err(LivenError::Subscription("subscription cancelled".into()));
    }
    Ok(records)
}

#[derive(Clone)]
enum SubscriptionFilter {
    Pipeline(Vec<PipelineStage>),
    #[cfg(feature = "server")]
    Tail {
        stream_name: String,
    },
}

struct SubscriptionSpec {
    filter: SubscriptionFilter,
    visibility: Option<AccessPolicy>,
    allowed_tags: Vec<u32>,
}

impl SubscriptionSpec {
    fn pipeline(
        stages: Vec<PipelineStage>,
        visibility: Option<AccessPolicy>,
        allowed_tags: Vec<u32>,
    ) -> Self {
        Self {
            filter: SubscriptionFilter::Pipeline(stages),
            visibility,
            allowed_tags,
        }
    }

    #[cfg(feature = "server")]
    fn tail(stream_name: String, visibility: Option<AccessPolicy>, allowed_tags: Vec<u32>) -> Self {
        Self {
            filter: SubscriptionFilter::Tail { stream_name },
            visibility,
            allowed_tags,
        }
    }

    fn prefilter_stream(&self) -> Option<&str> {
        match &self.filter {
            SubscriptionFilter::Pipeline(stages) => match stages.first() {
                Some(PipelineStage::From { stream_name }) => Some(stream_name.as_str()),
                _ => None,
            },
            #[cfg(feature = "server")]
            SubscriptionFilter::Tail { stream_name } if stream_name != "*" => {
                Some(stream_name.as_str())
            }
            #[cfg(feature = "server")]
            SubscriptionFilter::Tail { .. } => None,
        }
    }

    fn process_record(
        &self,
        engine: &StorageEngine,
        record: Record,
    ) -> crate::error::Result<Vec<Record>> {
        if !record_allowed(&record, self.visibility.as_ref(), &self.allowed_tags) {
            return Ok(Vec::new());
        }
        match &self.filter {
            #[cfg(feature = "server")]
            SubscriptionFilter::Tail { stream_name } => {
                if stream_name == "*" || record.stream_name == *stream_name {
                    Ok(vec![record])
                } else {
                    Ok(Vec::new())
                }
            }
            SubscriptionFilter::Pipeline(stages) => {
                let mut records = vec![record];
                try_apply_pipeline_stages_to_vec(&mut records, engine, stages)?;
                Ok(records)
            }
        }
    }
}

pub(crate) struct PreparedSubscription {
    historical: Vec<Record>,
    live: LiveSubscription,
}

impl PreparedSubscription {
    #[cfg(feature = "server")]
    pub(crate) fn into_parts(self) -> (Vec<Record>, LiveSubscription) {
        (self.historical, self.live)
    }

    pub(crate) fn into_stream(self) -> impl Stream<Item = crate::error::Result<Record>> {
        build_prepared_stream(self.historical, self.live)
    }
}

pub(crate) struct LiveSubscription {
    engine: Arc<StorageEngine>,
    spec: SubscriptionSpec,
    rx: Option<tokio::sync::broadcast::Receiver<Record>>,
    pending: VecDeque<Record>,
    cursor: u64,
    finished: bool,
}

impl LiveSubscription {
    fn from_resume(
        engine: Arc<StorageEngine>,
        spec: SubscriptionSpec,
        rx: tokio::sync::broadcast::Receiver<Record>,
        cursor: u64,
    ) -> Self {
        Self {
            engine,
            spec,
            rx: Some(rx),
            pending: VecDeque::new(),
            cursor,
            finished: false,
        }
    }

    fn finish_with(&mut self) {
        self.finished = true;
        self.rx = None;
        self.pending.clear();
    }

    fn accept_live_record(&mut self, record: Record) -> crate::error::Result<()> {
        let seq = record.sequence_id;
        if seq <= self.cursor {
            return Ok(());
        }
        let outputs = self.spec.process_record(&self.engine, record)?;
        self.cursor = self.cursor.max(seq);
        self.pending.extend(outputs);
        Ok(())
    }

    fn lagged_error(&self, missed: u64) -> LivenError {
        LivenError::Subscription(format!(
            "subscriber lagged by {missed} event(s); missed events after sequence {}; resume with after({}) (records after that sequence may be replayed again; delivery is not exactly-once)",
            self.cursor, self.cursor
        ))
    }

    pub(crate) async fn next(&mut self) -> Option<crate::error::Result<Record>> {
        loop {
            if self.finished {
                return None;
            }
            if let Some(record) = self.pending.pop_front() {
                return Some(Ok(record));
            }

            let Some(rx) = self.rx.as_mut() else {
                self.finish_with();
                return None;
            };
            match rx.recv().await {
                Ok(record) => {
                    if let Err(error) = self.accept_live_record(record) {
                        self.finish_with();
                        return Some(Err(error));
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => {
                    let error = self.lagged_error(missed);
                    self.finish_with();
                    return Some(Err(error));
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    self.finish_with();
                    return None;
                }
            }
        }
    }
}

fn build_prepared_stream(
    historical: Vec<Record>,
    live: LiveSubscription,
) -> impl Stream<Item = crate::error::Result<Record>> {
    let state = Some((historical.into_iter(), live));
    stream::unfold(state, |state| async move {
        let (mut historical, mut live) = state?;
        if let Some(record) = historical.next() {
            return Some((Ok(record), Some((historical, live))));
        }
        let item = live.next().await?;
        Some((item, Some((historical, live))))
    })
}

pub(crate) fn prepare_pipeline_subscription(
    engine: Arc<StorageEngine>,
    stages: Vec<PipelineStage>,
    visibility: Option<AccessPolicy>,
    allowed_tags: Vec<u32>,
    after_sequence: Option<u64>,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<PreparedSubscription> {
    validate_live_subscription(
        &engine,
        &stages,
        visibility.as_ref(),
        after_sequence.is_none(),
    )?;
    if cancel_requested(cancel) {
        return Err(LivenError::Subscription("subscription cancelled".into()));
    }
    let rx = engine.subscribe();
    let start_seq = engine.last_sequence_id();
    let spec = SubscriptionSpec::pipeline(stages.clone(), visibility, allowed_tags);
    let historical = match after_sequence {
        Some(after) => {
            collect_durable_subscription_records(&engine, &spec, after, start_seq, cancel)?
        }
        None => scan_live_snapshot(
            &engine,
            &stages,
            spec.visibility.as_ref(),
            &spec.allowed_tags,
            start_seq,
            cancel,
        )?,
    };
    if cancel_requested(cancel) {
        return Err(LivenError::Subscription("subscription cancelled".into()));
    }
    let live = LiveSubscription::from_resume(engine, spec, rx, start_seq);
    Ok(PreparedSubscription { historical, live })
}

#[cfg(feature = "server")]
pub(crate) fn prepare_tail_subscription(
    engine: Arc<StorageEngine>,
    stream_name: String,
    after_sequence: Option<u64>,
    visibility: Option<AccessPolicy>,
    allowed_tags: Vec<u32>,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<PreparedSubscription> {
    if cancel_requested(cancel) {
        return Err(LivenError::Subscription("subscription cancelled".into()));
    }
    let spec = SubscriptionSpec::tail(stream_name, visibility, allowed_tags);
    let rx = engine.subscribe();
    let start_seq = engine.last_sequence_id();
    let historical = match after_sequence {
        Some(after) => {
            collect_durable_subscription_records(&engine, &spec, after, start_seq, cancel)?
        }
        None => Vec::new(),
    };
    let live = LiveSubscription::from_resume(engine, spec, rx, start_seq);
    Ok(PreparedSubscription { historical, live })
}

fn try_execute_query_historical_visible(
    engine: &StorageEngine,
    stages: &[PipelineStage],
    visible: impl Fn(&Record) -> bool,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<Vec<Record>> {
    let history = has_history_stage(stages);
    let mut records = match stages.first() {
        Some(PipelineStage::From { stream_name }) if history => {
            engine.scan_history_stream_with_cancel(stream_name, usize::MAX, cancel)?
        }
        Some(PipelineStage::From { stream_name }) => {
            engine.scan_live_stream_with_cancel(stream_name, usize::MAX, cancel)?
        }
        _ if history => engine.scan_history_all_with_cancel(usize::MAX, cancel)?,
        _ => engine.scan_historical_with_cancel(None, usize::MAX, cancel)?,
    };
    records.retain(visible);
    if cancel_requested(cancel) {
        return Ok(Vec::new());
    }
    try_apply_pipeline_stages_to_vec_inner(&mut records, engine, stages, cancel)?;
    if cancel_requested(cancel) {
        return Ok(Vec::new());
    }
    Ok(records)
}

/// Helper to apply stages sequentially on a Vector.
/// Backwards-compatible wrapper that ignores stage errors.
///
/// Prefer [`try_apply_pipeline_stages_to_vec`] on query paths so that malformed
/// vector input surfaces as an error instead of silently producing zero results.
pub fn apply_pipeline_stages_to_vec(
    records: &mut Vec<Record>,
    engine: &StorageEngine,
    stages: &[PipelineStage],
) {
    let _ = try_apply_pipeline_stages_to_vec(records, engine, stages);
}

/// Apply pipeline stages to a record buffer, returning an error for invalid input.
///
/// Only the vector stages (`vector_filter`, `vector_search`) can currently fail;
/// every other stage is infallible.
pub fn try_apply_pipeline_stages_to_vec(
    records: &mut Vec<Record>,
    engine: &StorageEngine,
    stages: &[PipelineStage],
) -> crate::error::Result<()> {
    try_apply_pipeline_stages_to_vec_inner(records, engine, stages, None)
}

fn try_apply_pipeline_stages_to_vec_inner(
    records: &mut Vec<Record>,
    engine: &StorageEngine,
    stages: &[PipelineStage],
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<()> {
    try_apply_pipeline_stages_iter(records, engine, stages.iter(), cancel)
}

fn try_apply_pipeline_stages_iter<'a, I>(
    records: &mut Vec<Record>,
    engine: &StorageEngine,
    stages: I,
    cancel: Option<&AtomicBool>,
) -> crate::error::Result<()>
where
    I: IntoIterator<Item = &'a PipelineStage>,
{
    for stage in stages {
        if cancel_requested(cancel) {
            records.clear();
            return Ok(());
        }
        match stage {
            PipelineStage::From { stream_name } => {
                records.retain(|r| r.stream_name == *stream_name);
            }
            PipelineStage::History => {
                // The history view is realized at scan time (see `execute_query`):
                // by the time stages run, the buffer already contains every version
                // (tombstones included). Nothing to do here.
            }
            PipelineStage::Delete => {
                // With Fix 1, scan_historical no longer returns tombstone frames, so this stage
                // primarily serves as a terminal parser target for PipelineDelete execution.
                // The executor handles deletion separately via append_tombstone_batch.
                records.retain(|r| r.flags & 0x02 != 0 && r.flags & 0x04 == 0);
            }
            PipelineStage::Trash => {
                records.retain(|r| r.flags & 0x04 != 0 || r.key.as_str() == "*");
            }
            PipelineStage::Filter { expr } => {
                if cancel.is_some() {
                    let mut kept = Vec::with_capacity(records.len());
                    for r in records.drain(..) {
                        if cancel_requested(cancel) {
                            return Ok(());
                        }
                        if evaluate_filter_expr(&r, expr) {
                            kept.push(r);
                        }
                    }
                    *records = kept;
                } else {
                    records.retain(|r| evaluate_filter_expr(r, expr));
                }
            }
            PipelineStage::VectorFilter {
                field,
                query_vector,
                threshold,
            } => {
                // Strict: a present-but-invalid vector field is an error, never a
                // silent zero. Records that do not have the field are not candidates.
                // Scoring is parallel; `into_par_iter().collect()` preserves order.
                let scored: Vec<Result<Option<Record>, LivenError>> =
                    map_with_scan_pool(engine, std::mem::take(records), |r| {
                        let Some(val) = evaluate_record_field(&r, field) else {
                            return Ok(None);
                        };
                        let record_vec = to_vector_strict(&val).map_err(|e| {
                            crate::error::LivenError::Query(format!(
                                "vector_filter on field '{field}': {e}"
                            ))
                        })?;
                        if record_vec.len() != query_vector.len() {
                            return Err(crate::error::LivenError::Query(format!(
                                "vector_filter on field '{field}': dimension mismatch \
(record has {} int8 value(s), query has {})",
                                record_vec.len(),
                                query_vector.len()
                            )));
                        }
                        let keep = cosine_similarity(&record_vec, query_vector)
                            .is_some_and(|sim| sim >= threshold.into_inner());
                        Ok(keep.then_some(r))
                    });
                *records = scored
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten()
                    .collect();
            }
            PipelineStage::VectorSearch {
                field,
                query_vector,
                top_k,
            } => {
                if *top_k == 0 {
                    return Err(crate::error::LivenError::Query(
                        "vector_search: k must be >= 1".to_string(),
                    ));
                }
                use std::cmp::Reverse;
                use std::collections::BinaryHeap;

                // Score every candidate in parallel, then keep the best `top_k`
                // in a bounded heap — memory O(k), not O(matches).
                let candidates: Vec<Result<Option<ScoredCandidate>, LivenError>> =
                    map_with_scan_pool(engine, std::mem::take(records), |r| {
                        let Some(val) = evaluate_record_field(&r, field) else {
                            return Ok(None);
                        };
                        let record_vec = to_vector_strict(&val).map_err(|e| {
                            crate::error::LivenError::Query(format!(
                                "vector_search on field '{field}': {e}"
                            ))
                        })?;
                        if record_vec.len() != query_vector.len() {
                            return Err(crate::error::LivenError::Query(format!(
                                "vector_search on field '{field}': dimension mismatch \
(record has {} int8 value(s), query has {})",
                                record_vec.len(),
                                query_vector.len()
                            )));
                        }
                        let score = cosine_similarity(&record_vec, query_vector).unwrap_or(0.0);
                        Ok(Some(ScoredCandidate {
                            score,
                            sequence_id: r.sequence_id,
                            record: r,
                        }))
                    });
                // `top_k` comes from the query: never size the heap from it
                // directly (a huge k would abort on allocation).
                let mut heap: BinaryHeap<Reverse<ScoredCandidate>> =
                    BinaryHeap::with_capacity(candidates.len().min(*top_k).saturating_add(1));
                for candidate in candidates.into_iter().collect::<Result<Vec<_>, _>>()? {
                    let Some(candidate) = candidate else {
                        continue;
                    };
                    heap.push(Reverse(candidate));
                    if heap.len() > *top_k {
                        // Drop the current worst candidate.
                        heap.pop();
                    }
                }

                let mut items: Vec<ScoredCandidate> =
                    heap.into_iter().map(|Reverse(c)| c).collect();
                // Best-first: score descending, ties broken by sequence_id ascending.
                items.sort_by(|a, b| {
                    ordered_float::OrderedFloat(b.score)
                        .cmp(&ordered_float::OrderedFloat(a.score))
                        .then_with(|| a.sequence_id.cmp(&b.sequence_id))
                });
                *records = items
                    .into_iter()
                    .map(|c| attach_score(c.record, c.score))
                    .collect();
            }
            PipelineStage::Recall { .. } | PipelineStage::RecallFiltered { .. } => {
                return Err(LivenError::Query(
                    "recall must come directly after from(...)".to_string(),
                ));
            }
            PipelineStage::Get { key } => {
                records.retain(|r| r.key.as_str() == *key);
            }
            PipelineStage::Count => {
                let count = records.len() as u64;
                let stream_name = records
                    .first()
                    .map(|r| r.stream_name.clone())
                    .unwrap_or_else(|| "stream".to_string());
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                *records = vec![Record {
                    sequence_id: 1,
                    timestamp,
                    type_tag: 3, // UInt
                    flags: 0x01,
                    namespace: Vec::new(),
                    stream_name,
                    key: crate::storage::key::StreamKey::from_str_truncated("count"),
                    value: DataValue::UInt(count),
                }];
            }
            PipelineStage::Sort { field, descending } => {
                records.sort_by(|a, b| {
                    let val_a = evaluate_record_field(a, field).unwrap_or(DataValue::Null);
                    let val_b = evaluate_record_field(b, field).unwrap_or(DataValue::Null);
                    let cmp = if let (Some(na), Some(nb)) = (to_f64(&val_a), to_f64(&val_b)) {
                        ordered_float::OrderedFloat(na).cmp(&ordered_float::OrderedFloat(nb))
                    } else {
                        val_a.cmp(&val_b)
                    };
                    if *descending { cmp.reverse() } else { cmp }
                });
            }
            PipelineStage::Page {
                page_number,
                page_size,
            } => {
                if *page_number > 0 && *page_size > 0 {
                    let start = (*page_number - 1).saturating_mul(*page_size);
                    if start < records.len() {
                        let end = start.saturating_add(*page_size).min(records.len());
                        *records = records[start..end].to_vec();
                    } else {
                        records.clear();
                    }
                }
            }
            PipelineStage::PageCursor { cursor, page_size } => {
                records.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
                records.retain(|r| r.key.as_str() > cursor.as_str());
                records.truncate(*page_size);
            }
            PipelineStage::Group {
                field,
                aggregations,
            } => {
                if records.is_empty() {
                    continue;
                }
                let stream_name = records[0].stream_name.clone();
                let mut groups: BTreeMap<String, Vec<Record>> = BTreeMap::new();
                for r in records.iter() {
                    let group_key_val = evaluate_record_field(r, field).unwrap_or(DataValue::Null);
                    let group_key = match group_key_val {
                        DataValue::String(s) => s,
                        other => other.to_string(),
                    };
                    groups.entry(group_key).or_default().push(r.clone());
                }

                let mut grouped_records = Vec::new();
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;

                for (group_key, group_records) in groups {
                    let mut obj = serde_json::Map::new();
                    obj.insert(field.clone(), serde_json::Value::String(group_key.clone()));

                    for agg in aggregations {
                        if agg == "count()" {
                            obj.insert(
                                "count".to_string(),
                                serde_json::Value::Number((group_records.len() as u64).into()),
                            );
                        } else if agg.starts_with("sum(") && agg.ends_with(')') {
                            let arg = &agg[4..agg.len() - 1];
                            let mut sum_val = 0.0;
                            for r in &group_records {
                                if let Some(v) = evaluate_record_field(r, arg)
                                    && let Some(n) = to_f64(&v)
                                {
                                    sum_val += n;
                                }
                            }
                            obj.insert(
                                format!("sum_{}", arg),
                                serde_json::Number::from_f64(sum_val)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null),
                            );
                        } else if agg.starts_with("avg(") && agg.ends_with(')') {
                            let arg = &agg[4..agg.len() - 1];
                            let mut sum_val = 0.0;
                            let mut count = 0;
                            for r in &group_records {
                                if let Some(v) = evaluate_record_field(r, arg)
                                    && let Some(n) = to_f64(&v)
                                {
                                    sum_val += n;
                                    count += 1;
                                }
                            }
                            let avg = if count > 0 {
                                sum_val / count as f64
                            } else {
                                0.0
                            };
                            obj.insert(
                                format!("avg_{}", arg),
                                serde_json::Number::from_f64(avg)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null),
                            );
                        } else if agg.starts_with("min(") && agg.ends_with(')') {
                            let arg = &agg[4..agg.len() - 1];
                            let mut min_val = f64::MAX;
                            let mut found = false;
                            for r in &group_records {
                                if let Some(v) = evaluate_record_field(r, arg)
                                    && let Some(n) = to_f64(&v)
                                    && n < min_val
                                {
                                    min_val = n;
                                    found = true;
                                }
                            }
                            let val = if found {
                                serde_json::Number::from_f64(min_val)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null)
                            } else {
                                serde_json::Value::Null
                            };
                            obj.insert(format!("min_{}", arg), val);
                        } else if agg.starts_with("max(") && agg.ends_with(')') {
                            let arg = &agg[4..agg.len() - 1];
                            let mut max_val = f64::MIN;
                            let mut found = false;
                            for r in &group_records {
                                if let Some(v) = evaluate_record_field(r, arg)
                                    && let Some(n) = to_f64(&v)
                                    && n > max_val
                                {
                                    max_val = n;
                                    found = true;
                                }
                            }
                            let val = if found {
                                serde_json::Number::from_f64(max_val)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null)
                            } else {
                                serde_json::Value::Null
                            };
                            obj.insert(format!("max_{}", arg), val);
                        }
                    }

                    grouped_records.push(Record {
                        sequence_id: grouped_records.len() as u64 + 1,
                        timestamp,
                        type_tag: 5, // String
                        flags: 0x01,
                        namespace: Vec::new(),
                        stream_name: stream_name.clone(),
                        key: crate::storage::key::StreamKey::from_str_truncated(&group_key),
                        value: DataValue::String(serde_json::Value::Object(obj).to_string()),
                    });
                }

                *records = grouped_records;
            }
            PipelineStage::Map { projections } => {
                for r in records.iter_mut() {
                    project_record(r, projections);
                }
            }
            PipelineStage::Limit { count } => {
                records.truncate(*count);
            }
            PipelineStage::Enrich {
                source_stream,
                join_key,
            } => {
                for r in records.iter_mut() {
                    enrich_record(r, engine, source_stream, join_key);
                }
            }
            PipelineStage::Window {
                duration_ms,
                strategy,
            } => {
                if records.is_empty() {
                    continue;
                }

                // Group by window start boundary
                let mut windows: BTreeMap<i64, Vec<Record>> = BTreeMap::new();
                // A zero-length window would divide by zero. The parser rejects
                // it, but the typed builder can still construct one.
                if *duration_ms == 0 {
                    return Err(LivenError::Query(
                        "window: duration must be at least 1 ms".to_string(),
                    ));
                }
                let width = ms_to_i64(*duration_ms);
                for r in records.iter() {
                    let win_start = r.timestamp.div_euclid(width).saturating_mul(width);
                    windows.entry(win_start).or_default().push(r.clone());
                }

                let mut aggregated_records = Vec::new();
                for (win_start, group) in windows {
                    let stream_name = group[0].stream_name.clone();

                    let val = match strategy {
                        AggregateStrategy::Count => DataValue::UInt(group.len() as u64),
                        AggregateStrategy::Sum => {
                            let mut sum_f = 0.0;
                            let mut is_float = false;
                            for r in &group {
                                let num_val = to_f64(&r.value).or_else(|| {
                                    // Try to extract any field inside JSON if record value itself is not a numeric scalar
                                    if let DataValue::String(s) = &r.value
                                        && let Ok(json) =
                                            serde_json::from_str::<serde_json::Value>(s)
                                        && let Some(obj) = json.as_object()
                                    {
                                        // Find first numeric field
                                        for (_, v) in obj {
                                            if let Some(f) = v.as_f64() {
                                                return Some(f);
                                            }
                                        }
                                    }
                                    None
                                });

                                if let Some(n) = num_val {
                                    sum_f += n;
                                    is_float = true;
                                }
                            }
                            if is_float {
                                DataValue::Float(ordered_float::OrderedFloat(sum_f))
                            } else {
                                DataValue::Int(0)
                            }
                        }
                        AggregateStrategy::Average => {
                            let mut sum_f = 0.0;
                            let mut count = 0;
                            for r in &group {
                                let num_val = to_f64(&r.value).or_else(|| {
                                    if let DataValue::String(s) = &r.value
                                        && let Ok(json) =
                                            serde_json::from_str::<serde_json::Value>(s)
                                        && let Some(obj) = json.as_object()
                                    {
                                        for (_, v) in obj {
                                            if let Some(f) = v.as_f64() {
                                                return Some(f);
                                            }
                                        }
                                    }
                                    None
                                });

                                if let Some(n) = num_val {
                                    sum_f += n;
                                    count += 1;
                                }
                            }
                            if count > 0 {
                                DataValue::Float(ordered_float::OrderedFloat(sum_f / count as f64))
                            } else {
                                DataValue::Float(ordered_float::OrderedFloat(0.0))
                            }
                        }
                    };

                    aggregated_records.push(Record {
                        sequence_id: win_start as u64, // Synthesize sequential index
                        timestamp: win_start,
                        type_tag: val.type_tag(),
                        flags: 0x01,
                        namespace: Vec::new(),
                        stream_name,
                        key: crate::storage::key::StreamKey::from_str_truncated(&format!(
                            "window_{}",
                            win_start
                        )),
                        value: val,
                    });
                }

                *records = aggregated_records;
            }
            PipelineStage::Correlate {
                source_stream,
                join_key,
                within_ms,
            } => {
                // Pre-fetch all records from source_stream into a HashMap keyed by the join field value.
                // This replaces the O(N × M) double scan with O(N + M) construction + O(K) lookups.
                let all_source: Vec<Record> = engine
                    .scan_live_stream(source_stream, usize::MAX)
                    .unwrap_or_default();

                // Build a multi-map: join_key_value → Vec<(timestamp, Record)>
                let mut source_map: std::collections::HashMap<String, Vec<(i64, Record)>> =
                    std::collections::HashMap::new();
                for other in all_source {
                    if let Some(kv) = evaluate_record_field(&other, join_key) {
                        let k = match &kv {
                            DataValue::String(s) => s.clone(),
                            DataValue::Int(i) => i.to_string(),
                            DataValue::UInt(u) => u.to_string(),
                            _ => format!("{:?}", kv),
                        };
                        source_map
                            .entry(k)
                            .or_default()
                            .push((other.timestamp, other));
                    }
                }

                let mut results = Vec::new();
                for record in records.iter() {
                    if let Some(key_val) = evaluate_record_field(record, join_key) {
                        let key_str = match &key_val {
                            DataValue::String(s) => s.clone(),
                            DataValue::Int(i) => i.to_string(),
                            DataValue::UInt(u) => u.to_string(),
                            _ => format!("{:?}", key_val),
                        };
                        let window_min = record.timestamp.saturating_sub(ms_to_i64(*within_ms));
                        let window_max = record.timestamp.saturating_add(ms_to_i64(*within_ms));

                        let mut matched_count = 0u64;
                        let mut merged_value = datavalue_to_json(&record.value);

                        if let Some(candidates) = source_map.get(&key_str) {
                            for (ts, other) in candidates {
                                if *ts < window_min || *ts > window_max {
                                    continue;
                                }
                                matched_count += 1;
                                // Merge matched record fields into record value
                                if let serde_json::Value::Object(ref mut map) = merged_value {
                                    let other_json = match &other.value {
                                        DataValue::String(s) => {
                                            serde_json::from_str::<serde_json::Value>(s)
                                                .unwrap_or(serde_json::Value::String(s.clone()))
                                        }
                                        other_val => datavalue_to_json(other_val),
                                    };
                                    map.insert(format!("correlated_{}", matched_count), other_json);
                                }
                            }
                        }

                        if matched_count > 0 {
                            if let serde_json::Value::Object(ref mut map) = merged_value {
                                map.insert(
                                    "correlated_count".to_string(),
                                    serde_json::Value::Number(matched_count.into()),
                                );
                            }
                            let mut enriched = record.clone();
                            enriched.value = DataValue::String(merged_value.to_string());
                            results.push(enriched);
                        }
                    }
                }
                *records = results;
            }
            PipelineStage::Sequence { steps, within_ms } => {
                let mut matcher = SequenceMatcher::new(steps.clone(), *within_ms);
                let mut results = Vec::new();
                // Records must be in timestamp order for correct FSM behavior
                records.sort_by_key(|r| r.timestamp);
                for record in records.iter() {
                    if let Some(completed) = matcher.process(record) {
                        results.push(completed);
                    }
                }
                *records = results;
            }
            PipelineStage::Chain {
                target_stream,
                join_key,
            } => {
                for record in records.iter_mut() {
                    if let Some(key_val) = evaluate_record_field(record, join_key) {
                        let key_str = match &key_val {
                            DataValue::String(s) => s.clone(),
                            DataValue::Int(i) => i.to_string(),
                            DataValue::UInt(u) => u.to_string(),
                            _ => format!("{:?}", key_val),
                        };
                        if let Ok(Some(target_record)) = engine.get(target_stream, &key_str) {
                            // Merge target fields into current record value
                            record.value =
                                merge_record_values(record, &target_record, target_stream);
                        }
                        // Chain is a left join: no match retains the record unchanged
                    } else {
                        // Join key not found at top level — search inside nested merge blocks
                        // (data added by previous chain hops, e.g. "responses" -> {response_id: ...})
                        if let DataValue::String(s) = &record.value
                            && let Ok(json) = serde_json::from_str::<serde_json::Value>(s)
                            && let Some(obj) = json.as_object()
                        {
                            'nested: for (_key, val) in obj {
                                if let Some(nested) = val.as_object()
                                    && let Some(field_val) = nested.get(join_key)
                                {
                                    let key_str = match field_val {
                                        serde_json::Value::String(s) => s.clone(),
                                        other => other.to_string(),
                                    };
                                    if let Ok(Some(target_record)) =
                                        engine.get(target_stream, &key_str)
                                    {
                                        record.value = merge_record_values(
                                            record,
                                            &target_record,
                                            target_stream,
                                        );
                                    }
                                    break 'nested;
                                }
                            }
                        }
                    }
                }
            }
            PipelineStage::Distinct { field } => {
                let mut seen = std::collections::HashSet::new();
                records.retain(|r| {
                    let key_val = evaluate_record_field(r, field).unwrap_or(DataValue::Null);
                    let dedup_key = match &key_val {
                        DataValue::String(s) => s.clone(),
                        DataValue::Int(i) => i.to_string(),
                        DataValue::UInt(u) => u.to_string(),
                        DataValue::Float(f) => f.to_string(),
                        DataValue::Bool(b) => b.to_string(),
                        DataValue::Null => String::new(),
                        other => format!("{:?}", other),
                    };
                    seen.insert(dedup_key)
                });
            }
            PipelineStage::Export { .. } => {
                // Export is treated as formatting stage in the transport layer, so no op here.
            }
        }
    }
    Ok(())
}

fn live_stage_name(stage: &PipelineStage) -> &'static str {
    match stage {
        PipelineStage::From { .. } => "from",
        PipelineStage::Filter { .. } => "filter",
        PipelineStage::VectorFilter { .. } => "vector_filter",
        PipelineStage::VectorSearch { .. } => "vector_search",
        PipelineStage::Recall { .. } | PipelineStage::RecallFiltered { .. } => "recall",
        PipelineStage::Get { .. } => "get",
        PipelineStage::Map { .. } => "map",
        PipelineStage::Window { .. } => "window",
        PipelineStage::Limit { .. } => "limit",
        PipelineStage::Export { .. } => "export",
        PipelineStage::Enrich { .. } => "enrich",
        PipelineStage::Delete => "delete",
        PipelineStage::Trash => "trash",
        PipelineStage::Count => "count",
        PipelineStage::Sort { .. } => "sort",
        PipelineStage::Page { .. } => "page",
        PipelineStage::PageCursor { .. } => "page_cursor",
        PipelineStage::Group { .. } => "group",
        PipelineStage::Correlate { .. } => "correlate",
        PipelineStage::Sequence { .. } => "sequence",
        PipelineStage::Chain { .. } => "chain",
        PipelineStage::Distinct { .. } => "distinct",
        PipelineStage::History => "history",
    }
}

/// Validate that a pipeline only uses stages with correct per-record live
/// subscription semantics.
///
/// Supported live stages are intentionally limited to stateless, per-record
/// operations whose historical and live behaviour are identical. Stateful or
/// global stages, and stages that perform extra storage I/O or fallible work
/// per event, are rejected at subscription setup.
pub(crate) fn validate_live_pipeline(stages: &[PipelineStage]) -> crate::error::Result<()> {
    if stages.is_empty() {
        return Err(LivenError::Query("Empty live subscription pipeline".into()));
    }
    for stage in stages {
        if !matches!(
            stage,
            PipelineStage::From { .. }
                | PipelineStage::Filter { .. }
                | PipelineStage::Get { .. }
                | PipelineStage::Map { .. }
        ) {
            return Err(LivenError::Query(format!(
                "Stage '{}' is not supported in live subscriptions; supported stages are from, filter, get, and map",
                live_stage_name(stage)
            )));
        }
    }
    Ok(())
}

/// Subscribe to a default-namespace pipeline of `from`, `filter`, `get` and `map`.
///
/// The broadcast receiver is opened before the historical snapshot scan, then
/// buffered writes that commit during the scan are drained after the snapshot.
/// This makes the replay-to-live transition gap-free when the broadcast buffer
/// does not overflow. The initial rows are a live-state scan, not an atomic
/// snapshot or a replay of historical changes. Do not checkpoint a partially
/// consumed snapshot using its row sequences. A live execution error or
/// broadcast lag is the final item and releases the receiver immediately.
pub fn execute_query_stream(
    engine: Arc<StorageEngine>,
    stages: Vec<PipelineStage>,
) -> crate::error::Result<impl Stream<Item = crate::error::Result<Record>>> {
    let prepared = prepare_pipeline_subscription(engine, stages, None, Vec::new(), None, None)?;
    Ok(prepared.into_stream())
}

/// Subscribe to the durable event log strictly after `after_sequence`, then
/// continue with live events. No historical snapshot is replayed. The durable
/// sequence range must still be retained and the matching results must fit
/// `max_scan_results`; otherwise setup fails without registering a receiver.
/// Resume from the last processed event using the same filters and visibility.
pub fn execute_query_stream_after(
    engine: Arc<StorageEngine>,
    stages: Vec<PipelineStage>,
    after_sequence: u64,
) -> crate::error::Result<impl Stream<Item = crate::error::Result<Record>>> {
    let prepared = prepare_pipeline_subscription(
        engine,
        stages,
        None,
        Vec::new(),
        Some(after_sequence),
        None,
    )?;
    Ok(prepared.into_stream())
}

/// Live-streaming pipeline query scoped to the caller's access policy.
///
/// Subscription setup and historical replay run on the blocking pool so a
/// cancelled transport task can stop waiting for them. The broadcast receiver
/// is opened before the replay scan, preserving gap-free transition ordering.
#[cfg(feature = "server")]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_query_stream_for_access(
    engine: Arc<StorageEngine>,
    stages: Vec<PipelineStage>,
    access: AccessPolicy,
    permits: Vec<tokio::sync::OwnedSemaphorePermit>,
    cancel: Arc<AtomicBool>,
    after_sequence: Option<u64>,
) -> crate::error::Result<impl Stream<Item = crate::error::Result<Record>>> {
    validate_live_pipeline(&stages)?;
    let history_engine = engine.clone();
    let history_stages = stages.clone();
    let history_access = access.clone();
    let prepared = tokio::task::spawn_blocking(move || {
        let _permits = permits;
        let _probe = BlockingProbeGuard::new();
        let _ctx = EngineBlockingGuard::enter();
        prepare_pipeline_subscription(
            history_engine,
            history_stages,
            Some(history_access),
            Vec::new(),
            after_sequence,
            Some(cancel.as_ref()),
        )
    })
    .await
    .map_err(|e| LivenError::Internal(format!("Historical replay task failed: {e}")))??;
    Ok(prepared.into_stream())
}

// Kept for executor unit tests that inject non-standard stages directly.
#[cfg(test)]
fn build_query_stream(
    engine: Arc<StorageEngine>,
    stages: Vec<PipelineStage>,
    visibility: Option<AccessPolicy>,
    historical: Vec<Record>,
    rx: tokio::sync::broadcast::Receiver<Record>,
) -> impl Stream<Item = crate::error::Result<Record>> {
    let spec = SubscriptionSpec::pipeline(stages, visibility, Vec::new());
    let live = LiveSubscription::from_resume(engine, spec, rx, 0);
    build_prepared_stream(historical, live)
}

/// Run long, blocking work from a query without stalling an async worker:
/// inside a multi-threaded Tokio runtime the worker hands its other tasks off
/// first (`block_in_place`); anywhere else the closure simply runs.
fn run_blocking<T>(f: impl FnOnce() -> T) -> T {
    if IN_BLOCKING_ENGINE_CONTEXT.with(|cell| cell.get()) {
        return f();
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

#[cfg(test)]
mod pending_tests {
    use super::*;

    #[test]
    fn pending_insert_guard_clears_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
        let k = IndexKey::new(&[], "s", b"k").unwrap();
        assert!(engine.mark_insert_pending(&k));
        assert_eq!(engine.pending_insert_count(), 1);
        {
            let _guard = PendingInsertGuard {
                engine: &engine,
                keys: vec![k.clone()],
            };
        }
        assert_eq!(engine.pending_insert_count(), 0);
    }

    #[test]
    fn pending_insert_guard_clears_on_panic() {
        let dir = tempfile::tempdir().unwrap();
        let engine = StorageEngine::new(dir.path(), 1024 * 1024).unwrap();
        let k = IndexKey::new(&[], "s", b"k").unwrap();
        assert!(engine.mark_insert_pending(&k));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = PendingInsertGuard {
                engine: &engine,
                keys: vec![k.clone()],
            };
            panic!("simulated caller panic");
        }));
        assert!(result.is_err());
        assert_eq!(engine.pending_insert_count(), 0);
    }
}

#[cfg(all(test, feature = "test-hooks"))]
mod cancel_tests {
    use super::*;
    use crate::parser::parse_query;
    use crate::storage::StorageOptions;

    #[test]
    fn cheap_query_classification_covers_the_whole_pipeline() {
        use crate::parser::parse_query;
        use crate::types::Query;

        let parse = |q: &str| parse_query(q).unwrap();
        assert!(query_is_cheap(&parse(r#"from("s") | get("k")"#)));
        assert!(query_is_cheap(&parse(
            r#"from("s") | filter(key == "k") | count()"#
        )));
        assert!(query_is_cheap(&parse(r#"from("s") | get("k") | map(a)"#)));
        assert!(query_is_cheap(&parse(
            r#"from("s") | filter(key == "k") | page(cursor(""), 100)"#
        )));
        assert!(query_is_cheap(&parse(
            r#"from("s") | get("k") | page(cursor(""), 100)"#
        )));
        assert!(query_is_cheap(&Query::Status));

        // Listings, explain plans, scans, history and aggregation touch
        // potentially large collections or disk and must go through the gate.
        assert!(!query_is_cheap(&Query::ListStreams));
        assert!(!query_is_cheap(&Query::Explain {
            inner_query: Box::new(parse(r#"from("s") | count()"#)),
        }));
        assert!(!query_is_cheap(&Query::Explain {
            inner_query: Box::new(Query::Status),
        }));
        assert!(!query_is_cheap(&parse(r#"from("s") | count()"#)));
        assert!(!query_is_cheap(&parse(
            r#"from("s") | page(cursor(""), 100)"#
        )));
        assert!(!query_is_cheap(&parse(
            r#"from("s") | page(cursor(""), 100) | get("k")"#
        )));
        assert!(!query_is_cheap(&parse(
            r#"from("s") | limit(1) | get("k")"#
        )));
        assert!(!query_is_cheap(&parse(
            r#"from("s") | history() | get("k")"#
        )));
        assert!(!query_is_cheap(&parse(
            r#"from("s") | filter(not key == "k")"#
        )));

        // Point lookups followed by stages that perform extra storage reads or
        // vector work are not cheap.
        for expensive in [
            PipelineStage::Enrich {
                source_stream: "other".to_string(),
                join_key: "id".to_string(),
            },
            PipelineStage::Chain {
                target_stream: "other".to_string(),
                join_key: "id".to_string(),
            },
            PipelineStage::VectorFilter {
                field: "v".to_string(),
                query_vector: vec![1, 2],
                threshold: ordered_float::OrderedFloat(0.5),
            },
            PipelineStage::VectorSearch {
                field: "v".to_string(),
                query_vector: vec![1, 2],
                top_k: 1,
            },
        ] {
            let query = Query::Pipeline(vec![
                PipelineStage::From {
                    stream_name: "s".to_string(),
                },
                PipelineStage::Get {
                    key: "k".to_string(),
                },
                expensive.clone(),
            ]);
            assert!(!query_is_cheap(&query), "unexpectedly cheap: {expensive:?}");
        }

        // An inexpensive key lookup followed by a whole-stream correlate or
        // memory recall is not cheap.
        let correlate = Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: "s".to_string(),
            },
            PipelineStage::Get {
                key: "k".to_string(),
            },
            PipelineStage::Correlate {
                source_stream: "many".to_string(),
                join_key: "id".to_string(),
                within_ms: 1000,
            },
        ]);
        assert!(!query_is_cheap(&correlate));
        let recall = Query::Pipeline(vec![
            PipelineStage::From {
                stream_name: "memories".to_string(),
            },
            PipelineStage::Recall {
                query: vec![1.0, 2.0],
                k: 10,
            },
            PipelineStage::Get {
                key: "k".to_string(),
            },
        ]);
        assert!(!query_is_cheap(&recall));
        assert!(!query_is_cheap(&parse(
            r#"from("memories") | recall([1, 0], 1, metadata.active == true) | get("k")"#
        )));

        assert!(query_is_mutation(&Query::Insert {
            stream_name: "s".to_string(),
            key: "k".to_string(),
            value: serde_json::json!({"a": 1}),
        }));
        assert!(!query_is_mutation(&parse(r#"from("s") | get("k")"#)));
        assert!(!query_is_mutation(&Query::ListStreams));
    }

    #[test]
    fn point_lookup_fast_path_preserves_multiple_keys_and_stage_order() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        engine
            .append("s", "a", DataValue::String(r#"{"n":1}"#.to_string()), false)
            .unwrap();
        engine
            .append("s", "b", DataValue::String(r#"{"n":2}"#.to_string()), false)
            .unwrap();

        let run = |q: &str| execute_query(&engine, &parse_query(q).unwrap()).unwrap();

        assert!(run(r#"from("s") | get("a") | get("b")"#).is_empty());
        assert!(run(r#"from("s") | filter(key == "a") | filter(key == "b")"#).is_empty());
        assert!(run(r#"from("s") | get("a") | get("a")"#).len() == 1);
        assert!(run(r#"from("s") | filter(key == "a") | get("a")"#).len() == 1);
        assert!(run(r#"from("s") | filter(n == 1) | filter(key == "a")"#).len() == 1);

        let count = run(r#"from("s") | count() | get("count")"#);
        assert_eq!(count.len(), 1);
        assert_eq!(count[0].key.as_str(), "count");
        assert_eq!(count[0].value, DataValue::UInt(2));

        assert!(run(r#"from("s") | limit(1) | get("b")"#).is_empty());
        let first = run(r#"from("s") | limit(1) | get("a")"#);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].key.as_str(), "a");

        let counted = run(r#"from("s") | get("a") | count()"#);
        assert_eq!(counted.len(), 1);
        assert_eq!(counted[0].value, DataValue::UInt(1));

        assert!(run(r#"from("s") | get("missing")"#).is_empty());
        assert!(run(r#"from("s") | filter(key == "missing")"#).is_empty());
        assert!(parse_query(r#"from("s") | get("a") | get("b")"#).is_ok());
    }

    #[test]
    fn key_equality_fast_path_preserves_other_filter_predicates() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        engine
            .append("s", "a", DataValue::String(r#"{"n":1}"#.to_string()), false)
            .unwrap();
        engine
            .append("s", "b", DataValue::String(r#"{"n":2}"#.to_string()), false)
            .unwrap();

        let negated = parse_query(r#"from("s") | filter(not key == "a")"#).unwrap();
        let rows = execute_query(&engine, &negated).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key.as_str(), "b");

        let rejected = parse_query(r#"from("s") | filter(key == "a" and n == 999)"#).unwrap();
        assert!(execute_query(&engine, &rejected).unwrap().is_empty());

        let matched = parse_query(r#"from("s") | filter(key == "b" and n == 2)"#).unwrap();
        let rows = execute_query(&engine, &matched).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key.as_str(), "b");
    }

    #[test]
    fn cancelled_filtered_recall_stops_candidate_reads_and_discards_a_partial_build() {
        use crate::storage::set_read_test_hook;
        use std::sync::atomic::AtomicUsize;

        let dir = tempfile::tempdir().unwrap();
        let open = || {
            StorageOptions::new(dir.path())
                .snapshot_interval_secs(0)
                .open()
                .unwrap()
        };
        let engine = open();
        for i in 0..6 {
            let query = parse_query(&format!(
                r#"from("memories").remember({{"id":"m{i}","text":"skip","embedding":[1,0]}})"#
            ))
            .unwrap();
            execute_query(&engine, &query).unwrap();
        }
        drop(engine);
        let engine = Arc::new(open());
        let cold_charge = engine.index_usage().used_bytes;
        let query =
            parse_query(r#"from("memories") | recall([1, 0], 3, text == "missing")"#).unwrap();
        for cold in [true, false] {
            if !cold {
                execute_query(&engine, &query).unwrap();
                assert!(engine.index_usage().used_bytes > cold_charge);
            }
            let engine = Arc::clone(&engine);
            let query = query.clone();
            std::thread::spawn(move || {
                let cancel = Arc::new(AtomicBool::new(false));
                let reads = Arc::new(AtomicUsize::new(0));
                let (flag, count) = (Arc::clone(&cancel), Arc::clone(&reads));
                set_read_test_hook(move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    flag.store(true, Ordering::Relaxed);
                    set_read_test_hook(move || {
                        count.fetch_add(1, Ordering::Relaxed);
                    });
                });
                assert!(
                    execute_query_visible(&engine, &query, None, Some(&cancel))
                        .unwrap()
                        .is_empty()
                );
                assert!(cancel.load(Ordering::Relaxed));
                assert_eq!(reads.load(Ordering::Relaxed), 1);
                if cold {
                    assert_eq!(engine.index_usage().used_bytes, cold_charge);
                }
            })
            .join()
            .unwrap();
        }
    }

    #[test]
    fn cancelled_cursor_scan_stops_before_reading_records() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        let mut batch = Vec::new();
        for i in 0..500 {
            batch.push((
                "s".to_string(),
                format!("k{i:03}"),
                DataValue::String(format!("v{i}")),
            ));
        }
        engine.append_batch(batch).unwrap();
        let frames_before = engine.frames_read.load(Ordering::Relaxed);
        let query = parse_query(r#"from("s") | page(cursor(""), 1000)"#).unwrap();
        let access = crate::security::AccessPolicy::from_caps(crate::security::CAP_ROOT);

        let already_cancelled = AtomicBool::new(true);
        let result =
            execute_query_for_access_cancellable(&engine, &query, &access, &already_cancelled)
                .unwrap();
        assert!(result.is_empty());
        assert_eq!(engine.frames_read.load(Ordering::Relaxed), frames_before);

        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let cancel = Arc::new(AtomicBool::new(false));
        let thread_engine = engine.clone();
        let thread_cancel = cancel.clone();
        let handle = std::thread::spawn(move || {
            crate::storage::set_read_test_hook(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            });
            execute_query_for_access_cancellable(&thread_engine, &query, &access, &thread_cancel)
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        cancel.store(true, Ordering::SeqCst);
        release_tx.send(()).unwrap();
        let result = handle.join().unwrap().unwrap();
        assert!(
            result.is_empty(),
            "cancelled cursor scan must return no records"
        );
        assert_eq!(
            engine.frames_read.load(Ordering::Relaxed),
            frames_before,
            "cancelled cursor scan must not read record frames"
        );
        assert_eq!(engine.list_keys("s").len(), 500);
    }

    #[test]
    fn cancelled_scan_skips_reads_and_preserves_durability_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        let mut batch = Vec::new();
        for i in 0..500 {
            batch.push((
                "s".to_string(),
                format!("k{i}"),
                DataValue::String(format!("v{i}")),
            ));
        }
        engine.append_batch(batch).unwrap();
        let frames_before = engine.frames_read.load(Ordering::Relaxed);

        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let cancel = Arc::new(AtomicBool::new(false));
        let thread_engine = engine.clone();
        let thread_cancel = cancel.clone();
        let handle = std::thread::spawn(move || {
            crate::storage::set_read_test_hook(move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            });
            let query = parse_query("from(\"s\") | count()").unwrap();
            let access = crate::security::AccessPolicy::from_caps(crate::security::CAP_ROOT);
            execute_query_for_access_cancellable(&thread_engine, &query, &access, &thread_cancel)
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        cancel.store(true, Ordering::SeqCst);
        release_tx.send(()).unwrap();
        let result = handle.join().unwrap().unwrap();
        assert!(result.is_empty(), "cancelled scan must return no records");
        assert_eq!(
            engine.frames_read.load(Ordering::Relaxed),
            frames_before,
            "cancelled scan must not read record frames"
        );
        assert_eq!(engine.list_keys("s").len(), 500);

        // Concurrent/combined durability: a write after cancellation survives a
        // clean reopen with the original index intact.
        engine
            .append("after", "new", DataValue::String("kept".to_string()), false)
            .unwrap();
        drop(engine);
        let reopened = StorageOptions::new(dir.path())
            .max_index_ram_bytes(64 * 1024 * 1024)
            .snapshot_interval_secs(0)
            .open()
            .unwrap();
        assert_eq!(reopened.list_keys("s").len(), 500);
        assert!(reopened.get("after", "new").unwrap().is_some());
    }
}

#[cfg(all(test, feature = "test-hooks"))]
mod live_stream_tests {
    use super::*;
    use crate::storage::StorageOptions;
    use futures_util::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn snapshot_cut_does_not_hide_buffered_same_key_changes() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
        engine.append("s", "k", DataValue::UInt(0), false).unwrap();
        let rx = engine.subscribe();
        let cut = engine.last_sequence_id();
        let stages = vec![PipelineStage::From {
            stream_name: "s".into(),
        }];

        execute_query(
            &engine,
            &Query::Update {
                stream_name: "s".into(),
                key: "k".into(),
                value: serde_json::json!(1),
            },
        )
        .unwrap();
        let updated = engine.get("s", "k").unwrap().unwrap();
        let upserted = engine.replace("s", "k", DataValue::UInt(2)).unwrap();
        let deleted = engine.append("s", "k", DataValue::Null, true).unwrap();
        let reinserted = engine.append("s", "k", DataValue::UInt(3), false).unwrap();
        assert_eq!(engine.drop_stream("s").unwrap(), 1);
        let dropped_key_sequence = engine.last_sequence_id() - 1;
        let recreated = engine.append("s", "k", DataValue::UInt(4), false).unwrap();

        let snapshot = scan_live_snapshot(&engine, &stages, None, &[], cut, None).unwrap();
        assert!(
            snapshot.is_empty(),
            "newer rows must come from the broadcast queue"
        );
        let spec = SubscriptionSpec::pipeline(stages, None, Vec::new());
        let mut live = LiveSubscription::from_resume(engine, spec, rx, cut);
        for (seq, tombstone) in [
            (updated.sequence_id, false),
            (upserted.sequence_id, false),
            (deleted.sequence_id, true),
            (reinserted.sequence_id, false),
            (dropped_key_sequence, true),
            (recreated.sequence_id, false),
        ] {
            let record = tokio::time::timeout(std::time::Duration::from_secs(2), live.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(record.sequence_id, seq);
            assert_eq!(
                record.flags & crate::storage::FLAG_TOMBSTONE != 0,
                tombstone
            );
        }
    }

    #[cfg(feature = "server")]
    #[tokio::test]
    async fn fresh_tail_first_overflow_uses_its_initial_cutoff() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .broadcast_capacity(2)
                .open()
                .unwrap(),
        );
        let initial = engine
            .append("s", "initial", DataValue::Null, false)
            .unwrap();
        let prepared =
            prepare_tail_subscription(engine.clone(), "s".into(), None, None, vec![], None)
                .unwrap();
        for key in ["a", "b", "c"] {
            engine.append("s", key, DataValue::Null, false).unwrap();
        }
        let mut stream = Box::pin(prepared.into_stream());
        let error = stream.next().await.unwrap().unwrap_err().to_string();
        assert!(
            error.contains(&format!("after({})", initial.sequence_id)),
            "{error}"
        );
        assert!(stream.next().await.is_none());
    }

    fn arm_read_counter(counter: Arc<AtomicUsize>) {
        crate::storage::set_read_test_hook(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            arm_read_counter(counter);
        });
    }

    #[tokio::test]
    async fn live_stream_applies_stages_once_per_event() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        engine
            .append(
                "lookup",
                "id1",
                DataValue::String(r#"{"x":1}"#.to_string()),
                false,
            )
            .unwrap();
        let stages = vec![
            PipelineStage::From {
                stream_name: "events".to_string(),
            },
            PipelineStage::Enrich {
                source_stream: "lookup".to_string(),
                join_key: "id".to_string(),
            },
        ];
        let rx = engine.subscribe();
        let mut stream = Box::pin(build_query_stream(
            engine.clone(),
            stages,
            None,
            Vec::new(),
            rx,
        ));
        let counter = Arc::new(AtomicUsize::new(0));
        arm_read_counter(counter.clone());
        engine
            .append(
                "events",
                "k1",
                DataValue::String(r#"{"id":"id1"}"#.to_string()),
                false,
            )
            .unwrap();
        let item = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("timeout")
            .expect("missing")
            .expect("live stage error");
        assert_eq!(item.key.as_str(), "k1");
        assert_eq!(
            counter.load(Ordering::SeqCst),
            1,
            "live pipeline must execute each stage once per event"
        );
    }

    #[tokio::test]
    async fn live_stage_error_is_reported_without_emitting_raw_record() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageOptions::new(dir.path())
                .max_index_ram_bytes(64 * 1024 * 1024)
                .snapshot_interval_secs(0)
                .open()
                .unwrap(),
        );
        let stages = vec![
            PipelineStage::From {
                stream_name: "events".to_string(),
            },
            PipelineStage::VectorFilter {
                field: "v".to_string(),
                query_vector: vec![1, 2],
                threshold: ordered_float::OrderedFloat(0.5),
            },
        ];
        // Bypass setup validation only here to inject a genuinely fallible stage.
        let mut unaffected = engine.subscribe();
        let rx = engine.subscribe();
        let mut stream = Box::pin(build_query_stream(
            engine.clone(),
            stages,
            None,
            Vec::new(),
            rx,
        ));
        engine
            .append(
                "events",
                "k1",
                DataValue::String(r#"{"v":"not-a-vector"}"#.to_string()),
                false,
            )
            .unwrap();
        let item = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("timeout")
            .expect("missing");
        assert!(item.is_err(), "stage failure must be reported, not emitted");
        assert_eq!(engine.broadcast_subscriber_count(), 1);
        assert_eq!(unaffected.try_recv().unwrap().key.as_str(), "k1");
        engine
            .append("events", "later", DataValue::UInt(1), false)
            .unwrap();
        assert!(stream.next().await.is_none());
        assert_eq!(unaffected.try_recv().unwrap().key.as_str(), "later");
    }
}
