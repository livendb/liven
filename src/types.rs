use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DataValue {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(OrderedFloat<f64>),
    String(String),
    Binary(Vec<u8>),
    Array(Vec<DataValue>),
    Object(BTreeMap<String, DataValue>), // Native structured object variant
    Vector(Vec<i8>),                     // Native quantized vector variant
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum PayloadType {
    RawBytes = 0x01,
    Structured = 0x02,
    QuantizedVector = 0x03,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum FilterExpr {
    Simple {
        field: String,
        operator: Op,
        value: DataValue,
    },
    And {
        left: Box<FilterExpr>,
        right: Box<FilterExpr>,
    },
    Or {
        left: Box<FilterExpr>,
        right: Box<FilterExpr>,
    },
    Not {
        expr: Box<FilterExpr>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum PipelineStage {
    From {
        stream_name: String,
    },
    Filter {
        expr: FilterExpr,
    },
    VectorFilter {
        field: String,
        query_vector: Vec<i8>,
        threshold: OrderedFloat<f64>,
    },
    /// Top-k vector similarity search.
    ///
    /// Returns the `top_k` records whose `field` is most cosine-similar to
    /// `query_vector` (int8), ordered best-first, each carrying a `_score` field
    /// in the range `-1.0..=1.0`. Ties are broken by ascending `sequence_id`.
    VectorSearch {
        field: String,
        query_vector: Vec<i8>,
        top_k: usize,
    },
    /// Recall memories by meaning. Must come directly after `from(...)`.
    Recall {
        query: Vec<f32>,
        k: usize,
    },
    Get {
        key: String,
    },
    Map {
        projections: Vec<String>,
    },
    Window {
        duration_ms: u64,
        strategy: AggregateStrategy,
    },
    Limit {
        count: usize,
    },
    Export {
        format: ExportFormat,
    },
    Enrich {
        source_stream: String,
        join_key: String,
    },
    Delete,
    Trash,
    Count,
    Sort {
        field: String,
        descending: bool,
    },
    Page {
        page_number: usize,
        page_size: usize,
    },
    PageCursor {
        cursor: String,
        page_size: usize,
    },
    Group {
        field: String,
        aggregations: Vec<String>,
    },
    /// Windowed join: links records from two streams on a shared key
    /// within a time boundary. Used for behavioral correlation across
    /// streams — fraud detection, anomaly signals, session linking.
    Correlate {
        source_stream: String,
        join_key: String,
        within_ms: u64,
    },
    /// Ordered event pattern detection within a time window using a
    /// finite state machine. Used for predictive failure detection,
    /// fraud pattern matching, and behavioral flow analysis.
    Sequence {
        steps: Vec<FilterExpr>,
        within_ms: u64,
    },
    /// Causal chain traversal: follows key relationships across
    /// multiple streams hop by hop by remapping join keys at each
    /// stage. Used for AI memory linking, transaction lineage,
    /// and multi-step event tracing. Left join — no match retains
    /// the record with its original value.
    Chain {
        target_stream: String,
        join_key: String,
    },
    /// Deduplicate records by a specific field value.
    /// Retains only the first record for each unique value of the given field.
    Distinct {
        field: String,
    },
    /// Opt-in history view: switch the read path from the live key index to a
    /// full segment scan that returns **every** version of every key — including
    /// tombstones and superseded (overwritten/deleted) versions — ordered by
    /// ascending `sequence_id`. Tombstone frames carry `flags & 0x02`; superseded
    /// versions are identifiable by a repeated `key`. Cost is proportional to the
    /// whole database, so use sparingly.
    History,
    /// HNSW recall that collects up to `k` candidates matching `expr`.
    RecallFiltered {
        query: Vec<f32>,
        k: usize,
        expr: FilterExpr,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Op {
    Eq,
    NotEq,
    Gt,
    Lt,
    GtEq,
    LtEq,
    In,
    StartsWith,
    Contains, // substring match on DataValue::String
    EndsWith, // suffix match on DataValue::String
    Between,  // inclusive range check, expects DataValue::Array([low, high])
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum AggregateStrategy {
    Count,
    Sum,
    Average,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ExportFormat {
    Jsonl,
    Csv,
    MsgPack,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Query {
    Pipeline(Vec<PipelineStage>),
    Insert {
        stream_name: String,
        key: String,
        value: serde_json::Value,
    },
    InsertBatch {
        stream_name: String,
        batch: Vec<(String, serde_json::Value)>,
    },
    Upsert {
        stream_name: String,
        key: String,
        value: serde_json::Value,
    },
    UpsertBatch {
        stream_name: String,
        batch: Vec<(String, serde_json::Value)>,
    },
    Update {
        stream_name: String,
        key: String,
        value: serde_json::Value,
    },
    DeleteKey {
        stream_name: String,
        key: String,
    },
    Remember {
        stream_name: String,
        value: serde_json::Value,
    },
    Forget {
        stream_name: String,
        key: String,
    },
    Empty {
        stream_name: String,
    },
    Drop {
        stream_name: String,
    },
    PipelineUpdate {
        pipeline: Vec<PipelineStage>,
        update_value: serde_json::Value,
    },
    PipelineDelete {
        pipeline: Vec<PipelineStage>,
    },
    ListStreams,
    Status,
    /// Online hot backup into `<backup_root>/<name>` (admin only). The root is
    /// configured on the engine; the query only names a subdirectory.
    Backup {
        name: String,
    },
    /// Crypto-shred a tenant (admin only): destroy its encryption keys, purge
    /// its frames and record the shred in the backup shred ledger.
    ShredTenant {
        tenant: String,
    },
    /// Give a tenant a new data key for new writes (admin only).
    RotateTenantKey {
        tenant: String,
    },
    /// Real-time subscription query: executes the pipeline historically
    /// then streams matching live records. Used via .listen() suffix.
    ///
    /// When `after_sequence` is set, the subscription skips the snapshot
    /// replay and instead replays durable frames with sequence strictly
    /// greater than that value before streaming live records.
    Listen {
        pipeline: Vec<PipelineStage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_sequence: Option<u64>,
    },
    /// Explain the execution plan of a query without running it.
    /// Returns a `Vec<Record>` describing each pipeline stage and its estimated cost.
    Explain {
        inner_query: Box<Query>,
    },
}

fn quote_dsl(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| format!("\"{}\"", value))
}

impl Query {
    /// Returns a static string describing the variant for use in tracing spans.
    pub fn variant_name(&self) -> &'static str {
        match self {
            Query::Pipeline(_) => "pipeline",
            Query::Insert { .. } => "insert",
            Query::InsertBatch { .. } => "insert_batch",
            Query::Upsert { .. } => "upsert",
            Query::UpsertBatch { .. } => "upsert_batch",
            Query::Update { .. } => "update",
            Query::DeleteKey { .. } => "delete_key",
            Query::Remember { .. } => "remember",
            Query::Forget { .. } => "forget",
            Query::Empty { .. } => "empty",
            Query::Drop { .. } => "drop",
            Query::PipelineUpdate { .. } => "pipeline_update",
            Query::PipelineDelete { .. } => "pipeline_delete",
            Query::ListStreams => "list_streams",
            Query::Status => "status",
            Query::Backup { .. } => "backup",
            Query::ShredTenant { .. } => "shred_tenant",
            Query::RotateTenantKey { .. } => "rotate_tenant_key",
            Query::Listen { .. } => "listen",
            Query::Explain { .. } => "explain",
        }
    }

    /// Serialize this query back to a LIVEN DSL string for wire transmission.
    pub fn to_dsl_string(&self) -> String {
        match self {
            Query::Insert {
                stream_name,
                key,
                value,
            } => {
                let val = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
                format!(
                    "from({}).insert({}, {})",
                    quote_dsl(stream_name),
                    quote_dsl(key),
                    val
                )
            }
            Query::Upsert {
                stream_name,
                key,
                value,
            } => {
                let val = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
                format!(
                    "from({}).upsert({}, {})",
                    quote_dsl(stream_name),
                    quote_dsl(key),
                    val
                )
            }
            Query::Update {
                stream_name,
                key,
                value,
            } => {
                let val = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
                format!(
                    "from({}).update({}, {})",
                    quote_dsl(stream_name),
                    quote_dsl(key),
                    val
                )
            }
            Query::InsertBatch { stream_name, batch } => {
                let items: Vec<String> = batch
                    .iter()
                    .map(|(k, v)| {
                        let val = serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string());
                        format!("[{}, {}]", quote_dsl(k), val)
                    })
                    .collect();
                format!(
                    "from({}).insert([{}])",
                    quote_dsl(stream_name),
                    items.join(", ")
                )
            }
            Query::UpsertBatch { stream_name, batch } => {
                let items: Vec<String> = batch
                    .iter()
                    .map(|(k, v)| {
                        let val = serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string());
                        format!("[{}, {}]", quote_dsl(k), val)
                    })
                    .collect();
                format!(
                    "from({}).upsert([{}])",
                    quote_dsl(stream_name),
                    items.join(", ")
                )
            }
            Query::DeleteKey { stream_name, key } => {
                format!(
                    "from({}).delete({})",
                    quote_dsl(stream_name),
                    quote_dsl(key)
                )
            }
            Query::Remember { stream_name, value } => {
                let val = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
                format!("from({}).remember({})", quote_dsl(stream_name), val)
            }
            Query::Forget { stream_name, key } => {
                format!(
                    "from({}).forget({})",
                    quote_dsl(stream_name),
                    quote_dsl(key)
                )
            }
            Query::Empty { stream_name } => {
                format!("from({}).empty()", quote_dsl(stream_name))
            }
            Query::Drop { stream_name } => format!("drop({})", quote_dsl(stream_name)),
            Query::Pipeline(stages) => {
                let mut parts: Vec<String> = Vec::new();
                for stage in stages {
                    parts.push(stage.to_dsl_string());
                }
                if parts.is_empty() {
                    String::new()
                } else {
                    // First stage uses dot notation, rest use pipe
                    let mut result = parts[0].clone();
                    for p in &parts[1..] {
                        result.push_str(" | ");
                        result.push_str(p);
                    }
                    result
                }
            }
            Query::PipelineUpdate {
                pipeline,
                update_value,
            } => {
                let val = serde_json::to_string(update_value).unwrap_or_else(|_| "{}".to_string());
                let base = Query::Pipeline(pipeline.clone()).to_dsl_string();
                format!("{} .update({})", base, val)
            }
            Query::PipelineDelete { pipeline } => {
                let base = Query::Pipeline(pipeline.clone()).to_dsl_string();
                format!("{} .delete()", base)
            }
            Query::ListStreams => "streams()".to_string(),
            Query::Status => "status()".to_string(),
            Query::Backup { name } => format!("backup({})", quote_dsl(name)),
            Query::ShredTenant { tenant } => format!("shred_tenant({})", quote_dsl(tenant)),
            Query::RotateTenantKey { tenant } => {
                format!("rotate_tenant_key({})", quote_dsl(tenant))
            }
            Query::Listen {
                pipeline,
                after_sequence,
            } => {
                let base = Query::Pipeline(pipeline.clone()).to_dsl_string();
                match after_sequence {
                    Some(seq) => format!("{} .listen(after({}))", base, seq),
                    None => format!("{} .listen()", base),
                }
            }
            Query::Explain { inner_query } => {
                format!("explain({})", inner_query.to_dsl_string())
            }
        }
    }
}

impl PipelineStage {
    /// Serialize this pipeline stage back to its DSL representation.
    pub fn to_dsl_string(&self) -> String {
        match self {
            PipelineStage::From { stream_name } => {
                format!("from({})", quote_dsl(stream_name))
            }
            PipelineStage::Filter { expr } => format!("filter({})", expr.to_dsl_string()),
            PipelineStage::VectorFilter {
                field,
                query_vector,
                threshold,
            } => {
                // Field is emitted unquoted so the stage round-trips through
                // `parse_identifier` (which only accepts bare identifiers).
                let vec_str = query_vector
                    .iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("vector_filter({}, [{}], {})", field, vec_str, threshold)
            }
            PipelineStage::VectorSearch {
                field,
                query_vector,
                top_k,
            } => {
                // Field is emitted unquoted so the stage round-trips through
                // `parse_identifier`.
                let vec_str = query_vector
                    .iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("vector_search({}, [{}], {})", field, vec_str, top_k)
            }
            PipelineStage::Recall { query, k } | PipelineStage::RecallFiltered { query, k, .. } => {
                // Emit float literals rather than integers that can overflow the parser.
                let vec_str = query
                    .iter()
                    .map(|v| format!("{v:?}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                match self {
                    PipelineStage::RecallFiltered { expr, .. } => {
                        format!("recall([{vec_str}], {k}, {})", expr.to_dsl_string())
                    }
                    _ => format!("recall([{vec_str}], {k})"),
                }
            }
            PipelineStage::History => "history()".to_string(),
            PipelineStage::Get { key } => format!("get({})", quote_dsl(key)),
            PipelineStage::Map { projections } => {
                format!(
                    "map({})",
                    projections
                        .iter()
                        .map(|field| quote_dsl(field))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
            PipelineStage::Window {
                duration_ms,
                strategy,
            } => {
                let s = match strategy {
                    AggregateStrategy::Count => "count",
                    AggregateStrategy::Sum => "sum",
                    AggregateStrategy::Average => "avg",
                };
                format!("window({}, {})", duration_ms, s)
            }
            PipelineStage::Limit { count } => format!("limit({})", count),
            PipelineStage::Export { format: fmt } => {
                let s = match fmt {
                    ExportFormat::Jsonl => "jsonl",
                    ExportFormat::Csv => "csv",
                    ExportFormat::MsgPack => "msgpack",
                };
                format!("export({})", s)
            }
            PipelineStage::Enrich {
                source_stream,
                join_key,
            } => format!(
                "enrich({}, {})",
                quote_dsl(source_stream),
                quote_dsl(join_key)
            ),
            PipelineStage::Delete => "delete()".to_string(),
            PipelineStage::Trash => "trash()".to_string(),
            PipelineStage::Count => "count()".to_string(),
            PipelineStage::Sort { field, descending } => {
                let dir = if *descending { "desc" } else { "asc" };
                format!("sort({}, {})", field, dir)
            }
            PipelineStage::Page {
                page_number,
                page_size,
            } => format!("page({}, {})", page_number, page_size),
            PipelineStage::PageCursor { cursor, page_size } => {
                format!("page(cursor({}), {})", quote_dsl(cursor), page_size)
            }
            PipelineStage::Group {
                field,
                aggregations,
            } => format!("group({}, {})", field, aggregations.join(", ")),
            PipelineStage::Correlate {
                source_stream,
                join_key,
                within_ms,
            } => format!(
                "correlate({}, {}, within: {})",
                quote_dsl(source_stream),
                quote_dsl(join_key),
                within_ms
            ),
            PipelineStage::Sequence { steps, within_ms } => {
                let mut parts: Vec<String> = Vec::new();
                if let Some(first) = steps.first() {
                    parts.push(first.to_dsl_string());
                    for step in steps.iter().skip(1) {
                        parts.push(format!("then: {}", step.to_dsl_string()));
                    }
                }
                parts.push(format!("within: {}", within_ms));
                format!("sequence({})", parts.join(", "))
            }
            PipelineStage::Chain {
                target_stream,
                join_key,
            } => format!(
                "chain({}, {})",
                quote_dsl(target_stream),
                quote_dsl(join_key)
            ),
            PipelineStage::Distinct { field } => format!("distinct({})", field),
        }
    }
}

impl FilterExpr {
    /// Serialize this filter expression back to its DSL representation.
    pub fn to_dsl_string(&self) -> String {
        match self {
            FilterExpr::Simple {
                field,
                operator,
                value,
            } => {
                let op_str = match operator {
                    Op::Eq => "==",
                    Op::NotEq => "!=",
                    Op::Gt => ">",
                    Op::Lt => "<",
                    Op::GtEq => ">=",
                    Op::LtEq => "<=",
                    Op::In => "in",
                    Op::StartsWith => "startsWith",
                    Op::Contains => "contains",
                    Op::EndsWith => "endsWith",
                    Op::Between => "between",
                };
                let val_str = value.to_dsl_string();
                format!("{} {} {}", field, op_str, val_str)
            }
            FilterExpr::And { left, right } => {
                format!("({}) and ({})", left.to_dsl_string(), right.to_dsl_string())
            }
            FilterExpr::Or { left, right } => {
                format!("({}) or ({})", left.to_dsl_string(), right.to_dsl_string())
            }
            FilterExpr::Not { expr } => format!("not({})", expr.to_dsl_string()),
        }
    }
}

/// Combine filter operands into a balanced tree. This keeps evaluation,
/// serialization, and drop recursion logarithmic in the number of sibling
/// operands instead of growing a left-deep chain.
pub(crate) fn combine_filter_exprs(mut exprs: Vec<FilterExpr>, and: bool) -> FilterExpr {
    debug_assert!(!exprs.is_empty());
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(if and {
                    FilterExpr::And {
                        left: Box::new(left),
                        right: Box::new(right),
                    }
                } else {
                    FilterExpr::Or {
                        left: Box::new(left),
                        right: Box::new(right),
                    }
                });
            } else {
                next.push(left);
            }
        }
        exprs = next;
    }
    exprs
        .pop()
        .expect("combine_filter_exprs needs at least one operand")
}

impl DataValue {
    /// Serialize this data value to its DSL string representation.
    pub fn to_dsl_string(&self) -> String {
        match self {
            DataValue::Null => "null".to_string(),
            DataValue::Bool(b) => b.to_string(),
            DataValue::Int(i) => i.to_string(),
            DataValue::UInt(u) => u.to_string(),
            DataValue::Float(f) => f.to_string(),
            DataValue::String(s) => quote_dsl(s),
            DataValue::Binary(b) => format!("<binary:{}>", b.len()),
            DataValue::Array(arr) => {
                let items: Vec<String> = arr.iter().map(|v| v.to_dsl_string()).collect();
                format!("[{}]", items.join(", "))
            }
            DataValue::Object(obj) => {
                let items: Vec<String> = obj
                    .iter()
                    .map(|(k, v)| format!("{}: {}", quote_dsl(k), v.to_dsl_string()))
                    .collect();
                format!("{{{}}}", items.join(", "))
            }
            DataValue::Vector(v) => {
                let items: Vec<String> = v.iter().map(|x| x.to_string()).collect();
                format!("vec([{}])", items.join(", "))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogPointer {
    pub segment_id: u64,
    pub file_offset: u64,
    /// Sequence id of the frame this pointer refers to. Recovery merges
    /// segments by sequence id, because a compacted segment has a higher
    /// segment id than the writes that followed it.
    pub seq_id: u64,
    /// Timestamp of the frame. Kept in the pointer so superseding a key can
    /// prune its timestamp-index entry without an extra disk read.
    pub timestamp: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Record {
    pub sequence_id: u64,
    pub timestamp: i64,
    pub type_tag: u8,
    pub flags: u8,
    /// Namespace path (`org → user → agent → session`).
    ///
    /// Deliberately **not** serialized on any wire surface yet: the native
    /// MessagePack encoding is a positional array, so adding a field would
    /// shift every following element and break existing clients. The field is
    /// populated from payload v2 and exposed when the wire protocol is bumped.
    #[serde(skip)]
    pub namespace: Vec<String>,
    pub stream_name: String,
    pub key: crate::storage::key::StreamKey,
    pub value: DataValue,
}

impl DataValue {
    pub fn type_tag(&self) -> u8 {
        match self {
            DataValue::Null => 0,
            DataValue::Bool(_) => 1,
            DataValue::Int(_) => 2,
            DataValue::UInt(_) => 3,
            DataValue::Float(_) => 4,
            DataValue::String(_) => 5,
            DataValue::Binary(_) => 6,
            DataValue::Array(_) => 7,
            DataValue::Object(_) => 9, // Skip 8 for Vector
            DataValue::Vector(_) => 8,
        }
    }
}

impl std::fmt::Display for DataValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataValue::Null => write!(f, "null"),
            DataValue::Bool(b) => write!(f, "{}", b),
            DataValue::Int(i) => write!(f, "{}", i),
            DataValue::UInt(u) => write!(f, "{}", u),
            DataValue::Float(fl) => write!(f, "{}", fl),
            DataValue::String(s) => write!(f, "{}", s),
            DataValue::Binary(b) => write!(f, "{:?}", b),
            DataValue::Array(arr) => {
                write!(f, "[")?;
                for (i, val) in arr.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}", val)?;
                }
                write!(f, "]")
            }
            DataValue::Object(obj) => {
                write!(f, "{{")?;
                for (i, (key, val)) in obj.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{}: {}", key, val)?;
                }
                write!(f, "}}")
            }
            DataValue::Vector(v) => write!(f, "{:?}", v),
        }
    }
}

/// JSON tag used to carry a native int8 vector through JSON-based interfaces.
///
/// A JSON object of exactly the form `{"$vec": [<int8>, ...]}` is converted to
/// [`DataValue::Vector`]. This is the mechanism behind the DSL `vec([...])` literal,
/// the REST/ingest API, and JSONL import. Elements must be integers in `-128..=127`.
pub const VEC_TAG: &str = "$vec";

/// If `obj` is a `{"$vec": [<ints>]}` tag whose elements are all in the int8 range,
/// return the corresponding int8 vector; otherwise `None`.
pub fn vec_tag_to_vector(obj: &serde_json::Map<String, serde_json::Value>) -> Option<Vec<i8>> {
    if obj.len() != 1 {
        return None;
    }
    let arr = obj.get(VEC_TAG)?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(i8::try_from(item.as_i64()?).ok()?);
    }
    Some(out)
}

/// Convert serde_json::Value to DataValue, recursively handling nested structures
pub fn json_to_datavalue(json: serde_json::Value) -> DataValue {
    match json {
        serde_json::Value::Null => DataValue::Null,
        serde_json::Value::Bool(b) => DataValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DataValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                DataValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                DataValue::Float(OrderedFloat(f))
            } else {
                DataValue::Null
            }
        }
        serde_json::Value::String(s) => DataValue::String(s),
        serde_json::Value::Array(arr) => {
            DataValue::Array(arr.into_iter().map(json_to_datavalue).collect())
        }
        serde_json::Value::Object(obj) => {
            if let Some(v) = vec_tag_to_vector(&obj) {
                DataValue::Vector(v)
            } else {
                DataValue::Object(
                    obj.into_iter()
                        .map(|(k, v)| (k, json_to_datavalue(v)))
                        .collect(),
                )
            }
        }
    }
}

/// Parse a JSON string into DataValue, handling both raw strings and nested JSON
pub fn parse_json_to_datavalue(s: &str) -> DataValue {
    if let Ok(json_value) = serde_json::from_str::<serde_json::Value>(s) {
        json_to_datavalue(json_value)
    } else {
        DataValue::String(s.to_string())
    }
}
