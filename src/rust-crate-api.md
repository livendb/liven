# Liven Rust Crate API Reference

Complete reference for using Liven as a Rust library — either embedded (in-process)
or as a client over the wire protocol.

## Table of Contents

- [Adding the Dependency](#adding-the-dependency)
- [Initialization](#initialization)
- [CRUD Operations](#crud-operations)
- [Pipeline Operations](#pipeline-operations)
- [Pipeline Builder](#pipeline-builder)
- [Batch Operations](#batch-operations)
- [Metadata](#metadata)
- [Explain](#explain)
- [Pipeline Update / Delete](#pipeline-update--delete)
- [Real-Time Subscriptions](#real-time-subscriptions)
- [Agent Memory](#agent-memory)
- [Metrics & Compaction](#metrics--compaction)
- [Typed Filters](#typed-filters)
- [Working with Records](#working-with-records)
- [Configuration](#configuration)
- [Full Examples](#full-examples)

---

## Adding the Dependency

```toml
[dependencies]
liven = "0.3.0"                        # full build (server, TUI, TLS)
```

For a minimal embedded build with no server, TUI, or TLS:

```toml
[dependencies]
liven = { version = "0.3.0", default-features = false }      # core only
```

Select individual features:

```toml
[dependencies]
liven = { version = "0.3.0", default-features = false, features = ["tls"] }   # core + TLS
liven = { version = "0.3.0", default-features = false, features = ["server", "tls"] }  # core + server + TLS
liven = { version = "0.3.0", features = ["tui"] }  # full + TUI (already included)
```

---

## Initialization

Liven provides two usage modes with the same method signatures.

### Embedded — `Liven`

Opens a database at a filesystem path. All operations run in-process.

```rust,ignore
use liven::Liven;
use liven::embed::LivenConfig;

// Default config
let db = Liven::open("./data")?;

// Custom config
let db = Liven::open_with_config("./data", LivenConfig {
    max_streams: 128,
    max_index_ram_mb: 1024,
    ..Default::default()
})?;
```

### Wire — `LivenClient`

Connects to a remote Liven server over TCP. All operations are async.

```rust,ignore
use liven::client::LivenClient;

// Plain TCP (no authentication)
let mut client = LivenClient::connect("127.0.0.1:43121").await?;

// With auth key in URL
let mut client = LivenClient::connect("127.0.0.1:43121?auth_key=my_secret").await?;
```

---

## CRUD Operations

Every CRUD method below exists on both `Liven` (sync) and `LivenClient` (async).

### insert

Insert a single record into a stream.

```rust,ignore
use serde_json::json;


// Embedded (sync)
db.insert("users", "u1", json!({"name": "Alice", "email": "alice@x.com"}))?;

// Wire (async)
client.insert("users", "u1", json!({"name": "Alice"})).await?;
```

### upsert

Insert a record or replace it if the key already exists.

```rust,ignore
db.upsert("users", "u1", json!({"name": "Alice", "email": "alice@new.com"}))?;
```

### update

Update specific fields on an existing record (merges with current value).

```rust,ignore
db.update("users", "u1", json!({"status": "active"}))?;
```

### get

Retrieve a single record by key.

```rust,ignore
let result = db.get("users", "u1")?;
```

### delete

Delete a single record by key.

```rust,ignore
db.delete("users", "u1")?;
```

### clear

Clear all records from a stream without removing the stream itself.

```rust,ignore
db.clear("logs")?;
```

### drop_stream

Drop a stream and all its data entirely.

```rust,ignore
db.drop_stream("temp_data")?;
```

### insert_many

Insert multiple records in a single batch.

```rust,ignore
db.insert_many("orders", vec![
    ("o1".into(), json!({"amount": 100, "status": "pending"})),
    ("o2".into(), json!({"amount": 200, "status": "completed"})),
    ("o3".into(), json!({"amount": 150, "status": "pending"})),
])?;
```

### upsert_many

Upsert multiple records in a single batch.

```rust,ignore
db.upsert_many("orders", vec![
    ("o1".into(), json!({"amount": 110})),
    ("o4".into(), json!({"amount": 300})),
])?;
```

---

## Pipeline Operations

These are shorthand methods for common single-stage pipelines.
Each builds `Pipeline::from(stream) | stage` internally.

All methods exist on both `Liven` (sync) and `LivenClient` (async).

### filter

Filter records by a condition.

```rust,ignore
use liven::query::Filter;

// Embedded
db.filter("events", Filter::field("type").eq("click"))?;

// Wire
client.filter("events", Filter::field("type").eq("click")).await?;
```

### limit

Limit the number of results.

```rust,ignore
db.limit("events", 10)?;
```

### count

Count records in a stream.

```rust,ignore
let result = db.count("events")?;
```

### sort

Sort results by a field.

```rust,ignore
db.sort("orders", "amount", true)?;   // descending
db.sort("orders", "created_at", false)?; // ascending
```

### page

Paginate through results (1-based page number).

```rust,ignore
db.page("events", 1, 50)?;  // page 1, 50 items per page
```

### page_cursor

Cursor-based pagination.

```rust,ignore
db.page_cursor("events", "cursor_abc123", 50)?;
```

### map

Project specific fields from records.

```rust,ignore
db.map("users", vec!["name".into(), "email".into()])?;
```

### window

Time-windowed aggregation.

```rust,ignore
use liven::types::AggregateStrategy;

db.window("metrics", 60_000, AggregateStrategy::avg())?;
db.window("events", 30_000, AggregateStrategy::count())?;
db.window("orders", 86_400_000, AggregateStrategy::sum())?;
```

### group

Group records by a field with aggregations.

```rust,ignore
db.group("events", "type", vec!["count".into()])?;
db.group("orders", "status", vec!["sum(amount)".into(), "count".into()])?;
```

### distinct

Deduplicate records by a specific field.

```rust,ignore
db.distinct("users", "email")?;
```

### vector_filter

Vector similarity search on an int8 quantized vector field with a similarity threshold.

```rust,ignore
db.vector_filter("embeddings", "vector", vec![12, -5, 3, 0, -8], 0.85)?;
```

#### Vector input contract

Vectors are **int8** (each element in `-128..=127`) and every vector compared against
the query vector must have the **same dimension** as the query vector. A record whose
vector field is a float array, a string, out of range, or the wrong dimension causes
`vector_filter` to return an error — it never silently scores zero.

Write a native vector using the `vec([...])` literal in a query:

```text
from("emb") | insert("k1", vec([12, -5, 9]))
from("emb") | insert("k2", {embedding: vec([1, 2, 3]), user_id: "u1"})
from("emb") | filter(user_id == "u1") | vector_filter(embedding, vec([1, 2, 3]), 0.9)
```

Through JSON interfaces (REST/ingest, JSONL import, the embedded `insert` API), use the
`{"$vec": [...]}` tag:

```jsonc
// bare value
{"stream": "emb", "key": "k1", "value": {"$vec": [12, -5, 9]}}
// a vector field next to metadata
{"stream": "emb", "key": "k2", "value": {"embedding": {"$vec": [1, 2, 3]}, "user_id": "u1"}}
```

Floating-point embeddings are **not** quantized by the core engine; convert them to
int8 in the client SDK before writing.

### vector_search

Top-k vector similarity search. Returns the `k` records whose vector field is most
cosine-similar to the query, ordered best-first, each carrying a `_score` field in
`-1.0..=1.0`. Ties are broken deterministically by ascending `sequence_id`. Results are
kept in a bounded min-heap, so memory is O(k).

```rust,ignore
db.vector_search("embeddings", "vector", vec![12, -5, 3], 10)?;
```

It composes after filters, so metadata can scope the search:

```text
from("mem") | filter(user_id == "u1") | vector_search(embedding, vec([1, 2, 3]), 10)
```

Input contract is the same as `vector_filter` (int8; matching dimension), and `k` must
be at least 1.

### enrich

Left-join records from another stream.

```rust,ignore
db.enrich("logs", "users", "user_id")?;
```

### correlate

Windowed join: links records from two streams on a shared key within a time window.
Used for behavioral correlation — fraud detection, anomaly signals, session linking.

```rust,ignore
db.correlate("events", "orders", "user_id", 5000)?;
```

### chain

Multi-hop join: follows key relationships across streams hop by hop.
Used for AI memory linking, transaction lineage, multi-step event tracing.

```rust,ignore
db.chain("prompts", "responses", "prompt_id")?;
```

### sequence

Ordered event pattern detection within a time window using a finite state machine.
Used for predictive failure detection, fraud pattern matching, behavioral flow analysis.

```rust,ignore
use liven::query::Filter;

db.sequence("system_events", vec![
    Filter::field("event").eq("disk_full"),
    Filter::field("event").eq("crash"),
], 10_000)?;
```

---

## Pipeline Builder

For complex chains with multiple stages, use the `Pipeline` builder.

```rust,ignore
use liven::query::{Pipeline, Filter};
use liven::types::AggregateStrategy;

let pipeline = Pipeline::from("orders")
    .filter(Filter::field("status").eq("completed"))
    .filter(Filter::field("amount").gte(100.0))
    .sort("amount", true)
    .limit(10);

// Execute — both modes
db.run(pipeline.clone())?;                     // embedded
client.run(&pipeline.build()).await?;          // wire
```

### Build variants

```rust,ignore
// Standard pipeline query
let q = pipeline.build();            // -> Query::Pipeline

// Live subscription
let q = pipeline.build_listen();     // -> Query::Listen

// Update matching records
let q = pipeline.build_update(json!({"status": "archived"}));  // -> Query::PipelineUpdate

// Delete matching records
let q = pipeline.build_delete();     // -> Query::PipelineDelete
```

### Builder stages

| Method                                  | PipelineStage  | Description               |
| --------------------------------------- | -------------- | ------------------------- |
| `.filter(f)`                            | `Filter`       | Filter by condition       |
| `.get(key)`                             | `Get`          | Get by key                |
| `.map(fields)`                          | `Map`          | Field projection          |
| `.limit(n)`                             | `Limit`        | Limit results             |
| `.count()`                              | `Count`        | Count results             |
| `.sort(field, desc)`                    | `Sort`         | Sort by field             |
| `.page(n, size)`                        | `Page`         | Paginate                  |
| `.page_cursor(c, size)`                 | `PageCursor`   | Cursor pagination         |
| `.window(ms, strategy)`                 | `Window`       | Time-windowed aggregation |
| `.group(field, aggs)`                   | `Group`        | Group by field            |
| `.distinct(field)`                      | `Distinct`     | Deduplicate               |
| `.vector_filter(field, vec, threshold)` | `VectorFilter` | Vector similarity         |
| `.vector_search(field, vec, k)`         | `VectorSearch` | Top-k vector search       |
| `.recall(query, k)`                     | `Recall`       | Memory recall (after from)|
| `.history()`                            | `History`      | Every version of a key    |
| `.enrich(stream, key)`                  | `Enrich`       | Left join                 |
| `.correlate(stream, key, ms)`           | `Correlate`    | Windowed join             |
| `.chain(stream, key)`                   | `Chain`        | Multi-hop join            |
| `.sequence(steps, ms)`                  | `Sequence`     | Event pattern FSM         |

---

## Batch Operations

```rust,ignore
// insert_many
db.insert_many("orders", vec![
    ("o1".into(), json!({"amount": 100})),
    ("o2".into(), json!({"amount": 200})),
])?;

// upsert_many
db.upsert_many("orders", vec![
    ("o1".into(), json!({"amount": 150})),
    ("o3".into(), json!({"amount": 300})),
])?;
```

---

## Metadata

```rust,ignore
// List all streams
let streams = db.streams()?;

// Server status
let status = db.status()?;
// value includes max_connections, broadcast_capacity, active_connections,
// broadcast_subscribers, index_ram_bytes, index_ram_limit_bytes,
// index_high_water_bytes, index_high_water_reached
```

---

## Explain

Returns the execution plan of a query without running it.

```rust,ignore
use liven::query::Query as Q;

let plan = db.explain(Q::insert("events", "e1", json!({"x": 1})))?;
```

---

## Pipeline Update / Delete

Update or delete all records matching a pipeline filter.

```rust,ignore
let pipeline = Pipeline::from("orders")
    .filter(Filter::field("status").eq("pending"));

// Update all matching records
db.pipeline_update(pipeline.clone(), json!({"status": "cancelled"}))?;

// Delete all matching records
db.pipeline_delete(pipeline)?;
```

---

## Real-Time Subscriptions

### Embedded — blocking (non-async)

```rust,ignore
use std::time::Duration;

loop {
    if let Some(record) = db.subscribe_sync(Duration::from_millis(100))? {
        println!("New record: key={}, value={:?}", record.key, record.value);
    }
}
```

### Embedded — async (Tokio)

```rust,ignore
let mut rx = db.subscribe();

tokio::spawn(async move {
    while let Ok(record) = rx.recv().await {
        println!("Live record: {:?}", record);
    }
});
```

### Wire — streaming

```rust,ignore
use futures_util::StreamExt;

let mut stream = client.listen("events").await?;
while let Some(Ok(record)) = stream.next().await {
    println!("Got record: key={}", record.key);
}

// Or with formatted output
client.tail_stream("events", "json").await?;
```

---

## Agent Memory

Memory is stored as ordinary records in a stream (default `memories`) inside a
namespace. Embeddings come from your own model and are stored as int8 vectors
(L2-normalised); use `f32` vectors for queries. A store uses one embedding
dimension.

### Embedded — `MemoryStore`

```rust,ignore
use liven::memory::NewMemory;
use serde_json::json;

let db = Liven::open("./data")?;
let memory = db.memory(&["acme", "agent-7"]);       // stream "memories"
let custom = db.memory_in(&["acme"], "facts");      // named stream

let embedding = vec![0.12_f32, -0.4, 0.33];
let id = memory.remember(
    NewMemory::new("prefers email", embedding)
        .metadata(json!({"user": "u_123"}))
        .ttl_ms(86_400_000)                         // optional expiry
        .id("m1"),                                  // optional id
)?;

let hits = memory.recall(&query_embedding, 5)?;     // Vec<Recalled>
let filtered = memory.recall_filtered(&query_embedding, 5, |m| {
    m.metadata.as_ref().and_then(|v| v["user"].as_str()) == Some("u_123")
})?;
let historical = memory.recall_as_of(&query_embedding, 5, timestamp_ms)?;

let current = memory.get(&id)?;                     // Option<MemoryRecord>
let versions = memory.history(&id)?;                // oldest first
memory.forget(&id)?;                                // bool: existed
memory.forget_expired()?;                           // count deleted
memory.rebuild_index()?;                            // after writes by other means
```

- `remember(NewMemory) -> Result<String>` stores a memory and returns its id;
  remembering an existing id replaces it and keeps the old version in history.
  `NewMemory::new(text, embedding)` takes the required fields and supports
  `.metadata(...)`, `.ttl_ms(...)` and `.id(...)`.
- `recall(&[f32], k) -> Result<Vec<Recalled>>` returns up to `k` live memories
  best first. `Recalled` has `memory: MemoryRecord` and `score: f32` (cosine
  similarity, `-1.0..=1.0`). `k == 0` returns an empty list.
- `recall_filtered` runs `keep` inside the HNSW search, so filtered-out
  memories do not reduce the result count.
- `recall_as_of(&[f32], k, at_ms)` scores the version current at that time; it
  does not use the index and is limited by `limits.max_scan_results` history
  frames.
- `get` returns `None` for forgotten or expired memories. `forget` writes a
  tombstone and returns whether the memory existed; for irreversible erasure
  use `db.shred_tenant(...)`.
- `history` returns every version oldest first (`text: ""` marks a forget).
- `forget_expired` deletes expired memories; the server also runs this in its
  retention task for every memory store used since startup.
- The HNSW index is in memory, rebuilt from the records on first use after a
  restart. `rebuild_index()` rebuilds it after writing the stream by other
  means. `MemoryStore::len()`/`is_empty()` report the index size;
  `liven::memory::quantize(&[f32]) -> Vec<i8>` exposes the embedding conversion.

### Wire — `LivenClient`

`LivenClient` has typed async memory helpers built on `NewMemory`:

```rust,ignore
use liven::memory::NewMemory;
use serde_json::json;

let remembered = client.remember(
    "memories",
    NewMemory::new("prefers email", vec![0.12, -0.4, 0.33])
        .metadata(json!({"user": "u_123"}))
        .ttl_ms(86_400_000)
        .id("m1"),
).await?;                                            // [{id: "m1"}]

let hits = client.recall("memories", &[0.12, -0.4, 0.33], 5).await?;
let forgotten = client.forget("memories", "m1").await?;  // [{id: "m1", forgotten: true}]
let versions = client.history("memories").await?;
```

- `remember(&mut self, stream_name: &str, memory: NewMemory) -> io::Result<Vec<Record>>`
- `recall(&mut self, stream_name: &str, query: &[f32], k: usize) -> io::Result<Vec<Record>>`
- `forget(&mut self, stream_name: &str, id: &str) -> io::Result<Vec<Record>>`
- `history(&mut self, stream_name: &str) -> io::Result<Vec<Record>>`
- `Pipeline::recall(query: Vec<f32>, k: usize)` adds a `Recall` stage after
  `Pipeline::from(...)`.

Recall hits and command results are object values (`DataValue::Object`): recall
hits carry the stored fields (`text`, `embedding`, `remembered_ms`, optional
`expires_ms`, `metadata`) plus `_score`; `remember` returns `{id}` and `forget`
returns `{id, forgotten}`.

The same queries work through the query language (`client.query("...").await?`),
REST, WebSocket and the embedded `db.query(...)`.

```text
from("memories").remember({"id": "m1", "text": "prefers email",
                           "embedding": [0.12, -0.4, 0.33],
                           "metadata": {"user": "u_123"}, "ttl": 86400000})

from("memories") | recall([0.12, -0.4, 0.33], 5)
from("memories") | recall([0.12, -0.4, 0.33], 20) | filter(metadata.user == "u_123") | limit(5)
from("memories") | history() | filter(key == "m1")
from("memories").forget("m1")
```

- `.remember({...})` requires `text` and `embedding` (numeric array converted to
  `f32`); `id`, `metadata` and `ttl` (milliseconds) are optional. It returns one
  record: `{"id": "<id>"}`.
- `recall([...], k)` must directly follow `from(...)`, accepts integers and
  floats, requires `k >= 1`, and returns hits best first with a `_score` field.
- `.forget("id")` returns `{"id": "m1", "forgotten": true|false}`.
- Queries run in the default namespace. Permissions: `recall` needs read,
  `.remember` needs insert, `.forget` needs delete.

---

## Metrics & Compaction

Embedded-only — storage engine introspection.

```rust,ignore
// Database metrics: (ram_bytes, disk_bytes, segments, streams)
let (ram, disk, segments, streams) = db.metrics()?;

println!(
    "RAM: {} MB | Disk: {} MB | Segments: {} | Streams: {}",
    ram / 1024 / 1024,
    disk / 1024 / 1024,
    segments,
    streams,
);

// Manual compaction
db.compact()?;

// Auto-compaction (requires Tokio runtime)
db.start_auto_compact(
    tokio::runtime::Handle::current(),
    std::time::Duration::from_secs(60),
);
```

---

## Typed Filters

The `Filter` builder creates typed filter expressions without string parsing.

### Comparisons

```rust,ignore
use liven::query::Filter;

Filter::field("status").eq("active")           // ==
Filter::field("amount").ne(0)                   // !=
Filter::field("age").gt(18)                     // >
Filter::field("score").gte(90.0)                // >=
Filter::field("priority").lt(3)                 // <
Filter::field("temperature").lte(100.0)         // <=
```

### String matching

```rust,ignore
Filter::field("name").contains("alice")         // substring
Filter::field("email").starts_with("admin")     // prefix
Filter::field("path").ends_with(".log")         // suffix
```

### Range and membership

```rust,ignore
Filter::field("amount").between(10.0, 100.0)    // inclusive range
Filter::field("role").in(vec!["admin", "moderator", "owner"])
```

### Compound logic

```rust,ignore
// AND
Filter::and(vec![
    Filter::field("status").eq("active"),
    Filter::field("age").gte(18),
])

// OR
Filter::or(vec![
    Filter::field("role").eq("admin"),
    Filter::field("role").eq("owner"),
])

// NOT
Filter::not(Filter::field("status").eq("deleted"))
```

### Using filters in pipeline builder

```rust,ignore
let pipeline = Pipeline::from("users")
    .filter(Filter::and(vec![
        Filter::field("status").eq("active"),
        Filter::field("age").gte(18),
        Filter::or(vec![
            Filter::field("plan").eq("premium"),
            Filter::field("plan").eq("enterprise"),
        ]),
    ]))
    .limit(100);
```

---

## Working with Records

Query results are returned as `Vec<Record>`.

```rust,ignore
use liven::types::DataValue;

pub struct Record {
    pub sequence_id: u64,    // Monotonic sequence number
    pub timestamp: i64,      // Unix millisecond timestamp
    pub stream_name: String, // Source stream
    pub key: String,         // Record key
    pub value: DataValue,    // The stored value
}
```

The `value` field is a `DataValue` enum:

```rust,ignore
match &record.value {
    DataValue::String(s) => println!("String: {}", s),
    DataValue::Int(n) => println!("Integer: {}", n),
    DataValue::UInt(n) => println!("Unsigned: {}", n),
    DataValue::Float(f) => println!("Float: {}", f),
    DataValue::Bool(b) => println!("Bool: {}", b),
    DataValue::Null => println!("Null"),
    DataValue::Object(obj) => println!("Object: {:?}", obj),
    DataValue::Array(arr) => println!("Array: {:?}", arr),
    DataValue::Vector(vec) => println!("Vector ({} dims)", vec.len()),
    DataValue::Binary(b) => println!("Binary ({} bytes)", b.len()),
}
```

---

## Durability

Every operation that returns successfully has been written and `fsync`ed. The
only implemented sync mode is `"always"`.

- `insert` appends one active frame.
- `upsert` and `update` write **one active replacement frame**, not a tombstone
  followed by a value. A crash while that frame is being written leaves the old
  value live.
- `delete` writes a tombstone; `empty`/`drop` write a tombstone batch in one
  group commit. A crash before the call returns may apply a prefix.
- Compaction is crash-atomic. Recovery merges segments by sequence ID, truncates
  only the active segment's torn tail, and never reopens a compacted segment for
  append.
- A failed write or `fsync` fails the pending acknowledgements and puts the
  engine into a failed state; reopen it to run recovery.

See `docs/DURABILITY.md` in the repository for the full table.

## Configuration

### Embedded config

```rust,ignore
use liven::embed::LivenConfig;

let config = LivenConfig {
    max_streams: 128,                    // Max concurrent streams
    max_index_ram_mb: 1024,              // Max in-memory index (MB)
    max_segment_mb: 32,                  // Max segment file size (MB)
    max_open_fds: 64,                    // Max cached file descriptors
    broadcast_capacity: 4096,            // Subscription channel capacity
    compaction_threshold_segments: 4,    // Compaction trigger (segments)
    compaction_threshold_bytes: 64_000_000, // Compaction trigger (bytes)
    snapshot_interval_secs: 600,         // Index snapshot cadence; 0 disables
    max_scan_results: 100_000,           // Max scan results
    index_high_water_percent: 90,        // High-water metric threshold
    retention_default_secs: 0,           // 0 disables retention
    retention_streams: Default::default(), // per-stream max-age overrides
    ..Default::default()
};

let db = Liven::open_with_config("./data", config)?;
```

### Feature flags

| Feature  | What's included                        |
| -------- | -------------------------------------- |
| `full`   | All features below (default)           |
| `server` | REST API + WebSocket + embedded Web UI |
| `tui`    | Interactive terminal dashboard         |
| `tls`    | mTLS support with X.509 certificates   |
| `integrity` | Integrity manifest signing (Ed25519); part of `full` |
| `crypto` | At-rest encryption (XChaCha20-Poly1305) |
| `pqc`    | Optional hybrid post-quantum KEM/signatures (off) |

```sh
# Minimal embedded build
cargo build --release --no-default-features

# Embedded with TLS
cargo build --release --no-default-features --features tls
```

---

## Full Examples

### Embedded — complete program

```rust,ignore
use liven::Liven;
use liven::query::{Pipeline, Filter};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = format!("./liven_demo_{}", std::process::id());
    let db = Liven::open(&dir)?;

    // Insert records
    db.insert("events", "e1", json!({"type": "click", "value": 10}))?;
    db.insert("events", "e2", json!({"type": "purchase", "value": 50}))?;
    db.insert("events", "e3", json!({"type": "click", "value": 20}))?;

    // Count clicks
    let count = db.filter("events", Filter::field("type").eq("click"))?;
    println!("Clicks: {:?}", count);

    // Pipeline query
    let results = db.run(
        Pipeline::from("events")
            .filter(Filter::field("value").gt(15))
            .sort("value", true)
            .limit(5)
    )?;
    println!("Top results: {:?}", results);

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
```

### Wire — async client

```rust,ignore
use liven::client::LivenClient;
use liven::query::{Pipeline, Filter};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = LivenClient::connect("127.0.0.1:43121").await?;

    // Insert
    client.insert("events", "e1", json!({"type": "click"})).await?;

    // Query with filter
    let results = client.filter("events", Filter::field("type").eq("click")).await?;
    println!("Results: {:?}", results);

    // Pipeline query
    let results = client.run(
        &Pipeline::from("events")
            .filter(Filter::field("value").gt(10))
            .limit(10)
            .build()
    ).await?;

    Ok(())
}
```

### Mixed — embedded with subscriptions

```rust,ignore
use liven::Liven;
use liven::query::{Pipeline, Filter};
use serde_json::json;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Liven::open("./liven_data")?;

    // Subscribe to live updates in a background thread
    let subscriber = db.engine();
    std::thread::spawn(move || {
        let mut rx = subscriber.subscribe();
        loop {
            if let Ok(record) = rx.recv() {
                println!("[LIVE] {} -> {:?}", record.key, record.value);
            }
        }
    });

    // Insert some data (triggers subscription)
    db.insert("sensors", "s1", json!({"temp": 22.5}))?;
    db.insert("sensors", "s2", json!({"temp": 23.1}))?;

    // Query
    let hot = db.filter("sensors", Filter::field("temp").gte(23.0))?;
    println!("Hot sensors: {:?}", hot);

    // Compact
    db.compact()?;

    Ok(())
}
```
