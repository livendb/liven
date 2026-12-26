# LivenDB Rust crate

`liven` is the Rust library for LivenDB. It can run the database embedded
in-process (`Liven`), or connect to a LivenDB server over the native wire
protocol (`LivenClient`). Query builders, filters and result types work the
same way in both modes.

The default features are the pure-Rust embedded engine plus integrity signing.
The `full` feature adds the server, TUI, TLS, at-rest encryption (`crypto`),
post-quantum signing (`pqc`), and the read-only MCP bridge (`mcp`).

## Main entry points

- `liven::Liven` (`liven::embed::Liven`) — open a data directory, run queries,
  use CRUD helpers, subscriptions, namespaces and the embedded memory store
  (`Liven::memory`, `Liven::memory_in`).
- `liven::client::LivenClient` — async TCP client with the same CRUD and
  pipeline helpers, `query`/`run`, `listen`/`tail_stream` plus sequence-resumable
  `listen_after`/`tail_stream_after`, and memory helpers (`remember`, `recall`,
  `recall_filtered`, `forget`, `history`).
- `liven::executor::execute_query_stream` / `execute_query_stream_after` —
  embedded live pipeline streams; `after_sequence` resumes strictly after a
  durable `sequence_id` instead of scanning current state. Resume with the same
  query and visibility from the last processed event or a reported lag cursor.
  Snapshot rows are not safe checkpoints for a partial snapshot. Resume fails
  before delivery if log history has a gap or matching records exceed
  `limits.max_scan_results` (a row count, not a byte limit).
- `liven::query::{Pipeline, Filter}` — typed query and filter builders.
  Execute with `Liven::run` / `LivenClient::run`, or send DSL through `query`.
  `Pipeline::recall_filtered(vector, k, filter)` corresponds to
  `recall(vector, k, predicate)`, which applies the predicate during HNSW search.
  `recall(vector, k) | filter(predicate)` still filters only the initial top `k`.
  Search is approximate and `k` limits results, not work. Use native TCP or REST
  for one-shot server recall; it is not a subscription stage.
- `liven::memory::{MemoryStore, NewMemory, Recalled, MemoryRecord}` — embedded
  semantic memory with an HNSW index.
- `liven::types::{Query, Record, DataValue}` — query definitions and result
  values.

## Minimal example

```rust,no_run
use liven::Liven;
use liven::query::Filter;
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Liven::open("./data")?;
    db.insert("events", "e1", json!({"type": "click"}))?;
    let rows = db.filter("events", Filter::field("type").eq("click"))?;
    println!("{} matching records", rows.len());
    Ok(())
}
```

Wire mode:

```rust,no_run
use liven::client::LivenClient;

async fn example() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = LivenClient::connect("127.0.0.1:43121").await?;
    let rows = client.query(r#"from("events") | limit(10)"#).await?;
    println!("{} records", rows.len());
    Ok(())
}
```

## Documentation

- Full Rust API reference: <https://docs.rs/liven>
- LivenDB documentation site: <https://livendb.tech/docs>
