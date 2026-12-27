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
  `listen_after`/`tail_stream_after`, filtered pipeline `subscribe`, and memory helpers (`remember`, `recall`,
  `recall_filtered`, `forget`, `history`).
- `liven::executor::execute_query_stream` / `execute_query_stream_after` —
  embedded live pipeline streams; `after_sequence` resumes strictly after a
  durable `sequence_id` instead of scanning current state. Resume with the same
  query and visibility from the last processed event, not from server lag progress.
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

## Native connection lifecycle

`connect` opens plaintext TCP (optional `?auth_key=…`); `connect_with_id`
explicitly supplies the auth key and `connect_with_auth_mode` selects `none` or
`auth_key`. None loads server configuration. Ordinarily `query` and `run` issue
one request at a time, returning records or the server error code and message.
`insert`, `upsert`, and their batch variants await the storage acknowledgement;
its durability follows server settings. A timeout or disconnect can leave a
write's outcome unknown. Cancellation of an in-flight request closes the
connection. The client does not reconnect or retry automatically.

### Native TLS

With `tls`, load trusted CA certificates into a `tokio_rustls::rustls::RootCertStore`
and use `LivenClient::connect_tls(addr, server_name, roots, identity)`. The
`server_name` is a Rustls `ServerName<'static>` matching the certificate identity,
not necessarily the dial address. For mTLS, `identity` is `Some((chain, private_key))`
using Rustls DER types; `rustls_pemfile` can load them from PEM. The server's ZTNA
policy determines which certificate identities are authorized. The TLS client
uses the same query/subscription methods, sends no auth-key frame, and cannot
fall back to plaintext.

### Native subscriptions

`listen` tails new records; `listen_after` replays retained records strictly
above a sequence then follows live. Use `subscribe(&pipeline.build_listen())`
for a matching-state scan plus live updates or
`subscribe(&pipeline.build_listen_after(sequence))` for filtered durable replay.
A subscription owns its connection: use another for queries/writes and drop the
stream to cancel. No separate acknowledgement or replay-complete frame is sent;
success means only that the request was transmitted. The first item may be a
setup error. Terminal errors close the socket and are followed by end of stream.

Initial state is not an atomic snapshot or replay. Do not checkpoint a partial
scan. Filtered sequences need not be contiguous. Resume from the last fully
processed `u64` sequence with the same query and visibility and deduplicate;
there is no exactly-once guarantee. Lag terminates delivery. Replay can fail if
the cursor is ahead of the log, retention or compaction removed needed frames,
or the result exceeds `limits.max_scan_results`. `subscribe_sync` on embedded
`Liven` is a one-shot wait, not a continuous subscription.

## Documentation

- Full Rust API reference: <https://docs.rs/liven>
- LivenDB documentation site: <https://livendb.tech/docs>
