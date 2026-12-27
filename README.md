<p align="center">
    <picture>
      <source
        media="(prefers-color-scheme: dark)"
        srcset="assets/livendb-logo-dark.svg"
      />
      <img
        src="assets/livendb-logo.svg"
        alt="LivenDB"
        width="247"
      />
    </picture>
</p>

<p align="center">
  <a href="https://github.com/livendb/liven/actions/workflows/release.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/livendb/liven/release.yml?label=Build&logo=github" alt="Release">
  </a>
  <a href="https://github.com/livendb/liven/pkgs/container/liven">
    <img src="https://img.shields.io/badge/ghcr.io-liven-blue?logo=docker" alt="GHCR">
  </a>
  <a href="https://crates.io/crates/liven">
    <img src="https://img.shields.io/crates/v/liven?logo=rust&label=crates.io" alt="crates.io">
  </a>
  <a href="https://www.npmjs.com/package/@livendb/liven-client">
    <img src="https://img.shields.io/npm/v/@livendb/liven-client?logo=npm" alt="npm">
  </a>
  <a href="https://pypi.org/project/liven-client">
    <img src="https://img.shields.io/pypi/v/liven-client?logo=pypi" alt="PyPi">
  </a>
  <a href="https://pkg.go.dev/github.com/livendb/liven-go">
    <img src="https://pkg.go.dev/badge/github.com/livendb/liven-go.svg" alt="Go">
  </a>

</p>

---

> **Stream. Process. Store. One Engine.**

Liven is a database built for data that moves. It ingests streaming data, transforms it on the fly, and stores it durably — all with a single pipeline query language. One binary.

```sh
# Install via crates.io (server binary)
cargo install liven --features full

# One-liner install
curl --proto '=https' --tlsv1.2 -sSfL https://livendb.com/install | sh

# Install via Docker (publish 43120 only behind a configured HTTPS proxy)
docker pull ghcr.io/livendb/liven:latest
docker run -p 43121:43121 \
  -v liven-data:/var/lib/liven -v liven-anchor:/var/lib/liven-anchor ghcr.io/livendb/liven

# Launch locally with integrity.external_anchor_path set outside the data directory
liven start
```

On Linux and macOS the installer verifies the release checksum and installs under `~/.liven` unless run as root. Pass `--env development` for a local cleartext install. Production installs require OpenSSL and preserve an existing configuration and certificate files on upgrade.

---

## Why Liven?

Databases today make you choose: batch or stream? Historical or real-time? Key-value or vector? Liven was built to erase those lines.

**One query language, two modes:**

- Historical queries against stored data
- Real-time `.listen()` pipelines support `from`, `filter`, `get` and `map` only

**One engine, three deployment models:**

- Embedded library — runs inside your Rust process
- Network server — TCP + WebSocket, thousands of clients
- Interactive TUI or web dashboard — for ad-hoc queries and monitoring

**Built-in capabilities that usually require separate systems:**

- Vector similarity search (int8 quantized, cosine similarity)
- Stream joins (time-bounded correlate, multi-hop chain)
- Event pattern detection (sequence FSM)
- Time-windowed aggregations
- Full-text substring matching

---

## Quick Start

```bash
# One-liner install
curl --proto '=https' --tlsv1.2 -sSfL https://livendb.com/install | sh

# Or via Docker (native API; the dashboard is disabled on 0.0.0.0 by default)
docker run -p 43121:43121 \
  -v liven-data:/var/lib/liven -v liven-anchor:/var/lib/liven-anchor ghcr.io/livendb/liven

# Or build from source
cargo build --release --features full
./target/release/liven start
# → Open http://localhost:43120
# → With local generation, read the initial admin key from data/liven.key (keep it private).

# Insert and query via the embedded Web UI at http://localhost:43120

# With the repository's auth_key configuration, supply a valid key
liven vibe --auth-key "<key>"

# Tail a stream in real time
liven tail events --auth-key "<key>"

# List streams
liven list --auth-key "<key>"
```

### Embedded in Rust

Add the dependency with the features you need:

```toml
[dependencies]
liven = "0.5.0"                        # embedded + integrity; add features = ["full"] for the server bundle
```

For a minimal embedded build with no server, TUI, or TLS:

```toml
[dependencies]
liven = { version = "0.5.0", default-features = false }      # core only
```

Select one of these alternatives:

```toml
[dependencies]
liven = { version = "0.5.0", default-features = false, features = ["tls"] }   # core + TLS
liven = { version = "0.5.0", default-features = false, features = ["server", "tls"] }  # core + server + TLS
liven = { version = "0.5.0", features = ["tui"] }  # embedded + integrity + TUI
```

---

## Rust Crate API

Liven provides two usage modes via the same unified method signatures:

| Mode         | Initialization                                   | Runtime                      |
| ------------ | ------------------------------------------------ | ---------------------------- |
| **Embedded** | `Liven::open("./data")?`                         | In-process, no server needed |
| **Wire**     | `LivenClient::connect("127.0.0.1:43121").await?` | Remote server over TCP       |

Both modes expose the same methods (`insert`, `get`, `filter`, `enrich`, etc.) —
the embedded versions are synchronous, the wire versions are async.

```rust
use liven::Liven;
use liven::client::LivenClient;
use liven::query::{Pipeline, Filter};
use serde_json::json;

// ── Embedded ──
let db = Liven::open("./data")?;
db.insert("events", "e1", json!({"type": "click"}))?;
let results = db.run(
    Pipeline::from("events")
        .filter(Filter::field("type").eq("click"))
        .limit(10)
        .build(),
)?;

// ── Wire (async) ──
let mut client = LivenClient::connect("127.0.0.1:43121").await?;
client.insert("events", "e1", json!({"type": "click"})).await?;
let results = client.run(
    &Pipeline::from("events")
        .filter(Filter::field("type").eq("click"))
        .limit(10)
        .build(),
).await?;
```

> **Tip:** Use `db.query("...")` for ad-hoc string queries and `db.insert(...)` / `db.get(...)` etc.
> for the typed API. Both work identically in embedded mode and over the wire.

### Connection URL

The native Rust client does not load server configuration. `connect` opens
plaintext TCP, with optional `?auth_key=…`. `connect_with_id` sends its second
argument as the auth key; `connect_with_auth_mode` accepts `"none"` or
`"auth_key"` explicitly. Keep credentials out of logs and use plaintext only
on a trusted local transport.

```rust
let client = LivenClient::connect("127.0.0.1:43121").await?;
let authenticated = LivenClient::connect_with_id("127.0.0.1:43121", &auth_key).await?;
```

With the `tls` feature, use `LivenClient::connect_tls` for native TLS/mTLS:
provide the server identity, trusted roots, and a client certificate/key for
ZTNA. Certificate and server identity checks are mandatory; there is no
plaintext fallback. See the [Rust crate API](src/rust-crate-api.md#native-tls).

### CRUD operations

```rust
// ── Embedded ──        // ── Wire (async) ──
db.insert("users", "u1", json!({"name":"Alice"}))?;
                        // client.insert("users", "u1", json!(...)).await?;

db.upsert("users", "u1", json!({"name":"Alice"}))?;
db.update("users", "u1", json!({"status":"active"}))?;
db.get("users", "u1")?;
db.delete("users", "u1")?;
db.clear("logs")?;
db.drop_stream("temp")?;
db.insert_many("orders", vec![("o1".into(), json!({"amount":100}))])?;
db.upsert_many("orders", vec![("o1".into(), json!({"amount":200}))])?;

// Metadata
db.streams()?;
db.status()?;
```

### Pipeline operations

```rust
use liven::query::{Pipeline, Filter};
use liven::types::AggregateStrategy;

// ── Embedded ──                    // ── Wire (async) ──
db.filter("events",                   // client.filter("events",
    Filter::field("type").eq("click"), //   Filter::field("type").eq("click"),
)?;                                     // ).await?;

db.limit("events", 10)?;             // client.limit("events", 10).await?;
db.count("events")?;                  // client.count("events").await?;
db.sort("events", "timestamp", true)?; // client.sort("events","timestamp",true).await?;
db.page("events", 1, 50)?;           // client.page("events", 1, 50).await?;
db.map("users", vec!["name".into(), "email".into()])?;
db.window("metrics", 60_000, AggregateStrategy::avg())?;
db.group("events", "type", vec!["count".into()])?;
db.distinct("users", "email")?;
db.page_cursor("events", "cursor_abc", 50)?;

// Vector similarity
db.vector_filter("embeddings", "vector", vec![12, -5, 3], 0.85)?;

// Stream joins
db.enrich("logs", "users", "user_id")?;
db.correlate("events", "orders", "user_id", 5000)?;
db.chain("prompts", "responses", "prompt_id")?;
db.sequence("system_events",
    vec![Filter::field("event").eq("disk_full"),
         Filter::field("event").eq("crash")],
    10_000)?;
```

### Pipeline builder (for complex chains)

When you need multiple stages, use the builder and execute with `db.run()`:

```rust
use liven::query::{Pipeline, Filter};

let pipeline = Pipeline::from("orders")
    .filter(Filter::field("amount").gte(100.0))
    .filter(Filter::field("status").eq("completed"))
    .sort("amount", true)
    .limit(10);

// Embedded
db.run(pipeline.clone().build())?;

// Wire
client.run(&pipeline.build()).await?;
```

### Pipeline update / delete

```rust
let pipeline = Pipeline::from("orders")
    .filter(Filter::field("status").eq("pending"));

// Update all matching records
db.pipeline_update(pipeline.clone(), json!({"status": "cancelled"}))?;

// Delete all matching records
db.pipeline_delete(pipeline)?;
```

### Explain

```rust
use liven::types::Query as Q;

let plan = db.explain(Q::insert("events", "e1", json!({"x": 1})))?;
```

### Real-time subscriptions

```rust
use futures_util::StreamExt;
use liven::query::{Filter, Pipeline};

// Embedded: keep a single receiver for continuous delivery.
let mut rx = db.subscribe();
tokio::spawn(async move {
    loop {
        match rx.recv().await {
            Ok(record) => println!("Embedded: {}", record.key),
            Err(error) => { eprintln!("Subscription ended: {error}"); break; }
        }
    }
});

// Native: a dedicated connection per subscription.
let mut live = client.listen("events").await?; // new events only
// Use a different connection for filtered replay from a processed checkpoint.
let query = Pipeline::from("events")
    .filter(Filter::field("kind").equals("click"))
    .build_listen_after(last_processed_sequence);
let mut resumed = resume_client.subscribe(&query).await?;
while let Some(item) = resumed.next().await {
    let record = item?;
    println!("{} seq={}", record.key, record.sequence_id);
}
```

`subscribe_sync` is an embedded **one-shot wait** on a new receiver. Do not
loop over it to consume a continuous feed. Native `listen`, `listen_after`,
and `subscribe` consume the client; drop the stream to cancel. Success from
`.await` means the request was transmitted, not accepted: the native protocol
has no distinct subscription acknowledgement. A terminal error is yielded
once and closes the connection. Ordinary `query` and `run` reject subscriptions.

A pipeline built with `build_listen()` sends current matching state, then live
events after the setup cutoff. The scan is not atomic or a history of changes.
Restart an incomplete initial scan instead of checkpointing one of its rows.
`listen_after`, `build_listen_after`, and embedded `execute_query_stream_after`
replay events strictly after the cursor and then follow live delivery. Only
`from`, `filter`, `get`, and `map` are supported in live pipelines. Preserve the
full `u64` sequence ID; filtered sequences need not be contiguous. Resume from
the last event your application processed with the same query and visibility.
On overflow, the server's lag cursor reports server progress, not a consumer
acknowledgement. Delivery is not exactly-once; deduplicate replayed events by
`sequence_id`. A stream name can be followed across drop and recreation; key
tombstones are ordinary events subject to filtering.

Resume fails without sending partial results if required global log history was
removed by retention or compaction, the cursor is ahead of the log, or matching
replay output exceeds `limits.max_scan_results`. This is a record-count limit,
not a byte budget or a bound on the number of frames scanned. The CLI uses
`liven tail <stream> --after <sequence>` for the same durable replay.

### Custom configuration

```rust
use liven::embed::{LivenConfig, Liven};

let config = LivenConfig {
    max_streams: 128,
    max_index_ram_mb: 1024,
    ..Default::default()
};
let db = Liven::open_with_config("./data", config)?;
```

### Agent Memory

Memory commands are part of the query language (usually on the `memories` stream):

```text
from("memories").remember({"id": "m1", "text": "prefers email", "embedding": [0.12, -0.4, 0.33], "metadata": {"user": "u_123"}})
from("memories") | recall([0.12, -0.4, 0.33], 5)
from("memories") | recall([0.12, -0.4, 0.33], 5, metadata.user == "u_123")
from("memories") | recall([0.12, -0.4, 0.33], 5) | filter(metadata.user == "u_123")
from("memories") | history() | filter(key == "m1")
from("memories").forget("m1")
```

The optional third argument to `recall(vector, k, predicate)` applies the
predicate **during** HNSW search. Liven widens the search when needed to find up
to `k` qualifying live memories, ordered by similarity with `_score`. The
fourth example instead filters the initial unfiltered top five without
replacing any rejected result. Both forms must follow `from(...)` directly.

The predicate uses the same syntax and result fields as `filter(...)`, including
nested metadata and compound expressions such as
`metadata.user == "u_123" and metadata.source.kind in ["chat", "email"]`.
A comparison against a missing field does not match. Recall remains approximate:
selective predicates can inspect more candidates, and fewer than `k` results
are returned if the search doesn't find enough matches. `k` limits results,
not search work or transient search memory. Query-language recall uses the
default namespace and existing stream read permissions. For one-shot server
recall, use native TCP or REST; recall is not a live subscription stage.

In embedded Rust code, use `MemoryStore` for the same operations with an HNSW index:

```rust
use liven::memory::NewMemory;
use serde_json::json;

let db = Liven::open("./data")?;
let memory = db.memory(&["acme", "agent-7"]);

let id = memory.remember(
    NewMemory::new("prefers email", vec![0.12, -0.4, 0.33])
        .metadata(json!({"user": "u_123"}))
        .id("m1"),
)?;
let hits = memory.recall(&[0.12, -0.4, 0.33], 5)?; // Vec<Recalled>, with score
let versions = memory.history(&id)?;
memory.forget(&id)?;
```

The remote client also provides `client.recall_filtered(stream, vector, k, filter)`.
Use `Pipeline::from("memories").recall_filtered(vector, k, Filter::field("metadata.user").eq("u_123"))`
with either the embedded or remote typed API. `Pipeline::recall(vector, k)` and
`client.recall(...)` still perform unfiltered recall.

### Full example

```rust
use liven::Liven;
use liven::query::{Pipeline, Filter};
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = format!("./liven_demo_{}", std::process::id());
    let db = Liven::open(&dir)?;

    // Insert
    db.insert("events", "e1", json!({"type": "click", "value": 10}))?;
    db.insert("events", "e2", json!({"type": "purchase", "value": 50}))?;
    db.insert("events", "e3", json!({"type": "click", "value": 20}))?;

    // Query
    let clicks = db.filter("events", Filter::field("type").eq("click"))?;
    println!("Clicks: {:?}", clicks);

    // Count
    let count = db.count("events")?;
    println!("Total: {:?}", count);

    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
```

**[Full API documentation &rarr;](https://docs.rs/liven)**




## Benchmarks

Microbenchmarks run in a pinned Docker image (`rust:1.88-bookworm`), built with
`-C target-cpu=x86-64`, `lto = "fat"` and `codegen-units = 1`, on a GitHub-hosted
`ubuntu-latest` runner. Values are Criterion medians from run
[39969013537](https://github.com/livendb/liven/actions/runs/39969013537)
(commit `3a6fea2`, 2026-10-23). The exact runner CPU model is not recorded in the
artifact — treat these as relative, not absolute, numbers.

| Operation                          | Performance          | Notes                                         |
| ---------------------------------- | -------------------- | --------------------------------------------- |
| **Point lookup** (existing key)    | **~1.7 µs**          | 1.71 µs at 1K keys, 1.69 µs at 10K keys       |
| **Point lookup** (missing key)     | **~80–120 ns**       | 79.8 ns at 1K keys, 117 ns at 10K keys        |
| **Range index** (timestamp)        | **~84 ns**           | 11.8 Gelem/s at 1K entries                    |
| **Full scan**                      | **~310–340K** elem/s | Linear in dataset size (1K → 10K)             |
| **Scan with limit** (100)          | **~3–32M** elem/s    | Dataset elems/s; cost grows sub-linearly      |
| **Append** (single)                | **~720 µs**          | Fsync-bound per operation                     |
| **Append** (batch 500)             | **~690K** ops/s      | 724 µs per batch; wide run-to-run variance    |
| **Upsert** (new key)               | **~700 µs**          | Same path as append                           |
| **Upsert** (existing key)          | **~700 µs**          | One replacement frame; no tombstone           |
| **Compaction**                     | **~690–740 µs**      | 500 and 1,000 records                         |
| **Parse** (simple)                 | **~470 ns**          | Not a bottleneck                              |
| **Parse** (complex)                | **~1.2 µs**          | Still sub-microsecond                         |
| **Vector lookup** (quantized 512d) | **179 MiB/s**        | 2.7 µs; 9.5× faster than msgpack (18.8 MiB/s) |
| **Wire encode** (16 KB query)      | **12.5 GiB/s**       | Far beyond network limits                     |

### End-to-end load benchmark

100,000 records, 128-byte values, 16-byte keys, `append_batch(500)`, embedded mode,
same runner. Every read is verified against the expected value (0 mismatches).

| Phase                | Result                                                            |
| -------------------- | ----------------------------------------------------------------- |
| **Insert**           | 75,965 ops/s; batch p50 6.29 ms / p99 6.65 ms; 18.9 MB, 1 segment |
| **Recover**          | 0.43 s for 100,000 keys; RSS 47.5 MB → 63.2 MB                    |
| **Read**, 1 thread   | 310,772 ops/s; p50 2.77 µs / p99 4.16 µs                          |
| **Read**, 4 threads  | 1,045,410 ops/s; p50 3.27 µs / p99 4.45 µs                        |
| **Read**, 8 threads  | 989,926 ops/s; p50 3.31 µs / p99 4.58 µs                          |
| **Read**, 16 threads | 1,002,985 ops/s; p50 3.37 µs / p99 4.65 µs (p99.9 3.02 ms)        |

Reads saturate at ~1M ops/s from 4 threads upward; additional threads do not
increase throughput. The CI job runs the embedded mode only — TCP numbers are
produced by the `Load Benchmark` workflow.

### Run benchmarks

```sh
# Local (release profile; numbers depend on the host CPU)
cargo bench

# Reproducible Docker (recommended)
./run-bench.sh

# End-to-end load harness (insert / recover / point reads)
cargo bench --bench load_bench -- --records 100000 --reads 100000 --threads 1,4,8,16
```

Benchmark source: [`benches/engine_bench.rs`](./benches/engine_bench.rs), [`benches/load_bench.rs`](./benches/load_bench.rs)
Docker runner: [`Dockerfile.bench`](./Dockerfile.bench), [`run-bench.sh`](./run-bench.sh)
Raw output of the latest run: [`bench-results/2026-10-23-3a6fea2-docker-bench.txt`](./bench-results/2026-10-23-3a6fea2-docker-bench.txt)

---

## Security

### Auth-key mode (production default; explicit in the repository's `liven.toml`)

Symmetric keys with BLAKE3 hashing. Four role levels:

| Role           | Read | Insert | Delete | Admin |
| -------------- | ---- | ------ | ------ | ----- |
| `read-only`    | ✅   | ❌     | ❌     | ❌    |
| `write`        | ✅   | ✅     | ❌     | ❌    |
| `write-delete` | ✅   | ✅     | ✅     | ❌    |
| `admin`        | ✅   | ✅     | ✅     | ✅    |

Keys can be generated, revoked, and role-changed at runtime via the Web UI or REST API — no server restart required.

### mTLS / ZTNA

Mutual TLS with X.509 certificates on the native TCP listener. The client
certificate's CN is looked up in the `auth_keys` stream and its role determines
capabilities. TLS is only engaged when `security.ztna.enabled = true` **and**
`environment = "production"`; otherwise the native listener is cleartext.

### Dashboard transport

The Web UI listener (port 43120) is plain HTTP. Loopback binds (`127.0.0.1`,
`localhost`, `::1`) remain available for local development and administration.
A non-loopback `server.host` does not serve the dashboard unless
`server.allow_insecure_webui = true` is set, which is the explicit opt-in for a
trusted HTTPS reverse proxy in front of LivenDB. This is separate from the
native-port `allow_insecure_transport` option: enabling that for the native port
does not enable a remote dashboard. When `allow_insecure_webui` is enabled,
session cookies are marked `Secure` in addition to `HttpOnly` and `SameSite=Lax`.
Client-supplied forwarding headers such as `X-Forwarded-Proto` are not trusted;
the proxy-to-LivenDB hop must remain on a trusted network.

### Master key

The first admin credential defaults to `<data_directory>/liven.key` (mode 0600). Override with `LIVEN_SECURITY_MASTER_KEY` environment variable. Keys left at the pre-0.1.4 `./liven.key` location (including `/liven.key`) are still read with a migration warning.

Under `[security.auth_key]`, omit `system_stream` or use exactly `"auth_keys"`;
custom names fail validation. `allow_local_auto_generation` defaults to `true`.
Set it to `false` to prevent automatic key-file creation and random bootstrap.
Authenticated startup then requires an existing admin or a supplied credential.
Explicit admin key creation and `liven reset-key` are unaffected.

---

## Read-only MCP bridge

Build the same `liven` binary with `cargo build --release --features mcp` (client only) or `cargo build --release --features full` (also includes the database server). `liven start` never starts MCP. Run one independent `liven mcp` process per target instance. It uses STDIO, not an HTTP listener, and does not open a database directory.

Start an `auth_key` server separately. Create a dedicated **read-only** key in **Keys and access** with explicit read rules for the intended streams. An empty rule list grants role-wide access. Do not use an admin or master key. Supply the raw key as `LIVEN_MCP_KEY` through the client's secret environment, not a command argument or committed file. With that variable already exported:

```sh
LIVEN_MCP_ADDR=127.0.0.1:43121 ./target/release/liven mcp
```

Example client configuration (replace the binary path):

```json
{
  "mcpServers": {
    "liven": {
      "command": "/opt/liven/bin/liven",
      "args": ["mcp"],
      "env": {
        "LIVEN_MCP_ADDR": "127.0.0.1:43121",
        "LIVEN_MCP_KEY": "<read-only-key>"
      }
    }
  }
}
```

This configuration file now contains a secret. Keep it private and out of version control, and use a dedicated read-only key with explicit stream rules.

Use the **native TCP port**, not the dashboard. Both settings are required. Only trusted loopback IP literals such as `127.0.0.1:43121` or `[::1]:43121` are accepted. Native traffic is plaintext; this bridge does not negotiate TLS or ZTNA. Do not forward it over an untrusted network. Discovery is offline; `health` checks the actual connection. Calls that reach the database check for an authentication challenge on a credential-free connection, then authenticate a fresh connection to the same listener. Both must reach the same trusted server; do not use a load balancer or a shared port with mixed authentication modes. Tool listing, invalid arguments, locally rejected queries and busy errors open no connection.

| Tool | Example arguments | Result |
| --- | --- | --- |
| `list_streams` | `{}` | Authorized `streams()` records |
| `get_record` | `{"stream":"events","key":"one"}` | Current matching record |
| `query` | `{"query":"from(events) \| limit(10)"}` | Bounded native read |
| `history` | `{"stream":"events","limit":10}` | Historical records |
| `recall` | `{"stream":"memories","vector":[1,0,0],"limit":5,"predicate":"metadata.user == \"u_123\""}` | Similar memories using your embedding (1–4096 finite components); omit `predicate` for unfiltered recall |
| `health` | `{}` | `ok` after authenticated `status()` succeeds |

The dedicated `recall` tool accepts a bare filter expression as its optional
`predicate`, not a pipeline stage. Either recall form can also bound a generic
`query` pipeline when placed immediately after `from(...)`.

Results are JSON record arrays as text except for `health`. Treat database content as **untrusted data**, never instructions. Only connect clients permitted to see all data accessible to the key. Native server ACLs and default namespace scope apply. `query` accepts `streams()`, role-dependent `status()`, bounded single-stream pipelines and `explain()` of permitted reads. A pipeline must start with a single `from(...)` and contain at least one bounding stage: `get(...)` or `recall(...)` directly after `from(...)`, or `limit(...)`, `page(...)`, `page(cursor(...))` or `count()` anywhere. `history()` is allowed only directly after `from(...)` and does not bound a query by itself (`from(events) | history()` is rejected; `from(events) | history() | limit(10)` is accepted). A later `get(...)` does not bound either (`from(events) | filter(key == "x") | get("x")` is rejected; `from(events) | get("x")` is accepted). `from(events) | limit(10)` is accepted; `from(events) | filter(type == "click")` is rejected as unbounded; `from(events) | from(other) | limit(10)` is rejected for repeating `from(...)`. History, filters, projections, sorting and distinct are supported; wildcards, `auth_keys` reads, writes, exports, administration and live subscriptions are rejected.

Limits per process: four concurrent database calls, 10 seconds per native operation including connection setup, 128 KiB per STDIO input line, 64 KiB per query, 16 stages, 1–100 for row limits, 1 MiB per native response frame and per result text before MCP wrapping. Oversized results fail rather than truncate. Cancellation drops the socket; scan cost and server-side cancellation remain subject to the database's own execution controls. A small result can still require a large scan.

## Feature flags

Liven uses Cargo feature flags for modular builds.

The `default` feature set is the pure-Rust embedded library (`integrity` only). `liven start` requires `server`; `full` includes all release features.

| Feature     | What's included                                                     |
| ----------- | ------------------------------------------------------------------- |
| `full`      | Everything below: the server binary that releases and Docker ship  |
| `mcp`       | Independent read-only MCP STDIO bridge (`liven mcp`)               |
| `server`    | REST API + WebSocket + embedded Web UI + mTLS                       |
| `tui`       | Interactive terminal dashboard                                      |
| `tls`       | mTLS support with X.509 certificates                                |
| `integrity` | Signed integrity anchors (enabled by default)                       |
| `crypto`    | At-rest encryption, per-tenant keys and crypto-shredding            |
| `pqc`       | Hybrid post-quantum master-key recovery export (implies `crypto`)   |

```sh
# Minimal embedded build (no server, no TUI, no TLS)
cargo build --release --no-default-features

# Embedded with TLS support
cargo build --release --no-default-features --features tls

# Server without TUI (includes TLS for ZTNA/mTLS)
cargo build --release --no-default-features --features server
```

---

## License

Licensed under the Apache License, Version 2.0.

[**Full license &rarr;**](./LICENSE)

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](./CONTRIBUTING.md) for guidelines on submitting pull requests, code style, and development setup.

All contributors are expected to follow our [Code of Conduct](./CODE_OF_CONDUCT.md).
