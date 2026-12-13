# Agent memory

LivenDB stores memories for AI agents: remember a fact with its embedding,
recall the closest memories by meaning, forget them, and look back at what an
agent knew at any moment.

LivenDB does not compute embeddings. Pass the vector from your embedding model
(any dimension; one dimension per memory store).

## Embedded (Rust)

```rust
use liven::Liven;
use liven::memory::NewMemory;
use serde_json::json;

let db = Liven::open("./data")?;
let memory = db.memory(&["acme", "agent-7"]);          // namespace = tenant / agent

let id = memory.remember(
    NewMemory::new("Prefers a window seat", embedding)  // Vec<f32>
        .metadata(json!({ "source": "chat" }))
        .ttl_ms(30 * 24 * 3600 * 1000),                 // optional expiry
)?;

let hits = memory.recall(&query_embedding, 5)?;       // best first, with score
let facts = memory.recall_filtered(&query_embedding, 5, |m| {
    m.metadata.as_ref().and_then(|v| v["source"].as_str()) == Some("chat")
})?;
let then = memory.recall_as_of(&query_embedding, 5, timestamp_ms)?;
memory.history(&id)?;                                 // every version
memory.forget(&id)?;
memory.forget_expired()?;
db.shred_tenant("acme")?;                             // erase a tenant for good
```

## HTTP

Log in first (`POST /api/system/auth/login`) and send the session cookie or
`Authorization: Bearer <session>`. With `security.mode = "none"` no session is
needed.

| Endpoint | Body | Needs |
|---|---|---|
| `POST /api/memory/remember` | `{namespace, stream?, text, embedding, metadata?, ttl_ms?, id?}` → `{id}` | write |
| `POST /api/memory/recall` | `{namespace, stream?, embedding, k?, as_of_ms?}` → `{results: [{id, text, score, metadata, remembered_ms, expires_ms}]}` | read |
| `POST /api/memory/forget` | `{namespace, stream?, id}` → `{forgotten}` | delete |

`namespace` is a path such as `["acme", "agent-7"]`; `stream` defaults to
`memories`; `k` defaults to 5 (max 1000).

## How it works

- Each memory is an ordinary record in the namespace's memory stream: text,
  the embedding as an int8 vector (L2-normalised, scaled to ±127), metadata,
  the time it was remembered and an optional expiry. Encryption, integrity
  anchors, backups and `history()` all apply.
- Recall uses an HNSW graph index (M = 16, ef_construction = 128,
  ef_search = 64) instead of scoring every memory. A filter runs inside the
  search, so filtered-out memories do not reduce the result count. Every hit is
  re-checked against its record, so memories deleted, expired, retained away or
  shredded by any path are never returned.
- The index lives in memory and is rebuilt from the records the first time a
  store is used after a restart (one pass over the stream).
- `recall_as_of` scores the versions that were current at that time; it does
  not use the index and is limited by `limits.max_scan_results` history frames.

## Limits

- Write memory streams through this API. Records added to a memory stream by
  other means are not in the index until `MemoryStore::rebuild_index()`.
- The index costs roughly `dimensions + 200` bytes per memory in RAM.
- No MCP server yet: MCP tools receive text, so a server would also need an
  embedding model or provider, which is a separate decision.
