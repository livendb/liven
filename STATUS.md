# LivenDB — Status Note

**As of 2026-12-12, branch `phase2-restore`, version `0.2.0` (unreleased).** Each claim below
was checked against the source in this branch unless it is marked **not re-measured**. The
previous note (0.1.4, October) is in git history.

---

## 1. Snapshot

|                  |                                                                                         |
| ---------------- | --------------------------------------------------------------------------------------- |
| Language         | Rust 2024 edition                                                                       |
| Version in tree  | `0.2.0` (`Cargo.toml`), unreleased                                                      |
| Binary           | one `liven` binary; build it with `--features full` (server, TUI, TLS, crypto, PQC)    |
| Library          | default features = pure-Rust embedded engine + integrity signing                        |
| Tests            | 57 integration test files; all pass with all features, default features and none       |
| CI               | fmt, all-feature clippy `-D warnings`, three feature-set test runs, `cargo audit`, a release build that must contain server and crypto, cross-builds |
| Topology         | single node: one process, one data directory. No replication, sharding or failover     |

---

## 2. Architecture

- **Storage**: append-only segments with a versioned v2 header (v3 adds a sealed footer when
  metadata is encrypted). Every frame carries a CRC; segments are hash-chained into an
  integrity log with signed anchors.
- **Write path**: group commit; a write is acknowledged only after `fsync`. `sync_mode =
  "always"` is the only production setting. After an `fsync` failure the engine refuses further
  writes rather than continuing in an unknown state.
- **Index**: lock-free skip list keyed by namespace + stream + key, with per-namespace RAM
  accounting and an optional per-namespace quota. Snapshots speed up restart.
- **Recovery**: replays segments; torn tails are salvaged or refused (`--repair`), never truncated
  silently. Strict mode refuses to open on any recovery action.
- **Compaction and retention**: rewrite live records, drop expired segments; both take the backup
  lock only around unlinks.
- **Backups**: hot backup with a ~0.2 ms write barrier, content-addressed objects, signed
  manifests; verified restore (verify first, strict recovery, atomic install). Shredded tenants
  stay shredded across restore via the shred ledger (`docs/backup.md`).

---

## 3. Security

- **Encryption at rest** (`crypto`): XChaCha20-Poly1305, per-tenant data keys wrapped by a
  master key (local file or HashiCorp Vault Transit). Each frame's AEAD binds its header, key
  index, stream, key and namespace. Server default `mode = "auto"`: new data folders are
  encrypted (metadata included), existing plaintext folders keep their setting. The embedded
  library keeps encryption off unless configured.
- **Crypto-shredding**: `Liven::shred_tenant`, query `shred_tenant("<tenant>")` (admin),
  `liven shred-tenant <tenant> --yes`; kept across restore by a signed shred ledger.
- **Key rotation**: tenant data keys (`rotate_tenant_key`, `liven keys rotate-tenant`) and the
  local master key (`liven keys rotate-master`, crash-safe). See `docs/key-rotation.md`.
- **Post-quantum** (`pqc`, in `full`): hybrid Ed25519 + ML-DSA-65 signing for integrity
  anchors, backup manifests and shred-ledger entries (default for new keys); hybrid
  X25519 + ML-KEM-768 master-key recovery export.
- **Authentication**: auth keys (BLAKE3-hashed) with four roles; browser sessions in an
  `HttpOnly; SameSite=Lax` cookie with 30-minute idle and 8-hour absolute expiry; live revocation
  closes connections within ~500 ms. mTLS (ZTNA) maps client certificates to keys.
- **Network limits** (native protocol): frame cap (`server.max_frame_mb`, 64), authentication
  within `server.auth_timeout_secs` (10), at most `server.max_pending_connections` (256)
  unauthenticated connections, non-blocking accept.
- **Transport**: production refuses to start without TLS unless
  `server.allow_insecure_transport = true` (the Docker image sets it; see `docker/liven.toml`).
- **HTTP**: no CORS unless `server.cors_allowed_origins` lists origins; browser requests from
  other origins (including WebSocket upgrades) are refused; with `security.mode = "none"` the Host
  must be loopback (DNS-rebinding guard); security headers and a CSP on every response; no
  session tokens in URLs.
- **Queries**: hostile input cannot panic the process (release builds use `panic = "abort"`);
  the parser is mutation-fuzzed in `tests/query_panic_tests.rs`.

---

## 4. Agent-memory building blocks

Present (`docs/agent-memory.md`): `Liven::memory(namespace)` with remember / recall /
recall_filtered / forget / history / recall_as_of, per-memory expiry, f32 embeddings (stored
as int8), an HNSW index with filtering inside the search, and HTTP endpoints
`/api/memory/{remember,recall,forget}`. Also: namespaces with per-namespace RAM quota,
brute-force `vector_search` in the query language, live subscriptions, crypto-shredding.

Not yet built: an MCP server (needs an embedding source), memory operations in the native
query language and client libraries, a persisted index (it is rebuilt on first use).

---

## 5. Performance

**Not re-measured on 0.2.0** except where dated. Indicative numbers from the October CI run
(GitHub `ubuntu-latest`, Criterion medians): point lookup ~1.7 µs, append (fsync-bound) ~0.7 ms,
batch of 500 ~0.72 ms, reads ~1M ops/s from 4 threads.

Measured 2026-12-09 on a 2-vCPU Linux VM (`bench-results/2026-12-09-linux-x86_64-*.md`):
hot-backup barrier ~0.2 ms with one 285–386 ms write stall per 1 GB backup; encrypted lookups
add ~2.8 µs (AVX2 Poly1305 backend).

---

## 6. Known limits and open items

- Single node only. A second process opening the same data directory is refused (`LOCK` file).
- `server.idle_timeout_secs` defaults to 0 (idle authenticated connections stay open).
- Without `[backup] root` a shred reaches an older backup target only at its next backup;
  deleting shred-ledger entries is not detectable from the ledger itself. Keep the backup root
  on write-once storage (S3 Object Lock / WORM) or restricted to the LIVEN service account.
- Runtime `set_stream_retention` changes are in memory; configure retention in `liven.toml` /
  `LivenConfig` to make it permanent. Retention is per stream name across all namespaces.
- `storage.rs` is ~8,500 lines and holds two near-duplicate scan paths.
- The TUI has no automated tests beyond compilation.

---

## 7. Reproducing

```sh
cargo test --all-features --lib --tests          # full suite
cargo clippy --all-features --lib --tests -- -D warnings
cargo build --release --features full            # server binary
cargo bench                                      # microbenchmarks
```
