# Changelog

All notable changes to LivenDB are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow semver.

## [0.7.0]

Zero-configuration first-run startup, deterministic configuration discovery,
secure bootstrap permissions, and clearer startup diagnostics. No storage,
query, wire-protocol, or SDK API changes; no migration is required for existing
configured deployments.

### Added

- Zero-configuration `liven start`: a new user needs no config file, data
directory, encryption key, or integrity anchor. Defaults resolve to the stable
user layout `~/.liven/{data,keys/master.key,anchor/latest.anchor}`,
independent of the working directory.
- Automatic external integrity anchor provisioning for genuinely new local
development databases. Existing databases keep their configured anchor and
fail closed if it is missing; production never auto-provisions.
- Deterministic configuration discovery: environment overrides > explicit
`--config`/`LIVEN_CONFIG` > project-local `liven.toml`/`liven.conf` > user
`~/.liven/liven.toml` > built-in defaults. Explicit configs do not inherit
unrelated project-local or user settings.
- Release smoke test covering install, zero-config startup, Web API
insert/retrieve, stop/restart persistence, and key/anchor reuse.
- First-run startup regression suite covering configuration precedence,
environment aliases, secure permissions, anchor/key lifecycle, production
strictness, concurrent startup, interrupted bootstrap, and restart persistence.

### Changed

- `liven start` loads configuration without side effects, validates
  configuration/security before persisting bootstrap files, takes the data
directory lock before cipher initialization, and creates the authentication
bootstrap key and first administrator only after listeners bind. A failed bind
no longer leaves an unshown credential; bootstrap failure rolls back a newly
created `liven.key`.
- Authentication bootstrap key generation is skipped when authentication is
  disabled or an administrator already exists.
- New data, key, and integrity anchor directories are created with `0700` on
  Unix and sensitive key files with `0600`; existing user-managed directory
  permissions are preserved.
- Startup summary clearly reports version, environment, resolved data directory,
  authentication mode, encryption status, integrity status, native address,
  Web UI address, and `Server ready` after initialization and listener binding.
  At-rest encryption keys, authentication bootstrap keys, and integrity anchors
  are distinguished in logs; internal key-loading details moved to `debug`.
- Automatic index RAM budget logs show the automatic 4096 MiB ceiling (for
  example `4096 MiB (automatic, capped from 6144 MiB)`); explicit budgets are
  always respected, including values above 4096 MiB and the legacy `16` value.
- Both installers now document the working `liven start` flow, correct
  authentication bootstrap messaging, and preserve existing config/security
  material. User config is auto-discovered from `~/.liven/liven.toml`.

### Fixed

- Documented `LIVEN_` and `LIVENDB_` environment overrides now work
  (`LIVEN_SECURITY__MODE`, `LIVEN_LIMITS__MAX_INDEX_RAM_MB`, and nested keys).
  Legacy `LIVEN__` / `LIVENDB__` prefixes remain accepted with deterministic
  alias precedence.
- Environment-variable presence detection no longer overwrites explicitly
  configured security modes or memory budgets with automatic defaults.
- Legacy no-config `./data` databases now produce actionable migration guidance
  instead of silently starting a new empty database in `~/.liven/data`.
- Existing `~/.liven/master.key` installations reuse the legacy at-rest key
  location rather than silently creating a new key.

### Compatibility

- Existing configured deployments, storage format, query semantics, wire
  protocol, and SDK APIs are unchanged. Existing explicit/project-local config
  discovery and legacy `./liven.key` / `/liven.key` locations remain supported.

## [0.6.0]

Hardened administrator-key bootstrap output, a native Rust client TLS and
subscription lifecycle, and an expanded benchmark campaign harness. No storage
format change or migration is required.

### Added

- Native TLS/mTLS for the Rust client with `LivenClient::connect_tls` when the
  `tls` feature is enabled. Certificate and server-identity verification are
  mandatory and there is no plaintext fallback.
- `LivenClient::subscribe` streams a filtered pipeline with
  `build_listen_after`, while `listen`, `listen_after`, and `tail_stream_after`
  consume the connection; drop the stream to cancel.
- Explicit client connection helpers `connect_with_id` and
  `connect_with_auth_mode`, keeping the native Rust client independent of
  server configuration files.
- Maintenance, subscription, security, load, and HNSW benchmark harnesses with
  an isolated campaign runner and workflow, plus published macOS ARM64
  results in the README.

### Changed

- The initial administrator key is shown once, only in an interactive terminal
  and only when this startup generated and persisted `liven.key`. Supplied,
  existing, and non-interactive startup credentials are never printed.
- `liven.key` creation uses atomic exclusive creation with `0600` permissions
  on Unix and reports the generated path through `AppConfig::load_with_metadata`.
- Subscription documentation now distinguishes snapshot scans from resumable
  replay, lag cursors from consumer acknowledgements, and embedded one-shot
  waits from continuous feeds.

### Fixed

- Fix Rust client request lifecycle handling so `query` and `run` bound each
  connection to one request at a time and reject streaming queries unless a
  streaming method is used.

## [0.5.0]

Resumable subscriptions, filter-aware memory recall, and a reusable HNSW
benchmark harness. No storage format change or migration is required.

### Added

- Resume durable events with `.listen(after(N))`, `tail("stream", after(N))`,
  or `liven tail <stream> --after N`. Rust clients can use `listen_after`,
  `tail_stream_after`, and the embedded `execute_query_stream_after` helper.
- Search for up to `k` qualifying memories with `recall(vector, k, predicate)`,
  the Rust `recall_filtered` client and query builder, or the read-only MCP
  recall tool's optional `predicate`. `recall(vector, k) | filter(predicate)`
  still filters only the initial top `k` results.
- Add the [HNSW Criterion benchmark guide](https://github.com/livendb/liven/blob/main/benches/README.md)
  and configurable warm, cold, reconstruction, insertion, filtered, and
  concurrent workloads.
  Accuracy is checked against exact search over stored quantized vectors;
  index accounting and process RSS are reported separately.

### Fixed

- Report broadcast lag and terminate affected subscriptions with a safe resume
  cursor instead of silently skipping events. Preserve the replay-to-live
  handoff and release resources on disconnect or cancellation.
- Recheck recalled records for replacement, deletion, or expiry before
  returning them. Stop cancelled recall cooperatively and do not publish a
  partially rebuilt HNSW index.
- Keep the shell installers aligned with the release ZIP archives and mandatory
  `SHA256SUMS` checks.

### Limits

- Delivery is not exactly-once. Resume with the same query and visibility;
  do not checkpoint a partially delivered state scan. Durable replay requires
  retained log history and is capped by `limits.max_scan_results` records.
- Recall remains approximate and non-transactional. Selective predicates can
  increase search work; `k` limits results, not work or temporary search memory.

## [0.4.2]

Maintenance release. No runtime, API or storage format changes.

### Changed

- Update the README workflow status badge to the `Release Liven` workflow.

## [0.4.1]

Initial read-only Model Context Protocol integration. No storage format changes.

### Added

- Optional `mcp` Cargo feature (included in `full`) using the official `rmcp`
  SDK. The same `liven` binary now exposes `liven mcp`, an independent STDIO
  process that connects to a running LivenDB instance over the authenticated
  native protocol. `liven start` does not start MCP, and MCP does not open the
  storage engine or database files directly.
- Read-only MCP tools: `list_streams`, `get_record`, `query`, `history`,
  `recall` and `health`.
- Structural read-only query validation over the existing query parser AST,
  including nested `explain()` queries and pipeline stages. Writes, destructive
  and administrative operations, protected-stream reads, exports and live
  subscriptions are rejected.
- Bounded MCP input, query, result and concurrency limits plus cancellation
  and a 10-second native operation timeout.

### Security

- `liven mcp` requires explicit `LIVEN_MCP_ADDR` and `LIVEN_MCP_KEY`
  configuration, accepts only loopback native addresses and verifies that the
  server requires authentication before sending the key. Existing role,
  stream-rule and namespace authorization still applies on the server.
- MCP reserves stdout for protocol messages, keeps credentials out of logs and
  tool results, returns generic errors and labels database records as
  untrusted data. Use a dedicated read-only key with stream-level permissions.

### Fixed

- `tests/generate_sample_data.rs` no longer opens the real `./data` directory
  during `cargo test`; it uses an isolated temporary directory unless
  `LIVEN_DATA_DIR` explicitly opts in to seeding a database path.

## [0.4.0]

Security, durability and resource-accounting release. It does not introduce a
new storage format version; existing data directories remain readable.

### Security

- Keep `auth_keys` as the fixed reserved authentication stream and reject
  custom `security.auth_key.system_stream` values. `allow_local_auto_generation`
  controls automatic local/random bootstrap, never explicit administrative
  operations or the security mode.
- Enforce reserved-stream access, indexed authentication lookup, session
  revocation, Host/Origin validation and fail-closed configuration across
  native, REST, WebSocket and CLI paths.
- Avoid logging CLI arguments and never echo a supplied bootstrap credential;
  a generated bootstrap key is displayed once.
- The installer verifies mandatory SHA-256 checksums, uses private temporary
  staging, requires OpenSSL for production certificates, preserves existing
  configuration/certificates on upgrade, and uses a user-local directory when
  not run as root.

### Fixed

- Preserve committed stream registrations, including empty streams, in
  snapshots; restore them with watermark-consistent tail replay.
- Make snapshot selection read headers instead of full payloads while retaining
  full validation and fallback.
- Bound parser recursion; enforce query result and pagination limits; propagate
  live-query validation errors consistently.
- Make compaction publication, retention pointer updates, encrypted metadata,
  crypto-shred cache invalidation and recovery consistent.
- Correct bounded live-query, streaming subscription, cancellation and
  blocking-work lifecycle behavior.
- Bound HNSW tombstone growth, synchronize rebuild publication, validate
  recall candidates against durable versions and enforce vector-index memory
  reservations and cleanup.
- Construct missing history summaries outside the storage-write barrier with
  complete-scan fallback when a summary cannot be retained.
- Share one server-wide dashboard metrics collection across dashboard
  connections, with blocking collection and latest-value delivery.
- Report `--version` and `--help` successfully and isolate fresh server storage
  creation from optional local key generation.

### Known limitations

- Reads remain approximate and non-transactional; live delivery can drop
  intermediate events for slow consumers and does not guarantee gap-free
  replay-to-live handoff.
- The index budget is a charged estimate, not exact process RSS enforcement.
- Single-node only: no replication, failover or distributed transactions.

## [0.3.0]

Release notes: parser fixes, key-ordered cursor paging, group commit, persistent
stream drops and object memory results. A data folder written by 0.3.0 that
contains a stream drop has to be read by 0.3.0 or later.

### Breaking changes

- Memory results are objects: recall hits are
  `{text, embedding, remembered_ms, expires_ms?, metadata, _score}`, remember
  returns `{id}`, and forget returns `{id, forgotten}` (previously JSON strings).
- The parser rejects malformed values and leftover input after `.insert`,
  `.upsert`, `.update` and `.remember` instead of storing truncated strings.
- The on-disk format has a new stream drop marker written by 0.3.0.

### Fixed

- Exponent numbers (`1e-7`) parse correctly.
- Rust network client `drop_stream`, `insert_many`, `upsert_many`, `page_cursor`,
  `pipeline_update` and `pipeline_delete` work; `pipeline_delete` no longer runs
  as a read, and every query type round-trips through the parser.
- Stream, key and cursor names are escaped.
- Cursor paging is key-ordered; the direct `from | page(cursor(...), size)` path reads from the key index, while extra stages can require a scan and sort.
- Group commit syncs as soon as the queue is empty. Benchmark (`write_path_bench`,
  before → after) on Apple M4, 24 GB RAM, macOS 27.0.1 (arm64):

| mode | writers | ops/s | p50 µs | p99 µs | fsync/s | avg batch |
|---|---:|---:|---:|---:|---:|---:|
| embedded | 1 | 255 → 271 | 3997.70 → 3973.12 | 5148.67 → 4063.23 | 255 → 271 | 1.00 → 1.00 |
| embedded | 4 | 452 → 552 | 8978.43 → 7827.45 | 9216.00 → 9060.35 | 113 → 268 | 4.00 → 2.06 |
| embedded | 8 | 889 → 1980 | 8994.82 → 3979.26 | 11583.49 → 7966.72 | 111 → 268 | 8.00 → 7.37 |
| embedded | 64 | 7270 → 13539 | 8970.24 → 4907.01 | 10133.50 → 6934.53 | 114 → 215 | 64.00 → 63.05 |
| executor-narrow | 1 | 260 → 264 | 3989.50 → 3966.97 | 5025.79 → 4313.09 | 260 → 264 | 1.00 → 1.00 |
| executor-narrow | 4 | 453 → 522 | 8986.62 → 7979.01 | 9396.22 → 9175.04 | 113 → 259 | 4.00 → 2.02 |
| executor-narrow | 8 | 909 → 1258 | 8978.43 → 6979.58 | 9191.42 → 9289.73 | 114 → 266 | 8.00 → 4.72 |
| executor-narrow | 64 | 7230 → 10918 | 8945.66 → 4993.02 | 10182.66 → 10010.62 | 113 → 229 | 64.00 → 47.76 |

- Dropped streams stay dropped after a restart, and the memory index count
  updates immediately.

### Added

- Memory helpers in the Rust network client (`remember`, `recall`, `forget`,
  `history`) and `Pipeline::recall`.

### Clients

Node, Python and Go 0.1.0 read the new object results and keep a fallback for
older servers. Go `MemoryInput.TTL` is now `*uint64`.

## [0.2.3]

Patch release: CI and installer fixes, UI dependency security updates, and
documentation cleanup.

### Fixed

- `install.sh` now detects the active shell, creates its rc file when missing,
  prints the matching `source` command, and shows a direct binary fallback when
  the current shell has not reloaded `PATH`.
- macOS Intel release builds now run natively on `macos-15-intel`, avoiding
  hosted macOS arm64 runner capacity queue timeouts.
- Updated dashboard UI dependencies to clear `pnpm audit`: Vite 8.4.4 and
  scoped semver overrides (6.3.2 for 6.x, 7.8.6 for 7.x).

### Added

- Added the web dashboard walkthrough video to the README.

### Changed

- Removed outdated `RELEASE.md` and `STATUS.md` documents.

## [0.2.2]

Patch release: dashboard UI fixes and Query Console sample data.

### Fixed

- Raw payload syntax highlighting in the Query Console list view now highlights
  JSON directly instead of rendering escaped HTML span markup as text.
- The sidebar version now reads `/api/system/config` and displays a bundled
  fallback version if the request fails.

### Added

- `tests/query_console_samples.rs`: integration test that creates sample data
  for every Query Console / Query Guide use case and can push it into a running
  server for the dashboard.

## [0.2.1]

Patch release: documentation update for the 0.2.0 agent memory API and query
commands, plus README cleanup.

## [0.2.0]

Foundations release for the memory-layer work (phase 0). Existing 0.1.x data
directories keep opening; new segments use the versioned v2 format.

### Upgrade note — server-mode integrity anchor

Server mode now requires an external integrity anchor. Add this to `liven.toml`
before upgrading a server deployment:

```toml
[integrity]
external_anchor_path = "/var/lib/liven/latest.anchor"
```

The path must be outside `storage.data_directory`. Existing directories are
bootstrapped in the background on first open; set `integrity.enabled = false` to
defer the migration.

### Agent memory

- `Liven::memory(namespace)` / `MemoryStore`: remember (text, embedding,
  metadata, TTL), recall by meaning through an HNSW index, recall with a
  filter applied inside the search, forget, history, and recall as of a past
  time. HTTP: `/api/memory/remember`, `/recall`, `/forget`. See
  docs/agent-memory.md.

### Security and operations (December)

- Native protocol: frame size cap, authentication timeout, pending-connection
  cap, v0 detection fixed. Production refuses to start without TLS unless
  `server.allow_insecure_transport = true`.
- HTTP: no permissive CORS, origin and Host guard (also for the WebSocket),
  security headers, no session token in URLs, 8-hour session lifetime enforced.
- Encryption on by default for new server data folders (`mode = "auto"`),
  metadata encrypted by default.
- Hybrid Ed25519 + ML-DSA-65 signing for new integrity keys; signed shred
  ledger; tenant and master key rotation.

### Fixes from the December review

- **No panics from hostile queries.** Release builds abort on panic, so one
  query could stop the server or the host app. `window(0, …)` (divide by
  zero), `limit`/`window` numbers that overflow, `explain(")`, non-ASCII text
  before `.update/.delete/.insert`, a huge `vector_search` k and overflowing
  `page`/`correlate`/`sequence` arithmetic are now errors or saturate.
  `tests/query_panic_tests.rs` pins them and mutation-fuzzes the parser.
- **Release binaries and the Docker image are full server builds again.** Since
  the default feature set became the embedded library, `cargo build --release`
  produced a binary that could not run `liven start`. Releases, Dockerfiles and
  docs now use `--features full`, and CI fails a release build without server
  or crypto. `full` now includes `crypto` and `pqc`.
- **Shredded tenants stay shredded across restore (increment 5b).** A shred
  ledger (`shred-ledger.log`) in the backup root and in every backup target
  lists destroyed keys; restore destroys them in the restored registry and
  purges tenants left without a key. See docs/backup.md.
- **Shredding is reachable.** `Liven::shred_tenant`, the admin-only query
  `shred_tenant("<tenant>")` (REST, WebSocket, native) and
  `liven shred-tenant <tenant> --yes`. `LivenConfig::backup_root` lets embedded
  users record shreds where their backups live.

### Phase 2 — verified restore and backup hardening (increment 5a)

- **Verified restore**: `liven restore --from <manifest> --to <new-dir>` /
  `liven::restore::restore_backup`. Verify first (signature against pinned
  keys, every file's hash, every manifest path), copy into a staging directory
  re-hashing the copied bytes, strict recovery, then an atomic rename. Never
  writes into an existing directory. `--verify-only`, `--trusted-key`.
- **Online backups**: admin-only `backup("<name>")` query (all wire surfaces)
  and `liven backup --name <name>`, writing into `[backup] root`. Disabled by
  default; names cannot choose the location; a root overlapping the data
  directory is refused.
- **Backup trust**: `backup::verify_backup_with` + `TrustPolicy` check the
  signer against pinned Ed25519 keys. `verify_backup` alone only proves
  self-consistency (a manifest re-signed by another key passes it).
  Vault-signed manifests record the Transit public key and verify offline.
- **Lock narrowing**: lock order is now maintenance → backup. Compaction and
  retention take the backup write lock only around unlinks, so a running
  backup copy no longer stops compaction from doing its work.
- **Fixes**: signing keys whose last byte is `0x0A` (~1 in 256) failed to load
  ("integrity signing key is not UTF-8"); key files are now published without
  ever replacing an existing key — previously two processes initialising a new
  directory could replace each other's master key; backup temp files are
  unique per call.

### Breaking changes (library / server API)

- **Backup manifest version 2** (`objects/` content-addressed layout).
  Version 1 targets wrote shared files at fixed paths, so every new backup broke
  the previous manifests; version 1 manifests are rejected with a message to
  take a new backup. `BackupManifest` gained `signer_public_key`;
  `Integrity::sign_message` returns `SignedMessage`; `IntegritySigner` gained a
  defaulted `public_key_for`. `AppConfig` gained `backup` (struct literals need
  `backup: Default::default()`); `Query` gained `Backup { name }`.

- **Default features are now the pure-Rust embedded set** (`default =
  ["integrity"]`). `server`, `tui` and `tls` are opt-in: use
  `--features full` (or `--features server[,tls]`). A default build no longer
  compiles any C (blake3 uses its `pure` backend). A server build still pulls
  `aws-lc-sys` through rustls; external TLS termination is the supported
  pure-Rust server deployment until the TLS provider decision in
  `docs/tls-provider-options.md`.

- **`LivenError::KeyTooLong` gained a `max` field** so the message reports the
  configured limit instead of a hardcoded 32 bytes. Matches that destructure the
  variant by field must add `max` (or use `..`). `WireError::code_for` and the
  wire encoding are unchanged (`key_too_long`).
- **`StorageEngine::skipmap` is now `pub(crate)`.** The primary index is an
  implementation detail; use the accessors `contains_key`, `pointer`,
  `stream_key_prefix`, `live_key_count` (and the public read/write methods).
  Code that iterated the skipmap directly must move to those accessors.
- The caller-key limit is now `max_key_bytes` (default **1024**, was a hardcoded
  32) and the per-namespace stream cap is `max_streams_per_namespace` (default
  **1024**, was 32). `max_streams` / `max_concurrent_streams` remain one-release
  aliases.
- `Record` gained a `namespace` field. It is `#[serde(skip)]`, so the positional
  MessagePack / JSON wire shape is unchanged; it is populated only from
  payload-v2 frames and will be exposed with a wire protocol-version bump.
- `StorageEngine::new_with_tuning*` are deprecated in favour of
  `StorageOptions`; they still work for one release.
- **Namespaces.** `StorageEngine::namespace(&[&str])` and `Liven::namespace(&[&str])`
  return a scoped handle (insert/upsert/delete/get/scan/list_keys) and are the
  public route. `StorageEngine::streams_set` and
  `StorageEngine::timestamp_indexes` are now `pub(crate)` (keyed by `IndexKey`),
  `ring_buffer::LogEntry` is `pub(crate)` and its write variants gained
  `namespace`/`ns_ram`, and the `*_ns` storage method variants are `pub(crate)`.
  Code that matched or constructed those types directly must update.
- New error `LivenError::NamespaceIndexRamLimitExceeded { namespace, .. }` when a
  tenant exceeds `max_namespace_index_ram_mb`. Wire code:
  `namespace_index_ram_limit_exceeded`.
- `StorageEngine::repair_with_cipher` gained an `accept_stale_risk: bool`
  argument. `RecoveryReport` gained `stale_risk_frames` and
  `LivenError::StaleRiskNotAccepted` (wire code `stale_risk_not_accepted`).
- `import_export::{export_jsonl_file, export_binary_file}` gained
  `cipher: Option<&dyn Cipher>` and `require_encrypted: bool`; the import
  functions gained `cipher: Option<&dyn Cipher>`. Plaintext files remain
  importable; encrypted exports use the new `LIVENX01` container. Code that
  called the old signatures must pass `None, false` (import: `None`).

### Phase 2 — integrity manifest and anchors (increment 1)

- **Integrity is on by default for new directories.** An append-only
  `integrity.log` records `segment_sealed`, `compacted` and
  `retention_deleted` events with a BLAKE3 hash chain and per-segment content
  hashes. `snapshots/`, backup and restore events are reserved for the next
  increments. Snapshot events are emitted by increment 2 (below); backup and
  restore remain reserved.
- **Two levels:** `corruption` (hash chain + external anchors; not
  tamper-proof) and `tamper` (Ed25519-signed anchors with a key outside the data
  directory, or a Vault Transit `ed25519` key). Server mode requires
  `integrity.external_anchor_path`; the external anchor detects rollback.
- **Incremental hashing:** the active segment's BLAKE3 state is updated during
  appends and finalized at seal; seals never re-read or decrypt a segment.
  Compaction records the output hash before unlinking inputs. An anchor (and the
  external anchor) is written at every seal and on clean shutdown, in addition
  to `anchor_interval`.
- **Cheap open by default, background scrub.** `verify_on_open = "cheap"`
  checks the chain/anchors plus segment existence and recorded length. A
  background scrub verifies every sealed content hash; a mismatch switches the
  affected segments to fail-closed. `verify_on_open = "full"` hashes
  synchronously; `"off"` skips segment checks.
- **Existing directories bootstrap in the background.** Open returns
  immediately with status `bootstrapping`; inactive segments are hashed and
  recorded. `integrity.enabled = false` opts out; read-only directories are
  warn-only (`warn_only_read_only`).
- **Repair rebaselines:** `--repair` re-hashes truncated/salvaged segments. A
  changed segment gets a `repair_rebaseline` event with the old and new
  length/hash. At `level = tamper` repair requires the signing key and refuses
  otherwise. `StorageEngine::repair_with_cipher_and_integrity` passes the
  configured signing/anchor options; the old entry point remains for
  corruption-level manifests.
- **New API/config:** `integrity::{IntegrityLevel, IntegrityOptions,
  IntegrityStatus, VerifyOnOpen, VaultSigningConfig, SegmentHashState}`;
  `IntegrityEvent::RepairRebaseline`;
  `StorageOptions::integrity()`, `StorageEngine::{integrity_status,
  integrity_head}`; `LivenConfig::integrity`; server `[integrity]` config;
  `liven keys integrity-init`. New `LivenError::Integrity` (wire code
  `integrity_error`).
- **Feature:** `integrity` (pure-Rust `ed25519-dalek`) is part of `full` and is
  default-on. Without the feature, integrity runs at corruption level only.

### Phase 2 — index snapshots (increment 2)

- **Cut-based index snapshots.** `snapshots/index-<watermark>.snap` stores the
  live primary index and matching per-stream timestamp entries as of a cut
  (`watermark` = highest sequence already indexed). The cut is taken under a
  brief `active_file` barrier; the index is then iterated without blocking
  writes. Entries written after the cut are replayed from the log.
- **Fast open.** Sealed segments whose manifest `last_seq` is at or below the
  watermark are not opened; they are validated via `verify_segments`
  (existence + recorded length, and content hash under `verify_on_open = full`).
  Only the active segment and segments that sealed after the cut are replayed.
  Open time on this host: 1M records 3.37 s → 0.64 s (5.3×); 10M records 38.1 s
  → 7.79 s (4.9×). The remaining cost is snapshot decode + SkipMap install, so
  open scales with index size + active segment, not total data. See
  `bench-results/2026-12-05-phase2-snapshots.md`.
- **Snapshot format version 2.** The header version is 2 and the payload begins
  with the active segment id. That segment keeps growing, so its length is
  excluded from the segment-set hash (only existence is checked); every other
  referenced segment is covered by the hash. Version-1 snapshots are discarded
  and rebuilt (snapshots are a cache; no data impact).
- **Lock-free write.** `write_snapshot` takes the barrier briefly, then iterates
  the SkipMap/timestamp indexes concurrently. At 1M keys a concurrent snapshot
  adds no measurable write tail (during max 23.7 ms vs control 25.7 ms); the
  previous implementation held `active_file` for the whole scan and stalled a
  writer for ~707 ms.
- **Encryption, triggers and validation.** The payload is encrypted with the
  frame cipher (purpose `liven/snapshot`) when the engine encrypts writes.
  Snapshots are written after rollover, compaction, retention and periodically,
  never on shutdown. Invalid snapshots are discarded and recovery falls back to
  a full replay; a bad snapshot never prevents an open.
- **New config:** `storage.snapshot_interval_secs` (server) and
  `LivenConfig::snapshot_interval_secs` (embedded), default 600; `0` disables
  the periodic thread (rollover/compaction/retention snapshots remain).
- **New API:** `StorageEngine::{write_snapshot, loaded_snapshot_watermark,
  start_snapshot_thread}`; `Integrity::{append_snapshot, sealed_ranges}`;
  `DerivedIndex::{watermark, rebuild_from}` (internal hooks for later
  snapshot/ANN work).
- **Deferred detection caveat:** corruption in a sealed segment that appears
  after a snapshot is not seen at open (cheap open by design); reads fail closed
  and the background scrub flags the segment. Use `verify_on_open = "full"` for
  synchronous detection. See `docs/integrity.md`.

### Phase 2 — sealed-segment footer (increments 3a–3c)

- **v3 segments for encrypted metadata.** When `encrypt_metadata` is on
  (`format_version = 2`), new segments use segment header version 3 and seal
  with a footer. Layout: `LIVFOOT1` body (segment id, frame count, BLAKE3 of
  header+frames, one `(seq_id, key_index, token[16])` per frame, CRC32) plus an
  8-byte `LFTR` trailer. The manifest content hash covers the footer.
- **Tokens:** `token = BLAKE3_keyed(HKDF(DEK, "liven/footer/v1"), IndexKey)`,
  computed with the DEK at the entry's `key_index` (rotation-safe). Every frame
  gets an entry, including tombstones; shredded frames are skipped.
- **Seal ordering:** footer write+fsync -> `segment_sealed` -> create/fsync the
  new active segment. The new active id is `max_normal + 1` when every existing
  normal segment is closed (including empty files).
- **Recovery:** a footer without a `segment_sealed` event is adopted via a
  `recovery_seal` event (validates the trailer, CRC, frames hash and first-seq
  continuity; at tamper level it signs with the runtime key and fails closed if
  unavailable). A partial footer on the newest `FOOTER_PLANNED` segment is
  truncated at the last frame boundary and never parsed as frames. A sealed
  (non-newest) v3 segment without a footer fails closed.
- **Back-compat:** `format_version = 1` and non-`encrypt_metadata` segments keep
  writing v1/v2 without a footer; footer-less v2 segments remain readable.
- **Compaction** copies footer entries verbatim (keyed by `seq_id`) for surviving
  frames and writes a fresh footer; frame bytes are still copied byte-for-byte
  (tested with encrypted metadata).
- **Repair** identifies an unreadable frame's key from its footer token (the
  token is computed with the DEK at the entry's `key_index`, so DEK rotation is
  handled; a shredded tenant's entry is treated as purged, not corruption).
  Footer-bearing segments no longer require `--accept-stale-risk`. Truncating a
  sealed v3 segment rewrites the footer for the surviving frames, and the
  rebaseline pass records the new length and content hash.
- **Salvage** copies footer entries from the source footer for the salvaged
  frames and writes a v3 footer. It writes through a temp file + rename and
  falls back to a v2 output when the source footer did not survive, so it never
  exposes a `FOOTER_PLANNED` header without a footer. `RepairOptions` lets
  offline repair know `encrypt_metadata` (CLI uses the configured value).
  Encrypted-metadata frames are now valid resync points (CRC still verifies the
  boundary).
- **Footer invariant:** a frame without a footer entry must belong to a shredded
  key index; any other gap fails closed on open and is reported by repair.
  (The check runs whenever `entries < frame_count`; a same-count sequence swap
  is caught by the manifest content hash / background scrub instead.)
- Repair rebaselining now skips the active segment (it has no stable seal).
- Tests: `tests/footer_tests.rs` (v3 round-trip, no-footer back-compat, active
  v3, partial-footer truncation, sealed-v3-missing-footer, and the footer/seal
  crash states).

### Phase 2 — hot backup (increment 4)

- **`StorageEngine::backup_to` / `Liven::backup_to` / `liven backup --to <dir>`.**
  Takes a brief barrier to fix a cut (`cut_seq`, active-segment prefix length,
  sealed segment set, key-registry and integrity-log prefixes, newest snapshot
  at or below the cut), then copies while ordinary writes continue.
- **Target layout:** `segments/<id>-<content-hash>.liven` (sealed) and
  `segments/<id>-prefix-<hash>.liven` (active prefix), `snapshots/<watermark>.snap`,
  `keys/` (wrapped DEKs and `manifest.log` only — never the master key, KEK or
  Vault token), `integrity.log`, `anchors/` (only anchors at or below the cut),
  `shred.log`, and a signed `backups/<backup_id>.manifest`.
- **Manifest:** versioned (`LIVBAK1`), records every copied file's length and
  BLAKE3 hash, the cut sequence number, key-registry hashes, integrity head and
  snapshot watermark. Signed with the integrity signer when one is configured
  (Ed25519); unsigned at corruption level. Every copied file is re-hashed and
  the target directory is fsynced before success is reported.
- **`liven::backup::verify_backup`** re-verifies a manifest (self-contained for
  Ed25519), every file hash/length, and rejects tampering. Vault-signed
  manifests cannot be verified offline (explicit error).
- **Lock ordering** is `backup_lock → maintenance_lock` everywhere: a backup
  holds the read side for the whole copy, compaction and retention hold the
  write side for their critical section before unlinking. This is tested for
  deadlocks and for crash consistency.
- **`shred.log`** is created empty at open (even before increment 5 defines its
  semantics) and is copied into every backup, so every backup carries one.
- A `Backup` event is appended to `integrity.log` after a successful backup.
- Tests: `tests/backup_tests.rs` (openable/restorable copy, concurrent writes,
  backup vs compaction deadlock, Ed25519 signing + tamper detection, and crash
  points `backup_after_enumerate`, `backup_mid_copy`,
  `backup_after_manifest_sign`, `backup_after_target_fsync`). Bench:
  `write_path_bench --with-backup` reports max latency.

### Changed

- **Compaction copies frames verbatim** (header + payload) instead of decoding
  and re-encoding. This preserves every header field and the payload bytes
  (required for encrypted envelopes) and is faster. Each copied frame's CRC is
  verified; compaction aborts (keeping the sources) on a CRC mismatch, or when a
  `format_version = 1` target cannot represent the frame's flags (`0x10`/`0x08`).
  v1 payloads are **no longer upgraded to v2** by compaction; re-encoding (v1→v2
  upgrade, DEK rotation) is a separate explicit rewrite path (see `FOLLOWUPS.md`).

### Added

- Namespaces: per-tenant isolation across write, upsert, delete, compaction,
  crash recovery and retention. Per-namespace timestamp indexes.
- Exact, lock-free per-namespace index-RAM accounting; the handle holds an
  `Arc<AtomicU64>` counter. Optional `max_namespace_index_ram_mb` quota (hard
  reject naming the namespace) with a one-time high-water warning at ~90%.

### Security

- Frames carrying the encrypted-payload flag (`0x08`) are decrypted when a
  cipher is configured. Without one they are still rejected explicitly
  (`LivenError::EncryptedPayloadUnsupported`, wire code
  `encrypted_payload_unsupported`) on live reads, history scans and recovery,
  instead of being parsed as plaintext. The error explains that the key is
  required. Torn/garbage headers still surface as CRC tears (the check runs only
  for CRC-valid frames).

### Encryption at rest (feature `crypto`, Phase 1 — in progress)

- New `crypto` feature (pure Rust: `chacha20poly1305`, `hkdf`, `sha2`,
  `zeroize`; no `-sys`/`cc`/`bindgen`).
- `MasterKey` loading from `LIVEN_MASTER_KEY` (base64) or a key file; the
  default path is outside the data directory and startup is refused if the key
  resolves inside it unless `allow_master_key_in_data_dir` is set. The master
  key is **never generated implicitly** except for a brand-new data directory
  (no registry, no segments); a missing key over an existing registry fails
  closed naming the expected path. Server mode requires an explicit key source
  (env or path) and never uses the default path. `liven keys init` creates a key
  explicitly. Startup logs the key source and fingerprint. See
  `docs/threat-model.md`.
- `KeyProvider` trait + `LocalKeyProvider` (HKDF-SHA256 KEK, XChaCha20-Poly1305
  wrapping with a fresh 24-byte nonce; wrapped-DEK AAD binds index + tenant; the
  provider fingerprint is derived with its own HKDF label
  `liven/kek-fingerprint/v1`).
- `KeyRegistry`: authoritative append-only manifest + per-key files with the
  documented crash ordering (Create = key file fsync → manifest → use; Shred =
  intent → delete → fsync dir → done). Per-tenant DEKs with `u32` indices;
  `create_dek`, `dek`, `dek_for_tenant`, `active_for_tenant`, `shred`. Every
  manifest line is MAC'd with a key derived from the same root; a wrong master
  key or a tampered line fails closed naming the key source.
- `cipher::Cipher` is **sealed** (private supertrait): external crates cannot
  implement it, so the engine can rely on envelope/AAD invariants.
- Frame-envelope cipher (`cipher::Cipher`, implemented by `OpenedCrypto`):
  XChaCha20-Poly1305; envelope `suite u8 | key_index u32 | nonce[24] | ct`; AAD
  binds the frame header minus CRC (`seq_id, timestamp, type_tag, flags,
  payload_len`) plus suite + key index + cleartext metadata. Per-frame nonces
  come from a ChaCha20 CSPRNG seeded and periodically reseeded from the OS (no
  syscall per frame). In-memory DEK cache. `EncryptionMode { off, on, required }`.
- Engine wiring: `StorageOptions::encryption_mode()` / `.cipher()`; the mode and
  cipher are installed before `recover()` runs. The flusher writes
  `flags 0x08|0x10` with the value inside the envelope (`payload_len` covers
  metadata + envelope); reads rebuild the identical AAD. Recovery indexes from
  cleartext metadata **without decrypting**, skips frames whose key was shredded,
  and `Required` reports the number of remaining plaintext frames
  (`RecoveryReport::plaintext_frames`). `Off` still decrypts existing frames when
  a cipher is present.
- `StorageEngine::shred_tenant(tenant)` (crypto-shredding): destroys the tenant's
  key, records a `PurgePending` manifest entry, removes its index entries, forces
  an active-segment rollover, then compacts. After it returns, no frame for the
  tenant remains in any segment. A crash between key destruction and purge is
  resumed automatically on the next open.
- `StorageEngine::repair_with_cipher(..)` lets offline repair/salvage index and
  salvage encrypted frames (copied verbatim, never re-encrypted). `liven start
  --repair` loads the key using the same rules as `start` (explicit path or
  `LIVEN_MASTER_KEY`) and calls it.
- Server config `security.encryption { mode, master_key_path,
  allow_key_in_data_dir, encrypt_metadata }`; server mode requires
  `LIVEN_MASTER_KEY` or an explicit path. Embedded `LivenConfig` gained
  `encryption_mode`, `encryption_master_key_path`,
  `encryption_allow_key_in_data_dir`, `encrypt_metadata`.
- **`encrypt_metadata`** (opt-in, `StorageOptions::encrypt_metadata()`): streams,
  keys and namespace components are encrypted with the value, marked by frame
  flag `0x20`. Recovery must decrypt such frames to index them; keyless open
  fails closed and shredded frames are skipped. Retention keeps such segments
  (it cannot evaluate the policy without decrypting). With metadata encrypted a
  corrupted *inactive*-segment frame cannot have its key identified, so Default
  recovery still fails closed (`RecoveryRequired`, key label may be empty) and
  an explicit `--repair` truncation can in principle leave an older version of
  that key live. Torn *active* tails keep the existing unacknowledged-write
  semantics.
- Encryption requires `storage.format_version = 2`; enabling it on a v1
  directory is refused at startup.
- **Vault Transit provider.** `VaultTransit` trait plus a built-in
  `VaultHttpClient` restricted to loopback `http://` or a Vault Agent
  `unix://` socket (TLS is not in this build). `security.encryption.provider =
  "vault"` with `security.encryption.vault { address, token, token_file,
  namespace, mount, key_name, manifest_mac_key_path }`. Auth uses `VAULT_TOKEN`
  or the sink file, re-read on 401/403. The manifest MAC uses a separate local
  key (`LIVEN_MANIFEST_MAC_KEY`, a key file, or
  `liven keys init --vault`), independent of Vault. `provider_id` includes the
  Vault namespace. Wrapped-DEK suite id: `2`.
- **Optional `pqc` feature (off by default).** Pure-Rust hybrid primitives:
  X25519 + ML-KEM-768 recovery wrapping (`HybridRecoverySecret` /
  `HybridRecoveryPublic`, suite `1`) and Ed25519 + ML-DSA-65 signatures
  (`HybridSigningKey` / `HybridVerifyKey`, suite `1`) for hash-chain anchors.
  `liven keys recovery-init|recovery-export|recovery-rewrap` create a recovery
  key, seal the master key to it, and rewrap exports. Crates: `ml-kem` 0.3.4
  and `ml-dsa` 0.1.2 (RustCrypto, pure Rust, **not externally audited**),
  `x25519-dalek` 3.0.0, `ed25519-dalek` 3.0.0. See `docs/pqc.md`.
- Benchmarks: `write_path_bench --encrypted` and `--sync off` (test-hooks only),
  plus `crypto_bench` (payload encode/decode microbenchmarks and a 100k-record
  read-path comparison). Results in `bench-results/2026-12-04-phase1-crypto.md`.
- The keyed AEAD instance is cached per DEK, so the XChaCha20 key schedule is
  not repeated for every frame.
- **Parallel reads.** `scan_live_stream` and the `vector_filter` /
  `vector_search` stages use a **dedicated, configurable Rayon pool**
  (`scan_threads`, default auto `min(available_parallelism, 8)`), never the
  global pool, so scans cannot starve the flusher or the async server. Segment
  handles are resolved once per scan. Full-scan encryption overhead is ~0–11%
  on the test machine; point lookups/key-filtered queries remain ~+60%.
- **`--repair --accept-stale-risk`.** With `encrypt_metadata`, a corrupted
  inactive-segment frame cannot have its key identified. `--repair` now refuses
  (`StaleRiskNotAccepted`) unless the operator passes `--accept-stale-risk`;
  accepted frames are logged and listed in `RecoveryReport::stale_risk_frames`.
- Benchmark backend findings and the proposed optional AES-256-GCM suite are in
  `bench-results/2026-12-04-phase1-crypto.md` and
  `docs/aes-gcm-suite-design.md`. The point-lookup budget is now **absolute**
  (≤2 µs added p99 for ≤1 KiB values on Linux x86_64); the design doc records
  the 2^-32 nonce-reuse caveat of the proposed epoch scheme.
- **Encrypted exports.** `export_jsonl_file` / `export_binary_file` encrypt the
  whole export into a `LIVENX01` container when a cipher is supplied; in
  `required` mode plaintext export is refused unless `--allow-plaintext-export`
  is passed. Import auto-detects the container and needs the key.
- **Server security baseline.** Auth remains on by default (`security.mode =
  "auth_key"`). New data directories are created 0700; startup inspects the
  data directory, `keys/`, master key, Vault token/MAC files and refuses in
  `production` (or warns in development) on group/world-accessible modes unless
  `LIVEN_ALLOW_INSECURE=1`.
- Linux x86_64 write/read/encryption benchmarks: `scripts/run-bench-linux.sh`
  and `.github/workflows/bench-crypto.yml`; reports land in `bench-results/`.
  TLS provider trade-offs are documented in `docs/tls-provider-options.md`
  (no provider change).

## [0.1.4] 

Durability and upgrade release. **0.1.0–0.1.3 can lose acknowledged data** in the two situations
described under "Fixed"; read the advisory before upgrading an existing data directory.

### Fixed

- **Torn-tail recovery deleted acknowledged writes after the tear.** Recovery stopped at the first
  bad frame and truncated the file, discarding any frames an older build had appended after a tear.
  Recovery now scans forward for a resync point (header + payload CRC + consistent lengths, two
  consecutive valid frames). If stranded frames exist, default recovery refuses to truncate and
  returns `RecoveryRequired` naming the segment, offset and unrecoverable keys; `--repair` salvages
  them into a normal-range segment using the same seq_id/tombstone-watermark merge, then truncates.
  The removed region is always copied to `<segment>.torn-<offset>.bak` (fsynced, then the directory
  fsynced) before any truncation. Repair is idempotent.
- **Compaction could destroy data through a segment-ID collision.** Compaction output now uses
  `create_new(true)` (a collision fails loudly instead of truncating), the compaction ID space is
  disjoint from normal rollover, and recovery chooses the active segment by `seq_id` rather than by
  the highest file ID. Repeated compactions without a restart consolidate earlier compacted segments.
- **A fresh database could lose its directory entry on power loss.** The data directory and each new
  parent level are now fsynced before the first acknowledgement.
- **A reopened database could refuse to start after an upgrade.** The per-key charge is now
  `len("stream:key") + 64` (primary node) + `64` (timestamp-index node). An index rebuilt over
  `max_index_ram_mb` opens by default with a prominent warning and rejects new keys only;
  `--strict-recovery` keeps the old refuse-to-open behavior.
- **A fresh production install could not start.** `setup.sh`/`install.sh` generated X.509 v1
  certificates, which rustls rejects (`UnsupportedCertVersion`). Both now emit v3 certificates with
  `basicConstraints`, `keyUsage`, `serverAuth` and a `127.0.0.1`/`localhost` SAN.
- `upsert`/`update` write one replacement frame; the previous value survives a torn write. The
  0.1.3 tombstone-then-append pair was not atomic and is gone.

### Changed

- `append_batch`/`insert_batch` are all-or-nothing: every key is validated and reserved before the
  write; a rejection applies nothing and returns `BatchIndexRamLimitExceeded { key }`. An
  acknowledged batch is fully durable; a crash before the ack can leave a prefix of whole records,
  never a hole or a torn record.
- `insert` holds `write_lock` only for validation, sequencing and enqueue; the ack wait happens
  outside it. `PendingInsertGuard` releases reserved keys on every exit path (validation error,
  budget rejection, fsync failure, closed channel, panic).
- Relative `storage.data_directory` and ZTNA certificate paths resolve against the loaded config
  file (`--config`/`LIVEN_CONFIG`), not the process CWD.
- The master key is stored at `<data_directory>/liven.key`. The previous `<CWD>/liven.key` and the
  0.1.0–0.1.3 systemd location `/liven.key` are still read, with a one-time warning naming the file.
- `liven start` warns when the configured data directory has no `.liven` segments but `/data` does
  (0.1.3 Docker images wrote to `/data` regardless of the volume mount).
- Crash-injection and power-loss hooks are behind the non-default `test-hooks` cargo feature; release
  binaries contain no hook code, strings or symbols.

### Added

- Power-loss simulation harness (`src/power_loss.rs`) covering single appends, group-commit
  batches, rollover, the nine compaction steps, replace/upsert, retention unlink, repair, and
  `insert_batch`. 29 crash points × 300 seeds.
- Regression tests for torn-tail salvage (including a real 0.1.3 data directory), repair crash
  ordering and idempotence, over-budget recovery, batch atomicity, concurrency races, config path
  resolution, key migration, and certificate version.
- `--config` / `LIVEN_CONFIG` are covered by tests and documented; `liven.service` sets
  `WorkingDirectory`.

### Known limitations (unchanged)

- No replication, sharding or failover.
- fsync is not tunable; `storage.sync_mode` accepts only `"always"`.
- Power-loss tests model unsynced page-cache loss, not drives that lie about flush; macOS
  `fsync` is not `F_FULLFSYNC`.
