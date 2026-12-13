# Follow-ups

## Phase 0, step 7 — structured native `Err` frame

The native wire currently carries errors as `LivenFrame::Err(String)` (a
`<code>: <message>` string after Phase 0). A structured frame is wanted:

```text
LivenFrame::ErrStructured { code: String, message: String, details: Option<String> }
```

Send it only when the peer negotiated `protocol_version >= 2` in
`LivenFrame::Connect`; keep `Err(String)` for v0/v1 peers. This needs a new
frame discriminator (the codec currently uses `0x02` for MessagePack and
`0x03` for vectors) and a decode path in `src/codec.rs` plus clients.

### External client behaviour that depended on the `"error"` stream

Before Phase 0, the native server reported capability and execution failures as
`LivenFrame::Records(vec![Record { stream_name: "error", key: "error",
sequence_id: 0, timestamp: 0, value: "...": ... }])`. Anything that relied on
that must move to `LivenFrame::Err`:

- Native-wire clients that treated every `Records` frame as success and
  inspected `record.stream_name == "error"` to detect failure.
- Clients that rendered the message from the `"error"` record's `value`
  (including the `"SECURITY ERROR: ..."`, `"Execution error: ..."` and
  `"Parser error: ..."` prefixes).
- Client libraries (the Rust `LivenClient` already maps `Err` to
  `io::Error`) that implemented a `query()` returning `Vec<Record>` and
  scanned the result for a synthetic error record. The Rust client is
  unaffected; any Node/Python/Go client doing the same scan needs updating.
- Tests or tooling that asserted on `select 1` or another unparseable query
  returning `Ok(records)`: those queries now return an error. Two in-repo
  tests were updated to use `status()` and to assert `Err` explicitly.

REST is unchanged in status code and body (the machine code is now in
`x-liven-error-code`), and the WebSocket error object gained an optional
`code` field, so REST/WS consumers do not depend on the removed record.

## 0.1.x backport — never parse a v2 segment as v1

0.1.x binaries must refuse a file that starts with the v2 magic instead of
treating the 64-byte header as a frame (which could truncate the file as a
torn v1 tail). Apply this guard before the 0.2.0 format change:

```rust
// src/storage.rs, at the top of the per-segment loop in `recover()` and in
// `scan_segment_frames()` / `segment_is_fully_expired()`.
const SEGMENT_MAGIC: [u8; 8] = *b"LIVENv2\0";

let mut magic = [0u8; 8];
if file_len >= 8 {
    file.read_exact_at(&mut magic, 0).map_err(LivenError::Io)?;
    if magic == SEGMENT_MAGIC {
        return Err(LivenError::Storage(format!(
            "segment {} uses the v2 on-disk format; upgrade LIVEN to open it "
            + "(refusing to truncate it)",
            segment_id
        )));
    }
}
```

The guard must run before any tear/truncation logic and must not modify the
file. In 0.2.0 the same detection is implemented by
`detect_segment_format`, which returns `V2`, `V2TornHeader` (safe reset: no
frame can exist before the fixed header), or a fail-closed error for an
unsupported version, a corrupt header with frames present, or a
segment-id/filename mismatch.

## Phase 0, step 2c — move the Trash marker out of `Record.flags`

Frame flag **`0x04` is never written to disk.** It is an executor-only
in-memory marker for the `PipelineStage::Trash` view:

- The on-disk flag vocabulary is `0x01` active, `0x02` tombstone, `0x08`
  AEAD-reserved, `0x10` payload-v2. `header_shape_plausible` rejects `0x04`
  during salvage resync, so a stray `0x04` byte on disk cannot be mistaken
  for a frame.
- `decode_frame_payload` / `scan_segment_frames` mask decoded flags with
  `LOGICAL_FLAGS_MASK` (`active | tombstone`) **before** a `Record` reaches
  the executor, so masking always runs before any stage can observe or set a
  Trash bit.
- Today the executor only *filters* on `0x04` (`try_apply_pipeline_stages_to_vec`,
  `PipelineStage::Delete` / `Trash`); no production path sets it. The
  `test_delete_trash_execution` test constructs a `flags: 0x04` record to
  cover the Trash view.

Follow-up: give `Record` a dedicated `trash: bool` (or a separate in-memory
envelope) instead of overloading `flags`, so the frame flag space and the
record's logical state cannot be confused. This is a public-struct change and
should ride a minor release with the other wire-visible `Record` changes.

## Phase 0, step 2d-2 — namespace plumbing (DONE in 0.2.0)

The plan below was implemented and merged to `main`. `StorageEngine::namespace`
and `Liven::namespace` return scoped handles; the write path, flusher, recovery,
compaction, `streams_set` and the timestamp indexes are namespace-aware; and
per-namespace index-RAM accounting is exact and lock-free with an optional hard
quota (`NamespaceIndexRamLimitExceeded`) and a one-time high-water warning.
Kept for historical context.

1. **Write path** — add `namespace: Vec<String>` to every
   `storage::ring_buffer::LogEntry` variant (`Single`, `Replace`, `Batch`,
   `TombstoneBatch`). Thread it through `StorageEngine::{append_async, replace,
   append_batch_async, append_tombstone_batch}` via `*_ns` variants; the existing
   methods pass `&[]`. In `execute_batch_append`, replace the hardcoded `&[]` in
   `serialize_payload_v2_into` and `IndexKey::new` with the entry namespace, and
   set `Record.namespace` so the ack and derived hooks see it.
2. **Recovery** — in `recover`, use the decoded namespace (currently
   `_namespace`) for `IndexKey::new`, the `seq_watermarks` key, and stream
   registration. Compaction already keys its rewrite maps by `IndexKey`; verify a
   namespaced record round-trips (payload v2 + `read_record.namespace`).
3. **Per-namespace stream cap** — change `streams_set` from `HashSet<String>` to
   a `(namespace, stream)` set (or an `IndexKey` stream-prefix set) so
   `max_streams_per_namespace` counts per tenant. Update `list_streams` and the
   executor's `Drop`/`Empty` removal path (executor.rs ~1660).
4. **Per-namespace timestamp indexes** — key `timestamp_indexes` by
   namespace+stream (the `IndexKey` stream prefix). Extend the `DerivedIndex`
   hooks to carry the namespace (or derive it from the `IndexKey`).
5. **Handles** — `StorageEngine::namespace(&[String]) -> NamespaceHandle
   { insert, get, upsert, delete, scan }` and the embedded `Liven::namespace`
   equivalent. Add read helpers `get_ns`, `list_keys_ns`, `scan_live_stream_ns`,
   `contains_key_ns`, `pointer_ns`.
6. **Per-namespace RAM (approved design)** — exact and lock-free: a
   `HashMap<namespace, Arc<AtomicU64>>` looked up once when a handle is created;
   the handle (and the flusher, per entry) holds its counter so accounting is one
   atomic add. Exceeding `namespace_index_ram_bytes` is a hard reject
   (`IndexRamLimitExceeded` naming the namespace). Add per-namespace high-water
   metrics with a warning at ~90%. Remove the startup warning added in `a153953`
   once this is enforced.

Tests required: cross-tenant isolation (the same stream/key in two namespaces
must not collide through write, compaction, recovery or retention) and per-namespace
quota enforcement. Run the power-loss harness (`tests/power_loss_tests.rs`, a
namespaced crash point) because the write path changes.

## Phase 1 completion follow-ups

- **Linux x86_64 results.** `.github/workflows/bench-crypto.yml` and
  `scripts/run-bench-linux.sh` exist, but no Linux result file has been recorded
  yet (this session ran on macOS). The absolute point-lookup budget is ≤2 µs
  added p99 for values ≤1 KiB on Linux x86_64.
- **AES-GCM (design only).** If implemented, the proposed `epoch32 || seq_id64`
  nonce scheme has a ~2^-32 reuse risk per crash that loses a frame; a future
  version needs a persisted per-DEK counter or durable epoch.
- **Vault TLS.** Loopback `http://` and `unix://` only. Remote TLS needs a
  verified pure-Rust rustls provider, or external termination.
- **TLS provider.** Current `server` TLS still builds `aws-lc-sys`; trade-offs
  are in `docs/tls-provider-options.md`. External termination is the supported
  pure-Rust deployment for now.
- **PQC.** Off by default; RustCrypto `ml-kem`/`ml-dsa` are unaudited. Hash-chain
  anchoring (Phase 2) and a restore command are not built.
- **Sidecar/export purge.** Shredding removes segment frames but not previously
  written exports, torn-tail backups, salvage segments or Phase 2 backups.
- **Metadata-encrypted repair** still needs the Phase 2 sealed-segment footer
  for key-identity tokens.

## Phase 2 — sealed-segment footer with key-identity tokens

With `encrypt_metadata`, a corrupted frame's key cannot be identified, so
`--repair` needs `--accept-stale-risk` and an older version of that key may
resurface. Add a footer to each sealed segment: a keyed list of
`(frame_seq_id → key-identity token)` for every frame, where the token is a
keyed hash of the `IndexKey` (keyed by a segment-local key derived from the
DEK). Recovery can then drop the right stale key without revealing metadata.
The footer must be written and fsynced when the segment seals, covered by a
CRC/MAC, and ignored (fail closed) if missing or unauthenticated. This belongs
with the Phase 2 index-snapshot/watermark work.

## Phase 1 — explicit rewrite path (v1→v2 payload upgrade, DEK rotation)

Compaction now copies frames **verbatim** (header + payload) and no longer
decodes/re-encodes. Consequences:

- A v1 (headerless-payload) frame is no longer upgraded to payload v2 by
  compaction; it is copied as-is (readable via its frame flag).
- Rotating a DEK for existing data, or migrating a segment's `suite_id`/`key_id`,
  requires decoding and re-encrypting frames — which compaction deliberately no
  longer does.

Both need a separate, explicit, crash-safe and resumable **rewrite command**
(e.g. `liven rewrite --upgrade-payloads` / `liven keys rotate --tenant`). It must
copy each frame through decrypt→re-encode→encrypt with a fresh nonce, update the
segment header's `key_id`/`suite_id`, preserve `seq_id`/`timestamp`/`type_tag`
(flags and `payload_len` may legitimately change on re-encode), and record
progress so a crash resumes. Not built yet.

## Phase 1, increment 2b — shred purge completeness

`StorageEngine::shred_tenant` now removes the tenant's frames from **all**
segments (it forces an active-segment rollover before compacting), and a
`PurgePending` manifest record resumes an interrupted purge on open. Remaining
gap:

1. **Sidecars and backups.** Torn-tail backups (`*.torn-*.bak`), repair backups,
   salvage segments, import/export sidecars and Phase 2 backups may still contain
   the tenant's ciphertext. A shred must register a mandatory purge covering
   every artifact, and Phase 2 backups must participate.

Also deferred: `encrypt_metadata` (namespace/key cleartext by default), the Vault
Transit provider, and the optional post-quantum suite — all planned for later
Phase 1 increments.

## Phase 2, integrity — remaining items

Integrity increment 1 ships `segment_sealed`, `compacted` and
`retention_deleted`. Still to do in later Phase 2 increments:

- Emit `shred_purged` from `shred_tenant` (with key indices/segments), and
  `backup`/`restore` events when those features land. The event enum already
  reserves them. (`snapshot` is now emitted by increment 2, below.)
- Rotate/compact `integrity.log` once it grows large; anchors provide the
  checkpoints but the log is currently unbounded.
- A real Vault Transit sign integration test (the HTTP sign/verify methods are
  mock-tested; the `#[ignore]` test still covers only encrypt/decrypt).
- Read-only-directory integration test (the code path exists but is only
  exercised manually).
- `verify_on_open` re-reads every sealed segment. Benchmark it against large
  directories and consider a background verifier once snapshots exist.
- `IntegrityConfig` path checks currently live in the CLI for the external
  anchor; consider validating it inside `AppConfig::validate` too.

## Phase 2, increment 3 — footer follow-ups

- **Footer-gap enforcement is count-based.** When `entries == frame_count`, the
  set of sequence ids is trusted; a swap that keeps the count equal is caught by
  the manifest content hash / background scrub, not at open. A strict
  per-frame check would require scanning every v3 segment on open and defeat
  the snapshot fast path; revisit if the threat model changes.
- **Footer rewrite rescans the truncated segment** to enumerate surviving frames
  and hashes it again. `--repair` is offline, so this is acceptable; a streaming
  frame index would avoid the second read.
- **Shredded frames reduce footer entries** below `frame_count`; this is allowed
  (`entries <= frame_count`). A later enhancement could record a per-tenant
  "purged" marker so the count matches exactly.

## Phase 2, increment 2 — snapshot follow-ups

Index snapshots ship as **cut-based** snapshots (`snapshots/index-*.snap`,
format version 2). Open skips sealed segments whose manifest `last_seq` is at or
below the watermark. Deferred / notes:

1. **Snapshot restore does not yet go through `DerivedIndex::watermark()` /
   `rebuild_from()`.** `install_snapshot` writes the skipmap and timestamp
   indexes directly so increment 2 is behaviour-preserving. When the vector /
   full-text indexes land, route install and rebuild through the trait and make
   `watermark()` the single source of truth for the cut.
2. **`DerivedIndex::{watermark, rebuild_from}` are `#[allow(dead_code)]`.**
   They have no callers until (1); remove the attribute then.
3. **Fast open needs integrity.** `snapshot_replay_plan` requires an integrity
   manifest and `verify_on_open != off`, and is disabled in `EncryptionMode::Required`
   (which audits remaining plaintext frames). Otherwise recovery uses the
   scan-and-skip path (correct, slower). Documented in `docs/integrity.md`.
4. **Snapshots are not yet tied to the backup/PITR manifests** beyond the
   `segment_set_hash` and the `snapshot` event. Backup/restore will need the
   snapshot watermark and the manifest cut to agree.
5. **Snapshot write now takes only a brief barrier**, but still holds
   `maintenance_lock` (so compaction/retention wait) and clones the index while
   writing. Measured at 1M keys: concurrent snapshots add no write tail (max
   23.7 ms vs 25.7 ms control). Streaming the payload for multi-million-key
   snapshots is still future work.
6. **`snapshot_interval_secs` is now configurable** (`[storage]` and
   `LivenConfig`; `0` disables the periodic thread). Rollover/compaction/retention
   snapshots are unaffected.

## Phase 2, increment 4 — hot backup follow-ups

1. **Full backups only.** Incremental shipping, the `backup_cursor`, target
   retention (`daily:N`/`weekly:M`) and PITR (`--to-seq`, `--to-time`) are
   increment 6. `BackupOptions` intentionally has no `to_seq` yet.
2. ~~CLI is offline.~~ **Done (5a):** admin-only `backup("<name>")` query and
   `liven backup --name <name>` write into `[backup] root` on the running
   server. `--to <dir>` stays offline-only.
3. **Snapshot selection is not validated against the segment set.** The newest
   snapshot ≤ cut is copied as-is; a restore discards a stale one and replays.
   When restore lands (increment 7), validate or prune it during the copy.
4. **Shred propagation to backups** (delete wrapped DEKs from every target,
   apply post-backup shred events on restore, purge sidecars) is increment 5/6.
   Increment 4 only guarantees `shred.log` is present in every backup.
5. ~~Compaction/retention hold the backup write lock for their whole critical
   section.~~ **Done (5a):** lock order is now maintenance → backup and the
   write lock covers only the unlink. Remaining: a backup still waits for an
   in-flight compaction before its cut (compaction writes its output under its
   final name). Removing that needs a publish lock plus an in-progress marker
   that the barrier skips.
6. **Remote targets** (S3-compatible) are not implemented; the pure-Rust rule
   still applies. Ship a local staging directory and sync externally
   (`rclone`/`aws s3 sync`) for now; the signed manifest verifies the upload.
7. ~~Vault-signed backup manifests need Vault to verify.~~ **Done (5a):** the
   Transit public key is recorded at backup time and verified offline against a
   pinned key.
8. **Backup reads whole segments into memory** (`fs::read` for sealed segments
   and the active prefix, and `hash_segment_file` reads each sealed segment a
   second time). Stream the copy and hash in one pass, as restore's
   `copy_verified` does.
9. **Shred during a backup** fails the backup if a key file it enumerated is
   deleted mid-copy (safe, but noisy). Handle it with the 5b shred journal.
10. **Old staging directories** (`.<dest>.restore-*`) left by a crashed restore
    are not cleaned up automatically; `liven restore` could list them.

## Phase 1 — small-payload AEAD cost on x86_64 (found 2026-12-09)

On an AVX2 Xeon VM the default `poly1305` AVX2 backend makes 64 B frames cost
~2.8 µs to encrypt or decrypt (vs ~1.0 µs with `--cfg poly1305_force_soft`), so
encrypted point lookups add +2.8 µs, over the ≤ 2 µs budget. The portable
backend is ~20% slower at 16 KiB. Options: set the cfg in `.cargo/config.toml`
(affects only builds from this repo, not crates.io dependents), document it for
deployments with small values, or pick per-size in a future suite. Confirm on
dedicated hardware first. See `bench-results/2026-12-09-linux-x86_64-crypto.md`.

## Phase 2 — backup write-tail impact (found 2026-12-09)

A 1 GiB backup on a 2-vCPU Linux VM leaves median write latency unchanged but
causes one 285–386 ms write stall and p99 26–41 ms during the ~3.5 s copy (cut
barrier ~0.2 ms). Writes take no backup lock after the cut, so this is I/O and
CPU contention: each sealed segment is read twice (hash, then copy) and every
file is re-hashed in the verify pass. Stream copy+hash once, consider an optional
copy rate limit, and re-measure on dedicated hardware. See
`bench-results/2026-12-09-linux-x86_64-backup.md`.
