# Phase 2 — durability, integrity and PITR: design

Status: **proposal only. Do not implement until approved.**

Constraints carried forward: pure Rust only (for the core/embedded build; the
opt-in `server` TLS feature still uses `aws-lc-sys` through rustls until the
TLS-provider decision); existing data directories and
Vigil must keep working; acknowledged writes must survive crashes; encryption is
opt-in and defaults to off; no C dependency may be added.

## 0. Grounding in the current engine

- Recovery (`src/storage.rs::recover`) already performs one pass over every
  segment, merges frames by `seq_id`, and rebuilds the primary skipmap plus the
  timestamp index through `DerivedIndex::on_recover`.
- `DerivedIndex` (`src/storage/derived_index.rs`) has `on_append`,
  `on_tombstone`, `on_compaction_move`, `on_retention_remove`, `on_recover`.
  `watermark()` / `rebuild_from()` are explicitly deferred to this phase.
- The log is append-only with `seq_id`, and compaction copies frames verbatim.
  Retention and compaction take `maintenance_lock`; compaction also takes
  `active_file` while swapping pointers.
- Segments are `{id:020}.liven`; compaction IDs live above `u64::MAX / 2`.
  Sidecars are `*.torn-<offset>.bak`, `*.liven.repair-<ts>`, and salvage
  markers/segments.
- The key registry (`keys/manifest.log` + `keys/<n>.key`) already records
  `PurgePending`/`PurgeComplete` and authenticates every line with a local key.
- Exports use the encrypted `LIVENX01` container.

Phase 2 adds four new artifacts under the data directory:

```
snapshots/index-<watermark>.snap      (one or two retained)
integrity.log                         (hash-chained segment-set manifest)
anchors/<seq>.sig                     (signed chain heads)
backup/                               (local target, when configured)
```

plus a local `shred.log` (append-only shred journal) and a
`backup_cursor.json` (what has been shipped).

## 1. Index snapshots

### 1.1 Contents and format

A snapshot is a point-in-time copy of the **in-memory index state** at a log
watermark `W`:

- primary index: every live `IndexKey -> LogPointer`;
- `streams_set` entries (per namespace);
- per-stream timestamp-index entries (or enough to rebuild them);
- `highest_seq = W`, `next_seq = W + 1`;
- the segment set fingerprint at the cut.

File layout (fixed header + payload):

```
magic "LIVSNAP1" | version u16 | flags u8 | suite u8
watermark_seq u64 | created_ms i64 | highest_timestamp i64
segment_set_hash [32] | payload_len u32 | payload_crc32 u32 | payload_hash [32]
payload
```

- `payload` is a deterministic binary encoding (custom, not serde order):
  `namespace_count`, `(index_key_len, index_key, segment_id, offset, seq,
  timestamp)`, `streams_set`, `timestamp_entries`. It records **no tombstones**:
  recovery ignores every frame with `seq <= W`, so deleted keys cannot be
  resurrected.
- **Encryption:** when `encryption_mode != off`, `payload` is the ciphertext
  envelope from `Cipher::encrypt("liven/snapshot", aad, plaintext)`. AAD binds
  the header fields (`watermark_seq`, segment-set hash, version, suite). The
  header stays cleartext so a stale snapshot can be rejected without a key.
- **Integrity:** `payload_crc32` plus `payload_hash` (BLAKE3) are checked before
  the AEAD open; the AEAD tag is the final authority.
- Write atomically: temp file in the same directory, `fsync`, rename, `fsync`
  directory. Never overwrite the previous snapshot until the new one is durable.

### 1.2 Segment-set fingerprint and validity

`segment_set_hash = BLAKE3(sorted (segment_id, file_len, content_hash) for every
segment the snapshot references)`. `content_hash` comes from the manifest
(§2). On load:

1. Check magic/version/CRC/hash; decrypt if needed.
2. Verify every referenced segment exists, its length covers the pointer, and
   its manifest content hash matches.
3. Verify the snapshot's `segment_set_hash` recomputes.

If any step fails, or a referenced segment was compacted/retention-deleted
after the snapshot, the snapshot is **discarded** and recovery does a full
rebuild. A bad snapshot can never prevent opening the database.

### 1.3 `DerivedIndex` hooks

Add to the trait:

```rust
fn watermark(&self) -> u64;
fn rebuild_from(&self, reader: &LogReader, from: LogWatermark);
```

`LogWatermark { seq_id: u64, segment_id: u64, file_offset: u64 }` identifies the
position after which to replay. `TimestampIndexAdapter` tracks the highest
`seq_id` it has applied and can rebuild by replaying frames with
`seq > watermark`. `rebuild_from` is used when a snapshot is valid but a derived
index is missing/corrupt, and as the fallback path. The primary index itself is
not a `DerivedIndex`; its snapshot install is explicit.

### 1.4 When snapshots are written

- on clean `Drop` (after the flusher stops);
- after `compact()` and after `enforce_retention()` (the segment set changed);
- before a hot backup;
- periodically (default every 256 MB of new log or 10 minutes, configurable);
- not while another snapshot is being written.

**Consistency:** take `maintenance_lock`, then a short barrier on `write_lock` +
`active_file` (the flusher holds `active_file` for a batch and updates the index
inside it). Under the barrier: read `W = current_sequence_id - 1`, serialize the
index into an in-memory buffer, record the segment set. Release all locks, then
write/encrypt/fsync/rename the buffer. The pause is proportional to index size,
not disk I/O; it is measured. If the pause proves too large, the fallback design
is a background copy plus an overlay of index mutations after `W` (documented
but not part of v1).

### 1.5 Recovery

```
load newest valid snapshot (retain 1–2)
  -> install primary + derived indexes
  -> current_sequence_id = W + 1
  -> replay all segments, skipping frames with seq <= W
  -> apply on_recover hooks for the tail
  -> recover, then optionally write a fresh snapshot
```

No valid snapshot -> existing full replay from seq 1. Recovery logs whether a
snapshot was used, its watermark, and the discarded-snapshot reason.

### 1.6 Measurement

Add `recovery_bench` (or a `load_bench --recover-only` mode) that opens a
prepared directory with and without a snapshot at 100k / 1M records and reports
wall time and index size. The first implementation must publish
`snapshot_size / index_size`, recovery time and the write pause.

## 2. Integrity: hash-chained segment manifest

The chain covers **segment-set changes**, never segment contents (a segment can
be large; its hash is recorded once).

### 2.1 Manifest

`integrity.log`, append-only, one canonical line per event:

```
prev_hash [32] | event_seq u64 | event | crc
hash = BLAKE3(prev_hash || canonical(event))
```

Events:

| event | fields |
|---|---|
| `SegmentSealed` | `segment_id`, `file_len`, `content_hash`, `first_seq`, `last_seq` |
| `Compacted` | `inputs: [id]`, `outputs: [id]`, `reason` |
| `RetentionDeleted` | `ids: [id]`, `as_of_seq`, `reason` |
| `ShredPurged` | `tenant`, `key_indices`, `segments`, `at_seq` |
| `Snapshot` | `watermark`, `snapshot_hash` |
| `Backup` | `backup_id`, `cut_seq`, `manifest_hash` |
| `Restore` | `backup_id`, `to_seq`, `operator` |

Ordering is the existing crash-safe pattern: **intent, then destructive action,
then done**. `RetentionDeleted` is appended and fsynced before unlinking;
`Compacted` is recorded after the output is durable but before sources are
unlinked (recovery accepts both copies and uses `seq_id` merging).

`content_hash = BLAKE3(file bytes including footer)`. For the active segment it
is computed at the backup/close cut over `[0, cut_offset)`.

### 2.2 Anchors and signatures

Every N events (default 1024) and before every backup, append a signed anchor:

```
anchor_seq u64 | head_hash [32] | suite u8 | signature
```

- Default: Ed25519 over the anchor bytes, using a `manifest.ed25519` key created
  by `liven keys init --integrity` (0600, public key exportable).
- With `pqc`: hybrid Ed25519 + ML-DSA-65 (`pqc::HybridSigningKey`), suite id `1`.
- The **latest anchor is also stored outside the data directory**
  (`security.integrity_anchor_path`, e.g. `/etc/liven/latest.anchor`) and in
  every backup target. On open, if the data directory head is older than the
  external latest, that is a rollback and startup fails closed (an explicit
  restore writes a `Restore` event and updates the external anchor).

### 2.3 What tampering is detected

- **Modified segment:** content hash mismatch at open/restore.
- **Deleted segment:** a segment referenced by the current chain is absent and
  no `RetentionDeleted`/`Compacted`/`ShredPurged` event covers it.
- **Modified manifest:** hash chain break or signature mismatch.
- **Rollback:** signed head older than the external latest anchor (and older
  than the backup target's head).
- **Reordered/replayed events:** `event_seq` monotonicity + `prev_hash`.
- **Compaction:** `Compacted` names inputs and outputs; both may exist until
  unlink, so a crash never looks like deletion. Restore only accepts the
  declared output set.
- **Retention:** deletion is explicit; PITR restore refuses if a required
  segment was deleted by retention outside the window.

## 3. Sealed-segment footer

Appended after the last frame when a segment is sealed (rollover, compaction
output, salvage output, backup cut for the active prefix):

```
footer_payload:
  version u16
  first_seq u64 | last_seq u64 | frame_count u64
  content_hash [32]                       // BLAKE3 over frames
  entries: [(seq_id u64, key_index u32, token [16])]
footer:
  magic "LIVFOOT1" | payload_len u32 | payload_crc32 u32 | payload
trailer (fixed 32 bytes at EOF):
  magic "LIVEND01" | footer_offset u64 | footer_len u32 | trailer_crc32 u32
```

- `token = BLAKE3_keyed(footer_key, IndexKey)`, where
  `footer_key = HKDF(DEK[key_index], "liven/footer/v1" || segment_id)`.
  Tokens reveal nothing about keys; a shredded DEK makes its tokens
  unverifiable, which is acceptable (the frames are unreadable anyway).
- For plaintext segments (encryption off), tokens are omitted; the footer still
  carries the content hash.
- **Repair of `encrypt_metadata` frames:** read the footer entry for the torn
  `seq_id`, compute tokens for the in-memory index keys using that entry's
  `key_index`, and drop the matching key. This removes the `--accept-stale-risk`
  requirement for footer-bearing segments. Footer-less encrypted-metadata
  segments keep the current refusal/opt-in behaviour.
- **Back-compat:** no trailer -> footer-less legacy segment, handled exactly as
  today. Compaction builds a new footer for its output from the copied frames
  (tokens are copied; content hash recomputed). The footer is included in the
  segment content hash; the trailer CRC covers the footer header only.
- Retention/compaction never need to parse the footer; recovery reads it only
  for verification and repair.

## 4. Hot backup

### 4.1 API and cut

- Embedded: `StorageEngine::backup_to(&Path, BackupOptions) -> BackupReport`;
  `Liven::backup_to(..)`.
- CLI: `liven backup --to <dir> [--to-seq N]`.

Cut procedure (writes continue):

1. Take the **backup read lock** (compaction/retention take the write side
   before unlinking; see §6).
2. Short barrier (`maintenance_lock` + `active_file`): record
   `cut_seq = current_sequence_id - 1`, `active_segment_id`, `cut_offset`
   (fsynced prefix), and the sealed segment list with lengths/hashes.
3. Release the barrier. Copy sealed segments (`temp -> fsync -> rename`) and the
   active prefix `[0, cut_offset)` to `target/segments/`.
4. Copy the key registry prefix (manifest + wrapped DEKs), the integrity log
   prefix, the shred journal, and the newest snapshot ≤ `cut_seq`.
5. Write `backup.manifest` (cut watermark, segment hashes, key-registry hash,
   snapshot watermark, shred epoch) and sign it (§2.2).
6. Re-hash every copied file; fsync the target directory.

The active segment is append-only, so a prefix read is safe. `cut_seq`/offsets
are in the signed manifest; restore never needs writes that happened after the
cut.

### 4.2 Write-path impact

The barrier holds the flusher for one batch boundary, then releases; the copy
is concurrent. Compaction/retention cannot unlink a segment the backup still
needs (read lock). The write-path bench gains a `--with-backup` mode to measure
the impact.

## 5. Keys and shred in backups

- A backup contains **wrapped DEKs and the key registry manifest**, never the
  master key/KEK and never the Vault token. Local-provider restores need the
  master key (or the recovery export); Vault restores need the same Transit
  key/namespace.
- A separate append-only `shred.log` records
  `(tenant, key_indices, at_seq, at_ms)` and is copied into every backup.
- **Never resurrect a shredded tenant:**
  - A backup taken **before** a shred contains the old wrapped DEK. On restore,
    after verifying the backup, read the **newest shred journal** (the backup
    target keeps a `shred/` journal updated on every shred) and, for every shred
    event (even those after the backup's cut):
    1. delete the named `keys/<n>.key` files and append a `Shredded` event;
    2. mark the tenant purged so recovery skips those frames;
    3. run the normal shred purge (index removal + rollover + compaction) before
       the engine serves reads.
  - If the target has no shred journal and the backup predates the only known
    shred epoch, restore **refuses** with an explicit error rather than risk
    resurrection.
- Crypto-shredding is permanent across PITR: a restore to a point before a
  shred still excludes that tenant.

## 6. Incremental backup and PITR

### 6.1 Shipping before deletion

Add a `backup_cursor` (in the data dir, mirrored in the target):

```json
{ "shipped": [segment_id...], "shipped_through_seq": N,
  "oldest_restorable_seq": M, "target": "..." }
```

Compaction and retention take the backup **write lock** before unlinking and
check:

- if a target is configured and a segment is not shipped, move it to
  `pending_delete` (do not unlink) and log a warning;
- the backup run ships pending segments first; once the target fsyncs and its
  manifest records them, the cursor advances and the next maintenance pass may
  unlink.

Without a configured target, current behaviour is unchanged. This is what keeps
the PITR window from being silently truncated by compaction.

### 6.2 Target layout and incrementals

```
target/
  segments/<id>-<content-hash>.liven
  snapshots/<watermark>.snap
  backups/<backup_id>.manifest        (signed)
  integrity.log / anchors/
  shred/
```

A backup run copies only files not already present (id + content hash). A
`full` backup is just the first incremental with an empty base; every manifest
records its base backup id, so a restore walks the chain. Target retention
keeps `daily:N`/`weekly:M` (configurable) full+incremental sets and runs a
reachability GC: a segment is deleted only if no retained backup/PITR point
needs it.

### 6.3 PITR

- **Window:** `[oldest_restorable_seq, latest_cut_seq]`. The lower bound is the
  oldest retained base plus its incrementals; the upper bound is the last
  successful backup cut. Writes after the last backup are outside the window.
- `liven restore --from <target> --to <new_dir> --to-seq N|--to-time T`:
  1. choose the newest snapshot with `watermark <= N` (or the base snapshot);
  2. materialize the segment set from the signed manifests as of `N`;
  3. replay frames with `seq <= N` and stop at the first frame `> N`;
  4. apply all shred events (permanent), then open the engine (recovery completes
     the index) and run the full verifier.
- Restores write to a **new directory**; the source target and any live DB are
  never modified. The restored directory gets a `Restore` manifest event and a
  fresh sequence counter (`N + 1`).
- If the AES-GCM suite is ever added, PITR/restore must rotate DEKs (or the
  epoch) before accepting writes, because `seq_id` can repeat.

## 7. Remote targets

**Phase 2 ships local directories only.** Remote is a later increment.

Options for S3-compatible storage, assessed against the pure-Rust rule:

1. `object_store` (Apache Arrow) + `reqwest`/`rustls`: S3 support is good, but
   the default rustls provider is `aws-lc-rs` (C). Not acceptable unless paired
   with a verified pure-Rust provider.
2. A minimal SigV4 client over `rustls` with a pure-Rust crypto provider: viable
   only after that provider is vetted; needs multipart upload, retries, and
   range reads.
3. Plain `http://` to a loopback MinIO/S3 gateway (same restriction as Vault):
   limited to trusted-local deployments; no general S3.
4. **External sync (recommended interim):** back up to a local staging
   directory and let an operator-run `rclone`/`aws s3 sync` upload it. Zero new
   dependencies and no TLS burden in LivenDB; the signed manifest makes the
   upload verifiable on restore.

## 8. Restore verification

`liven restore` and `StorageEngine::restore_from` are **verify-first, fail
closed**:

1. verify the signed manifest chain from the newest external anchor;
2. verify every referenced segment's content hash and length;
3. verify snapshots (header, CRC, BLAKE3, AEAD);
4. verify the key registry MAC and the shred journal chain;
5. materialize into a temp directory, then run `recover()` in a verification
   pass; any error aborts and deletes the temp directory;
6. only then rename into the destination (must not be an existing live data
   dir) and update the external anchor.

`--verify-only` performs 1–5 without installing. A mismatch reports the segment
id/event and exits non-zero; no data is accepted.

## 9. Sidecar purge on shred

Sidecars that may contain tenant frames:

- `*.torn-<offset>.bak` (torn-region copies),
- `*.liven.repair-<ts>` (repair backups),
- salvage segments and `*.salvage-*` markers,
- old exports/import files (outside the data dir), and
- backup-target segments.

Design:

- Record each sidecar in `integrity.log` as
  `Sidecar { path, segment_id, created_ms }` when created.
- On shred, append `ShredPurged { tenant, key_indices, segments }` **before**
  deleting anything. The segments set is the tenant's current frame set (from
  the index/footer tokens). Delete sidecars whose `segment_id` is in that set;
  delete orphan sidecars older than the shred if their segment is gone (they
  may contain the tenant).
- Startup resumes `PurgePending` for sidecars not yet deleted, and reports any
  remaining paths.
- Backup targets: the shred journal makes old backups unreadable for the tenant
  (wrapped DEKs deleted on restore). A `backup purge --tenant` job may delete
  segments whose footer tokens show only that tenant; shared segments cannot be
  physically purged, so **crypto-shredding is the guarantee**.
- Plaintext exports cannot be erased by the database; required-mode exports are
  encrypted and the shredding of the DEK makes them unreadable. Document this.

## 10. Tests and benchmarks

### Crash points (`test-hooks`, power-loss harness)

- snapshot: after barrier, after temp write, after rename;
- backup: after enumeration, after first segment copy, after manifest sign,
  after target fsync;
- restore: after verify, after temp install, after rename;
- compaction with a pending backup: before unlink, after cursor advance;
- shred during backup and shred during restore.

### Correctness / tamper tests

- snapshot valid -> tail replay; snapshot corrupt -> full rebuild, DB opens;
- snapshot references a compacted/deleted segment -> discarded;
- flip a segment byte -> open/restore fails; manifest edit -> chain/signature
  failure; deleted segment without an event -> failure; reordered lines ->
  failure; rollback to an older signed head -> external-anchor failure;
- footer: tamper token/content hash -> detected; footer-less segment still
  opens; `encrypt_metadata` repair uses the footer without the opt-in flag;
- shred then restore an old backup -> tenant absent, DEK files removed, frames
  not readable; restore refuses without a shred journal when the backup predates
  the shred;
- PITR to seq/timestamp before and after compaction, retention and shred;
- backup while writes continue; restore while the source DB keeps writing.

### Benches

- `recovery_bench`: recovery time vs data size (100k / 1M records), with and
  without snapshot; snapshot write pause; snapshot size/index size;
- `backup_bench`: MB/s and segments/s for full and incremental, with concurrent
  writes; write-path p50/p99 during backup (extend `write_path_bench` with a
  `--with-backup` mode);
- restore throughput and verify cost;
- run in the Linux x86_64 job (`.github/workflows/bench-crypto.yml` gains a
  Phase 2 job) and record under `bench-results/`.

## 11. Open decisions for approval

1. **Snapshot consistency:** approve the short barrier + in-memory serialize
   approach (simple, bounded pause), or require the background-copy + overlay
   design from the start.
2. **Integrity signing key:** a new `manifest.ed25519` key in the registry vs a
   separate file; and whether the external latest-anchor path is mandatory
   (recommended) or optional.
3. **Backup layout:** content-addressed `segments/` + signed per-run manifests
   (proposed) vs one self-contained directory per backup.
4. **Shred journal location:** data-dir `shred.log` mirrored into every target
   (proposed); restore refuses if the target lacks a journal and the backup
   predates the known shred epoch.
5. **PITR granularity:** sequence id + timestamp (proposed); no wall-clock
   ambiguity resolution beyond storing both.
6. **S3:** local staging + external sync first (proposed); defer S3 until a
   pure-Rust TLS provider is approved.
7. **Footer key derivation:** per-DEK HKDF with `segment_id` (proposed) vs a
   single per-tenant footer key. The former binds tokens to a segment; the
   latter lets tokens be compared across segments.
