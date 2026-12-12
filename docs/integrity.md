# Integrity manifest and anchors (Phase 2)

LivenDB records segment-set changes in an append-only integrity manifest. The
manifest is independent of the segment data: it never rewrites a segment.

## Levels

| Level | What it gives you | What it does **not** give you |
|---|---|---|
| `corruption` (default) | BLAKE3 hash chain over manifest events, per-segment content hashes, external anchor files. Detects accidental corruption, truncation and deleted segments. | It is **not tamper-proof**. An attacker who can write the data directory can rewrite the chain and all internal anchors. |
| `tamper` | The same chain plus Ed25519 signatures on every anchor. The signing key must be outside the data directory (`signing_key_path` / `signing_key_env`) or a Vault Transit `ed25519` key (`vault_signing_key`). | The host/root and the signing-key source are still trusted. |

The external anchor is mandatory in server mode (`liven start`): configure
`integrity.external_anchor_path` to a durable path outside the data directory.
It detects rollback of the data directory relative to the last anchor written
by the server.

## Files

```
integrity.log                 append-only, one canonical JSON line per event
anchors/<seq>.anchor          per-anchor copies (signed at level tamper)
<external_anchor_path>        latest anchor, outside the data directory
snapshots/index-<watermark>.snap  index snapshots (sealed prefix only)
```

Manifest events:

- `segment_sealed` — segment id, length, BLAKE3 content hash, first/last seq,
  frame count, format version.
- `compacted` — input and output segment ids.
- `retention_deleted` — deleted segment ids.
- `snapshot` — watermark and BLAKE3 hash of the snapshot file.
- `shred_purged`, `backup`, `restore` — defined for the remaining Phase 2
  increments; not emitted yet.

Each line is `{"prev","seq","event","crc"}`. `hash = BLAKE3(prev || seq_be ||
canonical_event)`; the next line's `prev` must equal it. A partial trailing line
is truncated (a crash before the line was acknowledged); a complete line with a
bad CRC or chain break fails closed.

## Hashing

The active segment's BLAKE3 hasher is updated incrementally as frames are
written, under the same `active_file` lock as the append. Sealing finalizes the
hasher and appends `segment_sealed`; no segment is re-read or decrypted to seal
it. Compaction writes its output through a fresh hasher and records
`segment_sealed` + `compacted` after the output is fsynced and before the inputs
are unlinked.

## Recovery and bootstrap

- A valid manifest/anchors is verified before the engine serves writes. The
  default `verify_on_open = "cheap"` checks segment existence and recorded
  length. `"full"` hashes every sealed segment synchronously; `"off"` skips
  segment checks. A concrete mismatch fails closed.
- Unless `verify_on_open = "full"`, a background scrub verifies every sealed
  segment's content hash (`integrity.scrub = true`). A mismatch logs an alert,
  sets status `degraded`, and makes reads/writes/compaction/retention touching
  that segment fail closed.
- Existing directories created before Phase 2 have no manifest. Liven opens
  immediately with status `bootstrapping` and hashes inactive segments in a
  background thread, then writes an anchor. Set `integrity.bootstrap = false`
  to opt out. A read-only directory is tolerated with a warning
  (`integrity.warn_only_read_only`), but integrity is disabled for that open.
- At `level = tamper`, only the **first** bootstrap may adopt pre-existing
  segments. Once a signed manifest exists, a segment that is not covered by it
  fails closed: an attacker cannot add a segment and have it signed on open.
- Offline `--repair` re-hashes every segment after truncation/salvage. A
  changed segment gets a `repair_rebaseline` record containing both the old and
  new length/hash; a new segment gets `segment_sealed`. At `level = tamper` the
  repair path requires the signing key, otherwise it refuses.

## Index snapshots

A snapshot records the live primary index and the matching per-stream timestamp
entries as of a **cut**: the highest sequence id already applied to the index.
The cut is taken under a brief `active_file` barrier; the index is then iterated
without blocking writes, keeping entries with `seq_id <= cut`. Entries written
after the cut are excluded and replayed from the log.

- **Format:** `LIVSNAP1`, header version 2, 112-byte header (magic, version,
  flags, suite, watermark, created time, highest timestamp, segment-set hash,
  payload length/CRC32/BLAKE3, header CRC) plus a payload that begins with the
  active segment id. Version-1 snapshots are discarded and rebuilt.
- **Active segment:** the segment that was active at the cut keeps accepting
  appends, so its length is **excluded** from the segment-set hash; only its
  existence is checked. Every other referenced segment is immutable and is
  covered by the hash (existence + recorded length + manifest content hash).
- **Encryption:** when the engine encrypts writes, the payload is encrypted with
  the frame cipher under the purpose string `liven/snapshot`; the segment-set
  hash is the associated data. The header stays cleartext so an invalid
  snapshot can be detected without a key.
- **Triggers:** segment rollover, compaction, retention, and a periodic thread
  (`storage.snapshot_interval_secs`, default 600; `0` disables the periodic
  thread). `StorageEngine::write_snapshot()` writes an explicit cut, and
  `start_snapshot_thread(interval)` enables the periodic/rollover path.
  Snapshots are **not** written on shutdown: a shutdown snapshot would let a
  later open skip replaying sealed segments and therefore miss corruption
  introduced after sealing.
- **Fast open:** in `RecoveryMode::Default`, the newest valid snapshot is
  installed. Sealed segments whose manifest `last_seq` is at or below the
  snapshot watermark are **not opened**; `verify_segments` validates their
  existence and recorded length (and content hash under `verify_on_open =
  "full"`). The active segment and any segment that sealed after the cut are
  replayed, skipping frames at or below the watermark. Open time therefore
  scales with the index size and the active segment, not total data.
  `RecoveryMode::Strict` and `RecoveryMode::Repair` ignore snapshots and inspect
  every frame, so repair still sees corruption that a snapshot would have
  skipped. `StorageEngine::loaded_snapshot_watermark()` reports the watermark
  used for the current open.
- **Validation and fallback:** a snapshot is discarded (and recovery falls back
  to a full replay) if the header CRC, payload CRC/BLAKE3, magic, version,
  segment-set hash or a referenced segment's existence check fails. A bad
  snapshot never prevents the engine from opening.
- **Deferred corruption detection:** because a snapshot lets recovery skip the
  sealed prefix, corruption that appears in a sealed segment *after* the
  snapshot was taken is not seen at open. Reads that touch the bad frame still
  fail closed, and the background scrub (default) flags the segment and switches
  it to fail-closed. Use `verify_on_open = "full"` if open-time detection of
  sealed-segment corruption is required.
- **Retention of snapshots:** the newest two snapshot files are kept.

## Configuration

```toml
[integrity]
enabled = true
level = "corruption"        # corruption | tamper
anchor_interval = 1024
external_anchor_path = "/var/lib/liven/latest.anchor"
# signing_key_path = "/etc/liven/integrity.key"
# signing_key_env = "LIVEN_INTEGRITY_KEY"
# vault_signing_key = "liven-integrity"   # uses security.encryption.vault
bootstrap = true
verify_on_open = "cheap"  # cheap | full | off
scrub = true
warn_only_read_only = true
```

An anchor (and the external anchor) is written at every segment seal and on a
clean shutdown, in addition to `anchor_interval`.

`liven keys integrity-init [--path <file>] [--pub <file>] [--classical]` creates
a local signing key (0600) and its public-key sidecar. The key must be outside
the data directory.

New keys are **hybrid Ed25519 + ML-DSA-65** in builds with the `pqc` feature
(`--features full`): anchors and backup manifests carry both signatures and
verify only if both do, so they stay unforgeable unless both schemes are broken.
The key file is 64 bytes (two seeds), the public key 1984 bytes, and each
signature about 3.4 KB (Ed25519: 64 bytes). `--classical` creates an Ed25519 key
instead. Existing Ed25519 keys keep working; the key file's length selects the
scheme. Vault Transit signing stays Ed25519.

For Vault Transit, use an `ed25519` key and set `vault_signing_key`; the
address, token/token-file, mount and namespace come from
`security.encryption.vault`. The client remains restricted to loopback `http://`
or Unix sockets, and the Vault sign/verify endpoints are mock-tested only.

## Sealed-segment footer (segment header v3)

Segments written with `encrypt_metadata` use header version 3 and seal with a
footer. The footer exists so `--repair` can identify the key of an unreadable
frame without decrypting metadata.

- **Layout:** `LIVFOOT1` body (segment id, frame count, BLAKE3 of header+frames,
  one `(seq_id, key_index, token[16])` per frame, CRC32) plus an 8-byte `LFTR`
  trailer. The integrity manifest's content hash covers the whole file,
  including the footer, so the footer is tamper-evident through the manifest and
  anchors.
- **Tokens:** `BLAKE3_keyed(HKDF(DEK, "liven/footer/v1"), IndexKey)`, using the
  DEK at the entry's `key_index` (rotation-safe). Every frame gets an entry,
  including tombstones. Tokens reveal which frames are versions of the same key;
  they do not reveal the key itself.
- **Seal ordering:** write and fsync the footer, append `segment_sealed`, then
  create and fsync the next active segment. The active segment is never sealed
  in the manifest (it has no stable length).
- **Recovery:** a valid footer with no `segment_sealed` event is adopted with a
  `recovery_seal` event after validating the trailer, CRC, frames hash and
  first-sequence continuity; at `level = tamper` the event is signed with the
  runtime key and the open fails closed if the key is unavailable. A partial
  footer on the newest `FOOTER_PLANNED` segment is truncated at the last frame
  boundary and never parsed as frames. A sealed (non-newest) v3 segment without
  a footer fails closed. If every normal segment is sealed, the next active id
  is `max_normal + 1`.
- **Back-compat:** `format_version = 1` and non-`encrypt_metadata` segments keep
  writing v1/v2 with no footer; footer-less v2 segments remain readable.

## Status

`StorageEngine::integrity_status()` returns `disabled`, `bootstrapping`, `ready`
or `degraded(<reason>)`; `integrity_head()` returns the latest event sequence and
chain head.
