# Hot backup (Phase 2, increment 4)

LivenDB can take a **consistent snapshot of a live database** while writes
continue. The implementation lives in `src/backup.rs`; the engine entry point is
`StorageEngine::backup_to`, exposed to embedders as `Liven::backup_to` and to
operators as `liven backup --to <dir>`.

## Consistency: the cut

A backup first fixes a **cut** under a short barrier:

1. the backup read lock (`backup_lock.read()`) is held for the whole copy;
2. `maintenance_lock` and the active-file mutex are taken briefly to read
   `cut_seq = current_sequence_id - 1`, the active segment id, the fsynced
   active-segment length (`cut_offset`), the set of sealed segments, the key
   registry file list, the integrity manifest prefix, and the newest snapshot at
   or below the cut;
3. the barrier is released and the copy proceeds concurrently with writes.

The active segment is append-only, so reading `[0, cut_offset)` after the
barrier is stable even while the flusher appends past it. Ordinary writes never
take the backup lock.

## Lock ordering

The order is **backup lock → maintenance lock** everywhere:

- backup: read lock, then `maintenance_lock`, then the active-file mutex;
- compaction and retention: write lock, then `maintenance_lock`.

This prevents the deadlock that would occur if a backup held the read lock
waiting for `maintenance_lock` while a compactor held `maintenance_lock` waiting
for the write lock. The cost is that compaction and retention wait for the whole
copy; writes do not.

## Target layout

```text
target/
  segments/<id>-<content-hash>.liven    sealed segments
  segments/<id>-prefix-<hash>.liven     active segment prefix [0, cut_offset)
  snapshots/<watermark>.snap            newest snapshot <= cut (optional)
  backups/<backup_id>.manifest          signed
  integrity.log                         manifest prefix at the cut
  anchors/<seq>.anchor                  anchors at or below the cut
  keys/manifest.log                     wrapped DEKs only
  keys/<index>.key
  shred.log                             always present (empty until increment 5)
```

A backup **never** contains the master key, the KEK, a Vault token, or any
unwrapped key material. Local restores therefore need the master key (or the
recovery export); Vault restores need the same Transit key and namespace.

## Manifest

`backups/<backup_id>.manifest` is a `LIVBAK1` JSON document:

- `body`: backup id, creation time, cut sequence, active prefix length, every
  segment (id, length, BLAKE3 content hash, frame statistics, active flag),
  the key-registry file hashes, the integrity prefix (sequence, head, length,
  hash, anchor hashes), the snapshot (watermark, hash), and the shred journal;
- `suite` / `signer` / `signature`: the integrity signer, when one is
  configured (Ed25519). At corruption level the manifest is unsigned.

The signature covers `serde_json::to_vec(body)`; verification re-serializes the
same body. `liven::backup::verify_backup` performs a self-contained verification
of unsigned and Ed25519 manifests (the public key is in `signer`). Vault-signed
manifests cannot be verified offline and return an explicit error.

Every copied file is written through a temporary file, fsynced, renamed, and its
directory fsynced. After the manifest is written, every file is re-hashed
against the manifest and the target directories are fsynced before success is
reported. A `Backup` event is then appended to the live `integrity.log`.

## Crash behaviour

A backup is committed when its manifest is written. Crash points:

| point | state after the crash |
|---|---|
| `backup_after_enumerate` | no manifest; incomplete target, live data intact |
| `backup_mid_copy` | some segments copied; no manifest |
| `backup_after_manifest_sign` | complete manifest and files; verifies |
| `backup_after_target_fsync` | complete manifest and files; verifies |

`tests/backup_tests.rs` asserts that the live data directory always reopens with
every key intact and that any manifest that survived verifies completely.

## Limitations (increment 4)

- **Full backups only.** Incremental shipping, the backup cursor and PITR
  (`--to-seq` / `--to-time`) are increment 6.
- **Offline CLI.** `liven backup` opens the data directory directly; its locks
  are process-local, so it refuses to run while the server is running. A truly
  hot backup of a live engine is `Liven::backup_to` / the embedded API.
- **Snapshots are copied as-is.** A snapshot that became stale because of
  compaction after it was written is copied, but a restore discards it and
  replays fully. Snapshot validation against the pinned segment set lands with
  restore.
- **Shred semantics** (purging backups, applying post-backup shred events on
  restore) are increment 5/6. Increment 4 only guarantees that every backup
  contains a `shred.log`. A backup taken before a shred may still contain
  encrypted frames for that tenant; the tenant's key is destroyed, so they are
  unreadable, and the shred journal is what a later restore uses to purge them.
- **Vault-signed manifests** need the Vault provider to verify.
