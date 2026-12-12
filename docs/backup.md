# Hot backup and verified restore (Phase 2, increments 4 and 5a)

LivenDB can take a **consistent snapshot of a live database** while writes
continue, and restore one into a new directory with verification first. The
code lives in `src/backup.rs` and `src/restore.rs`.

| What | Embedded / library | CLI | Query |
|---|---|---|---|
| Backup to any directory | `StorageEngine::backup_to` / `Liven::backup_to` | `liven backup --to <dir>` (server stopped) | — |
| Backup under the configured root | `StorageEngine::backup_named` | `liven backup --name <name>` (online if the server runs) | `backup("<name>")` (admin only) |
| Verify | `backup::verify_backup_with` | `liven restore … --verify-only` | — |
| Restore | `restore::restore_backup` | `liven restore --from … --to …` | — |

## Consistency: the cut

A backup first fixes a **cut** under a short barrier:

1. `maintenance_lock` is taken (no compaction or retention is mid-flight);
2. the backup read lock is taken (it is held for the whole copy);
3. the active-file mutex is taken briefly to read `cut_seq`, the active segment
   id, the fsynced active-segment length (`cut_offset`), the set of sealed
   segments, the key registry file list, the integrity manifest prefix, and the
   newest snapshot at or below the cut;
4. `maintenance_lock` and the active-file mutex are released and the copy
   proceeds concurrently with writes, holding only the backup read lock.

The active segment is append-only, so reading `[0, cut_offset)` after the
barrier is stable even while the flusher appends past it. Ordinary writes never
take the backup lock.

## Lock ordering

The order is **maintenance lock → backup lock** everywhere:

- backup: `maintenance_lock`, then the read lock, then the active-file mutex;
  `maintenance_lock` is released before copying;
- compaction and retention: do all their work (enumerate, read, write and seal
  the output, decide expiry) under `maintenance_lock`, then take the backup
  write lock **only around the unlink step**.

A backup never waits on `maintenance_lock` while holding the read lock, and the
write lock is only taken by holders of `maintenance_lock`, so a compactor waiting
for a running copy cannot deadlock it. A long copy delays only the unlink of a
concurrent compaction, not its work. A backup still waits for an in-flight
compaction or retention pass before taking its cut, because compaction writes
its output under its final segment name. (Increment 4 took the backup write lock
for the whole compaction, so a long backup stopped compaction from starting.)

## Target layout (manifest version 2)

```text
target/
  segments/<id>-<content-hash>.liven    sealed segments
  segments/<id>-prefix-<hash>.liven     active segment prefix [0, cut_offset)
  objects/<content-hash>                everything else, content-addressed:
                                        wrapped key files and key manifest,
                                        integrity.log prefix, anchors,
                                        snapshot, shred.log
  backups/<backup_id>.manifest          signed; maps names to objects
```

Every file is content-addressed, so a later backup into the same target never
changes a file an earlier manifest refers to: **every manifest in a target stays
verifiable and restorable**. Version 1 manifests (increment 4) wrote the
auxiliary files at fixed paths, so each backup overwrote the previous one's and
older manifests stopped verifying; version 1 manifests are rejected with a
message to take a new backup.

A backup **never** contains the master key, the KEK, a Vault token, or any
unwrapped key material. Local restores therefore need the master key (or the
recovery export); Vault restores need the same Transit key and namespace.

## Manifest and trust

`backups/<backup_id>.manifest` is a `LIVBAK1` JSON document (version 2):

- `body`: backup id, creation time, cut sequence, active prefix length, every
  segment (id, length, BLAKE3 content hash, frame statistics, active flag), the
  key-registry files (name, length, object hash), the integrity prefix
  (sequence, head, object hash, anchors), the snapshot, and the shred journal;
- `suite` / `signer` / `signature`: the integrity signer when one is configured
  (Ed25519, or Vault Transit `ed25519`). At corruption level the manifest is
  unsigned;
- `signer_public_key`: the hex Ed25519 public key that verifies the signature.
  For Vault Transit it is fetched from Vault (`GET /v1/<mount>/keys/<name>`) at
  backup time, so **Vault-signed manifests verify offline**.

**A valid signature alone proves nothing about who signed.** Anyone who can
write the target can edit a manifest and re-sign it with their own key. Trust
comes from a pinned key: `verify_backup_with(path, &TrustPolicy { trusted_keys,
require_trusted_signature: true })` refuses unsigned manifests and any signer
whose public key is not pinned. `verify_backup(path)` checks structure and
signature consistency only and is documented as such. Pin the `.pub` file
written by `liven keys integrity-init`: an Ed25519 key (raw 32 bytes, 64 hex
characters or `ed25519:<hex>`) or a hybrid key (raw 1984 bytes or hex), or a
Vault Transit key's public key. A hybrid key is pinned by its 32-byte BLAKE3
fingerprint, which is also what `RestoreReport::signer_key` reports.

Every copied file is written through a uniquely named temporary file, fsynced,
renamed, and its directory fsynced. After the manifest is written, every file
is re-hashed against the manifest and the target directories are fsynced before
success is reported. A `Backup` event is then appended to the live
`integrity.log`.

## Online backups

`backup("<name>")` is an ordinary query, so it goes through the same capability
check on REST, WebSocket and the native protocol: **administrators only**
(`CAP_ROOT`). It writes to `<backup.root>/<name>`:

```toml
[backup]
root = "/var/backups/liven"   # empty (default) disables online backups
```

- The name must be a plain directory name (letters, digits, `.`, `_`, `-`; not
  starting with `.`, at most 128 bytes), so a caller can never choose where on
  disk the server writes.
- A root that overlaps the data directory is refused.
- The executor runs the copy with `tokio::task::block_in_place`, so a long
  backup does not stall an async worker.

`liven backup --name <name> [--auth-key <admin key>]` sends this query to the
running server; with the server stopped it runs the same backup offline.

## Verified restore

`liven restore --from <target>/backups/<id>.manifest --to <new-dir>` (or
`restore::restore_backup`) is verify-first and fail-closed, and never writes
into the backup target, the live database or an existing directory:

1. verify the manifest format, the signature against the trust policy, every
   listed file's length and hash, and every manifest-supplied path and name
   (the manifest comes from the target, which restore does not trust to name
   files outside it);
2. check coherence: unique segment ids, exactly one active prefix matching the
   cut, no segment beyond `cut_seq`, a key-registry manifest whenever key files
   are listed;
3. copy every file into a hidden `.<dest>.restore-*` staging directory next to
   the destination, **re-hashing the bytes actually copied** (a file swapped
   after step 1 is caught), fsyncing files and directories;
4. open the staging directory with `RecoveryMode::Strict` and integrity
   `verify_on_open = full`; refuse if recovery reports any truncation, skipped
   segment, dropped key, salvage or stale-risk frame, or if the log holds a frame
   beyond `cut_seq`;
5. append a `restore` event to the restored integrity log, close the engine and
   atomically rename the staging directory into place.

Options: `--trusted-key <file.pub>` (repeatable; pins signers and requires a
trusted signature), `--shred-ledger <file>` (repeatable; an extra shred ledger
to apply), `--verify-only` (run steps 1–4, install nothing),
`--config <path>` (key provider for encrypted backups, integrity settings and
signing key for tamper-level backups). With `integrity.level = "tamper"` in the
config, restore refuses to run without `--trusted-key` unless
`--allow-untrusted` is passed explicitly.

Not restored: the index snapshot (a cache; the restored database rebuilds it)
and repair/torn sidecars. The restored database is a new lineage: give it its
own `integrity.external_anchor_path`.

## Shredded tenants stay shredded

A backup taken before `shred_tenant` still holds the tenant's key. To stop a
restore from bringing it back, destroyed keys are recorded in a **shred
ledger** (`shred-ledger.log`, one JSON line per `(tenant, key index)`):

- the engine appends to `<backup root>/shred-ledger.log` after every shred, and
  catches up on open (a crash can fall between the shred and the ledger write);
- every backup first syncs all destroyed keys into `<target>/shred-ledger.log`.

Restore reads the ledger in the target, in the target's parent directory (the
backup root for named backups) and any `--shred-ledger <file>` given. Before the
strict open it destroys every listed key that is still active in the restored
registry; a tenant left with no active key is purged during the open, as a live
shred would. The report lists the tenants it kept shredded. Only keys are
matched, so a tenant re-created after its shred keeps its new data.

At tamper-evidence level every ledger entry is signed with the integrity key
(Ed25519 or hybrid). A restore that requires a trusted signature (`--trusted-key`)
refuses any ledger entry that is unsigned or signed by a key it has not pinned,
so nobody who can write to the backup target can force a tenant to be erased.

Limits: without a configured `[backup] root`, a shred reaches older targets only
when the next backup into that target runs. Deleting entries from the ledger
cannot be detected from the ledger itself; keep the backup root on storage the
database host can write and attackers cannot. Without a signing key the entries
are unsigned and a restore without a trust policy applies them as they are. An
encrypted backup with an applicable ledger needs the key provider (`--config`);
without it restore fails closed.

## Crash behaviour

A backup is committed when its manifest is written; a restore when its staging
directory is renamed into place.

| point | state after the crash |
|---|---|
| `backup_after_enumerate` | no manifest; incomplete target, live data intact |
| `backup_mid_copy` | some segments copied; no manifest |
| `backup_after_manifest_sign` | complete manifest and files; verifies |
| `backup_after_target_fsync` | complete manifest and files; verifies |
| `restore_after_segments` | no destination; a staging directory may remain; retry works |
| `restore_after_ledger_shred` | no destination; a staging directory may remain; retry works |
| `restore_after_verify` | no destination; a staging directory may remain; retry works |
| `restore_after_rename` | complete, verified destination |

`tests/backup_tests.rs` and `tests/restore_tests.rs` assert these, plus: older
backups in a shared target still verify and restore their own state; a tampered
segment, a swapped file and an unsafe manifest path are refused with nothing
installed; a forged manifest re-signed by another key verifies structurally but
is refused with the expected key pinned; encrypted backups restore only with
their key provider.

## Limitations

- **Full backups only.** Incremental shipping, the backup cursor and PITR
  (`--to-seq` / `--to-time`) are increment 6.
- **Shred semantics** (refusing to resurrect a tenant shredded after the backup)
  are increment 5b. Until then a backup taken before a shred restores that
  tenant's frames; with the key destroyed they are unreadable, but the
  restored key registry still lists the tenant.
- **Snapshot validation**: the snapshot is copied but not restored.
- **Vault**: the Transit key's public key is read at backup time; rotating the
  Transit key produces a new public key, so pin each version you expect.
