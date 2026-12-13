# LivenDB encryption threat model (Phase 1)

Scope: encryption at rest for stream data and its derived artifacts. This is a
living document; update it as the design lands.

## Assets

- **Data at rest**: segment files (`.liven`), torn-tail/salvage sidecars
  (`.bak`), exports, backups, and (Phase 2) index snapshots.
- **Integrity metadata**: `integrity.log`, `anchors/`, and the external anchor
  file. At `level = corruption` these detect accidental corruption only. At
  `level = tamper` the anchors are signed by a key outside the data directory
  (or a Vault Transit key).
- **Data-encryption keys (DEKs)**: one 32-byte key per tenant.
- **Master key / KEK**: the root of trust that wraps DEKs.

## Trust boundaries

1. **Data directory** (`storage.data_directory`) — governed by the file-system
   ACL. It must not contain the master key.
2. **Master-key source** — `LIVEN_MASTER_KEY` (env), a key file **outside** the
   data directory, or (later) HashiCorp Vault Transit. Never in the data
   directory unless `allow_master_key_in_data_dir` is explicitly set.
3. **Process memory** — trusted for the purposes of this model (see *Out of
   scope*).
4. **Backups / remote targets** — treated as untrusted storage; encrypted with
   the same DEKs, and the key registry is included so a restore can decrypt.

## Threats and mitigations

| Threat | Mitigation |
|---|---|
| Disk/backup theft exposes values | XChaCha20-Poly1305 AEAD over values (and vectors); cleartext metadata is minimal and documented below |
| Cross-tenant disclosure | Per-tenant DEK; per-frame key index; AAD binds the frame to its namespace/stream/key |
| Ciphertext relocation/relabeling | AAD includes `seq_id`, `timestamp`, `type_tag`, `flags`, `payload_len`, suite, key index and the cleartext metadata. `segment_id` is **not** in the AAD (rollback/reordering is the hash chain's job) |
| Key-file swapping | The wrapped-DEK AAD binds `index` + `tenant`; a swapped blob fails to unwrap |
| Master-key loss | **Recovery export**: wrap the KEK to an offline public key (hybrid X25519+ML-KEM-768 when `pqc` is on) so data can be recovered without the online master key |
| Nonce reuse | A fresh 24-byte random nonce per frame from a ChaCha20 CSPRNG (seeded and periodically reseeded from the OS). Nonces are never derived from offsets/counters, so crashes, rollovers, compaction, salvage and concurrent writers cannot reuse one under the same key |
| Crash between key-file write and manifest append | Manifest is authoritative: Create = write+fsync wrapped DEK → append manifest → use. Orphan key files without a manifest entry are ignored |
| Crash during shred | Shred = append intent → delete key file → fsync dir → append done. Reopen finishes any intent idempotently |
| A shredded key still decrypts | DEK is deleted; frames become unrecoverable. Recovery **skips** frames whose key is shredded (no corruption report) |
| Tampered manifest | Manifest lines are JSON; a partial trailing line is truncated on open (an unacked append). Corrupt complete lines fail closed |

## Integrity and tamper evidence

- `level = corruption` is **not tamper-proof**: an attacker with write access
  to the data directory can rewrite the hash chain and internal anchors. The
  external anchor detects rollback relative to the server's last anchor, not
  arbitrary forgery.
- `level = tamper` requires a signing key outside the data directory (path or
  env) or a Vault Transit `ed25519` key. Anchors are verified on open; a bad
  signature, chain break, missing sealed segment, or content-hash mismatch
  fails closed.
- Local Ed25519 keys are expected to be 0600. The public key is not secret; the
  private key must not be backed up with the data directory.

## What stays readable until the purge

Crypto-shredding deletes the DEK, which makes **values, vectors, and any
encrypted metadata** unrecoverable immediately. However, until the tenant's
frames are physically purged, the following remain visible to anyone with disk
access:

- **Cleartext metadata by default**: stream names, key bytes, namespace
  components, record timestamps, frame sizes, type tags, flags and sequence ids.
- Segment/file layout and counts.

With `encrypt_metadata` enabled, keys/namespace/stream move inside the
ciphertext and are also unrecoverable on shred. In both modes, **shredding
schedules a mandatory purge** of the tenant's frames across segments, sidecars
and backups; the purge is what removes the remaining cleartext metadata and
reclaims space. Operators must treat "shredded" as "unrecoverable ciphertext"
immediately and "purged" as "cleartext metadata gone".

## Out of scope

- A compromised host or root attacker (can read process memory and keys).
- Side-channel attacks (timing, cache, power) on the host.
- Malicious insiders with access to the master-key source.
- Compromise of the KMS/Vault itself.

## Key-path policy

The default master-key path is outside the data directory
(`$XDG_CONFIG_HOME/liven/master.key` or `$HOME/.config/liven/master.key`).
Liven refuses to start if the resolved key file is inside the data directory
unless `security.allow_master_key_in_data_dir = true` is set explicitly; doing
so places the root of trust inside the very directory it is meant to protect
against (backups, volume snapshots, accidental sharing).
