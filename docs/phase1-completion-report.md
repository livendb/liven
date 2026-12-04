# Phase 1 — encryption at rest: completion report

Status: **complete for the approved increments**, with the limitations listed
below. Phase 2 (snapshots, hot backup, PITR, sidecar purge) has not started.

## Delivered

| increment | status | notes |
|---|---|---|
| Key registry + `KeyProvider` (local/env) | done | MAC'd manifest, per-tenant DEKs, crash-safe create/shred ordering, `liven keys init` |
| Frame-envelope cipher (2a) | done | XChaCha20-Poly1305, suite `1`, nonce CSPRNG, DEK cache |
| Engine wiring (2b) | done | `StorageOptions::encryption_mode/cipher`, off/on/required, recovery from cleartext metadata, power-loss tests |
| Shred purge | done | key destroyed → `PurgePending` → forced rollover → compaction → `PurgeComplete`; resumed on open |
| `encrypt_metadata` | done | flag `0x20`, recovery/scan/retention aware, opt-in |
| CLI `--repair` key loading | done | local or Vault; `--accept-stale-risk` for unidentifiable encrypted-metadata frames |
| Vault Transit provider | done | loopback `http://` or Unix socket only; local manifest MAC key; token env/file refresh; mock + `#[ignore]` integration tests |
| Optional `pqc` | done (off) | hybrid X25519+ML-KEM-768 and Ed25519+ML-DSA-65; recovery-init/export/rewrap |
| Encrypted exports | done | `LIVENX01` container; required-mode plaintext export needs `--allow-plaintext-export` |
| Secure server defaults | done | auth on by default; new dirs 0700; startup permission inspection (production refuses unless `LIVEN_ALLOW_INSECURE=1`) |
| Benchmarks | done | dedicated scan pool, sync-off write A/B, payload microbench, 100k read path; Linux x86_64 CI job + script |

## On-disk and wire changes

- **No segment-format change.** Frames use the existing 26-byte header and v2
  segment header; encryption is marked by flags `0x08` (payload) and `0x20`
  (metadata too). Plaintext data remains readable.
- Key registry: `keys/manifest.log` gained `purge_pending` / `purge_complete`
  events (authenticated), and DEK files record wrap suite `1` (local) or `2`
  (Vault).
- Exports: new `LIVENX01` container (`magic | version | format | created_at |
  envelope`); plaintext JSONL and `LIVEN01` binaries remain importable.
- `Record` wire shape is unchanged (namespace is `#[serde(skip)]`); no client
  protocol bump was needed.

## Public API changes

- `cipher`: `EncryptionMode`, `AadContext`, sealed `Cipher` (plus
  `shred_tenant`, `pending_purges`, `mark_purge_complete`).
- `crypto`: `open`, `open_with_provider`, `open_vault`, `MasterKeyConfig`,
  `VaultConfig`/`VaultTransit`/`VaultHttpClient`/`VaultKeyProvider`,
  `resolve_manifest_mac_key`, `init_manifest_mac_key`, `WRAP_SUITE_VAULT_TRANSIT`.
- `storage`: `StorageOptions::{encryption_mode, cipher, encrypt_metadata,
  scan_threads}`; `StorageEngine::{shred_tenant, repair_with_cipher,
  scan_pool}`; `RecoveryReport::{plaintext_frames, stale_risk_frames}`.
  `repair_with_cipher` gained `accept_stale_risk`.
- `error`: `Encryption`, `EncryptedPayloadUnsupported`, `StaleRiskNotAccepted`.
- `embed`: `LivenConfig::{encryption_mode, encryption_master_key_path,
  encryption_allow_key_in_data_dir, encrypt_metadata, scan_threads}`.
- `config`: `security.encryption = { provider, mode, master_key_path,
  allow_key_in_data_dir, encrypt_metadata, vault { ... } }`,
  `limits.scan_threads`.
- `import_export`: export/import functions gained an optional `&dyn Cipher`
  (export also `require_encrypted`).
- `pqc` (feature): `HybridRecoverySecret`/`Public`, `HybridSigningKey`/
  `HybridVerifyKey`, `export_master_key`, `unseal_master_key`,
  `rewrap_recovery_export`; CLI `keys recovery-init|recovery-export|recovery-rewrap`.

## Vigil impact

- Defaults are **off**: existing directories open unchanged; no on-disk
  migration is required.
- Struct-literal construction of `LivenConfig`, `SecurityConfig` and
  `LimitsConfig` needs the new fields (or `..Default::default()`).
- `StorageOptions` still implements `Debug` (manual impl).
- Any Vigil code calling `import_export` must pass the new arguments
  (`None, false` for plaintext export; `None` for import).
- Enabling encryption requires `storage.format_version = 2` and a key; the
  engine refuses to start otherwise.

## Security properties

- AEAD AAD binds `seq_id, timestamp, type_tag, flags, payload_len` + suite +
  key index + cleartext metadata (metadata omitted when `0x20`).
- Per-DEK DEKs wrapped under a local KEK or Vault Transit; manifest lines are
  MAC'd with a separate local key.
- Shredding destroys the key and physically removes frames from all segments
  (forced rollover + compaction), with crash-safe resume.
- Exports are encrypted when a cipher is configured; required mode refuses
  plaintext unless overridden.
- New data dirs are 0700; startup checks data/keys/key-file permissions.

## Validation

- `cargo test --all-features` green; `cargo clippy --all-features --all-targets
  -D warnings` green; `cargo fmt --check` green; default build green.
- Power-loss tests cover encrypted append and shred-resume.
- `cargo tree --no-default-features --features crypto` and `... pqc` contain no
  `-sys`/`cc`/`bindgen` crate. (`server`/`tls` still uses `aws-lc-sys`.)
- Benchmarks: write overhead <1% with fsync off; full scans ~0–12%; point
  lookups add ~0.65 µs p50 on the Mac. The absolute Linux x86_64 p99 target is
  not yet measured.

## Known limitations / follow-ups

- **AES-GCM budget:** not implemented. Absolute budget (≤2 µs added p99 for
  ≤1 KiB on Linux x86_64) still needs a Linux run; the proposed 32-bit epoch
  scheme has a documented ~2^-32 nonce-reuse risk per crash.
- **Vault TLS:** loopback/unix only; no remote HTTPS.
- **PQC:** off by default, RustCrypto PQ crates unaudited, hash-chain anchoring
  is Phase 2, no restore command yet.
- **Metadata-encrypted repair:** without `--accept-stale-risk`, repair refuses
  unidentifiable frames; a Phase 2 sealed-segment footer with key-identity
  tokens is the durable fix.
- **Shred purge:** sidecars/backups/exports are not yet purged; active-segment
  purge is handled, but Phase 2 backups must participate. The S3/object-store
  path and remote backups are untouched.
- **TLS provider:** no change; options documented in
  `docs/tls-provider-options.md`. External termination is the supported
  pure-Rust deployment for now.
- **Linux bench results:** the workflow/script is added; no result file exists
  yet because this session ran on macOS.
