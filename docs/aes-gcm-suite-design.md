# Optional AES-256-GCM data suite — design (not implemented)

Status: **proposal only.** The default remains XChaCha20-Poly1305. This document
records the design so it can be implemented behind a feature flag if the
<10% point-lookup budget cannot be met on x86_64 with AVX2.

## Motivation

On the Apple M4 (portable ChaCha20 + portable Poly1305) an encrypted point
lookup or key-filtered query costs ~0.6–0.9 µs more than plaintext
(**+58–62%**). Full scans are ~+11% after parallelisation. On x86_64 the
ChaCha20/Poly1305 backends auto-select AVX2, which should narrow the gap, but
small per-record opens remain dominated by fixed AEAD cost. `aes-gcm`
(RustCrypto) uses hardware AES/CLMUL intrinsics on x86_64 (AES-NI + PCLMULQDQ)
and ARMv8 (AES + PMULL), with a pure-Rust fallback. No C dependency.

**Budget change (approved):** the relative point-lookup/filtered-query budget
was replaced by an **absolute** target: **≤2 µs added p99 latency for values
≤1 KiB on Linux x86_64**. The relative 10% target was not achievable for small
records with software AEAD. The new absolute target still needs a Linux x86_64
run (see `.github/workflows/bench-crypto.yml`); it has not been validated yet.

## Suite and envelope

- New data suite id: `DATA_SUITE_AES_256_GCM = 2`.
- Envelope: `suite u8 | key_index u32 | nonce[12] | ciphertext || tag(16)`.
  Same `ENVELOPE_PREFIX_LEN` math with a 12-byte nonce (current XChaCha20 uses
  24, so the prefix length becomes suite-dependent and is read from the suite).
- AAD: identical construction to the current suite — frame header minus CRC
  (`seq_id, timestamp, type_tag, flags, payload_len`) ‖ suite ‖ key_index ‖
  cleartext metadata (empty when `encrypt_metadata` is on). No change to the
  frame format or flags.
- Mixed suites are allowed per frame; the DEK file records the preferred suite
  for new writes, and the frame envelope records the suite actually used.

## Nonce strategy

AES-GCM's 96-bit nonce must never repeat under one key. Proposed:

```
nonce = epoch[4] || seq_id[8]
```

- `seq_id` is the frame's globally unique, monotonically increasing sequence id.
  Recovery resumes above the highest observed id, so a normal restart never
  reuses one.
- `epoch[4]` is a random 32-bit value generated when the DEK is created and
  stored **inside the wrapped DEK file** (authenticated by the wrap AAD). It
  separates nonce spaces across DEKs and across restores that might otherwise
  replay sequence ids.
- Within one DEK, `(epoch, seq_id)` is unique. After a PITR/restore that rewinds
  the log, the DEK must be rotated before accepting writes (or the epoch
  regenerated), because the same `seq_id` could otherwise repeat. This is a
  documented restore invariant, enforced by the Phase 2 restore path.
- No per-frame RNG call: the nonce is derived, so it is deterministic across
  retries of the same seq_id (the frame is only written once).
- **Known limitation:** a crash that loses a frame can reuse that frame's
  `seq_id` on restart while the 32-bit random epoch is re-drawn, giving a
  ~2^-32 nonce-reuse probability per such event. Any future version must use a
  stronger scheme (e.g. a persisted per-DEK monotonic counter or an epoch
  stored durably with the key) before AES-GCM is enabled by default.

Rejected alternative: random 96-bit nonces. With 2^32 frames under one key the
collision probability is ~2^-33, which is not acceptable for a durable store.

## Suite selection and migration

- `security.encryption.data_suite = "xchacha20-poly1305" | "aes-256-gcm"`
  (default unchanged). `cargo` feature `crypto-aes-gcm` gates the dependency.
- New frames use the configured suite. Existing frames keep their envelope's
  suite and are read normally.
- Switching suites for existing data is the same explicit, crash-safe rewrite
  path already planned for DEK rotation (verbatim compaction cannot re-encrypt).

## Verification before enabling by default

1. `cargo tree` shows `aes-gcm`, `aes`, `ghash` with no `-sys`/`cc`/`bindgen`.
2. Cross-architecture benches: point lookup, filtered query, 1 KiB and 16 KiB
   payloads on x86_64 with AVX2/AES-NI.
3. Nonce-uniqueness property test: every `(key_index, epoch, seq_id)` is unique
   across generated frames, including after recovery and compaction.
4. Power-loss and shred tests re-run with the AES suite.
5. External cryptographic review of the suite and nonce construction.
