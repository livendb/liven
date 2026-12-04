# Optional post-quantum layer (`pqc`)

Status: **off by default.** Enable with `--features pqc` (it implies `crypto`).

## Crates and audit status

| crate | version | role | audit |
|---|---|---|---|
| `ml-kem` | 0.3.4 (RustCrypto) | ML-KEM-768 encapsulation | no external audit |
| `ml-dsa` | 0.1.2 (RustCrypto) | ML-DSA-65 signatures | no external audit |
| `x25519-dalek` | 3.0.0 | X25519 key agreement | widely deployed, no audit of this composition |
| `ed25519-dalek` | 3.0.0 | Ed25519 signatures | widely deployed |

All are pure Rust; `cargo tree --no-default-features --features pqc` contains no
`-sys`, `cc`, `bindgen`, `ring` or `aws-lc` crate. Keep the feature off until the
composition and the RustCrypto PQ crates have had external review.

## Hybrid recovery KEM

- Public key: `x25519_pub[32] || mlkem768_ek[1184]` (1216 bytes).
- Secret key: `x25519_secret[32] || mlkem768_seed[64]` (96 bytes, zeroized).
- Seal: ephemeral X25519 + ML-KEM-768 encapsulation; HKDF-SHA256 over both
  shared secrets with the caller context as salt; XChaCha20-Poly1305 with a
  random 24-byte nonce and the context as AAD.
- Blob: `suite(1) | eph_pub(32) | mlkem_ct(1088) | nonce(24) | ciphertext+tag`.
- Both halves must succeed; an invalid X25519 (all-zero) shared secret is
  rejected.

## CLI

```sh
# 1. Create an offline recovery keypair (secret written 0600).
liven keys recovery-init --path /offline/recovery.key --pub /offline/recovery.pub

# 2. Seal the local master key to it (needs LIVEN_MASTER_KEY or --path).
liven keys recovery-export --recovery /offline/recovery.pub --out /offline/recovery.blob

# 3. Move the export to a new recovery key without writing the master key out.
liven keys recovery-init --path /offline/new.key --pub /offline/new.pub
liven keys recovery-rewrap --old /offline/recovery.key \
  --new-public /offline/new.pub --in /offline/recovery.blob --out /offline/rewrapped.blob
```

The export is a recovery artifact: anyone with the recovery secret can unseal
the master key and then every DEK. Store it offline, separate from the data
directory and the live key source.

## Hybrid signatures

`HybridSigningKey::sign` emits `suite(1) | ed25519_sig(64) | mldsa65_sig(3309)`;
`HybridVerifyKey::verify` requires both halves. This is the primitive intended
for Phase 2 segment hash-chain anchors; the hash chain itself is not built yet.

## Not done yet

- Wiring the hybrid signature into segment hash-chain anchors (Phase 2).
- A restore command that unseals an export and re-establishes the key source.
- `cargo vet` / external cryptographic review before enabling by default.
