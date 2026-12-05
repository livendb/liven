# Phase 2 integrity benchmarks — 2026-12-05

Host: macOS, Apple silicon (M-series), local APFS. Numbers are relative; this is
not the Linux x86_64 release budget.

## BLAKE3 backend

`blake3` now enables the `pure` feature (Rust intrinsics, no C/assembly
translation unit). `cargo tree -e features -i blake3` shows `pure`; a verbose
build no longer invokes the C compiler for BLAKE3.

Caveat: upstream `blake3` 1.8.5 still declares `cc` as an unconditional
**build-dependency** in its Cargo.toml, so `cargo tree -i cc` still lists it.
With `pure`, that dependency is not used to compile BLAKE3 C/assembly. Removing
the edge entirely would require vendoring/forbidding the crate; we did not do
that.

## Hashing throughput — 512 MiB file, 3 runs

| backend | run 1 | run 2 | run 3 |
|---|---:|---:|---:|
| default (NEON assembly) | 859.6 MiB/s | 986.0 MiB/s | 999.0 MiB/s |
| `pure` (Rust intrinsics) | 521.6 MiB/s | 565.7 MiB/s | 559.7 MiB/s |

`pure` is ~45% slower on this aarch64 Mac. The requirement is pure Rust; this is
the accepted trade-off. Re-evaluate on Linux x86_64 (AVX2 intrinsics) before
release.

## Append path — 20,000 single appends, `--sync off`

| backend | result |
|---|---:|
| default | 1,910 ops/s |
| `pure` | 1,927 ops/s |

Append throughput is fsync/flusher-bound; the BLAKE3 backend is in the noise for
64-byte values. A large-value workload will see the hashing difference.

## Open time — synthetic valid segments

| data size | `verify_on_open = cheap` | `verify_on_open = full` |
|---|---:|---:|
| 1 GiB | 0.471 s (2,176 MiB/s) | 2.325 s (440 MiB/s) |
| 10 GiB | 5.841 s (1,753 MiB/s) | 25.421 s (403 MiB/s) |

Cheap checks manifest/anchors + segment existence/length. Full adds a BLAKE3
read of every sealed segment. The default is cheap plus a background scrub, so
normal opens stay near the cheap column while content hashes are still checked.

## Reproduce

```sh
cargo bench --features test-hooks --bench integrity_bench -- --mode hash --mb 512 --runs 3
cargo bench --features test-hooks --bench integrity_bench -- --mode append --ops 20000
cargo bench --features test-hooks --bench integrity_bench -- --mode open --mb 1024 --verify cheap
cargo bench --features test-hooks --bench integrity_bench -- --mode open --mb 10240 --verify full
```
