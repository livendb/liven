# Phase 2 index snapshots — recovery benchmarks — 2026-12-05

Host: macOS, Apple silicon (M-series), local APFS, `bench` profile. Numbers are
relative; this is not the Linux x86_64 release budget. macOS thermal drift is
noticeable, so compare within a run and treat the repeated 1M run as a spread.

## Recovery with vs without a sealed-prefix snapshot

Dataset: 1 MiB segments, 64-byte values, default (empty) namespace, integrity
enabled with `verify_on_open = off` so the comparison isolates log replay from
hash verification. Records are built once; the snapshot is written after the
baseline open, so both opens see the same files.

| records | keys | replay (no snapshot) | snapshot open | speed-up |
|---:|---:|---:|---:|---:|
| 100,000 | 100,000 | 0.301 s | 0.159 s | 1.9× |
| 1,000,000 | 1,000,000 | 3.533 s | 1.642 s | 2.2× |
| 1,000,000 | 1,000,000 | 3.372 s | 1.619 s | 2.1× |

The snapshot covers the sealed prefix only. The remaining time is the active
tail replay plus scanning segment files for metadata (the active segment id and
the segment set), which still happens on every open. That fixed cost dominates
small datasets; the win grows with the sealed prefix.

## Reproduce

```sh
cargo bench --features test-hooks --bench integrity_bench -- --mode recover --records 100000
cargo bench --features test-hooks --bench integrity_bench -- --mode recover --records 1000000
```
