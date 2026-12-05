# Phase 2 index snapshots — recovery benchmarks — 2026-12-05

Host: macOS, Apple silicon (M-series), local APFS, `bench` profile. Numbers are
relative; this is not the Linux x86_64 release budget. macOS thermal drift is
noticeable, so compare within a run.

## Fast open (increment 2 rework)

Dataset: 1 MiB segments, 64-byte values, default namespace, integrity enabled
with `verify_on_open = cheap` (the default). Records are built with
`append_batch`; the snapshot is written after the baseline open, so both opens
see the same files. `LIVEN_PROFILE_RECOVERY=1` prints the breakdown.

The snapshot is written at a cut (the highest sequence already indexed). Sealed
segments whose manifest `last_seq` is at or below the cut are not opened: they
are validated by existence/length through the integrity manifest. Only the
active segment (plus any segment that sealed after the cut) is replayed.

| records | replay (no snapshot) | snapshot open | snapshot decode+install | replay | sealed segments skipped | speed-up |
|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 0.301 s | 0.159 s | — | — | — | 1.9× |
| 1,000,000 | 3.37 s | 0.640 s | 0.627 s | 4.5 ms | 111 / 112 | 5.3× |
| 10,000,000 | 38.07 s | 7.786 s | 7.609 s | 10 ms | 1000 / 1001 | 4.9× |

Open time now scales with index size (snapshot decode + SkipMap install) and the
active segment, not total data. The 1M number was 1.62 s before the rework,
when recovery still read every frame header in the sealed prefix.

## Write latency during a snapshot (1M keys, 20k writes)

`integrity_bench --mode snapshot-latency` measures single-writer append latency
while a snapshot is taken. `--hold yes` restores the old behaviour of holding
`active_file` across the whole index scan (via `LIVEN_SNAPSHOT_HOLD_BARRIER`).

| path | snapshot | control p50 / p99 / max | during p50 / p99 / max |
|---|---:|---:|---:|
| new (brief barrier) | 713 ms | 517 µs / 538 µs / 25.7 ms | 517 µs / 535 µs / 23.7 ms |
| old (hold `active_file`) | 719 ms | 517 µs / 557 µs / 21.7 ms | 519 µs / 677 µs / **707 ms** |

With the new path the snapshot adds no measurable tail: the during-run maximum
(23.7 ms) is within the control-run maximum (25.7 ms). The old path blocks a
writer for the whole scan (707 ms), which shows up in `max` rather than `p99`
because a single writer only has one op in flight.

## Reproduce

```sh
cargo bench --features test-hooks --bench integrity_bench -- --mode recover --records 1000000
cargo bench --features test-hooks --bench integrity_bench -- --mode recover --records 10000000
cargo bench --features test-hooks --bench integrity_bench -- --mode snapshot-latency --records 1000000 --ops 20000 --hold no
cargo bench --features test-hooks --bench integrity_bench -- --mode snapshot-latency --records 1000000 --ops 20000 --hold yes
```
