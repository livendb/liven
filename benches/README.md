# LivenDB benchmark harnesses

This directory contains the benchmark source and runner documentation. Historical
artifacts under `bench-results/` (including the 2026-10 campaign) are preserved
as references and are not overwritten by the campaign runner.

## Harness map

| Harness | Coverage | Execution style |
| --- | --- | --- |
| `engine_bench` | parser, append/batch, upsert, delete, point lookup layers, scan, timestamp range, filter/aggregations, concurrent reads/appends, compaction micro, vector append/search, codec | Criterion |
| `load_bench` | insert, snapshot vs log-replay recovery, reads, embedded queries (full scan/filter/range/count), 90/10 mixed, concurrent embedded writes, authenticated native TCP reads/mixed/writes | custom + JSON/Markdown |
| `maintenance_bench` | compaction and retention at configurable dataset sizes | custom + JSON lines |
| `subscription_bench` | embedded and native TCP delivery latency/throughput, concurrent subscribers (1/10/100), replay, resumption, lag recovery | custom + JSON lines |
| `security_bench` | auth_key vs no-auth handshake, invalid-key rejection, request latency, ZTNA production mTLS handshake and request overhead | custom + JSON lines |
| `crypto_bench` | payload encode/decode plaintext vs encrypted, live scan/vector/point reads | Criterion |
| `integrity_bench` | segment hashing, integrity-on append, open verification, snapshot vs log recovery, snapshot write latency | custom CLI |
| `hnsw_bench` | cold/warm/filtered recall, reconstruction, early and full-graph insertion, mixed recall/write, recall@k and memory diagnostics | Criterion |
| `write_path_bench` | single-record durable writes across the embedded/executor/TCP paths, optional encryption/backup | custom CLI |
| `backup_bench`, `history_bench` | existing backup-impact and history-scan coverage (preserved, not part of the 0.5.0 campaign script) | custom CLI |

## Campaign runner

Run sequentially from the crate root:

```sh
# GitHub-hosted Linux x86-64 baseline (100K dataset, HNSW 1K/10K, 1/10 subscribers)
./scripts/run-bench-campaign.sh linux-ci

# Local Apple M4 baseline (100K/500K/1M, HNSW 10K/100K, 1/10/100 subscribers)
./scripts/run-bench-campaign.sh macos-local
```

The runner records environment metadata, builds release benches with
`--features full,test-hooks`, writes raw logs/JSON under
`bench-results/campaign-<date>-<commit>-<arch>-<profile>/`, and leaves
Criterion reports under `target/criterion/`. It does not modify the database
engine or commit results.

## Measurement semantics and corrections

- `load_bench` now records p50/p95/p99/p99.9/max, process CPU utilization
  (`getrusage`; >100% for multi-threaded phases), current and peak RSS, actual
  index charge, and total directory bytes. It explicitly labels record sizes,
  seeds, durability (`sync_mode=always`), integrity/encryption settings, Rust
  flags/features, exact command, and server worker threads.
- `load_bench` recovery measures **both** clean-shutdown snapshot open and true
  durable log replay + primary-index reconstruction (snapshot files removed
  first). The old harness reported only the snapshot path as "recover".
- `load_bench` embedded writes and TCP writes use single durable record
  acknowledgements; default group-commit drain window is 5 ms, so single-writer
  latency reflects batched fsync policy rather than raw disk latency. The
  payload describes dataset throughput separately from returned records.
- `load_bench` no longer caps scans at 100K for 500K/1M datasets; full scans
  cover the full dataset. TCP server runtime workers default to available cores
  (the old harness hard-coded 2 worker threads, capping concurrency).
- `engine_bench` fixtures now use an explicit 2 GiB index budget and fail on
  write errors instead of silently discarding `Result`s. The old 16 MiB legacy
  budget made long batch-append benchmarks measure rejected writes.
- `engine_bench` timestamp range queries use real record timestamps assigned by
  the engine (the old fixture queried a hard-coded 2023 range over 2026 record
  timestamps and returned zero rows). Concurrent read/append benchmarks spawn
  workers in setup and time fixed operations instead of thread creation.
- `engine_bench` compaction uses 16 KiB segments so `compact()` actually has
  inactive segments to compact (the old 1 MiB fixture always fit in the active
  segment and measured a no-op). Scalable compaction is in
  `maintenance_bench`.
- `engine_bench` codec setup clones the frame outside the timed loop; parser
  fixtures assert successful parsing before timing; delete, filtering and
  aggregation benchmarks were added.
- `integrity_bench --mode recover` deletes the shutdown snapshot before the
  baseline reopen; its assertion that the baseline did not load a snapshot now
  matches the measured path.
- `crypto_bench` decodes both plaintext and encrypted frames. `hnsw_bench`
  keeps the early-graph insertion case and adds `insert_full_graph` (warm full
  graph; reconstruction excluded) for sizes up to 100K.

## HNSW recall baseline

`hnsw_bench` measures the embedded `MemoryStore` HNSW path with the existing default graph parameters. The `vector_search` benchmarks in `engine_bench` and `crypto_bench` measure a different, brute-force query path and are not comparable to these results.

## Run one workload at a time

Run from the LivenDB crate directory. The default case is **1,000 vectors × 384 dimensions**, top-10, 10% metadata selectivity, four mixed-workload threads, and seed 42.

```sh
# Compile the optimized benchmark without running it
cargo bench --locked --bench hnsw_bench --no-run

# Smoke all cases once; Criterion does not collect timing statistics
cargo bench --locked --bench hnsw_bench -- --test

# Record the default warm baseline, including diagnostic accuracy and memory
cargo bench --locked --bench hnsw_bench -- hnsw/warm_recall --save-baseline hnsw-default

# Explicitly select a bigger workload and run only the filtered case
LIVEN_HNSW_SIZE=10000 LIVEN_HNSW_DIM=768 LIVEN_HNSW_K=50 \
LIVEN_HNSW_FILTER_PCT=5 LIVEN_HNSW_THREADS=8 LIVEN_HNSW_SEED=123 \
cargo bench --locked --bench hnsw_bench -- hnsw/filtered_recall

# Measure lazy reconstruction explicitly (rather than timing the first recall)
cargo bench --locked --bench hnsw_bench -- hnsw/reconstruct
```

| Variable | Supported values | Default |
| --- | --- | --- |
| `LIVEN_HNSW_SIZE` | `1000`, `10000`, `100000`, `1000000` | `1000` |
| `LIVEN_HNSW_DIM` | `384`, `768`, `1536` | `384` |
| `LIVEN_HNSW_K` | `5`, `10`, `50` | `10` |
| `LIVEN_HNSW_FILTER_PCT` | Integer `0`–`100`; exact share of fixture rows with `selected: true` | `10` |
| `LIVEN_HNSW_THREADS` | `2`–`64` total, including one writer in each mixed case | `4` |
| `LIVEN_HNSW_SEED` | Unsigned 64-bit integer | `42` |

The workload is included in each Criterion ID; the normal Criterion reports are saved under `target/criterion/`. Accuracy and memory diagnostics are printed separately to stderr. Keep the workload, build features, filesystem and hardware the same when comparing results. Fixtures are temporary (`TMPDIR` can select a storage device). Encryption and integrity are disabled for this baseline; insertion and writes use normal durable acknowledgements. The 100K and 1M workloads, especially reconstruction and the accuracy audit, can take substantial time, disk and RAM. Use a Criterion name filter to select only the measurement you need.

## What is measured

| Case | Timed work |
| --- | --- |
| `warm_recall` | `MemoryStore::recall` on an already reconstructed graph, rotating through eight fixed query vectors. Includes quantization, graph search, and hit materialization. |
| `filtered_recall` | `MemoryStore::recall_filtered` on the warm graph, with a predicate on stored JSON metadata. Includes candidate reads and any search widening. |
| `cold_recall` | First recall after closing and reopening the embedded database. The new engine has no in-memory graph and no memory calls run before the timer. Includes lazy reconstruction plus one recall, **not** database open or dataset load. OS file caches are not cleared. |
| `reconstruct` | Explicit `MemoryStore::rebuild_index` after a fresh reopen with an uninitialized HNSW cache. Reports total time and vectors reconstructed per second. |
| `insert` | Latency and throughput of distinct `MemoryStore::remember` calls, including durability and graph updates. Each batch starts from an initialized empty graph and inserts at most 64 rows, so it measures early graph growth, not insertion into a full-size fixture. Input generation, reopen, and batch teardown are excluded. |
| `insert_full_graph` | One durable `MemoryStore::remember` into a warmed full-size graph (up to 100K; reconstruction happens in excluded setup). Flat sampling; ten iterations. |
| `mixed_recall` | Aggregate completion time and throughput for `threads - 1` recall workers while one writer continuously upserts a fixed key in the same store. Criterion time is per round (one operation per reader), not individual reader p95. |
| `mixed_write` | Single-writer upsert latency and throughput with the same number of concurrent recall workers. The seeded store is warmed first; startup synchronization is included, but thread creation, warming, and the final background-worker drain are excluded. |

Fixture rows are bulk-loaded with the stored memory record representation before any measurements. Vectors are seeded synthetic samples with independent seeded queries, not embeddings from a production model. The writer uses the real `remember` API to update one hot key with the same embedding so the live corpus size stays fixed; results do not represent multi-writer or insertion contention. Large runs may still accumulate historical log frames.

**Accuracy:** The warm cases report recall@k: returned IDs also in the exact top-k, divided by the exact result count across the eight queries. The oracle scans the same quantized int8 vectors and uses cosine distance, with ties broken by fixture row ID. Filtered accuracy uses the same metadata eligibility; with no eligible vectors it reports `n/a`. This measures approximate-search accuracy on stored vectors, not the quality loss from quantization or embedding generation. The audit runs outside Criterion timing and can warm the filesystem and CPU caches.

**Memory:** The warm setup prints the difference in engine index-RAM accounting immediately before and after reconstruction on a quiescent fixture. This is an **estimated retained HNSW charge**, not peak construction memory or measured allocations. Where available, Linux `/proc` and macOS `ps` also report **whole-process RSS** before and after. RSS includes allocator behavior and other process state and its delta is not HNSW-only. Other platforms report RSS as unavailable.
