#!/usr/bin/env bash
# Full LivenDB benchmark campaign runner.
#
# Usage:
#   scripts/run-bench-campaign.sh linux-ci
#   scripts/run-bench-campaign.sh macos-local
#
# Runs workloads sequentially, keeps every raw log/JSON artifact under a fresh
# directory in bench-results/, and never touches the database engine or
# existing historical result files. Durability (sync_mode=always), integrity
# and the default encryption=off setting are used unless a section says
# otherwise (the crypto/write-path section explicitly reports sync off/on).
set -euo pipefail
cd "$(dirname "$0")/.."

PROFILE="${1:-linux-ci}"
FEATURES="full"
DIAGNOSTIC_FEATURES="full,test-hooks"
MIN_FREE_KIB=8388608
THREADS="${THREADS:-1,4,8,16}"
READS="${BENCH_READS:-100000}"
WRITE_OPS="${BENCH_WRITE_OPS:-2000}"
MIXED_OPS="${BENCH_MIXED_OPS:-5000}"
REPEAT="${BENCH_REPEAT:-3}"
SEED=42
DATE="$(date -u +%Y-%m-%d)"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
DIRTY="$(git status --porcelain 2>/dev/null | grep -q . && echo dirty || echo clean)"
ARCH="$(uname -s | tr '[:upper:]' '[:lower:]')-$(uname -m)"

case "$PROFILE" in
  linux-ci)
    # GitHub-hosted Linux x86-64 baseline: 100K records.
    SCALES="${BENCH_SCALES:-100000}"
    MAINT_SCALES="${MAINT_SCALES:-100000}"
    MAINT_RUNS="${MAINT_RUNS:-3}"
    HNSW_SIZES="${HNSW_SIZES:-1000 10000}"
    SUBS="${SUBSCRIBERS:-1,10}"
    SUB_RECORDS="${SUB_RECORDS:-2000}"
    SEC_REPEAT="${SEC_REPEAT:-1}"
    ;;
  macos-local)
    # Local Apple M4 MacBook Air campaign: 100K / 500K / 1M.
    SCALES="${BENCH_SCALES:-100000 500000 1000000}"
    MAINT_SCALES="${MAINT_SCALES:-500000,1000000}"
    MAINT_RUNS="${MAINT_RUNS:-3}"
    HNSW_SIZES="${HNSW_SIZES:-10000 100000}"
    SUBS="${SUBSCRIBERS:-1,10,100}"
    SUB_RECORDS="${SUB_RECORDS:-5000}"
    SEC_REPEAT="${SEC_REPEAT:-3}"
    ;;
  *)
    echo "unknown profile '$PROFILE' (expected linux-ci or macos-local)" >&2
    exit 2
    ;;
esac

# Reject duplicate dataset sizes rather than reusing log/JSON names.
for sizes in "$SCALES" "$HNSW_SIZES"; do
  seen=' '
  for size in $sizes; do
    case "$size" in ''|*[!0-9]*) echo "Invalid dataset size: $size" >&2; exit 2 ;; esac
    case "$seen" in *" $size "*) echo "Duplicate dataset size: $size" >&2; exit 2 ;; esac
    seen="$seen$size "
  done
done

validated_10k=false
for size in $HNSW_SIZES; do
  case "$size" in
    1000) ;;
    10000) validated_10k=true ;;
    100000|1000000)
      if ! $validated_10k; then
        echo "HNSW size $size requires 10000 earlier in HNSW_SIZES." >&2
        exit 2
      fi
      ;;
    *) echo "Unsupported HNSW size: $size" >&2; exit 2 ;;
  esac
done

mkdir -p bench-results
OUT_DIR="$(mktemp -d "bench-results/campaign-${DATE}-${COMMIT}-${ARCH}-${PROFILE}-XXXXXX")"
mkdir -p "$OUT_DIR"/{logs,load,maintenance,subscriptions,security,hnsw,context}
ROOT="$PWD/$OUT_DIR"
export TMPDIR="$ROOT/scratch/"
mkdir -p "$TMPDIR"
check_disk() {
  local path available
  for path in "$ROOT" "${CARGO_TARGET_DIR:-.}"; do
    # Cargo may not have created its target directory yet.
    mkdir -p "$path"
    available="$(df -Pk "$path" | awk 'NR == 2 {print $4}')"
    if ! [[ "$available" =~ ^[0-9]+$ ]] || [ "$available" -lt "$MIN_FREE_KIB" ]; then
      echo "Insufficient or unknown free space at $path (need at least 8 GiB); stopping." >&2
      return 1
    fi
  done
}
bench() {
  check_disk || return
  bash scripts/bench-production.sh bench "$@"
}
diagnostic() {
  check_disk || return
  cargo bench --locked --features "$DIAGNOSTIC_FEATURES" "$@"
}
exec > >(tee "$OUT_DIR/run.log") 2>&1

echo "=== LivenDB benchmark campaign ==="
echo "profile=$PROFILE requested_features=$FEATURES commit=$COMMIT ($DIRTY) arch=$ARCH"
echo "Production benchmarks use the isolated manifest; diagnostics use $DIAGNOSTIC_FEATURES."
echo "out_dir=$OUT_DIR"
echo "scales=$SCALES threads=$THREADS reads=$READS mixed_ops=$MIXED_OPS write_ops=$WRITE_OPS repeat=$REPEAT"
echo "maint_scales=$MAINT_SCALES maint_runs=$MAINT_RUNS hnsw_sizes=$HNSW_SIZES"
echo "subscribers=$SUBS sub_records=$SUB_RECORDS security_repeat=$SEC_REPEAT"

# ── Context and reproducibility metadata ─────────────────────────────────────
{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git_commit: $(git rev-parse HEAD 2>/dev/null || echo unknown)"
  echo "git_short: $COMMIT"
  echo "git_dirty: $DIRTY"
  echo "profile: $PROFILE"
  echo "features: $FEATURES (production); $DIAGNOSTIC_FEATURES (diagnostics)"
  echo "rustc: $(rustc -Vv 2>&1 | tr '\n' ' ')"
  echo "cargo: $(cargo -V 2>&1)"
  echo "uname: $(uname -a)"
  echo "os_release: $(cat /etc/os-release 2>/dev/null | tr '\n' ' ' || sw_vers 2>/dev/null | tr '\n' ' ' || true)"
  echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | xargs || echo unknown)"
  echo "cores: $(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
  echo "ram_mb: $(($(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/{print $2*1024}' /proc/meminfo 2>/dev/null || echo 0) / 1048576))"
  echo "filesystem: $(df -h . 2>/dev/null | tr '\n' ' ')"
  echo "rustflags: ${RUSTFLAGS:-<unset>}"
  sed -n '/^\[profile.release\]/,/^$/p' Cargo.toml
  echo "durability: sync_mode=always for production paths; crypto, integrity append and sync-off write-path are diagnostics"
  echo "integrity: enabled corruption level, verify_on_open=cheap (default)"
  echo "encryption: default off; crypto/write-path section measures off vs on"
  echo "auth: native TCP load section uses security.mode=auth_key; security section measures auth_key and mTLS"
  echo "record_sizes: load 128B value/16B key; HNSW 384d; subscription $SUB_RECORDS x 64B; seed $SEED"
  echo "commands: see this log and $0"
  echo "server_note: load_bench TCP server runtime worker_threads=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo unknown) unless --server-threads is passed"
} | tee "$OUT_DIR/context/environment.txt"
if command -v lscpu >/dev/null 2>&1; then lscpu > "$OUT_DIR/context/lscpu.txt" 2>&1 || true; fi
if command -v sw_vers >/dev/null 2>&1; then sw_vers > "$OUT_DIR/context/sw_vers.txt" 2>&1 || true; fi
if command -v system_profiler >/dev/null 2>&1; then
  system_profiler SPHardwareDataType > "$OUT_DIR/context/hardware.txt" 2>&1 || true
fi

echo
echo "=== Building benchmark binaries (release, features=$FEATURES) ==="
check_disk
bash scripts/bench-production.sh tree -e features -i liven > "$ROOT/context/production-features.txt"
if grep -Fq 'feature "test-hooks"' "$ROOT/context/production-features.txt"; then
  echo "test-hooks unexpectedly resolved for production benchmarks" >&2
  exit 1
fi
cargo tree --locked --features "$DIAGNOSTIC_FEATURES" -e features -i liven > "$ROOT/context/diagnostic-features.txt"
cp target/bench-production/Cargo.toml "$ROOT/context/production-Cargo.toml"
cp target/bench-production/Cargo.lock "$ROOT/context/production-Cargo.lock"
bench --no-run --bench engine_bench --bench load_bench --bench hnsw_bench \
  --bench maintenance_bench --bench subscription_bench --bench security_bench \
  --bench write_path_bench --bench integrity_bench 2>&1 | tee "$OUT_DIR/logs/build-production.log"
diagnostic --no-run --bench write_path_bench --bench crypto_bench --bench integrity_bench \
  2>&1 | tee "$OUT_DIR/logs/build-diagnostics.log"

# ── 1. Engine microbenchmarks (Criterion) ────────────────────────────────────
echo
echo "=== [1/8] engine_bench (Criterion: storage, parser, queries, concurrency, vector, codec) ==="
CRITERION_HOME="$ROOT/criterion/engine" bench --bench engine_bench -- \
  --save-baseline "campaign-${PROFILE}" 2>&1 | tee "$OUT_DIR/logs/engine_bench.log"

# ── 2. Embedded load / queries / concurrency / recovery ─────────────────────
echo
echo "=== [2/8] load_bench embedded (insert, recovery, reads, queries, mixed, concurrent writes) ==="
for scale in $SCALES; do
  for r in $(seq 1 "$REPEAT"); do
    tag="embedded-${scale}-r${r}"
    bench --bench load_bench -- \
      --records "$scale" --reads "$READS" --value-size 128 --key-len 16 \
      --mode embedded --threads "$THREADS" --batch 500 --read-pattern uniform \
      --warm hot --seed "$SEED" --segment-mb 256 --max-fds 64 \
      --max-index-ram-mb 1024 --mixed --mixed-ops "$MIXED_OPS" --query-phase \
      --concurrent-writes "$WRITE_OPS" \
      --out-dir "$ROOT/load" --tag "$tag" 2>&1 | tee "$OUT_DIR/logs/load-${tag}.log"
  done
done

# ── 3. Native TCP load (authenticated) ──────────────────────────────────────
echo
echo "=== [3/8] load_bench tcp (authenticated reads, mixed, single-record writes) ==="
for scale in $SCALES; do
  for r in $(seq 1 "$REPEAT"); do
    tag="tcp-${scale}-r${r}"
    bench --bench load_bench -- \
      --records "$scale" --reads "$READS" --value-size 128 --key-len 16 \
      --mode tcp --auth-key --threads "$THREADS" --clients "$THREADS" \
      --batch 500 --read-pattern uniform --warm hot --seed "$SEED" \
      --segment-mb 256 --max-fds 64 --max-index-ram-mb 1024 \
      --mixed --mixed-ops "$MIXED_OPS" --tcp-writes "$WRITE_OPS" \
      --out-dir "$ROOT/load" --tag "$tag" 2>&1 | tee "$OUT_DIR/logs/load-${tag}.log"
  done
done

# ── 4. Maintenance: compaction and retention ────────────────────────────────
echo
echo "=== [4/8] maintenance_bench (compaction + retention) ==="
bench --bench maintenance_bench -- \
  --records "$MAINT_SCALES" --runs "$MAINT_RUNS" --segment-mb 4 \
  --value-size 128 --overwrite-pct 25 --delete-pct 10 --retention-age-ms 100 \
  2>&1 | tee "$OUT_DIR/maintenance/maintenance.jsonl"

# ── 5. HNSW recall / reconstruction / insertion / mixed ─────────────────────
echo
echo "=== [5/8] hnsw_bench (cold/warm/filtered recall, reconstruct, insert, mixed, recall@k) ==="
for size in $HNSW_SIZES; do
  if [ "$PROFILE" = macos-local ]; then
    for seed in 42 137 733; do
      for setting in baseline:16:128:64 balanced:16:128:512 high-accuracy:32:256:512; do
        IFS=: read -r label m construction search <<< "$setting"
        tag="hnsw-${size}-${label}-s${seed}"
        echo "=== HNSW accuracy/concurrent search: $tag ($m/$construction/$search) ==="
        LIVEN_HNSW_SIZE="$size" LIVEN_HNSW_DIM="${HNSW_DIM:-384}" \
          LIVEN_HNSW_K=10 LIVEN_HNSW_FILTER_PCT="${HNSW_FILTER_PCT:-10}" \
          LIVEN_HNSW_THREADS="${HNSW_THREADS:-4}" LIVEN_HNSW_SEED="$seed" \
          LIVEN_HNSW_M="$m" LIVEN_HNSW_EF_CONSTRUCTION="$construction" LIVEN_HNSW_EF_SEARCH="$search" \
          bench --bench hnsw_bench -- --accuracy > "$OUT_DIR/hnsw/$tag.json" 2> "$OUT_DIR/logs/$tag.log"
      done
    done
  fi
  LIVEN_HNSW_SIZE="$size" LIVEN_HNSW_DIM="${HNSW_DIM:-384}" \
    LIVEN_HNSW_K="${HNSW_K:-10}" LIVEN_HNSW_FILTER_PCT="${HNSW_FILTER_PCT:-10}" \
    LIVEN_HNSW_THREADS="${HNSW_THREADS:-4}" LIVEN_HNSW_SEED="$SEED" \
    CRITERION_HOME="$ROOT/criterion/hnsw-$size" \
    bench --bench hnsw_bench -- hnsw/ \
    2>&1 | tee "$OUT_DIR/logs/hnsw-${size}.log"
done

# ── 6. Subscriptions ────────────────────────────────────────────────────────
echo
echo "=== [6/8] subscription_bench (delivery, concurrent subscribers, replay, resumption, lag) ==="
for r in $(seq 1 "$REPEAT"); do
  # Use a per-run output file; subscription_bench also emits per-record JSON.
  bench --bench subscription_bench -- \
    --subscribers "$SUBS" --records "$SUB_RECORDS" --runs 1 --mode both --auth-key \
    --seed "$SEED" 2>&1 | tee "$OUT_DIR/subscriptions/subscriptions-r${r}.jsonl"
done

# ── 7. Security: authentication handshake and TLS/mTLS overhead ─────────────
echo
echo "=== [7/8] security_bench (handshake auth overhead, rejected keys, TLS/mTLS) ==="
for r in $(seq 1 "$SEC_REPEAT"); do
  bench --bench security_bench -- \
    --handshakes 30 --reads 2000 --writes 200 --records 5000 \
    2>&1 | tee "$OUT_DIR/security/security-r${r}.jsonl"
done

# ── 8. Crypto, write path and integrity ─────────────────────────────────────
echo
echo "=== [8/8] durable write path and test-hooks diagnostics ==="
{
  echo "## write_path_bench (fsync on; embedded)"
  bench --bench write_path_bench -- \
    --writers 1,32 --ops 2000 --modes embedded
  echo "## write_path_bench (fsync on; embedded; encrypted)"
  bench --bench write_path_bench -- \
    --writers 1,32 --ops 2000 --modes embedded --encrypted
  echo "## write_path_bench diagnostic (test-hooks; fsync off; embedded)"
  diagnostic --bench write_path_bench -- \
    --writers 1,32 --ops 2000 --modes embedded --sync off
  echo "## write_path_bench diagnostic (test-hooks; fsync off; embedded; encrypted)"
  diagnostic --bench write_path_bench -- \
    --writers 1,32 --ops 2000 --modes embedded --sync off --encrypted
} 2>&1 | tee "$OUT_DIR/logs/write_path.log"

CRITERION_HOME="$ROOT/criterion/crypto" diagnostic --bench crypto_bench -- \
  --save-baseline "campaign-${PROFILE}" 2>&1 | tee "$OUT_DIR/logs/crypto_bench.log"

{
  echo "## integrity hash (production features)"
  bench --bench integrity_bench -- \
    --mode hash --mb 64 --runs 3
  echo "## integrity append diagnostic (test-hooks; fsync off)"
  diagnostic --bench integrity_bench -- \
    --mode append --ops 100000
  echo "## integrity recovery (production features)"
  bench --bench integrity_bench -- \
    --mode recover --records 100000
  echo "## integrity open (production features, cheap verification)"
  bench --bench integrity_bench -- \
    --mode open --mb 256 --verify cheap
} 2>&1 | tee "$OUT_DIR/logs/integrity.log"

echo
echo "=== Campaign complete: $OUT_DIR ==="
echo "Raw logs, JSON and Criterion reports are under $OUT_DIR."
