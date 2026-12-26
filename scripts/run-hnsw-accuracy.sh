#!/usr/bin/env bash
# Focused 10K HNSW verification, not the full benchmark campaign.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p bench-results
out=$(mktemp -d "$PWD/bench-results/hnsw-accuracy-XXXXXX")
mkdir -p "$out/scratch"
export TMPDIR="$out/scratch/"
export LIVEN_HNSW_SIZE=10000 LIVEN_HNSW_DIM=384 LIVEN_HNSW_K=10
export LIVEN_HNSW_FILTER_PCT=10 LIVEN_HNSW_THREADS=4
exec > >(tee "$out/run.log") 2>&1
trap 'printf "%s\n" "$?" > "$out/exit-status"' EXIT
printf 'Artifacts: %s\n' "$out"
for path in "$out" "${CARGO_TARGET_DIR:-.}"; do
  mkdir -p "$path"
  free=$(df -Pk "$path" | awk 'NR == 2 {print $4}')
  if ! [[ "$free" =~ ^[0-9]+$ ]] || [ "$free" -lt 8388608 ]; then
    echo "Need at least 8 GiB free at $path" >&2
    exit 1
  fi
done
{
  git rev-parse HEAD
  git status --short
  rustc -Vv
  cargo -V
  uname -a
  df -h .
  if command -v sysctl >/dev/null && [[ $(uname -s) == Darwin ]]; then
    sysctl machdep.cpu.brand_string hw.memsize hw.ncpu
    sw_vers
  fi
  env | grep '^LIVEN_HNSW_' | sort
} > "$out/environment.txt"
bash scripts/bench-production.sh tree -e features -i liven > "$out/features.txt"
if grep -Fq 'feature "test-hooks"' "$out/features.txt"; then
  echo 'test-hooks unexpectedly resolved' >&2
  exit 1
fi
CRITERION_HOME="$out/criterion-smoke" LIVEN_HNSW_SEED=42 \
  bash scripts/bench-production.sh bench --bench hnsw_bench -- --test hnsw/ \
  2>&1 | tee "$out/criterion-smoke.log"

# Change each parameter independently, then test two combined settings and
# the full-width correctness control. Keep the same samples across settings.
for seed in 42 137 733; do
  for params in '16 128 64' '16 128 256' '16 128 512' '16 256 64' '32 128 64' \
    '32 256 512' '32 256 1024' '16 128 10000'; do
    read -r m construction search <<< "$params"
    name="s${seed}-m${m}-c${construction}-e${search}"
    echo "Running $name"
    LIVEN_HNSW_SEED="$seed" LIVEN_HNSW_M="$m" LIVEN_HNSW_EF_CONSTRUCTION="$construction" \
      LIVEN_HNSW_EF_SEARCH="$search" bash scripts/bench-production.sh bench --bench hnsw_bench -- \
      --accuracy > "$out/$name.json" 2> "$out/$name.log"
  done
done
