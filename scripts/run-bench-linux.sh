#!/usr/bin/env bash
# Linux x86_64 write/read/encryption benchmark run.
#
# Intended for CI and a dedicated remote box. Writes a markdown report under
# bench-results/. Uses only `crypto,test-hooks` (no server/TLS) so the run has
# no C dependencies.
set -euo pipefail
cd "$(dirname "$0")/.."

DATE="$(date -u +%Y-%m-%d)"
OUT="bench-results/${DATE}-linux-x86_64-crypto.md"
mkdir -p bench-results

{
  echo "# Linux x86_64 write/read/encryption benchmarks"
  echo
  echo "- date: \`${DATE}\`"
  echo "- host: \`$(uname -srmo)\`"
  echo "- cpu: \`$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | xargs || echo unknown)\`"
  echo "- rustc: \`$(rustc -V)\`"
  echo "- flags: \`${RUSTFLAGS:-<none>}\`"
  echo
  echo "## write path (fsync on)"
  echo '```'
  cargo bench --bench write_path_bench --features crypto,test-hooks -- \
    --writers 1,32 --ops 2000 --modes embedded
  cargo bench --bench write_path_bench --features crypto,test-hooks -- \
    --writers 1,32 --ops 2000 --modes embedded --encrypted
  echo '```'
  echo
  echo "## write path (fsync off, reveals CPU cost)"
  echo '```'
  cargo bench --bench write_path_bench --features crypto,test-hooks -- \
    --writers 1,32 --ops 2000 --modes embedded --sync off
  cargo bench --bench write_path_bench --features crypto,test-hooks -- \
    --writers 1,32 --ops 2000 --modes embedded --sync off --encrypted
  echo '```'
  echo
  echo "## payload + read path (crypto_bench)"
  echo '```'
  cargo bench --bench crypto_bench --features crypto,test-hooks
  echo '```'
} | tee "$OUT"

echo "wrote $OUT"
