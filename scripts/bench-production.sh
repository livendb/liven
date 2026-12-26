#!/usr/bin/env bash
# Run Cargo against a benchmark manifest with no hook-enabling self dev dependency.
# Keep the source, release profile, dependency versions and shared Cargo target.
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in bench|tree) subcommand="$1"; shift ;; *) exit 2 ;; esac
for arg in "$@"; do
  [ "$arg" != -- ] || break
  case "$arg" in
    --features*|-F*|--all-features|--no-default-features|--manifest-path*|--config*)
      echo "Production benchmark manifest and features are fixed; rejected $arg" >&2
      exit 2
      ;;
  esac
done

root="$PWD"
overlay="$root/target/bench-production"
mkdir -p "$overlay"
for path in src benches ui; do
  ln -sfn "$root/$path" "$overlay/$path"
done

manifest=$(mktemp "$overlay/manifest.XXXXXX")
lock=$(mktemp "$overlay/lock.XXXXXX")
trap 'rm -f "$manifest" "$lock"' EXIT
awk '
  $0 == "liven = { path = \".\", features = [\"test-hooks\"] }" { removed++; next }
  { print }
  END { if (removed != 1) exit 1 }
' Cargo.toml > "$manifest"
awk '
  /^\[\[package\]\]/ { own = 0 }
  /^name = "liven"$/ { own = 1 }
  own && $0 == " \"liven\"," { removed++; next }
  { print }
  END { if (removed != 1) exit 1 }
' Cargo.lock > "$lock"
mv -f "$manifest" "$overlay/Cargo.toml"
mv -f "$lock" "$overlay/Cargo.lock"

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
exec cargo "$subcommand" --manifest-path "$overlay/Cargo.toml" --locked --features full "$@"
