#!/bin/sh
# release-smoke-test.sh — end-to-end developer journey against a packaged binary.
#
# Usage:
#   scripts/release-smoke-test.sh [path/to/liven]
#   LIVEN_BINARY=path/to/liven scripts/release-smoke-test.sh
#
# Runs the binary from an isolated directory outside the repository, with an
# isolated HOME and a clean environment. Verifies zero-configuration startup,
# record insert/retrieve through the Web API, stop/restart persistence, and
# reuse of the generated encryption key and external integrity anchor.

set -eu

repo_root=$(cd "$(dirname "$0")/.." && pwd)
binary=${1:-${LIVEN_BINARY:-$repo_root/target/release/liven}}
case "$binary" in
  /*) ;;
  *) binary="$(cd "$(dirname "$binary")" && pwd)/$(basename "$binary")" ;;
esac
[ -x "$binary" ] || {
  echo "error: LivenDB binary not found or not executable: $binary" >&2
  echo "Build it first: cargo build --release --features full" >&2
  exit 1
}

work=$(mktemp -d "${TMPDIR:-/tmp}/liven-smoke.XXXXXXXX")
server_pid=""
cleanup() {
  if [ -n "$server_pid" ] && kill -0 "$server_pid" 2>/dev/null; then
    kill -9 "$server_pid" 2>/dev/null || true
  fi
  if [ -n "${pid_file:-}" ] && [ -f "$pid_file" ]; then
    pid=$(cat "$pid_file" 2>/dev/null || true)
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

home="$work/home"
install_dir="$work/install"
cwd_one="$work/cwd-one"
cwd_two="$work/cwd-two"
mkdir -p "$home" "$install_dir/bin" "$cwd_one" "$cwd_two"
installed="$install_dir/bin/liven"
cp "$binary" "$installed"
chmod 755 "$installed"

path_env="/usr/bin:/bin:/usr/sbin:/sbin"
python3_bin=$(command -v python3 2>/dev/null || true)
free_port() {
  if [ -n "$python3_bin" ]; then
    "$python3_bin" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
  else
    printf '%s' "$1"
  fi
}
db_port=${LIVEN_SMOKE_DB_PORT:-$(free_port 43121)}
ui_port=${LIVEN_SMOKE_UI_PORT:-$(free_port 43120)}
if [ "$db_port" = "$ui_port" ]; then
  ui_port=$((ui_port + 1))
fi

run_clean() {
  env -i HOME="$home" PATH="$path_env" RUST_LOG=info \
    LIVEN_SERVER__DB_PORT="$db_port" LIVEN_SERVER__WEBUI_PORT="$ui_port" "$@"
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

mode_of() {
  if stat -c '%a' "$1" >/dev/null 2>&1; then
    stat -c '%a' "$1"
  else
    stat -f '%Lp' "$1"
  fi
}

wait_ready() {
  log_file=$1
  attempt=0
  while [ "$attempt" -lt 150 ]; do
    if grep -Fq "Server ready" "$log_file" 2>/dev/null; then
      return 0
    fi
    if [ -n "$server_pid" ] && ! kill -0 "$server_pid" 2>/dev/null; then
      echo "error: server exited before becoming ready" >&2
      cat "$log_file" >&2 || true
      return 1
    fi
    attempt=$((attempt + 1))
    sleep 0.2
  done
  echo "error: timed out waiting for server readiness" >&2
  cat "$log_file" >&2 || true
  return 1
}

stop_server() {
  run_clean "$installed" stop >/dev/null 2>&1 || true
  attempt=0
  while [ -n "$server_pid" ] && kill -0 "$server_pid" 2>/dev/null && [ "$attempt" -lt 100 ]; do
    attempt=$((attempt + 1))
    sleep 0.1
  done
  if [ -n "$server_pid" ] && kill -0 "$server_pid" 2>/dev/null; then
    kill -9 "$server_pid" 2>/dev/null || true
  fi
  wait "$server_pid" 2>/dev/null || true
  server_pid=""
}

# 1. Installed binary runs from outside the repository.
version=$("$installed" --version)
echo "Smoke: installed $version at $installed"
printf '%s\n' "$version" | grep -q '^liven ' || {
  echo "error: unexpected --version output: $version" >&2
  exit 1
}

# 2. First run with no configuration: stable user layout under an isolated HOME.
cd "$cwd_one"
log_one="$work/start-one.log"
env -i HOME="$home" PATH="$path_env" RUST_LOG=info \
  LIVEN_SERVER__DB_PORT="$db_port" LIVEN_SERVER__WEBUI_PORT="$ui_port" \
  "$installed" start >"$log_one" 2>&1 &
server_pid=$!
pid_file="$home/.liven/data/liven.pid"
wait_ready "$log_one"

grep -Fq "Environment: development" "$log_one"
grep -Fq "Data directory: $home/.liven/data" "$log_one"
grep -Fq "Authentication: disabled" "$log_one"
grep -Fq "Encryption: enabled" "$log_one"
grep -Fq "Integrity: enabled" "$log_one"
grep -Fq "Index RAM budget:" "$log_one"
grep -Fq "Native protocol: liven://127.0.0.1:$db_port" "$log_one"
grep -Fq "Web UI: http://127.0.0.1:$ui_port" "$log_one"
grep -Fq "Server ready" "$log_one"

[ -d "$home/.liven/data/keys" ]
[ -f "$home/.liven/keys/master.key" ]
[ -f "$home/.liven/anchor/latest.anchor" ]
[ ! -e "$home/.liven/data/liven.key" ]
[ "$(mode_of "$home/.liven/data")" = "700" ] || [ "$(mode_of "$home/.liven/data")" = "0700" ]
[ "$(mode_of "$home/.liven/keys/master.key")" = "600" ] || [ "$(mode_of "$home/.liven/keys/master.key")" = "0600" ]
master_hash_one=$(sha256_of "$home/.liven/keys/master.key")
anchor_hash_one=$(sha256_of "$home/.liven/anchor/latest.anchor")

# 3-4. Connect with the Web API and insert / retrieve a record.
ui_base="http://127.0.0.1:$ui_port"
curl -fsS --max-time 10 "$ui_base/api/health" >/dev/null
insert_json='{"query":"from(\"smoke\").insert(\"k1\", {msg: \"hello\"})"}'
get_json='{"query":"from(\"smoke\") | get(\"k1\")"}'
curl -fsS --max-time 10 -H 'content-type: application/json' \
  -d "$insert_json" "$ui_base/api/query" >"$work/insert.json"
curl -fsS --max-time 10 -H 'content-type: application/json' \
  -d "$get_json" "$ui_base/api/query" >"$work/get.json"
grep -Fq "hello" "$work/get.json"

# 5. Stop the server.
stop_server
[ ! -e "$pid_file" ] || {
  echo "error: stop did not clean up the PID file" >&2
  exit 1
}

# 6-7. Restart from a different working directory and verify persistence plus
# reuse of the existing encryption master key and external integrity anchor.
cd "$cwd_two"
log_two="$work/start-two.log"
env -i HOME="$home" PATH="$path_env" RUST_LOG=info \
  LIVEN_SERVER__DB_PORT="$db_port" LIVEN_SERVER__WEBUI_PORT="$ui_port" \
  "$installed" start >"$log_two" 2>&1 &
server_pid=$!
wait_ready "$log_two" || {
  echo "error: restart failed" >&2
  cat "$log_two" >&2 || true
  exit 1
}
grep -Fq "Server ready" "$log_two"
grep -Fq "Data directory: $home/.liven/data" "$log_two"
master_hash_two=$(sha256_of "$home/.liven/keys/master.key")
anchor_hash_two=$(sha256_of "$home/.liven/anchor/latest.anchor")
[ "$master_hash_one" = "$master_hash_two" ] || {
  echo "error: encryption master key changed across restart" >&2
  exit 1
}
[ "$anchor_hash_one" = "$anchor_hash_two" ] || {
  echo "error: external integrity anchor changed across restart" >&2
  exit 1
}
curl -fsS --max-time 10 -H 'content-type: application/json' \
  -d "$get_json" "$ui_base/api/query" >"$work/get-after-restart.json"
grep -Fq "hello" "$work/get-after-restart.json"

stop_server
echo "PASS: release smoke test (zero-config startup, query, restart persistence, key/anchor reuse)"
