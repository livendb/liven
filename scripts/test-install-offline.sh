#!/bin/sh
set -eu
# Never exercise the system install branch, even on root-run CI workers.
[ "$(id -u)" != 0 ] || { echo 'Run as a non-root user.' >&2; exit 1; }
installer=$(cd "$(dirname "$0")/.." && pwd)/install.sh
work=$(mktemp -d "${TMPDIR:-/tmp}/test-liven.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
trap 'exit 1' HUP INT TERM
cd "$work"
work=$PWD
mkdir bin home stage
# Allowlist commands so neither real curl nor wget can be reached.
for tool in uname id cp rm mkdir chmod mktemp unzip awk head grep basename touch tee cat; do
  ln -s "$(command -v "$tool")" "bin/$tool"
done
cat > bin/curl <<'EOF'
#!/bin/sh
set -eu
[ "$1" = -fsSL ] && [ "$2" = -o ] || exit 2
case "$3" in "$TMPDIR"/liven.*/*) ;; *) exit 2 ;; esac
case "$4" in
  */SHA256SUMS) cp manifest "$3" ;;
  */liven-*.zip) cp fixture.zip "$3"; echo "${4##*/}" > name ;;
  *) exit 2 ;;
esac
EOF
chmod 755 bin/curl
printf '#!/bin/sh\necho fixture\n' > liven
echo packaged > liven.toml
zip -q fixture.zip liven liven.toml
hash=$(openssl dgst -sha256 fixture.zip | awk '{print $NF}')
run() {
  env -i HOME="$work/home" TMPDIR="$work/stage" PATH="$work/bin" SHELL=/bin/sh \
    /bin/sh "$installer" --version vFixture "$@" > output 2>&1
}
reject() {
  expected=$1; shift
  if run "$@"; then echo "Unexpected success: $*" >&2; exit 1; fi
  grep -Fq "$expected" output || { cat output; exit 1; }
  [ -z "$(ls -A stage)" ]
}
reject Usage --env prod
reject Usage --env
reject Usage --version
reject Usage --version=
reject Usage --version=../bad
reject Usage --unknown
reject 'requires openssl'
ln -s "$(command -v openssl)" bin/openssl
reject 'missing or empty' --env development
: > manifest
reject 'missing or empty'
echo "$hash  wrong.zip" > manifest
reject 'does not contain'
echo "bad  $(cat name)" > manifest
reject 'checksum mismatch'
root=$work/home/.liven
[ ! -e "$root" ]
echo "$hash  $(cat name)" > manifest
echo "bad  $(cat name)" >> manifest
reject 'checksum mismatch'
echo "$hash  $(cat name)" > manifest
run --env development || { cat output; exit 1; }
[ -x "$root/bin/liven" ] && cmp liven "$root/bin/liven" || exit 1
grep -Fq "Then: liven start" output
grep -Fq "liven automatically loads $root/liven.toml" output
grep -q 'mode = "none"' "$root/liven.toml"
[ ! -d "$root/certs" ]
mv "$root" dev
run || { cat output; exit 1; }
grep -q 'mode = "auth_key"' "$root/liven.toml"
openssl verify -CAfile "$root/certs/ca.crt" "$root/certs/server.crt"
echo '# custom' >> "$root/liven.toml"
cp -R "$root/certs" saved
cp "$root/liven.toml" saved.toml
run || { cat output; exit 1; }
cmp saved.toml "$root/liven.toml"
reject 'refusing to change it to' --env development
cmp saved.toml "$root/liven.toml"
diff -r saved "$root/certs"
rm "$root/certs/server.crt"
reject 'incomplete certificate set'
cmp saved/ca.key "$root/certs/ca.key"
[ -z "$(ls -A stage)" ]
echo 'PASS: offline installer regression tests'
