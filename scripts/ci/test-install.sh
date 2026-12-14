#!/usr/bin/env bash
# Runs packaging/install.sh against a fake release served on localhost: no network,
# no real binaries. Covers artifact names, checksum and signature checks, OS/CPU
# detection (with a fake `uname`), install directories, --desktop and --uninstall.
#
#   scripts/ci/test-install.sh            (CI: .github/workflows/packaging.yml)
#   INSTALL_SHELL=dash scripts/ci/test-install.sh   (the shell that runs the installer)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
installer="$root/packaging/install.sh"
work=$(mktemp -d)
server_pid=""
cleanup() {
  [ -z "$server_pid" ] || kill "$server_pid" 2> /dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

tag=v9.9.9
release="$work/release"
mkdir -p "$release" "$work/shims"

# --- the fake release: the same file names the real one has (xtask render checks them) ---
fake_cli() { # NAME VARIANT
  local d
  d=$(mktemp -d -p "$work")
  printf '#!/bin/sh\necho "kaf 9.9.9 (%s)"\n' "$2" > "$d/kaf"
  chmod +x "$d/kaf"
  tar -czf "$release/$1" -C "$d" kaf
}
fake_cli "kaf_${tag}_linux_amd64.tar.gz" linux-amd64
fake_cli "kaf_${tag}_linux_arm64.tar.gz" linux-arm64
fake_cli "kaf_${tag}_darwin_universal.tar.gz" darwin-universal
printf '#!/bin/sh\necho "kaf-desktop 9.9.9"\n' > "$release/kaf-desktop_${tag}_linux_amd64.AppImage"
printf '[Desktop Entry]\nName=Kaf\nExec=kaf-desktop\nIcon=kaf-desktop\n' > "$release/kaf-desktop_${tag}.desktop"
printf 'not a real png' > "$release/kaf-desktop_${tag}.png"
(cd "$release" && sha256sum -- * > SHA256SUMS)
cp "$installer" "$release/kaf-installer.sh"

# Follow the same /releases/latest -> /releases/tag/vX.Y.Z redirect as GitHub.
mkdir -p "$release/releases/tag"
touch "$release/releases/tag/$tag"
python3 - "$release" "$tag" << 'EOF' > "$work/server.log" 2>&1 &
import http.server, os, sys
from pathlib import Path

release, tag = sys.argv[1:]
os.chdir(release)

class Handler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/releases/latest":
            self.send_response(302)
            self.send_header("Location", f"/releases/tag/{tag}")
            self.end_headers()
        else:
            super().do_GET()

server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
Path("../port").write_text(str(server.server_port))
server.serve_forever()
EOF
server_pid=$!
for _ in $(seq 50); do [ -s "$work/port" ] && break; sleep 0.1; done
base="http://127.0.0.1:$(cat "$work/port")"

# `uname` as another OS/CPU: FAKE_OS / FAKE_ARCH.
cat > "$work/shims/uname" << 'EOF'
#!/bin/sh
case "$1" in
  -s) echo "${FAKE_OS:-Linux}" ;;
  -m) echo "${FAKE_ARCH:-x86_64}" ;;
  *) echo "${FAKE_OS:-Linux}" ;;
esac
EOF
chmod +x "$work/shims/uname"

pass=0
fail() { echo "FAIL: $*" >&2; [ -f "$work/out.log" ] && sed 's/^/    | /' "$work/out.log" >&2; exit 1; }
ok() { pass=$((pass + 1)); echo "ok   $*"; }

# run NAME ARGS...: the installer with a private HOME; output in $work/out.log
run() {
  env -i PATH="$work/shims:$PATH" HOME="$work/home" KAF_BASE_URL="$base" ${EXTRA_ENV[@]+"${EXTRA_ENV[@]}"} "${INSTALL_SHELL:-sh}" "$installer" "$@" > "$work/out.log" 2>&1
}
EXTRA_ENV=()
rm -rf "${work:?}/home"; mkdir -p "$work/home"

# Redirect only the GitHub URLs to the fixture. The real curl handles all options.
mkdir "$work/pipe"
cat > "$work/pipe/curl" << 'EOF'
#!/usr/bin/env bash
args=()
for arg; do
  case "$arg" in
    https://github.com/birdayz/kaf/releases/latest)
      arg="$KAF_BASE_URL/releases/latest"
      touch "$HOME/resolved-latest" ;;
    https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh)
      arg="$KAF_BASE_URL/missing/kaf-installer.sh" ;;
    https://*) echo "unexpected URL: $arg" >&2; exit 1 ;;
  esac
  args+=("$arg")
done
exec "$REAL_CURL" "${args[@]}"
EOF
chmod +x "$work/pipe/curl"
real_curl=$(command -v curl)
pipe_install() {
  local home="$work/$1"
  shift
  mkdir "$home"
  curl -fsSL "$base/kaf-installer.sh" | env -i PATH="$work/pipe:$work/shims:$PATH" HOME="$home" \
    REAL_CURL="$real_curl" KAF_BASE_URL="$base" KAF_INSTALL_DIR="$home/bin" \
    "${INSTALL_SHELL:-sh}" "$@" > "$work/out.log" 2>&1 || fail "piped install failed"
  [ -f "$home/resolved-latest" ] || fail "skipped latest release lookup"
  [ "$("$home/bin/kaf" --version)" = "kaf 9.9.9 (linux-amd64)" ] || fail "wrong binary from pipe"
}
pipe_install cli
[ ! -e "$work/cli/bin/kaf-desktop" ] || fail "unexpected desktop install"
pipe_install desktop -s -- --desktop
[ "$("$work/desktop/bin/kaf-desktop" --version)" = "kaf-desktop 9.9.9" ] || fail "wrong desktop binary"
ok "curl | sh resolves latest for CLI and --desktop"

# Run the documented script in fresh Bash, without inheriting this test's pipefail.
script=$(python3 - "$root/docs/releasing.md" << 'EOF'
import sys
from pathlib import Path
section = Path(sys.argv[1]).read_text(encoding="utf-8").split("### Scripted installs\n", 1)[1].split("\n##", 1)[0]
print(section.split("```bash\n", 1)[1].split("\n```", 1)[0])
EOF
)
status=0
env -i PATH="$work/pipe:$PATH" HOME="$work/home" REAL_CURL="$real_curl" KAF_BASE_URL="$base" \
  KAF_INSTALL_DIR="$work/missing" bash -c "$script" > "$work/out.log" 2>&1 || status=$?
[ "$status" = 22 ] || fail "expected curl HTTP error 22, got $status"
[ ! -e "$work/missing/kaf" ] || fail "installed despite a failed download"
ok "scripted install reports download failure"

# 1. CLI, explicit version and directory (Linux x86_64)
run --version $tag --install-dir "$work/home/bin" || fail "install failed"
[ "$("$work/home/bin/kaf" --version)" = "kaf 9.9.9 (linux-amd64)" ] || fail "wrong binary installed"
grep -q "signature: skipped" "$work/out.log" || fail "signature status not reported"
ok "linux/amd64 install picks kaf_${tag}_linux_amd64.tar.gz"

# 2. Version without the v, install dir from the environment, kubectl plugin link
EXTRA_ENV=(KAF_INSTALL_DIR="$work/home/other")
run --version 9.9.9 --kubectl-plugin || fail "install with KAF_INSTALL_DIR failed"
{ [ -x "$work/home/other/kaf" ] && [ -L "$work/home/other/kubectl-kaf" ]; } || fail "kaf or kubectl-kaf missing"
EXTRA_ENV=()
ok "KAF_INSTALL_DIR, bare version, --kubectl-plugin"

# 3. aarch64 Linux and the macOS universal archive
EXTRA_ENV=(FAKE_ARCH=aarch64)
run --version $tag -d "$work/home/arm" || fail "arm64 install failed"
[ "$("$work/home/arm/kaf" --version)" = "kaf 9.9.9 (linux-arm64)" ] || fail "arm64 binary expected"
EXTRA_ENV=(FAKE_OS=Darwin FAKE_ARCH=arm64)
run --version $tag -d "$work/home/mac" || fail "macOS install failed"
[ "$("$work/home/mac/kaf" --version)" = "kaf 9.9.9 (darwin-universal)" ] || fail "universal binary expected"
EXTRA_ENV=(FAKE_OS=Darwin FAKE_ARCH=x86_64)
run --version $tag -d "$work/home/mac2" || fail "macOS x86_64 install failed"
[ "$("$work/home/mac2/kaf" --version)" = "kaf 9.9.9 (darwin-universal)" ] || fail "universal binary expected on Intel"
ok "aarch64 -> linux_arm64, macOS (arm64 and x86_64) -> darwin_universal"

# 4. Unsupported platforms and options fail with a message
EXTRA_ENV=(FAKE_OS=FreeBSD)
run --version $tag && fail "FreeBSD must be rejected"
grep -q "unsupported OS" "$work/out.log" || fail "no message for FreeBSD"
EXTRA_ENV=(FAKE_ARCH=riscv64)
run --version $tag && fail "riscv64 must be rejected"
EXTRA_ENV=(FAKE_ARCH=aarch64)
run --version $tag --desktop -d "$work/home/x" && fail "desktop on aarch64 must be rejected"
grep -q "only built for Linux x86_64" "$work/out.log" || fail "no message for desktop on aarch64"
EXTRA_ENV=()
run --bogus && fail "unknown option must fail"
run --no-cli && fail "--no-cli alone must fail"
run --version latest-ish && fail "bad tag must fail"
ok "unsupported OS/CPU/options are rejected"

# 5. A tampered archive is rejected and nothing is installed
cp "$release/SHA256SUMS" "$work/SHA256SUMS.good"
sed -i "s/^[0-9a-f]\{8\}/00000000/" "$release/SHA256SUMS"
run --version $tag -d "$work/home/bad" && fail "bad checksum must fail"
grep -q "checksum mismatch" "$work/out.log" || fail "no checksum message"
[ ! -e "$work/home/bad/kaf" ] || fail "binary installed despite bad checksum"
cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"
ok "checksum mismatch aborts"

# 5b. SHA256SUMS line format: text (two spaces) and binary (" *") are accepted, anything else is "no entry"
arch="kaf_${tag}_linux_amd64.tar.gz"
h=$(sed -n "s/^\([0-9a-f]\{64\}\)  $arch\$/\1/p" "$work/SHA256SUMS.good")
[ -n "$h" ] || fail "no hash for $arch in the fixture"
printf '%s *%s\n' "$h" "$arch" > "$release/SHA256SUMS"
run --version $tag -d "$work/home/bin-mode" || fail "binary-mode SHA256SUMS rejected"
n=0
for bad in "$h $arch" "${h%?}  $arch" "$h  x$arch" "$h  ${arch}x" "$h   $arch"; do
  n=$((n + 1))
  printf '%s\n' "$bad" > "$release/SHA256SUMS"
  run --version $tag -d "$work/home/badfmt$n" && fail "malformed SHA256SUMS line accepted: $bad"
  grep -q "SHA256SUMS has no entry" "$work/out.log" || fail "no 'no entry' message for: $bad"
done
cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"
ok "SHA256SUMS: text and binary delimiters accepted, malformed lines rejected"

# 6. Signature: a cosign that verifies, one that refuses, and --require-signature without cosign
printf '{}' > "$release/SHA256SUMS.sigstore.json"
mkdir -p "$work/cosign-ok" "$work/cosign-bad"
printf '#!/bin/sh\nexit 0\n' > "$work/cosign-ok/cosign"
printf '#!/bin/sh\nexit 1\n' > "$work/cosign-bad/cosign"
chmod +x "$work/cosign-ok/cosign" "$work/cosign-bad/cosign"
EXTRA_ENV=(PATH="$work/cosign-ok:$work/shims:$PATH")
run --version $tag -d "$work/home/sig" --require-signature || fail "verified signature must pass"
grep -q "signature: verified" "$work/out.log" || fail "signature not reported verified"
EXTRA_ENV=(PATH="$work/cosign-bad:$work/shims:$PATH")
run --version $tag -d "$work/home/sig2" && fail "bad signature must fail"
EXTRA_ENV=()
run --version $tag -d "$work/home/sig3" --require-signature && fail "--require-signature without cosign must fail"
rm -f "$release/SHA256SUMS.sigstore.json"
ok "cosign: verified, rejected, and required"

# 7. Desktop app (Linux): AppImage, menu entry with the absolute Exec, icon
EXTRA_ENV=(XDG_DATA_HOME="$work/home/share")
run --version $tag --desktop --no-cli -d "$work/home/desk" || fail "desktop install failed"
[ -x "$work/home/desk/kaf-desktop" ] || fail "AppImage not installed"
[ ! -e "$work/home/desk/kaf" ] || fail "--no-cli installed the CLI"
entry="$work/home/share/applications/kaf-desktop.desktop"
grep -q "^Exec=.*$work/home/desk/kaf-desktop$" "$entry" || fail "Exec line wrong: $(grep Exec "$entry")"
[ -f "$work/home/share/icons/hicolor/256x256/apps/kaf-desktop.png" ] || fail "icon missing"
ok "--desktop installs the AppImage, menu entry and icon"

# 8. Uninstall removes exactly those
run --uninstall -d "$work/home/desk" || fail "uninstall failed"
{ [ ! -e "$work/home/desk/kaf-desktop" ] && [ ! -e "$entry" ] && [ ! -e "$work/home/share/icons/hicolor/256x256/apps/kaf-desktop.png" ]; } \
  || fail "uninstall left files behind"
EXTRA_ENV=()
run --uninstall -d "$work/home/bin" || fail "uninstall of the CLI failed"
[ ! -e "$work/home/bin/kaf" ] || fail "kaf still there"
ok "--uninstall"

# 9. --help works and documents the options
run --help || fail "--help failed"
for opt in --version --install-dir --desktop --uninstall --require-signature; do
  grep -q -- "$opt" "$work/out.log" || fail "--help lacks $opt"
done
ok "--help"

echo "$pass install.sh checks passed"
