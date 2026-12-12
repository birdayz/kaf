#!/usr/bin/env bash
# Runs packaging/install.ps1 with PowerShell (pwsh, also on Linux) against a fake
# release served on localhost. Needs python3 and pwsh (preinstalled on GitHub's
# runners). Locally without pwsh:
#   PWSH="docker run --rm -i --user $(id -u) --network host -e KAF_BASE_URL -e KAF_LATEST_URL -e KAF_VERSION -e KAF_INSTALL_DIR -v /tmp:/tmp -v $PWD:$PWD -w $PWD mcr.microsoft.com/powershell pwsh" \
#     scripts/ci/test-install-ps1.sh
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
installer="$root/packaging/install.ps1"
# Git Bash on Windows hands out /d/a/... paths that native pwsh does not understand;
# cygpath -m gives D:/a/... (also valid in PowerShell). Elsewhere paths pass through.
ps_path() { if command -v cygpath > /dev/null 2>&1; then cygpath -m "$1"; else printf "%s" "$1"; fi; }
ps_installer=$(ps_path "$installer")
pwsh=${PWSH:-pwsh}
work=$(mktemp -d)
server_pid=""
latest_pid=""
cleanup() {
  [ -z "$latest_pid" ] || kill "$latest_pid" 2> /dev/null || true
  [ -z "$server_pid" ] || kill "$server_pid" 2> /dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT
ps_work=$(ps_path "$work")

tag=v9.9.9
release="$work/release"
mkdir -p "$release/src"
# install.ps1 ends with `& kaf.exe --version`, so the fixture must really run. On Windows a
# shell script cannot, so use the native curl.exe shipped in System32 (--version is offline).
if command -v cygpath > /dev/null 2>&1; then
  curl_exe=$(cygpath -u "${SYSTEMROOT:-C:\\Windows}")/System32/curl.exe
  [ -f "$curl_exe" ] || { echo "FAIL: $curl_exe missing, no native fixture" >&2; exit 1; }
  cp "$curl_exe" "$release/src/kaf.exe"
  want_version="Installed curl "
else
  printf '#!/bin/sh\necho "kaf 9.9.9 (windows-fake)"\n' > "$release/src/kaf.exe"
  want_version="Installed kaf 9.9.9 (windows-fake) to "
fi
chmod +x "$release/src/kaf.exe"
python3 - "$release" "$tag" << 'EOF'
import hashlib, sys, zipfile
release, tag = sys.argv[1:]
name = f"kaf_{tag}_windows_amd64.zip"
with zipfile.ZipFile(f"{release}/{name}", "w", zipfile.ZIP_DEFLATED) as z:
    info = zipfile.ZipInfo("kaf.exe")
    info.external_attr = 0o755 << 16
    z.writestr(info, open(f"{release}/src/kaf.exe", "rb").read())
# The release format (xtask render): "<sha256>  <name>\n", not MSYS sha256sum's "<sha256> *<name>".
digest = hashlib.sha256(open(f"{release}/{name}", "rb").read()).hexdigest()
open(f"{release}/SHA256SUMS", "w", newline="\n").write(f"{digest}  {name}\n")
EOF
rm -rf "$release/src"

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
python3 -m http.server "$port" --bind 127.0.0.1 --directory "$release" > "$work/server.log" 2>&1 &
server_pid=$!
export KAF_BASE_URL="http://127.0.0.1:$port"
for _ in $(seq 50); do curl -fsS "$KAF_BASE_URL/SHA256SUMS" > /dev/null 2>&1 && break; sleep 0.1; done

fail() { echo "FAIL: $*" >&2; exit 1; }
# shellcheck disable=SC2086  # $pwsh may be a command with arguments
run_ps() { $pwsh -NoProfile -NonInteractive -Command "if (\$PSStyle) { \$PSStyle.OutputRendering = 'PlainText' }; $1" 2>&1; }

# Windows consoles wrap and decorate (" | ") error text; match against one flattened line.
flat() { tr '\r\n|' '   ' <<< "$1" | tr -s ' '; }

# 1. As a script file with parameters
out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/a' 2>&1" ) || { echo "$out" | head -c 1500; fail "install with parameters failed"; }
grep -q "signature: skipped" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no signature status"; }
grep -qF "$want_version" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no version in the Installed line"; }
[ -f "$work/a/kaf.exe" ] || fail "kaf.exe missing"
echo "ok   -Version/-InstallDir"

# 2. The documented one-liner forms: irm | iex (environment variables) and a script block with options
out=$(KAF_VERSION=$tag KAF_INSTALL_DIR="$ps_work/b" run_ps "Get-Content -Raw '$ps_installer' | Invoke-Expression 2>&1") || { echo "$out" | head -c 1500; fail "iex form failed"; }
[ -f "$work/b/kaf.exe" ] || fail "iex form: kaf.exe missing"
out=$(run_ps "& ([scriptblock]::Create((Get-Content -Raw '$ps_installer'))) -Version $tag -InstallDir '$ps_work/c' 2>&1") || { echo "$out" | head -c 1500; fail "scriptblock form failed"; }
[ -f "$work/c/kaf.exe" ] || fail "scriptblock form: kaf.exe missing"
echo "ok   iex and script block forms"

# Binary-mode delimiter ("<sha256> *<name>", written by sha256sum -b / MSYS sha256sum) is accepted too
# (install.sh accepts the same two forms)
cp "$release/SHA256SUMS" "$work/SHA256SUMS.good"
sed -i 's/^\([0-9a-f]\{64\}\)  /\1 */' "$release/SHA256SUMS"
grep -q ' \*kaf_' "$release/SHA256SUMS" || fail "could not build the binary-mode SHA256SUMS"
out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/h' 2>&1") || { echo "$out" | head -c 1500; fail "binary-mode SHA256SUMS rejected"; }
[ -f "$work/h/kaf.exe" ] || fail "binary-mode: kaf.exe missing"
cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"

# The format is strict: single space, short hash, or a name that merely ends with the archive name
h=$(sed -n 's/^\([0-9a-f]\{64\}\)  .*/\1/p' "$work/SHA256SUMS.good")
zip="kaf_${tag}_windows_amd64.zip"
n=0
for bad in "$h $zip" "${h%?}  $zip" "$h  x$zip" "$h  ${zip}x" "$h   $zip"; do
  n=$((n + 1))
  printf '%s\n' "$bad" > "$release/SHA256SUMS"
  if out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/bad$n' 2>&1"); then echo "$out" | head -c 1500; fail "malformed SHA256SUMS line accepted: $bad"; fi
  grep -q "SHA256SUMS has no entry" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no 'no entry' message for: $bad"; }
  [ ! -e "$work/bad$n/kaf.exe" ] || fail "installed despite: $bad"
done
cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"
echo "ok   SHA256SUMS text and binary delimiters, malformed lines rejected"

# Latest release without -Version (the README one-liner): the tag comes from the redirect of
# /releases/latest. KAF_LATEST_URL points it at a local server that answers 302 like GitHub.
python3 - "$release" "$tag" << 'EOF' &
import http.server, sys
release, tag = sys.argv[1:]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(302)
        self.send_header("Location", f"https://github.com/birdayz/kaf/releases/tag/{tag}")
        self.end_headers()
    def log_message(self, *a): pass
s = http.server.HTTPServer(("127.0.0.1", 0), H)
open(f"{release}/../latest.port", "w").write(str(s.server_address[1]))
s.serve_forever()
EOF
latest_pid=$!
for _ in $(seq 50); do [ -s "$work/latest.port" ] && break; sleep 0.1; done
[ -s "$work/latest.port" ] || fail "redirect server did not start"
out=$(KAF_LATEST_URL="http://127.0.0.1:$(cat "$work/latest.port")/releases/latest" run_ps "& '$ps_installer' -InstallDir '$ps_work/latest' 2>&1") || { echo "$out" | head -c 1500; fail "install without -Version failed"; }
kill "$latest_pid" 2> /dev/null || true
latest_pid=""
grep -q "kaf $tag for windows" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "latest tag not resolved"; }
[ -f "$work/latest/kaf.exe" ] || fail "latest: kaf.exe missing"
echo "ok   latest release resolved from the redirect"

# 3. A tampered archive is rejected
sed -i "s/^[0-9a-f]\{8\}/00000000/" "$release/SHA256SUMS"
if out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/d' 2>&1"); then echo "$out" | head -c 1500; fail "bad checksum must fail"; fi
grep -q "checksum mismatch" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no checksum message"; }
[ ! -e "$work/d/kaf.exe" ] || fail "installed despite a bad checksum"
cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"
echo "ok   checksum mismatch aborts"

# 4. -RequireSignature without cosign, -Desktop warning, bad tag
if out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/e' -RequireSignature 2>&1"); then echo "$out" | head -c 1500; fail "-RequireSignature must fail without cosign"; fi
out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/f' -Desktop 2>&1") || { echo "$out" | head -c 1500; fail "-Desktop must still install the CLI"; }
grep -qi "not built for Windows" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no desktop warning"; }
if run_ps "& '$ps_installer' -Version nightly -InstallDir '$ps_work/g' 2>&1" > /dev/null; then fail "bad tag must fail"; fi
echo "ok   -RequireSignature, -Desktop, bad tag"

# 5. Uninstall
run_ps "& '$ps_installer' -Uninstall -InstallDir '$ps_work/a' 2>&1" > /dev/null || fail "uninstall failed"
[ ! -e "$work/a/kaf.exe" ] || fail "kaf.exe still there"
echo "ok   -Uninstall"
echo "install.ps1 checks passed"
