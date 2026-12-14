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
cleanup_path=false
cleanup() {
  local status=$?
  trap - EXIT
  [ -z "${flaky_pid:-}" ] || kill "$flaky_pid" 2> /dev/null || true
  [ -z "$latest_pid" ] || kill "$latest_pid" 2> /dev/null || true
  [ -z "$server_pid" ] || kill "$server_pid" 2> /dev/null || true
  if "$cleanup_path" && ! clean_windows_path; then
    echo "FAIL: Windows fixture PATH cleanup failed for $ps_work" >&2
    status=1
  fi
  rm -rf -- "$work" || status=1
  exit "$status"
}
trap cleanup EXIT
ps_work=$(ps_path "$work")

tag=v9.9.9
release="$work/release"
mkdir -p "$release/src"
# install.ps1 runs kaf.exe --version, so the fixture must really run. On Windows a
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
pack_fixture() {
  chmod +x "$release/src/kaf.exe"
  python3 - "$release" "$1" << 'EOF'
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
}
pack_fixture "$tag"
rm -rf "$release/src"
cp "$installer" "$release/kaf-installer.ps1"

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
python3 -m http.server "$port" --bind 127.0.0.1 --directory "$release" > "$work/server.log" 2>&1 &
server_pid=$!
export KAF_BASE_URL="http://127.0.0.1:$port"
for _ in $(seq 50); do curl -fsS "$KAF_BASE_URL/SHA256SUMS" > /dev/null 2>&1 && break; sleep 0.1; done

fail() { echo "FAIL: $*" >&2; exit 1; }
# shellcheck disable=SC2086  # $pwsh may be a command with arguments
run_ps() { $pwsh -NoProfile -NonInteractive -Command "if (\$PSStyle) { \$PSStyle.OutputRendering = 'PlainText' }; $1" 2>&1; }

registry_membership=$(cat << 'EOF'
function Test-FixtureRegistryName($key, [string]$name) {
  foreach ($value in $key.GetValueNames()) {
    if ([StringComparer]::OrdinalIgnoreCase.Equals($value, $name)) { return $true }
  }
  return $false
}
EOF
)

# Let the installer undo its own exact PATH tokens; never restore a user PATH
# snapshot over concurrent edits. Restrict cleanup to owned children of this run.
clean_windows_path() {
  run_ps "
    \$ErrorActionPreference = 'Stop'
    $registry_membership
    \$owners = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey('Software\Kaf\Installer\Path')
    if (-not \$owners) { return }
    \$failed = \$false
    try {
      foreach (\$dir in Get-ChildItem -LiteralPath '$ps_work' -Directory -Force) {
        \$name = \$dir.FullName
        if (-not (Test-FixtureRegistryName \$owners \$name)) { continue }
        try {
          & '$ps_installer' -Uninstall -InstallDir \$name
          if (Test-FixtureRegistryName \$owners \$name) { throw 'installer did not remove the fixture owner' }
        } catch { Write-Warning \$_; \$failed = \$true }
      }
    } finally { \$owners.Dispose() }
    if (\$failed) { exit 1 }
  "
}

if command -v cygpath > /dev/null 2>&1; then
  # Inconsistent ownership metadata can make an absent PATH round trip lossy,
  # or make uninstall remove an existing default value that is not its marker.
  run_ps "
    \$ErrorActionPreference = 'Stop'
    $registry_membership
    \$hkcu = [Microsoft.Win32.Registry]::CurrentUser
    \$owners = \$hkcu.OpenSubKey('Software\Kaf\Installer\Path')
    \$environment = \$hkcu.OpenSubKey('Environment')
    try {
      if (\$owners -and \$owners.ValueCount -gt 0 -and (
          -not \$environment -or -not (Test-FixtureRegistryName \$environment 'Path') -or
          ((Test-FixtureRegistryName \$owners '') -and
           (\$owners.ValueCount -eq 1 -or \$owners.GetValueKind('') -ne 'String' -or
            -not [StringComparer]::Ordinal.Equals(\$owners.GetValue('', \$null, 'DoNotExpandEnvironmentNames'), 'created'))))) {
        throw 'Inconsistent kaf PATH ownership; run the installer tests in a disposable Windows account.'
      }
    } finally {
      if (\$owners) { \$owners.Dispose() }
      if (\$environment) { \$environment.Dispose() }
    }
  " || fail 'cannot safely test Windows PATH ownership'
  cleanup_path=true
fi

# Windows consoles wrap and decorate (" | ") error text; match against one flattened line.
flat() { tr '\r\n|' '   ' <<< "$1" | tr -s ' '; }

# 1. As a script file with parameters. Windows PowerShell treats [ab] in
# command paths as a wildcard: the version check must not run this sibling.
install_name=a
if command -v cygpath > /dev/null 2>&1; then
  install_name='literal [ab]'
  mkdir "$work/literal a"
  printf 'not an executable' > "$work/literal a/kaf.exe"
fi
out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/$install_name' 2>&1" ) || { echo "$out" | head -c 1500; fail "install with parameters failed"; }
grep -q "signature: skipped" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no signature status"; }
grep -qF "$want_version" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no version in the Installed line"; }
[ -f "$work/$install_name/kaf.exe" ] || fail "kaf.exe missing"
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

# Latest release without -Version (the packaging/install.ps1 one-liner): the tag comes from the redirect of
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
out=$(KAF_LATEST_URL="http://127.0.0.1:$(cat "$work/latest.port")/releases/latest" KAF_INSTALL_DIR="$ps_work/latest" run_ps "
  \$repo = 'example/project'
  \$ErrorActionPreference = 'Continue'
  \$ProgressPreference = 'Continue'
  & { irm $KAF_BASE_URL/kaf-installer.ps1 | iex }
  if (\$repo -ne 'example/project' -or \$ErrorActionPreference -ne 'Continue' -or \$ProgressPreference -ne 'Continue') {
    throw 'installer changed the calling session'
  }
") || { echo "$out" | head -c 1500; fail "install without -Version failed"; }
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

# 4b. Signature handling, with a fake cosign on PATH (it exits with $COSIGN_EXIT, default 0).
# A missing bundle (404) is optional, a server error (500) is fatal, and a bundle that cosign
# rejects is fatal; a bundle that verifies is reported and satisfies -RequireSignature. The
# type of the exception's StatusCode differs between PowerShell 5.1 and 7, so this is run by both.
cosign_dir="$work/cosign"
mkdir -p "$cosign_dir"
if command -v cygpath > /dev/null 2>&1; then
  # Windows: PowerShell resolves cosign through PATHEXT, a shell script is not a command there.
  printf '@echo off\r\nexit /b %%FAKE_COSIGN_EXIT%%\r\n' > "$cosign_dir/cosign.cmd"
else
  cat > "$cosign_dir/cosign" << 'EOF'
#!/bin/sh
# The installer must pin the signer: bundle, identity and issuer.
case "$*" in
  verify-blob*--bundle*--certificate-identity-regexp*--certificate-oidc-issuer*) ;;
  *) echo "unexpected cosign arguments: $*" >&2; exit 2 ;;
esac
exit "${FAKE_COSIGN_EXIT:-0}"
EOF
  chmod +x "$cosign_dir/cosign"
fi
ps_cosign_dir=$(ps_path "$cosign_dir")
# sign_ps DIRNAME [extra installer args...]: install with the fake cosign first on PATH. PATH and
# the cosign exit code are set inside PowerShell so that this also works when $PWSH is a container.
sign_ps() {
  local dir=$1
  shift
  run_ps "\$env:PATH = '$ps_cosign_dir' + [IO.Path]::PathSeparator + \$env:PATH; \$env:FAKE_COSIGN_EXIT = '${COSIGN_EXIT:-0}'; & '$ps_installer' -Version $tag -InstallDir '$ps_work/$dir' $* 2>&1"
}

# 404 for the bundle: installs unsigned (python's http.server answers 404 for a missing file)
out=$(sign_ps sig404) || { echo "$out" | head -c 1500; fail "a missing bundle must not stop the install"; }
grep -q "signature: skipped" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "missing bundle: signature not reported skipped"; }
[ -f "$work/sig404/kaf.exe" ] || fail "missing bundle: kaf.exe missing"
if out=$(sign_ps sig404r -RequireSignature); then echo "$out" | head -c 1500; fail "-RequireSignature must fail without a bundle"; fi
grep -q "RequireSignature" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no -RequireSignature message"; }
[ ! -e "$work/sig404r/kaf.exe" ] || fail "installed despite -RequireSignature and no bundle"

# 500 for the bundle: must not be downgraded to an unsigned install
cat > "$work/flaky.py" << 'EOF'
import http.server, os, sys
release, portfile = sys.argv[1:]
class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **k):
        super().__init__(*a, directory=release, **k)
    def do_GET(self):
        if self.path.endswith("SHA256SUMS.sigstore.json"):
            self.send_error(500, "signature bundle unavailable")
        else:
            super().do_GET()
    def log_message(self, *a): pass
s = http.server.HTTPServer(("127.0.0.1", 0), H)
open(portfile, "w").write(str(s.server_address[1]))
s.serve_forever()
EOF
python3 "$work/flaky.py" "$release" "$work/flaky.port" &
flaky_pid=$!
for _ in $(seq 50); do [ -s "$work/flaky.port" ] && break; sleep 0.1; done
[ -s "$work/flaky.port" ] || fail "flaky server did not start"
if out=$(KAF_BASE_URL="http://127.0.0.1:$(cat "$work/flaky.port")" sign_ps sig500); then kill "$flaky_pid" 2> /dev/null || true; echo "$out" | head -c 1500; fail "a server error on the bundle must fail the install"; fi
kill "$flaky_pid" 2> /dev/null || true
# Windows PowerShell prints the HTTP status; pwsh may instead show the response body.
grep -Eq '(^|[^[:alnum:]])500([^[:alnum:]]|$)|signature bundle unavailable' <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no bundle server error"; }
if grep -q "signature: skipped" <<< "$(flat "$out")"; then echo "$out" | head -c 1500; fail "a server error was downgraded to an unsigned install"; fi
[ ! -e "$work/sig500/kaf.exe" ] || fail "installed despite a server error on the bundle"

# A bundle that verifies, and one that does not
printf '{}' > "$release/SHA256SUMS.sigstore.json"
out=$(sign_ps sigok -RequireSignature) || { echo "$out" | head -c 1500; fail "a verified signature must pass"; }
grep -q "signature: verified" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "signature not reported verified"; }
[ -f "$work/sigok/kaf.exe" ] || fail "verified: kaf.exe missing"
if out=$(COSIGN_EXIT=1 sign_ps sigbad); then echo "$out" | head -c 1500; fail "a signature cosign rejects must fail"; fi
grep -q "does not verify" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no verification failure message"; }
[ ! -e "$work/sigbad/kaf.exe" ] || fail "installed despite a bad signature"
rm -f "$release/SHA256SUMS.sigstore.json"
echo "ok   signature: 404 optional, 500 fatal, verified, rejected"

# Release tags: only v<digit>... made of [0-9A-Za-z.+-] are used to build download URLs
for badtag in 'v1/../x' 'v1;x' 'v1 x' 'V9.9.9' 'v' 'vx1' 'latest'; do
  if out=$(run_ps "& '$ps_installer' -Version '$badtag' -InstallDir '$ps_work/badtag' 2>&1"); then echo "$out" | head -c 1500; fail "tag '$badtag' must be rejected"; fi
  grep -q "bad release tag" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "no bad tag message for '$badtag'"; }
done
[ ! -e "$work/badtag" ] || fail "something was installed for a bad tag"
out=$(run_ps "& '$ps_installer' -Version 9.9.9 -InstallDir '$ps_work/baretag' 2>&1") || { echo "$out" | head -c 1500; fail "a bare version must be accepted"; }
grep -q "kaf v9.9.9 for windows" <<< "$(flat "$out")" || { echo "$out" | head -c 1500; fail "bare version not turned into a tag"; }
echo "ok   release tag validation"

# A valid archive can contain an executable that prints a plausible version
# but exits unsuccessfully. Check both file rollback and the user PATH.
mkdir -p "$release/src"
if command -v cygpath > /dev/null 2>&1; then
  cat > "$work/broken-version.cs" << 'EOF'
using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;

class Program {
    [DllImport("kernel32.dll")]
    static extern IntPtr GetStdHandle(int id);
    [DllImport("kernel32.dll")]
    static extern bool CloseHandle(IntPtr handle);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool WriteFile(IntPtr handle, byte[] buffer, uint size,
                                 out uint written, IntPtr overlapped);

    static string Marker(string suffix) {
        return Environment.GetEnvironmentVariable("KAF_TEST_PROBE_PID") + suffix;
    }

    static int HoldOutput() {
        var deadline = Stopwatch.StartNew();
        while (!File.Exists(Marker(".returned"))) {
            if (deadline.ElapsedMilliseconds >= 25000) {
                File.WriteAllText(Marker(".expired"), "holder expired");
                return 45;
            }
            Thread.Sleep(20);
        }
        // Only one byte, after the installer returned in the same shell.
        // A live reader accepts it; a closed pipe refuses it.
        uint written;
        bool open = WriteFile(GetStdHandle(-11), new byte[] { 87 }, 1, out written, IntPtr.Zero);
        int error = open ? 0 : Marshal.GetLastWin32Error();
        File.WriteAllText(Marker(".pipe"), error.ToString());
        return 0;
    }

    static void RecordProbe() {
        File.WriteAllText(Marker(".pending"), Process.GetCurrentProcess().Id.ToString());
        File.Move(Marker(".pending"), Marker(""));
    }

    static void WaitForTermination() {
        Thread.Sleep(25000);
        File.WriteAllText(Marker(".expired"), "probe expired");
    }

    static int Main(string[] args) {
        if (args.Length == 1 && args[0] == "--hold-output") return HoldOutput();
        if (args.Length != 1 || args[0] != "--version") return 43;
        string mode = Environment.GetEnvironmentVariable("KAF_TEST_PROBE_MODE");
        if (mode == "burst" || mode == "oversize") {
            const string trailer = "kaf-burst-end";
            if (mode == "oversize") RecordProbe();
            for (int i = 0; i < 128; ++i) {
                int size = 8192 - (i == 127 ? trailer.Length : 0);
                Console.Write(new string((char)('a' + i % 26), size));
            }
            Console.Write(trailer);
            if (mode == "oversize") {
                Console.Write('!');
                Console.Out.Flush();
                WaitForTermination();
            }
            return 0;
        }
        Console.WriteLine("kaf 9.9.8");
        if (mode == "inherited" || mode == "inherited-error") {
            // Launch a separate fixture copy so the holder does not lock the replacement.
            var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("KAF_TEST_PROBE_CHILD"), "--hold-output");
            start.UseShellExecute = false;
            using (var child = Process.Start(start)) {
                File.WriteAllText(Marker(""), child.Id.ToString());
            }
            return mode == "inherited" ? 0 : 42;
        }
        if (mode == "open" || mode == "closed") {
            Console.Out.Flush();
            if (mode == "closed" && !CloseHandle(GetStdHandle(-11))) return 44;
            RecordProbe();
            WaitForTermination();
        }
        return 42;
    }
}
EOF
  out=$(run_ps "\$ErrorActionPreference = 'Stop';
    Set-Location -LiteralPath '$ps_work';
    \$source = '.\\broken-version.cs';
    if (-not (Test-Path -LiteralPath \$source -PathType Leaf)) { throw 'Fixture C# source is missing' }
    \$csc = Join-Path \$env:WINDIR 'Microsoft.NET\Framework64\v4.0.30319\csc.exe';
    & \$csc /nologo /target:exe '/out:.\\broken-version.exe' \$source;
    if (\$LASTEXITCODE -ne 0) { exit 1 }") || fail "cannot compile the nonzero version fixture: $out"
  mv "$work/broken-version.exe" "$release/src/kaf.exe"
else
  cat > "$release/src/kaf.exe" << 'EOF'
#!/bin/sh
[ "$1" = --version ] || exit 43
echo "kaf 9.9.8"
exit 42
EOF
fi
bad_version=v9.9.8
pack_fixture "$bad_version"
# Prove the fixture launches and returns the intended nonzero code, not just
# an error starting a shell script or invalid PE file.
fixture_exe=$(ps_path "$release/src/kaf.exe")
out=$(run_ps "\$ErrorActionPreference = 'Stop';
  \$p = Start-Process -FilePath '$fixture_exe' -ArgumentList '--version' -Wait -PassThru -RedirectStandardOutput '$ps_work/probe.out';
  if (\$p.ExitCode -ne 42 -or (Get-Content -LiteralPath '$ps_work/probe.out') -cne 'kaf 9.9.8') {
    throw ('Bad version fixture: exit ' + \$p.ExitCode)
  }") || fail "nonzero version fixture did not run: $out"

path_state() {
  run_ps "
    \$ErrorActionPreference = 'Stop'
    if ([Environment]::OSVersion.Platform -ne 'Win32NT') { return }
    $registry_membership
    foreach (\$name in 'Environment', 'Software\Kaf\Installer\Path') {
      \$key = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey(\$name)
      if (-not \$key) { continue }
      try {
        [string[]]\$names = if (\$name -eq 'Environment') { 'Path' } else { \$key.GetValueNames() }
        if (\$names) { [Array]::Sort([Array]\$names, [Collections.IComparer][StringComparer]::Ordinal) }
        foreach (\$value in \$names) {
          if (Test-FixtureRegistryName \$key \$value) {
            ConvertTo-Json -Compress -InputObject @(
              \$name, \$value, [string]\$key.GetValueKind(\$value),
              \$key.GetValue(\$value, \$null, 'DoNotExpandEnvironmentNames'))
          }
        }
      } finally { \$key.Dispose() }
    }
  "
}
cp "$work/$install_name/kaf.exe" "$work/previous.exe"
state=$(path_state) || fail "cannot snapshot PATH ownership: $state"
check_probe_rollback() {
  local target=$1 output=$2 after leftovers
  if grep -Eq '(^| )Installed |Added .* to your PATH' <<< "$(flat "$output")"; then
    fail "a failed version probe reported success: $output"
  fi
  after=$(path_state) || fail "cannot read PATH ownership after failure: $after"
  [ "$after" = "$state" ] || fail "a failed version probe changed PATH or ownership"
  if [ "$target" = broken-version ]; then
    [ ! -e "$work/$target/kaf.exe" ] || fail "failed fresh version probe left kaf.exe"
  else
    cmp -s "$work/previous.exe" "$work/$target/kaf.exe" || fail "failed upgrade did not restore the executable"
  fi
  if [ -d "$work/$target" ]; then
    leftovers=$(find "$work/$target" -mindepth 1 ! -name kaf.exe -print)
    [ -z "$leftovers" ] || fail "failed version probe left staged files: $leftovers"
  fi
}

for target in broken-version "$install_name"; do
  if out=$(run_ps "& '$ps_installer' -Version $bad_version -InstallDir '$ps_work/$target' 2>&1"); then
    fail "a nonzero version probe succeeded: $out"
  fi
  grep -qi 'version check failed' <<< "$(flat "$out")" || fail "wrong version failure: $out"
  check_probe_rollback "$target" "$out"
done
echo "ok   nonzero version probe rolls back fresh install and upgrade"

if command -v cygpath > /dev/null 2>&1; then
  version_fixture() {
    local mode=$1 target=$2
    run_ps "\$env:KAF_TEST_PROBE_MODE = '$mode';
      \$env:KAF_TEST_PROBE_PID = '$ps_work/probe.pid';
      \$env:KAF_TEST_PROBE_CHILD = '$fixture_exe';
      \$status = 0
      try {
        & '$ps_installer' -Version $bad_version -InstallDir '$ps_work/$target' 2>&1
      } catch {
        [Console]::Error.WriteLine(\$_.Exception.Message)
        \$status = 1
      }
      if ('$mode' -like 'inherited*') {
        # Keep this shell alive until the holder checks the pipe. Otherwise
        # PowerShell exiting could close a reader the installer leaked.
        [IO.File]::WriteAllText('$ps_work/probe.pid.returned', 'returned')
        \$clock = [Diagnostics.Stopwatch]::StartNew()
        while (-not [IO.File]::Exists('$ps_work/probe.pid.pipe')) {
          if (\$clock.ElapsedMilliseconds -gt 5000) { throw 'Output holder did not report pipe state' }
          Start-Sleep -Milliseconds 20
        }
      }
      exit \$status"
  }
  check_probe_pid() {
    local mode=$1 probe_pid
    [ -s "$work/probe.pid" ] || fail "fixture did not start ($mode)"
    probe_pid=$(cat "$work/probe.pid")
    [[ "$probe_pid" =~ ^[0-9]+$ ]] || fail 'invalid probe PID'
    if [[ "$mode" == inherited* ]]; then
      run_ps "\$ErrorActionPreference = 'Stop';
        \$child = Get-Process -Id $probe_pid -ErrorAction SilentlyContinue;
        if (\$child -and -not \$child.WaitForExit(5000)) { exit 1 }
        exit 0" || fail "output holder did not exit ($mode)"
      grep -Exq '109|232' "$work/probe.pid.pipe" || fail "stdout was not closed on return ($mode)"
    else
      run_ps "if (Get-Process -Id $probe_pid -ErrorAction SilentlyContinue) { exit 1 }; exit 0" \
        || fail "probe is still running ($mode, PID $probe_pid)"
    fi
    [ ! -e "$work/probe.pid.expired" ] || fail "fixture expired before the installer returned ($mode)"
  }
  for mode in open closed inherited inherited-error oversize; do
    rm -f "$work/probe.pid" "$work/probe.pid."{returned,pipe,expired}
    if out=$(version_fixture "$mode" "$install_name"); then
      fail "version probe ($mode) unexpectedly succeeded"
    fi
    case $mode in
      inherited) diagnostic='timed out reading output' ;;
      inherited-error) diagnostic='version check failed' ;;
      oversize) diagnostic='version output exceeds' ;;
      *) diagnostic='version check timed out' ;;
    esac
    grep -qi "$diagnostic" <<< "$(flat "$out")" || fail "wrong probe failure ($mode): $out"
    check_probe_rollback "$install_name" "$out"
    check_probe_pid "$mode"
  done
  echo "ok   failed probes close stdout, exit, and roll back"

  # Pause the real rollback in a temporary script copy, leaving production
  # unchanged. The caller observes the mutex from outside the stopped runspace.
  python3 - "$installer" "$work/rollback-gated.ps1" << 'EOF'
from pathlib import Path
import re
import sys
from textwrap import indent

source = Path(sys.argv[1]).read_text(encoding='utf-8')
statement = '$file = [Kaf.InstallerV1]::OpenForRollback($exe)'
entries = list(re.finditer(r'^([ \t]*)' + re.escape(statement) + r'[ \t]*$', source, re.MULTILINE))
if len(entries) != 1:
    raise SystemExit('Could not locate the rollback handle open exactly once')
gate = '''if (-not [IO.File]::Exists($env:KAF_TEST_PROBE_PID)) { throw 'Rollback entered before the probe started' }
[IO.File]::WriteAllText($env:KAF_TEST_PROBE_PID + '.rollback', 'ready')
$clock = [Diagnostics.Stopwatch]::StartNew()
while (-not [IO.File]::Exists($env:KAF_TEST_PROBE_PID + '.resume')) {
    if ($clock.ElapsedMilliseconds -gt 8000) { throw 'Rollback gate was not released' }
    [Threading.Thread]::Sleep(10)
}
'''
entry = entries[0]
path = Path(sys.argv[2])
path.write_text(source[:entry.start()] + indent(gate, entry[1]) + source[entry.start():], encoding='utf-8-sig')
EOF
  for target in broken-version "$install_name"; do
    rm -f "$work/probe.pid" "$work/probe.pid."{expired,pending,rollback,resume}
    out=$(run_ps "\$ErrorActionPreference = 'Stop';
      \$env:KAF_TEST_PROBE_MODE = 'open';
      \$env:KAF_TEST_PROBE_PID = '$ps_work/probe.pid';
      \$pipeline = [PowerShell]::Create()
      \$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
      try { \$sid = \$identity.User.Value } finally { \$identity.Dispose() }
      \$mutex = [Threading.Mutex]::new(\$false, ('Global\kaf-installer-path-' + \$sid))
      try {
        \$null = \$pipeline.AddScript({
          & '$ps_work/rollback-gated.ps1' -Version $bad_version -InstallDir '$ps_work/$target'
        }.ToString())
        \$invocation = \$pipeline.BeginInvoke()
        \$clock = [Diagnostics.Stopwatch]::StartNew()
        while (-not [IO.File]::Exists('$ps_work/probe.pid')) {
          if (\$invocation.IsCompleted) {
            \$null = \$pipeline.EndInvoke(\$invocation)
            throw 'Installer exited before launching the cancellable probe'
          }
          if (\$clock.ElapsedMilliseconds -gt 30000) { throw 'Probe did not start' }
          Start-Sleep -Milliseconds 20
        }
        \$stop = \$pipeline.BeginStop(\$null, \$null)
        \$clock.Restart()
        while (-not [IO.File]::Exists('$ps_work/probe.pid.rollback')) {
          if (\$stop.IsCompleted -or \$clock.ElapsedMilliseconds -gt 8000) { throw 'Installer did not enter rollback' }
          Start-Sleep -Milliseconds 10
        }
        \$probe = [int][IO.File]::ReadAllText('$ps_work/probe.pid')
        if (Get-Process -Id \$probe -ErrorAction SilentlyContinue) { throw 'Rollback began before the probe stopped' }
        if (\$mutex.WaitOne(0)) {
          \$mutex.ReleaseMutex()
          throw 'Installer released the mutex before rollback'
        }
        [IO.File]::WriteAllText('$ps_work/probe.pid.resume', 'resume')
        if (-not \$stop.AsyncWaitHandle.WaitOne(8000)) { throw 'Stopping the installer took too long' }
        \$pipeline.EndStop(\$stop)
        if (\$pipeline.InvocationStateInfo.State -ne 'Stopped') { throw 'Installer was not stopped' }
        if (-not \$mutex.WaitOne(0)) { throw 'Installer did not release its mutex after rollback' }
        try {
          \$exe = '$ps_work/$target/kaf.exe'
          if ('$target' -eq 'broken-version') {
            if ([IO.File]::Exists(\$exe)) { throw 'Fresh executable still exists after releasing the mutex' }
          } elseif ((Get-FileHash -LiteralPath \$exe).Hash -cne (Get-FileHash -LiteralPath '$ps_work/previous.exe').Hash) {
            throw 'Upgrade executable was not restored before releasing the mutex'
          }
        } finally { \$mutex.ReleaseMutex() }
        foreach (\$record in \$pipeline.Streams.Information) { Write-Output \$record.MessageData.Message }
      } finally {
        [IO.File]::WriteAllText('$ps_work/probe.pid.resume', 'resume')
        \$pipeline.Dispose()
        \$mutex.Dispose()
      }") || fail "could not cancel the version probe ($target): $out"
    check_probe_pid "cancel $target"
    check_probe_rollback "$target" "$out"
  done

  out=$(run_ps "\$ErrorActionPreference = 'Stop';
    \$env:KAF_TEST_PROBE_MODE = 'burst';
    \$prefix = 'Installed ';
    \$suffix = ' to ';
    & '$ps_installer' -Version $bad_version -InstallDir '$ps_work/version-burst' 6>&1 | ForEach-Object {
      \$message = \$_.MessageData.Message
      if (\$message -and \$message.StartsWith(\$prefix, [StringComparison]::Ordinal)) {
        \$end = \$message.LastIndexOf(\$suffix, [StringComparison]::Ordinal)
        [IO.File]::WriteAllText('$ps_work/burst.out', \$message.Substring(\$prefix.Length, \$end - \$prefix.Length))
      }
    }") || fail "version output burst did not complete: $out"
  python3 - "$work/burst.out" << 'EOF'
from pathlib import Path
import sys

trailer = b'kaf-burst-end'
expected = b''.join(bytes([ord('a') + i % 26]) * (8192 - (len(trailer) if i == 127 else 0))
                    for i in range(128)) + trailer
actual = Path(sys.argv[1]).read_bytes()
if actual != expected:
    raise SystemExit(f'Incorrect version output ({len(actual)} bytes; expected exact 1 MiB payload)')
EOF
  cmp -s "$release/src/kaf.exe" "$work/version-burst/kaf.exe" || fail 'burst fixture installed wrong bytes'
  run_ps "& '$ps_installer' -Uninstall -InstallDir '$ps_work/version-burst' 2>&1" > /dev/null \
    || fail 'burst fixture uninstall failed'
  echo "ok   successful probe drains a full stdout pipe"

  # A checksum-valid non-PE file fails at Process.Start, before the probe owns a child.
  printf 'not a Windows executable\n' > "$release/src/kaf.exe"
  invalid_version=v9.9.7
  pack_fixture "$invalid_version"
  if out=$(run_ps "try {
    & '$ps_installer' -Version $invalid_version -InstallDir '$ps_work/$install_name'
  } catch {
    [Console]::Error.WriteLine(\$_.Exception.Message)
    for (\$cause = \$_.Exception; \$cause; \$cause = \$cause.InnerException) {
      if (\$cause -is [ComponentModel.Win32Exception]) {
        [Console]::Error.WriteLine('WIN32:' + \$cause.NativeErrorCode)
      }
    }
    exit 1
  }
  exit 0"); then
    fail 'an invalid PE passed the version probe'
  fi
  # CreateProcess can reject this file as ERROR_BAD_EXE_FORMAT (193) or
  # ERROR_EXE_MACHINE_TYPE_MISMATCH (216), including on x64 runners.
  grep -Exq 'WIN32:(193|216)' <<< "${out//$'\r'/}" || fail "expected an invalid executable error: $out"
  if grep -qi 'could not stop' <<< "$(flat "$out")"; then
    fail "a failed launch caused a secondary shutdown error: $out"
  fi
  check_probe_rollback "$install_name" "$out"

  cp "$work/SHA256SUMS.good" "$release/SHA256SUMS"
  for target in broken-version "$install_name"; do
    out=$(run_ps "& '$ps_installer' -Version $tag -InstallDir '$ps_work/$target'") \
      || fail "could not retry after cancellation ($target): $out"
    cmp -s "$work/previous.exe" "$work/$target/kaf.exe" || fail "retry installed wrong bytes ($target)"
  done
  run_ps "& '$ps_installer' -Uninstall -InstallDir '$ps_work/broken-version'" > /dev/null \
    || fail 'could not uninstall the retried fresh install'
  echo "ok   stopped probes roll back and allow retry"
fi

# 5. Uninstall
run_ps "& '$ps_installer' -Uninstall -InstallDir '$ps_work/$install_name' 2>&1" > /dev/null || fail "uninstall failed"
[ ! -e "$work/$install_name/kaf.exe" ] || fail "kaf.exe still there"
echo "ok   -Uninstall"
echo "install.ps1 checks passed"
