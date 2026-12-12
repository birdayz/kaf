#!/usr/bin/env bash
# Builds Kaf.app (and on macOS the dmg) around a fake binary and checks the result:
# bundle layout, Info.plist, icon, and that the dmg mounts and contains the app.
#   scripts/ci/test-macos-app.sh        (CI: packaging.yml, on macOS; on Linux it checks the bundle only)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
printf '#!/bin/sh\necho kaf-desktop\n' > "$work/bin"
chmod +x "$work/bin"

BIN="$work/bin" TAG=v2.0.0-rc.1 OUT="$work/out" "$root/packaging/desktop/macos/build-app.sh"

app="$work/out/Kaf.app"
[ -x "$app/Contents/MacOS/kaf-desktop" ] || { echo "no executable" >&2; exit 1; }
[ -f "$app/Contents/Resources/LICENSE" ] || { echo "no LICENSE" >&2; exit 1; }
python3 - "$app/Contents/Info.plist" << 'EOF'
import plistlib, sys
p = plistlib.load(open(sys.argv[1], "rb"))
assert p["CFBundleExecutable"] == "kaf-desktop", p
assert p["CFBundleIdentifier"] == "io.github.birdayz.kaf", p
assert p["CFBundleShortVersionString"] == "2.0.0-rc.1", p
assert p["CFBundleVersion"] == "2.0.0", p  # numeric only
assert p["CFBundleIconFile"] == "kaf", p
assert p["LSMinimumSystemVersion"], p
print("Info.plist ok:", p["CFBundleShortVersionString"], p["CFBundleVersion"])
EOF
if command -v plutil > /dev/null; then plutil -lint "$app/Contents/Info.plist"; fi

if command -v hdiutil > /dev/null; then
  [ -s "$app/Contents/Resources/kaf.icns" ] || { echo "no kaf.icns" >&2; exit 1; }
  dmg="$work/out/kaf-desktop_v2.0.0-rc.1_darwin_universal.dmg"
  [ -s "$dmg" ] || { echo "no dmg" >&2; exit 1; }
  mnt="$work/mnt"
  trap 'hdiutil detach -quiet "$mnt" > /dev/null 2>&1 || true; rm -rf "$work"' EXIT
  # A freshly built image can still be busy. Keep hdiutil's diagnostics and
  # retry only the mount, never the checks on the mounted contents.
  for attempt in 1 2 3; do
    mkdir -p "$mnt"
    if hdiutil attach -nobrowse -readonly -mountpoint "$mnt" "$dmg"; then
      break
    fi
    echo "hdiutil attach failed (attempt $attempt/3)" >&2
    if [ "$attempt" = 3 ]; then exit 1; fi
    sleep 2
  done
  [ -x "$mnt/Kaf.app/Contents/MacOS/kaf-desktop" ] || { echo "dmg lacks Kaf.app" >&2; exit 1; }
  [ -L "$mnt/Applications" ] || { echo "dmg lacks the Applications link" >&2; exit 1; }
  echo "dmg ok"
else
  echo "no hdiutil: dmg not checked"
fi
echo "macOS app checks passed"
