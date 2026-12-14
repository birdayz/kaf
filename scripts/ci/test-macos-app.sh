#!/usr/bin/env bash
# Builds Kaf.app (and on macOS the dmg) around a fake binary and checks the result:
# bundle layout, Info.plist, icon, and that the dmg mounts and contains the app.
#   scripts/ci/test-macos-app.sh                  (packaging.yml; on Linux, bundle only)
#   scripts/ci/test-macos-app.sh dist v1.0.0      (release.yml; existing universal app and dmg)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
if [ "$#" = 0 ]; then
  out="$work/out"
  tag=v1.0.0-rc.1
  printf '#!/bin/sh\necho kaf-desktop\n' > "$work/bin"
  chmod +x "$work/bin"
  build="$root/packaging/desktop/macos/build-app.sh"
  # Simulate hdiutil leaving a partial image, both with and without recovery.
  # Keep the mock out of the real build and mount checks below.
  mkdir "$work/mock"
  cat > "$work/mock/hdiutil" <<'EOF'
#!/usr/bin/env bash
set -eu
[ "$1" = create ] || exit 2
dmg=${!#}
if [ -e "$dmg" ]; then echo stale >> "$CALLS"; exit 1; fi
echo create >> "$CALLS"
if [ "$(wc -l < "$CALLS")" -le "$FAILURES" ]; then
  echo partial > "$dmg"
  echo 'simulated create error' >&2
  exit 1
fi
echo complete > "$dmg"
EOF
  chmod +x "$work/mock/hdiutil"
  for failures in 2 3; do
    calls="$work/calls-$failures"
    trial="$work/trial-$failures"
    image="$trial/kaf-desktop_${tag}_darwin_universal.dmg"
    status=0
    PATH="$work/mock:$PATH" APPLE_SIGNING_IDENTITY='' CALLS="$calls" FAILURES="$failures" BIN="$work/bin" TAG="$tag" OUT="$trial" \
      "$build" 2> "$calls.log" || status=$?
    if [ ! -s "$calls" ] || [ "$(wc -l < "$calls")" -ne 3 ] || [ "$(grep -c 'simulated create error' "$calls.log")" -ne "$failures" ]; then
      cat "$calls.log" >&2
      exit 1
    fi
    if [ "$failures" = 2 ]; then
      [ "$status" = 0 ]
      grep -qx complete "$image"
    else
      [ "$status" != 0 ]
      [ ! -e "$image" ]
    fi
  done
  BIN="$work/bin" TAG="$tag" OUT="$out" "$build"
else
  out=${1:?release directory required}
  tag=${2:?release tag required}
  command -v hdiutil > /dev/null || { echo "release checks require macOS" >&2; exit 1; }
  lipo "$out/Kaf.app/Contents/MacOS/kaf-desktop" -verify_arch x86_64 arm64
fi

app="$out/Kaf.app"
[ -x "$app/Contents/MacOS/kaf-desktop" ] || { echo "no executable" >&2; exit 1; }
cmp "$root/LICENSE" "$app/Contents/Resources/LICENSE"
python3 - "$app/Contents/Info.plist" "${tag#v}" << 'EOF'
import plistlib, sys
p = plistlib.load(open(sys.argv[1], "rb"))
assert p["CFBundleExecutable"] == "kaf-desktop", p
assert p["CFBundleIdentifier"] == "io.github.birdayz.kaf", p
assert p["CFBundleShortVersionString"] == sys.argv[2], p
assert p["CFBundleVersion"] == sys.argv[2].split("-", 1)[0], p  # numeric only
assert p["CFBundleIconFile"] == "kaf", p
assert p["LSMinimumSystemVersion"], p
print("Info.plist ok:", p["CFBundleShortVersionString"], p["CFBundleVersion"])
EOF
if command -v plutil > /dev/null; then plutil -lint "$app/Contents/Info.plist"; fi

if command -v hdiutil > /dev/null; then
  [ -s "$app/Contents/Resources/kaf.icns" ] || { echo "no kaf.icns" >&2; exit 1; }
  dmg="$out/kaf-desktop_${tag}_darwin_universal.dmg"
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
  for file in MacOS/kaf-desktop Info.plist Resources/LICENSE Resources/kaf.icns; do
    cmp "$app/Contents/$file" "$mnt/Kaf.app/Contents/$file"
  done
  [ "$(readlink "$mnt/Applications")" = /Applications ] || { echo "wrong Applications link" >&2; exit 1; }
  echo "dmg ok"
else
  echo "no hdiutil: dmg not checked"
fi
echo "macOS app checks passed"
