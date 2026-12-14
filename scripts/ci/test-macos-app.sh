#!/usr/bin/env bash
# Checks the bundle and mocks image creation on all platforms. On macOS, also
# checks the real icon and mounts the real dmg to verify its contents.
#   scripts/ci/test-macos-app.sh                  (packaging.yml; fake binary)
#   scripts/ci/test-macos-app.sh dist v1.0.0      (release.yml; existing universal app and dmg)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
if [ "$#" = 0 ]; then
  unset APPLE_SIGNING_IDENTITY APPLE_ID APPLE_TEAM_ID APPLE_APP_PASSWORD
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
stage=
while [ "$#" -gt 1 ]; do
  case "$1" in
    -quiet) echo 'unexpected -quiet' >&2; exit 2 ;;
    -srcfolder) stage=$2; shift ;;
  esac
  shift
done
[ -n "$stage" ] && [ -d "$stage/Kaf.app" ] || exit 2
printf '%s\n' "$stage" >> "$CALLS.stages"
if [ -e "$dmg" ]; then echo stale >> "$CALLS"; exit 1; fi
echo create >> "$CALLS"
if [ "$(wc -l < "$CALLS")" -le "$FAILURES" ]; then
  echo partial > "$dmg"
  echo 'simulated create stdout'
  echo 'simulated create stderr' >&2
  exit 1
fi
echo complete > "$dmg"
EOF
  chmod +x "$work/mock/hdiutil"
  for failures in 0 1 2 3; do
    calls="$work/calls-$failures"
    trial="$work/trial-$failures"
    image="$trial/kaf-desktop_${tag}_darwin_universal.dmg"
    status=0
    attempts=$((failures < 3 ? failures + 1 : 3))
    PATH="$work/mock:$PATH" TMPDIR="$work" CALLS="$calls" FAILURES="$failures" BIN="$work/bin" TAG="$tag" OUT="$trial" \
      "$build" > "$calls.out" 2> "$calls.log" || status=$?
    if [ ! -s "$calls" ] || [ "$(wc -l < "$calls")" -ne "$attempts" ] ||
       [ "$(grep -cx 'simulated create stdout' "$calls.log" || true)" -ne "$failures" ] ||
       [ "$(grep -cx 'simulated create stderr' "$calls.log" || true)" -ne "$failures" ]; then
      cat "$calls.out" "$calls.log" >&2
      exit 1
    fi
    while IFS= read -r stage; do
      [ ! -e "${stage%/*}" ] || { echo "leaked image staging directory: $stage" >&2; exit 1; }
    done < "$calls.stages"
    if [ "$failures" -lt 3 ]; then
      [ "$status" = 0 ]
      grep -qx complete "$image"
      printf '%s\n' "$image" | cmp - "$calls.out"
    else
      [ "$status" != 0 ]
      [ ! -e "$image" ]
      [ ! -s "$calls.out" ]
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
