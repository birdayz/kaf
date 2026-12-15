#!/usr/bin/env bash
# Kaf.app and the dmg around it, from a (universal) desktop binary.
#
#   BIN=target/universal-apple-darwin/release/kaf-app-gpui TAG=v1.0.0 OUT=dist \
#     packaging/desktop/macos/build-app.sh
#
# Output: $OUT/Kaf.app and, where hdiutil exists (macOS), $OUT/kaf-desktop_$TAG_darwin_universal.dmg.
# The icon is assets/brand (icon-*.png), turned into kaf.icns with iconutil.
#
# Signing and notarization are optional and off unless these are set (release.yml passes
# them from repository secrets; see docs/releasing.md):
#   APPLE_SIGNING_IDENTITY   "Developer ID Application: Name (TEAMID)" in the keychain
#   APPLE_ID, APPLE_TEAM_ID, APPLE_APP_PASSWORD   notarytool credentials (app-specific password)
# Without them the app is unsigned: users run `xattr -dr com.apple.quarantine /Applications/Kaf.app`
# once (the Homebrew cask and install.sh say so).
set -euo pipefail

: "${BIN:?BIN is the desktop binary}" "${TAG:=v0.0.0-dev}" "${OUT:=dist}"
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
version=${TAG#v}
app="$OUT/Kaf.app"
dmg="$OUT/kaf-desktop_${TAG}_darwin_universal.dmg"

rm -rf "${app:?}" "$dmg"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
install -m 755 "$BIN" "$app/Contents/MacOS/kaf-desktop"
# CFBundleVersion must be numeric dot-separated: 1.0.0-rc.1 becomes 1.0.0.
build=${version%%-*}
sed -e "s|@VERSION@|$version|" -e "s|@BUILD@|$build|" "$here/Info.plist.in" > "$app/Contents/Info.plist"
install -m 644 "$root/LICENSE" "$app/Contents/Resources/LICENSE"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# kaf.icns from the brand icons.
if command -v iconutil > /dev/null; then
  set_dir="$work/kaf.iconset"
  mkdir -p "$set_dir"
  b="$root/assets/brand"
  cp "$b/icon-16.png" "$set_dir/icon_16x16.png"
  cp "$b/icon-32.png" "$set_dir/icon_16x16@2x.png"
  cp "$b/icon-32.png" "$set_dir/icon_32x32.png"
  cp "$b/icon-64.png" "$set_dir/icon_32x32@2x.png"
  cp "$b/icon-128.png" "$set_dir/icon_128x128.png"
  cp "$b/icon-256.png" "$set_dir/icon_128x128@2x.png"
  cp "$b/icon-256.png" "$set_dir/icon_256x256.png"
  cp "$b/icon-512.png" "$set_dir/icon_256x256@2x.png"
  cp "$b/icon-512.png" "$set_dir/icon_512x512.png"
  iconutil -c icns "$set_dir" -o "$app/Contents/Resources/kaf.icns"
else
  echo "iconutil not found (not macOS): the app has no icon" >&2
  [ -z "${REQUIRE_ICNS:-}" ] || exit 1
fi

if [ -n "${APPLE_SIGNING_IDENTITY:-}" ]; then
  echo "signing with $APPLE_SIGNING_IDENTITY" >&2
  codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$app/Contents/MacOS/kaf-desktop"
  codesign --force --options runtime --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$app"
  codesign --verify --strict --verbose=2 "$app"
else
  echo "APPLE_SIGNING_IDENTITY is not set: the app is not signed" >&2
fi

if command -v hdiutil > /dev/null; then
  stage="$work/image"
  mkdir "$stage"
  cp -R "$app" "$stage/Kaf.app"
  ln -s /Applications "$stage/Applications"
  # hdiutil sizes the image from -srcfolder and can come out too small for
  # the app (No space left on device), so give it room explicitly.
  size_mb=$(( $(du -sm "$stage" | cut -f1) * 3 / 2 + 32 ))
  # Disk image creation can fail transiently on hosted Macs. Keep hdiutil's
  # diagnostics and discard partial output before retrying just this step.
  for attempt in 1 2 3; do
    if hdiutil create -volname "Kaf" -srcfolder "$stage" -size "${size_mb}m" -ov -format UDZO "$dmg" >&2; then
      break
    fi
    echo "hdiutil create failed (attempt $attempt/3)" >&2
    rm -f "$dmg"
    if [ "$attempt" = 3 ]; then exit 1; fi
    sleep 2
  done
  if [ -n "${APPLE_SIGNING_IDENTITY:-}" ]; then
    codesign --force --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$dmg"
    if [ -n "${APPLE_ID:-}" ] && [ -n "${APPLE_TEAM_ID:-}" ] && [ -n "${APPLE_APP_PASSWORD:-}" ]; then
      xcrun notarytool submit "$dmg" --apple-id "$APPLE_ID" --team-id "$APPLE_TEAM_ID" \
        --password "$APPLE_APP_PASSWORD" --wait
      xcrun stapler staple "$dmg"
    else
      echo "notarization credentials are not set: signed but not notarized" >&2
    fi
  fi
  echo "$dmg"
else
  echo "hdiutil not found (not macOS): only $app was built" >&2
fi
