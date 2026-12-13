#!/usr/bin/env bash
# Packs the desktop binary into an AppImage: kaf-desktop_<tag>_linux_amd64.AppImage.
#
#   BIN=target/release/kaf-app-gpui TAG=v1.0.0 OUT=dist packaging/desktop/linux/build-appimage.sh
#
# Run it on the oldest glibc you want to support (release.yml: Ubuntu 22.04 via
# build-in-container.sh). The AppImage bundles the libraries the binary needs except the ones
# that belong to the system: libc and friends, the GPU stack (Vulkan loader, EGL/GL, DRM,
# Mesa), fontconfig/freetype and the C++/gcc runtimes. Libraries that kaf loads at run time
# (dlopen) are bundled explicitly (EXTRA_LIBS). The icon is the brand icon (assets/brand).
set -euo pipefail

: "${BIN:?BIN is the desktop binary}" "${TAG:?TAG is the release tag, e.g. v1.0.0}" "${OUT:=dist}"
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../../.." && pwd)
out_name="kaf-desktop_${TAG}_linux_amd64.AppImage"

# appimagetool is pinned by version and checksum.
APPIMAGETOOL_URL="https://github.com/AppImage/appimagetool/releases/download/1.9.1/appimagetool-x86_64.AppImage"
APPIMAGETOOL_SHA256="ed4ce84f0d9caff66f50bcca6ff6f35aae54ce8135408b3fa33abfc3cb384eb0"

# Libraries never bundled: they must match the host's kernel, GPU driver or libc.
EXCLUDE='^(ld-linux.*|libc|libm|libdl|librt|libpthread|libresolv|libutil|libnsl|libcrypt|libanl|libgcc_s|libstdc\+\+|libGL|libEGL|libGLX|libGLESv2|libGLdispatch|libOpenGL|libvulkan|libdrm.*|libgbm|libwayland-egl|libfontconfig|libfreetype|libharfbuzz|libasound|libudev|libsystemd|libdbus-1)\.so'
# Loaded with dlopen (strings in the binary): window system integration.
# (EXTRA_LIBS="" in the environment bundles none: for packaging tests with a trivial binary.)
EXTRA_LIBS=${EXTRA_LIBS-"libxkbcommon.so.0 libxkbcommon-x11.so.0 libwayland-client.so.0 libwayland-cursor.so.0 libxcb.so.1"}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
appdir="$work/Kaf.AppDir"
mkdir -p "$appdir/usr/bin" "$appdir/usr/lib" "$appdir/usr/share/applications" "$appdir/usr/share/doc/kaf-desktop"

install -m 755 "$BIN" "$appdir/usr/bin/kaf-desktop"

# --- libraries ---
bundled=" "
add_lib() { # PATH-or-SONAME; copies it and its dependencies
  local file=$1 path dep soname
  if [ ! -e "$file" ]; then
    path=$(ldconfig -p | awk -v n="$file" '$1 == n && !found { print $NF; found = 1 }')
    [ -n "$path" ] || { echo "cannot find $file (install its package)" >&2; exit 1; }
    file=$path
  fi
  soname=$(basename "$file")
  if [[ "$soname" =~ $EXCLUDE ]]; then return; fi
  while read -r dep; do
    [ -n "$dep" ] || continue
    case "$bundled" in *" $dep "*) continue ;; esac
    bundled="$bundled$dep "
    add_lib "$dep"
  done < <(ldd "$file" | awk '/=> \// { print $3 }')
  if [ ! -e "$appdir/usr/lib/$soname" ]; then
    cp -L "$file" "$appdir/usr/lib/$soname"
  fi
}
add_lib "$BIN"
for lib in $EXTRA_LIBS; do add_lib "$lib"; done
# The binary itself is not a library.
rm -f "$appdir/usr/lib/$(basename "$BIN")"
strip --strip-unneeded "$appdir"/usr/lib/*.so* 2> /dev/null || true
echo "bundled libraries:" >&2
ls "$appdir/usr/lib" >&2

# --- launcher, desktop entry, icons, license ---
cat > "$appdir/AppRun" << 'EOF'
#!/bin/sh
HERE="$(dirname "$(readlink -f "$0")")"
export LD_LIBRARY_PATH="$HERE/usr/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export XDG_DATA_DIRS="$HERE/usr/share:${XDG_DATA_DIRS:-/usr/local/share:/usr/share}"
exec "$HERE/usr/bin/kaf-desktop" "$@"
EOF
chmod 755 "$appdir/AppRun"

cp "$here/../kaf-desktop.desktop" "$appdir/kaf-desktop.desktop"
cp "$here/../kaf-desktop.desktop" "$appdir/usr/share/applications/kaf-desktop.desktop"
for size in 16 32 64 128 256 512; do
  dir="$appdir/usr/share/icons/hicolor/${size}x${size}/apps"
  mkdir -p "$dir"
  cp "$root/assets/brand/icon-$size.png" "$dir/kaf-desktop.png"
done
cp "$root/assets/brand/icon-256.png" "$appdir/kaf-desktop.png"
ln -s kaf-desktop.png "$appdir/.DirIcon"
cp "$root/LICENSE" "$appdir/usr/share/doc/kaf-desktop/LICENSE"

# --- appimagetool ---
cache=${APPIMAGETOOL_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/kaf-release}
mkdir -p "$cache"
tool="$cache/appimagetool-1.9.1-x86_64.AppImage"
if [ ! -x "$tool" ]; then
  curl -fsSL --retry 3 -o "$tool" "$APPIMAGETOOL_URL"
  chmod +x "$tool"
fi
echo "$APPIMAGETOOL_SHA256  $tool" | sha256sum --check --status || { echo "appimagetool: checksum mismatch" >&2; exit 1; }

mkdir -p "$OUT"
rm -f "$OUT/$out_name"
# No FUSE in containers and CI: run the tool unpacked.
ARCH=x86_64 "$tool" --appimage-extract-and-run "$appdir" "$OUT/$out_name"
chmod 755 "$OUT/$out_name"
ls -l "$OUT/$out_name" >&2
echo "$OUT/$out_name"
