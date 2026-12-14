#!/usr/bin/env bash
# Static checks of a desktop AppImage (it is never started: starting needs a display and a GPU):
# layout, desktop entry and icon, the glibc the binary and bundled libraries need, and that every
# library resolves from inside the AppDir except the system ones it is meant to take from the host.
#
#   packaging/desktop/linux/check-appimage.sh dist/kaf-desktop_v1.0.0_linux_amd64.AppImage
# MAX_GLIBC (default 2.35): the newest glibc symbol version allowed.
set -euo pipefail

image=${1:?usage: check-appimage.sh APPIMAGE}
max_glibc=${MAX_GLIBC:-2.35}
# Provided by the host at run time, loaded with dlopen (never "not found" in ldd).
host_libs='^(libvulkan|libEGL|libGL|libGLX|libOpenGL|libwayland-egl|libfontconfig|libfreetype)\.so'

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
image=$(readlink -f "$image")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
[ -x "$image" ] || chmod +x "$image"
"$image" --appimage-extract > /dev/null
app="$work/squashfs-root"

fail() { echo "FAIL: $*" >&2; exit 1; }

[ -x "$app/AppRun" ] || fail "no AppRun"
[ -x "$app/usr/bin/kaf-desktop" ] || fail "no usr/bin/kaf-desktop"
[ -f "$app/kaf-desktop.desktop" ] || fail "no desktop entry"
grep -q '^Exec=kaf-desktop$' "$app/kaf-desktop.desktop" || fail "Exec must be kaf-desktop"
grep -q '^Icon=kaf-desktop$' "$app/kaf-desktop.desktop" || fail "Icon must be kaf-desktop"
grep -q '^StartupWMClass=kaf-desktop$' "$app/kaf-desktop.desktop" || fail "StartupWMClass must be kaf-desktop"
if command -v desktop-file-validate > /dev/null; then desktop-file-validate "$app/kaf-desktop.desktop"; fi
for size in 16 32 64 128 256 512; do
  cmp -s "$app/usr/share/icons/hicolor/${size}x${size}/apps/kaf-desktop.png" "$here/../../../assets/brand/icon-$size.png" \
    || fail "missing or incorrect ${size}px brand icon"
done
cmp -s "$app/kaf-desktop.png" "$here/../../../assets/brand/icon-256.png" || fail "expected the 256px brand icon"
cmp -s "$app/.DirIcon" "$app/kaf-desktop.png" || fail ".DirIcon must match kaf-desktop.png"
[ -s "$app/usr/share/doc/kaf-desktop/LICENSE" ] || fail "no LICENSE"

# glibc floor of everything we ship.
worst=0.0
for f in "$app/usr/bin/kaf-desktop" "$app"/usr/lib/*.so*; do
  [ -e "$f" ] || continue
  v=$(objdump -T "$f" 2> /dev/null | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -uV | tail -n 1 || true)
  [ -z "$v" ] || worst=$(printf '%s\n%s\n' "$worst" "$v" | sort -V | tail -n 1)
done
echo "newest glibc symbol needed: $worst (allowed: $max_glibc)"
[ "$(printf '%s\n%s\n' "$worst" "$max_glibc" | sort -V | tail -n 1)" = "$max_glibc" ] || fail "needs glibc $worst, newer than $max_glibc"

# Nothing from the host's GPU/libc stack inside.
for lib in "$app"/usr/lib/*; do
  case "$(basename "$lib")" in
    libc.* | libm.* | libdl.* | libpthread.* | libGL* | libEGL* | libvulkan* | libdrm* | libwayland-* | libgcc_s* | libstdc++*)
      fail "a system library is bundled: $(basename "$lib")" ;;
  esac
done

# Every needed library resolves with the AppRun search path.
missing=$(LD_LIBRARY_PATH="$app/usr/lib" ldd "$app/usr/bin/kaf-desktop" | grep 'not found' | grep -Ev "$host_libs" || true)
[ -z "$missing" ] || fail "unresolved libraries: $missing"
for lib in "$app"/usr/lib/*.so*; do
  [ -e "$lib" ] || continue
  m=$(LD_LIBRARY_PATH="$app/usr/lib" ldd "$lib" 2> /dev/null | grep 'not found' | grep -Ev "$host_libs" || true)
  [ -z "$m" ] || fail "$(basename "$lib") has unresolved libraries: $m"
done

echo "bundled: $(find "$app/usr/lib" -type f | wc -l) libraries, $(du -sh "$app" | cut -f1) unpacked, $(du -h "$image" | cut -f1) AppImage"
echo "AppImage checks passed"
