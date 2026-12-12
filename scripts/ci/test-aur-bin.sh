#!/usr/bin/env bash
# Builds, installs and runs the two prebuilt AUR packages (kaf-bin, kaf-desktop-bin) in an Arch
# Linux container, from a fake release made on the spot: a real kaf binary packed by xtask (the
# same archives release.yml makes), a tiny real AppImage made by the same packaging script as the
# desktop app, SHA256SUMS and PKGBUILDs rendered by xtask with real checksums, all served on
# localhost. namcap must report no errors.
#
#   KAF=target/x86_64-unknown-linux-musl/debug/kaf scripts/ci/test-aur-bin.sh
#
# KAF should be the static musl build, as released (a glibc build gets a namcap error for the
# missing glibc dependency, which the real package does not have). Needs docker, cargo, curl, python3.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
kaf=$(readlink -f "${KAF:-$root/target/debug/kaf}")
tag=v9.9.9
work=$(mktemp -d)
server_pid=""
cleanup() {
  [ -z "$server_pid" ] || kill "$server_pid" 2> /dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT
dist="$work/srv/releases/download/$tag"
mkdir -p "$dist"
cd "$root"

echo "--- fake release in $dist" >&2
cargo run --locked -q -p xtask -- package --tag "$tag" --target x86_64-unknown-linux-musl --bin "$kaf" --out "$dist"
for n in linux_arm64.tar.gz darwin_universal.tar.gz windows_amd64.zip; do cp "$dist/kaf_${tag}_linux_amd64.tar.gz" "$dist/kaf_${tag}_$n"; done
echo dmg > "$dist/kaf-desktop_${tag}_darwin_universal.dmg"
# A real AppImage of a trivial program: the packaging script is the one of the desktop app.
# (The window-system libraries of the real app are not needed for a trivial program.)
EXTRA_LIBS="" BIN=$(type -P true) TAG=$tag OUT="$dist" "$root/packaging/desktop/linux/build-appimage.sh" > /dev/null
cargo run --locked -q -p xtask -- render --tag "$tag" --dist "$dist" --out "$dist" --repo "$root"

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
python3 -m http.server "$port" --bind 127.0.0.1 --directory "$work/srv" > "$work/server.log" 2>&1 &
server_pid=$!
for _ in $(seq 50); do curl -fsS "http://127.0.0.1:$port/releases/download/$tag/SHA256SUMS" > /dev/null 2>&1 && break; sleep 0.1; done

mkdir -p "$work/pkg"
for p in kaf-bin kaf-desktop-bin; do
  # The PKGBUILDs download from $url/releases/download/...: point $url at the local server.
  sed "s|^url='https://github.com/birdayz/kaf'|url='http://127.0.0.1:$port'|" "$dist/$p.PKGBUILD" > "$work/pkg/$p.PKGBUILD"
done

echo "--- makepkg, namcap and install in archlinux:base-devel" >&2
docker run --rm --network host -v "$work/pkg:/in:ro" archlinux:base-devel bash -euo pipefail -c '
pacman -Syu --noconfirm namcap sudo > /dev/null
useradd -m builder
echo "builder ALL=(ALL) NOPASSWD: ALL" > /etc/sudoers.d/builder
for p in kaf-bin kaf-desktop-bin; do
  echo "=== $p"
  mkdir /home/builder/$p
  cp /in/$p.PKGBUILD /home/builder/$p/PKGBUILD
  chown -R builder /home/builder/$p
  cd /home/builder/$p
  su builder -c "makepkg --printsrcinfo > .SRCINFO"
  su builder -c "makepkg --syncdeps --noconfirm --force" > /tmp/makepkg-$p.log 2>&1 || { tail -30 /tmp/makepkg-$p.log; exit 1; }
  namcap PKGBUILD ./*.pkg.tar.zst | tee /tmp/namcap-$p.txt
  if grep -E "(^| )E: " /tmp/namcap-$p.txt; then echo "namcap errors in $p"; exit 1; fi
  pacman -U --noconfirm ./*.pkg.tar.zst > /dev/null
done

echo "=== installed kaf-bin"
kaf --version
kaf topics --help | head -3
kaf config get-clusters > /dev/null
test -L /usr/bin/kubectl-kaf
kubectl-kaf --help | grep -q "kubectl kaf"
# The Arch container image does not extract man pages (NoExtract), so ask the package.
files=$(pacman -Ql kaf-bin)
for f in man/man1/kaf.1.gz man/man1/kaf-topic-create.1.gz bash-completion/completions/kaf zsh/site-functions/_kaf \
  fish/vendor_completions.d/kaf.fish licenses/kaf-bin/LICENSE; do
  grep -q "/usr/share/$f$" <<< "$files" || { echo "kaf-bin lacks $f"; exit 1; }
done
kaf completion bash | grep -q COMPLETE

echo "=== installed kaf-desktop-bin"
test -L /usr/bin/kaf-desktop
test -x /usr/lib/kaf-desktop/AppRun
kaf-desktop  # AppRun must resolve the symlink and launch the fixture.
test -f /usr/share/applications/kaf-desktop.desktop
grep -q "^Exec=kaf-desktop$" /usr/share/applications/kaf-desktop.desktop
test -f /usr/share/icons/hicolor/256x256/apps/kaf-desktop.png
test -f /usr/share/licenses/kaf-desktop-bin/LICENSE
pacman -Qi kaf-desktop-bin | grep -E "^(Name|Version|Depends On)"
echo "AUR binary packages OK"
'
