#!/bin/sh
# Installs the kaf release binary (static, no dependencies).
#
#   curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh | sh
#
# Environment:
#   KAF_VERSION      release tag to install, e.g. v2.0.0 (default: the latest release)
#   KAF_INSTALL_DIR  where to put kaf (default: $HOME/.local/bin)
#   KAF_BASE_URL     where the archives and SHA256SUMS are (default: the GitHub release);
#                    for mirrors and tests
set -eu

REPO="birdayz/kaf"

say() { printf '%s\n' "$*" >&2; }
die() { say "kaf installer: $*"; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

fetch() { # URL DEST
  if have curl; then
    curl -fsSL --retry 3 -o "$2" "$1" || die "cannot download $1"
  elif have wget; then
    wget -q -O "$2" "$1" || die "cannot download $1"
  else
    die "need curl or wget"
  fi
}

sha256_of() {
  if have sha256sum; then
    sha256sum "$1" | cut -d ' ' -f 1
  elif have shasum; then
    shasum -a 256 "$1" | cut -d ' ' -f 1
  else
    die "need sha256sum or shasum to verify the download"
  fi
}

case "$(uname -s)" in
  Linux) os=linux ;;
  Darwin) os=darwin ;;
  *) die "unsupported OS $(uname -s); on Windows use kaf-installer.ps1" ;;
esac
case "$(uname -m)" in
  x86_64 | amd64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *) die "unsupported CPU $(uname -m)" ;;
esac
# One universal binary covers both Mac architectures.
[ "$os" = darwin ] && arch=universal

tag="${KAF_VERSION:-}"
if [ -z "$tag" ]; then
  have curl || die "need curl to find the latest release (or set KAF_VERSION)"
  url=$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") \
    || die "cannot find the latest release; set KAF_VERSION"
  tag="${url##*/}"
fi
case "$tag" in v[0-9]*) ;; *) die "bad release tag '$tag' (expected e.g. v2.0.0)" ;; esac

base="${KAF_BASE_URL:-https://github.com/$REPO/releases/download/$tag}"
name="kaf_${tag}_${os}_${arch}.tar.gz"
dir="${KAF_INSTALL_DIR:-$HOME/.local/bin}"

tmp=$(mktemp -d) || die "cannot create a temporary directory"
trap 'rm -rf "$tmp"' EXIT INT TERM

say "Downloading kaf $tag for $os/$arch"
fetch "$base/$name" "$tmp/$name"
fetch "$base/SHA256SUMS" "$tmp/SHA256SUMS"

want=$(grep "  $name\$" "$tmp/SHA256SUMS" | cut -d ' ' -f 1)
[ -n "$want" ] || die "SHA256SUMS has no entry for $name"
got=$(sha256_of "$tmp/$name")
[ "$want" = "$got" ] || die "checksum mismatch for $name (expected $want, got $got)"

tar -xzf "$tmp/$name" -C "$tmp" kaf || die "cannot unpack $name"
mkdir -p "$dir" || die "cannot create $dir"
install -m 755 "$tmp/kaf" "$dir/kaf" 2>/dev/null || { cp "$tmp/kaf" "$dir/kaf" && chmod 755 "$dir/kaf"; } \
  || die "cannot write $dir/kaf; set KAF_INSTALL_DIR"

say "Installed $("$dir/kaf" --version) to $dir/kaf"
case ":$PATH:" in
  *":$dir:"*) ;;
  *) say "Note: $dir is not in your PATH. Add it, e.g.: export PATH=\"$dir:\$PATH\"" ;;
esac
say "Next: kaf topics   (local broker on localhost:9092, no config needed)"
say "      kaf config add   (add a cluster)    kaf completion --help"
