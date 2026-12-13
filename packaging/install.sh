#!/bin/sh
# Installs kaf (and optionally the kaf desktop app) from a GitHub release.
#
#   curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh | sh
#   curl -fsSL .../kaf-installer.sh | sh -s -- --version v1.0.0 --desktop
#
# kaf is one static binary (Linux: musl, no libc needed; macOS: universal).
# Every download is verified against the release's SHA256SUMS; if cosign is
# installed the signature of SHA256SUMS is verified too (see --help).

set -eu

REPO="birdayz/kaf"
# Identity of the release workflow that signs SHA256SUMS (keyless, Sigstore).
SIGNER_IDENTITY_REGEXP="^https://github.com/$REPO/.github/workflows/release.yml@refs/tags/v"
SIGNER_ISSUER="https://token.actions.githubusercontent.com"

usage() {
  cat <<'EOF'
Install kaf from a GitHub release.

Usage: kaf-installer.sh [options]

Options:
  -v, --version TAG        Release to install, e.g. v1.0.0 (default: the latest release)
  -d, --install-dir DIR    Where to put kaf (default: ~/.local/bin, or /usr/local/bin as root)
      --desktop            Also install the desktop app (Linux x86_64: AppImage, menu entry and
                           icon; macOS: Kaf.app in ~/Applications)
      --no-cli             Skip the command line tool (with --desktop: desktop app only)
      --kubectl-plugin     Also link kubectl-kaf, so that `kubectl kaf` works
      --require-signature  Fail unless the SHA256SUMS signature was verified (needs cosign)
      --uninstall          Remove what this script installed (the config ~/.kaf is kept)
  -h, --help               This help

Environment (the options win): KAF_VERSION, KAF_INSTALL_DIR, KAF_DESKTOP=1,
KAF_BASE_URL (where the release files are; for mirrors and tests).

Uninstall by hand: rm <dir>/kaf <dir>/kubectl-kaf <dir>/kaf-desktop
  ~/.local/share/applications/kaf-desktop.desktop ~/.local/share/icons/hicolor/256x256/apps/kaf-desktop.png
  (macOS: rm -r ~/Applications/Kaf.app). Your clusters live in ~/.kaf/config and are not removed.
EOF
}

say() { printf '%s\n' "$*" >&2; }
die() { say "kaf installer: $*"; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

version="${KAF_VERSION:-}"
dir="${KAF_INSTALL_DIR:-}"
desktop="${KAF_DESKTOP:-0}"
cli=1
plugin=0
require_sig=0
uninstall=0

while [ $# -gt 0 ]; do
  case "$1" in
    -v | --version) [ $# -ge 2 ] || die "$1 needs a value"; version="$2"; shift ;;
    --version=*) version="${1#*=}" ;;
    -d | --install-dir) [ $# -ge 2 ] || die "$1 needs a value"; dir="$2"; shift ;;
    --install-dir=*) dir="${1#*=}" ;;
    --desktop) desktop=1 ;;
    --no-cli) cli=0 ;;
    --kubectl-plugin) plugin=1 ;;
    --require-signature) require_sig=1 ;;
    --uninstall) uninstall=1 ;;
    -h | --help) usage; exit 0 ;;
    *) usage >&2; die "unknown option '$1'" ;;
  esac
  shift
done
[ "$desktop" = 1 ] || [ "$cli" = 1 ] || die "--no-cli needs --desktop"

if [ -z "$dir" ]; then
  if [ "$(id -u)" = 0 ]; then dir=/usr/local/bin; else dir="${HOME:?HOME is not set}/.local/bin"; fi
fi
data="${XDG_DATA_HOME:-${HOME:-/root}/.local/share}"
desktop_file="$data/applications/kaf-desktop.desktop"
icon_file="$data/icons/hicolor/256x256/apps/kaf-desktop.png"
app_dir="${HOME:-/root}/Applications"

if [ "$uninstall" = 1 ]; then
  for f in "$dir/kaf" "$dir/kubectl-kaf" "$dir/kaf-desktop" "$desktop_file" "$icon_file"; do
    if [ -e "$f" ] || [ -L "$f" ]; then rm -f "$f" && say "removed $f"; fi
  done
  if [ -d "$app_dir/Kaf.app" ]; then rm -rf "$app_dir/Kaf.app" && say "removed $app_dir/Kaf.app"; fi
  say "Your clusters in ~/.kaf/config were left alone."
  exit 0
fi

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
    die "need sha256sum or shasum to verify downloads"
  fi
}

latest_tag() {
  url=""
  if have curl; then
    url=$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") || url=""
  elif have wget; then
    url=$(wget -S --spider --max-redirect=0 "https://github.com/$REPO/releases/latest" 2>&1 | sed -n 's/^ *[Ll]ocation: *//p' | tr -d '\r' | head -n 1) || url=""
  fi
  [ -n "$url" ] || die "cannot find the latest release; use --version"
  printf '%s' "${url##*/}"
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
if [ "$os" = darwin ]; then arch=universal; fi

if [ "$desktop" = 1 ]; then
  if [ "$os" = linux ] && [ "$arch" != amd64 ]; then
    die "the desktop app is only built for Linux x86_64 and macOS (this is Linux $(uname -m))"
  fi
  if [ "$os" = linux ] && [ -z "${HOME:-}" ]; then die "HOME is not set"; fi
fi

[ -n "$version" ] || version=$(latest_tag)
tag="$version"
case "$tag" in v[0-9]*) ;; [0-9]*) tag="v$tag" ;; *) die "bad release tag '$tag' (expected e.g. v1.0.0)" ;; esac

base="${KAF_BASE_URL:-https://github.com/$REPO/releases/download/$tag}"
tmp=$(mktemp -d) || die "cannot create a temporary directory"
mounted=""
cleanup() {
  if [ -n "$mounted" ]; then hdiutil detach -quiet "$mounted" >/dev/null 2>&1 || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT INT TERM

say "kaf $tag for $os/$arch"
fetch "$base/SHA256SUMS" "$tmp/SHA256SUMS"

# Signature of SHA256SUMS (keyless Sigstore bundle written by the release workflow).
sig=skipped
if have cosign; then
  if curl -fsSL -o "$tmp/SHA256SUMS.sigstore.json" "$base/SHA256SUMS.sigstore.json" 2>/dev/null \
    || wget -q -O "$tmp/SHA256SUMS.sigstore.json" "$base/SHA256SUMS.sigstore.json" 2>/dev/null; then
    if cosign verify-blob --bundle "$tmp/SHA256SUMS.sigstore.json" \
      --certificate-identity-regexp "$SIGNER_IDENTITY_REGEXP" --certificate-oidc-issuer "$SIGNER_ISSUER" \
      "$tmp/SHA256SUMS" >/dev/null 2>&1; then
      sig=verified
    else
      die "the signature of SHA256SUMS does not verify (is this really a release of $REPO?)"
    fi
  fi
fi
if [ "$sig" = skipped ] && [ "$require_sig" = 1 ]; then
  die "--require-signature: cosign is missing or the release has no SHA256SUMS.sigstore.json"
fi
say "signature: $sig"

# Downloads NAME from the release into $tmp and checks it against SHA256SUMS.
get() {
  fetch "$base/$1" "$tmp/$1"
  # "<sha256>  <name>" (text, the release format) or "<sha256> *<name>" (binary mode); same as install.ps1.
  want=$(awk -v n="$1" 'substr($0, 1, 64) ~ /^[0-9a-fA-F]+$/ && length($0) == 66 + length(n) && substr($0, 65, 1) == " " && (substr($0, 66, 1) == " " || substr($0, 66, 1) == "*") && substr($0, 67) == n { print tolower(substr($0, 1, 64)); exit }' "$tmp/SHA256SUMS")
  [ -n "$want" ] || die "SHA256SUMS has no entry for $1"
  got=$(sha256_of "$tmp/$1")
  [ "$want" = "$got" ] || die "checksum mismatch for $1 (expected $want, got $got)"
}

if [ "$cli" = 1 ]; then
  name="kaf_${tag}_${os}_${arch}.tar.gz"
  say "Downloading $name"
  get "$name"
  tar -xzf "$tmp/$name" -C "$tmp" kaf || die "cannot unpack $name"
  mkdir -p "$dir" || die "cannot create $dir"
  install -m 755 "$tmp/kaf" "$dir/kaf" 2>/dev/null || { cp "$tmp/kaf" "$dir/kaf" && chmod 755 "$dir/kaf"; } \
    || die "cannot write $dir/kaf; use --install-dir"
  if [ "$plugin" = 1 ]; then ln -sf kaf "$dir/kubectl-kaf" || die "cannot link $dir/kubectl-kaf"; fi
  say "Installed $("$dir/kaf" --version) to $dir/kaf"
fi

if [ "$desktop" = 1 ] && [ "$os" = linux ]; then
  app="kaf-desktop_${tag}_linux_amd64.AppImage"
  say "Downloading $app"
  get "$app"
  get "kaf-desktop_${tag}.desktop"
  get "kaf-desktop_${tag}.png"
  mkdir -p "$dir" "$data/applications" "$data/icons/hicolor/256x256/apps" || die "cannot create the target directories"
  install -m 755 "$tmp/$app" "$dir/kaf-desktop" 2>/dev/null || { cp "$tmp/$app" "$dir/kaf-desktop" && chmod 755 "$dir/kaf-desktop"; } \
    || die "cannot write $dir/kaf-desktop"
  cp "$tmp/kaf-desktop_${tag}.png" "$icon_file"
  # The entry starts the installed AppImage by absolute path (the directory may not be in PATH).
  # AppImages mount themselves with FUSE 2; without it they are unpacked on every start instead.
  exec_line="$dir/kaf-desktop"
  if ! have fusermount; then exec_line="env APPIMAGE_EXTRACT_AND_RUN=1 $dir/kaf-desktop"; fi
  sed "s|^Exec=.*|Exec=$exec_line|" "$tmp/kaf-desktop_${tag}.desktop" > "$desktop_file"
  if have update-desktop-database; then update-desktop-database "$data/applications" >/dev/null 2>&1 || true; fi
  if have gtk-update-icon-cache; then gtk-update-icon-cache -q -t "$data/icons/hicolor" >/dev/null 2>&1 || true; fi
  say "Installed the desktop app: $dir/kaf-desktop (menu entry: Kaf)"
  say "  It needs a Vulkan-capable GPU driver. Without FUSE 2 it starts slower (it unpacks itself each time)."
fi

if [ "$desktop" = 1 ] && [ "$os" = darwin ]; then
  have hdiutil || die "hdiutil not found"
  dmg="kaf-desktop_${tag}_darwin_universal.dmg"
  say "Downloading $dmg"
  get "$dmg"
  mnt="$tmp/mnt"
  mkdir -p "$mnt"
  hdiutil attach -quiet -nobrowse -readonly -mountpoint "$mnt" "$tmp/$dmg" >/dev/null || die "cannot mount $dmg"
  mounted="$mnt"
  mkdir -p "$app_dir"
  rm -rf "$app_dir/Kaf.app"
  cp -R "$mnt/Kaf.app" "$app_dir/Kaf.app" || die "cannot copy Kaf.app to $app_dir"
  say "Installed $app_dir/Kaf.app"
  say "  The app is not notarized yet: if macOS refuses to open it, run: xattr -dr com.apple.quarantine $app_dir/Kaf.app"
fi

if [ "$cli" = 1 ]; then
  case ":$PATH:" in
    *":$dir:"*) ;;
    *) say "Note: $dir is not in your PATH. Add it, e.g.: export PATH=\"$dir:\$PATH\"" ;;
  esac
  say "Next: kaf topics        (local broker on localhost:9092, no config needed)"
  say "      kaf config add    (add a cluster)      kaf completion --help"
  say "Uninstall: kaf-installer.sh --uninstall   (see --help)"
fi
