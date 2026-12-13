#!/usr/bin/env bash
# Builds the desktop app and its AppImage inside an Ubuntu 22.04 container, so that the
# binary needs at most glibc 2.35.
# Used by .github/workflows/release.yml; also runnable locally:
#
#   docker run --rm -v "$PWD:/src" -w /src ubuntu:22.04 \
#     env TAG=v2.0.0 packaging/desktop/linux/build-in-container.sh
#
# Environment: TAG (default v0.0.0-dev), OUT (default dist), CARGO_TARGET_DIR (default target).
set -euo pipefail

: "${TAG:=v0.0.0-dev}" "${OUT:=dist}"
export DEBIAN_FRONTEND=noninteractive

# Build dependencies of the window system integration (X11 and Wayland, loaded at run time
# but linked at build time), fonts, and tools for the AppImage.
apt-get update -qq
apt-get install -y -qq --no-install-recommends \
  build-essential ca-certificates curl file git pkg-config binutils squashfs-tools desktop-file-utils \
  libxkbcommon-dev libxkbcommon-x11-dev libwayland-dev libxcb1-dev libxcb-xkb-dev libx11-xcb-dev \
  libxcb-render0-dev libxcb-shape0-dev libxcb-xfixes0-dev libxcb-randr0-dev libxcb-cursor-dev \
  libfontconfig1-dev libfreetype-dev libvulkan-dev libasound2-dev libdbus-1-dev libssl-dev zlib1g-dev

if ! command -v cargo > /dev/null; then
  curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
  export PATH="$HOME/.cargo/bin:$PATH"
fi
rustc --version
ldd --version | sed -n 1p

cargo build --release --locked -p kaf-app-gpui --bin kaf-app-gpui
bin="${CARGO_TARGET_DIR:-target}/release/kaf-app-gpui"

TAG="$TAG" OUT="$OUT" BIN="$bin" "$(dirname "$0")/build-appimage.sh"
