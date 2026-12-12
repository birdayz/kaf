#!/usr/bin/env bash
# Installs the Linux development packages GPUI needs (X11, Wayland, Vulkan, fonts, audio, dbus).
# Used by ci.yml; keep the list in sync with packaging/desktop/linux/build-in-container.sh.
# Works as root (containers) or through sudo. Pass --simulate to only check that the packages exist.
set -euo pipefail

packages=(
  build-essential pkg-config
  libxkbcommon-dev libxkbcommon-x11-dev libwayland-dev
  libxcb1-dev libxcb-xkb-dev libx11-xcb-dev libxcb-render0-dev libxcb-shape0-dev
  libxcb-xfixes0-dev libxcb-randr0-dev libxcb-cursor-dev
  libfontconfig1-dev libfreetype-dev libvulkan-dev libasound2-dev libdbus-1-dev libssl-dev zlib1g-dev
)
flags=(-y -qq --no-install-recommends)
[ "${1:-}" = --simulate ] && flags+=(-s)

sudo=()
[ "$(id -u)" -eq 0 ] || sudo=(sudo)
export DEBIAN_FRONTEND=noninteractive
"${sudo[@]}" apt-get update -qq
"${sudo[@]}" apt-get install "${flags[@]}" "${packages[@]}"
