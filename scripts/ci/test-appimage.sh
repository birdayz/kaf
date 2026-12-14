#!/usr/bin/env bash
# Ubuntu 26.04's Mesa needs newer Wayland symbols than the Ubuntu 22.04 build host provides.
# Go through AppRun so its library search path applies to the Vulkan driver too.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
image=$(realpath "${1:?usage: test-appimage.sh APPIMAGE}")
test -x "$image"
docker run --rm -i -v "$here:/ci:ro" -v "$image:/kaf.AppImage:ro" -w /tmp ubuntu:26.04 bash -euo pipefail <<'TEST'
/ci/apt-install.sh -qq xvfb xauth dbus-daemon mesa-vulkan-drivers libvulkan1 libfontconfig1 fonts-dejavu-core
export VK_DRIVER_FILES=/usr/share/vulkan/icd.d/lvp_icd.json
/kaf.AppImage --appimage-extract > /dev/null
bash /ci/gpui-smoke.sh /tmp/squashfs-root/AppRun
TEST
