#!/usr/bin/env bash
# Launch the real GPUI companion through the CLI, including its event loop.
set -euo pipefail

kaf="${CARGO_TARGET_DIR:-target}/debug/kaf"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unset WAYLAND_DISPLAY KAF_CONFIG KAF_CLUSTER KAF_VIA
export HOME="$work" XDG_CONFIG_HOME="$work/config" XDG_CACHE_HOME="$work/cache" XDG_RUNTIME_DIR="$work"
export LIBGL_ALWAYS_SOFTWARE=1 WGPU_BACKEND=vulkan

check() {
  local expected=$1 message=$2 status=0
  shift 2
  # Ubuntu's xvfb-run merges stderr into stdout. Capture the CLI's streams
  # inside the wrapper so a diagnostic on stdout still fails this check.
  # shellcheck disable=SC2016 # Expand the arguments in the inner shell.
  xvfb-run -a dbus-run-session -- bash -c 'exec "$@" >"$HOME/out" 2>"$HOME/err"' _ \
    timeout -k 5s 45s "$kaf" desktop --synthetic --cluster staging --records 100 "$@" || status=$?
  if [[ $status != "$expected" || -s "$work/out" ]] || ! grep -Fq "$message" "$work/err"; then
    echo "kaf desktop $*: expected status $expected, empty stdout and '$message' on stderr; got status $status" >&2
    cat "$work/out" "$work/err" >&2
    exit 1
  fi
  echo "kaf desktop $*: status $status"
}

check 0 'bench startup: first_paint_ms=' --bench startup --open orders
check 1 'kaf-desktop: topic "missing" not found' --bench startup --open missing
check 1 'kaf-desktop: cannot list subjects: This cluster has no Schema Registry configured.' \
  --bench scroll --view schemas --registry-fault missing
