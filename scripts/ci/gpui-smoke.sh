#!/usr/bin/env bash
# Exercise the GPUI event loop through the debug CLI or a supplied launcher (AppRun).
set -euo pipefail

desktop=("${CARGO_TARGET_DIR:-target}/debug/kaf" desktop)
if (( $# )); then desktop=("$@"); fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unset WAYLAND_DISPLAY KAF_CONFIG KAF_CLUSTER KAF_VIA
export HOME="$work" XDG_CONFIG_HOME="$work/config" XDG_CACHE_HOME="$work/cache" XDG_RUNTIME_DIR="$work"
export LIBGL_ALWAYS_SOFTWARE=1 WGPU_BACKEND=vulkan

check() {
  local expected=$1 pattern=$2 status=0
  shift 2
  # Ubuntu's xvfb-run merges stderr into stdout. Capture the CLI's streams
  # inside the wrapper so a diagnostic on stdout still fails this check.
  # shellcheck disable=SC2016 # Expand the arguments in the inner shell.
  xvfb-run -a dbus-run-session -- bash -c 'exec "$@" >"$HOME/out" 2>"$HOME/err"' _ \
    timeout -k 5s 45s "${desktop[@]}" --synthetic --cluster staging --records 100 "$@" || status=$?
  if [[ $status != "$expected" || -s "$work/out" ]] || ! grep -Eq "$pattern" "$work/err"; then
    echo "${desktop[*]} $*: expected status $expected, empty stdout and stderr matching '$pattern'; got status $status" >&2
    cat "$work/out" "$work/err" >&2
    exit 1
  fi
  echo "${desktop[*]} $*: status $status"
}

# Zero milliseconds can mean either a rounded duration or no paint. Count canvas callbacks.
check 0 '^bench startup: first_paint_ms=[0-9]+ .* frames=[1-9][0-9]*$' --bench startup --open orders
check 1 '^kaf-desktop: topic "missing" not found$' --bench startup --open missing
check 1 '^kaf-desktop: cannot list subjects: This cluster has no Schema Registry configured\.$' \
  --bench scroll --view schemas --registry-fault missing
