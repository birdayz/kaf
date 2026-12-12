#!/bin/bash
# The scripted terminal session of the README recording (docs/img/kaf-demo.*).
# It types each command as a person would and runs it for real, so the output is kaf's own.
# Usage (inside the terminal that is recorded):
#   KAF_BROKERS=localhost:29092 KAF_SCHEMA_REGISTRY=http://localhost:28081 scripts/demo/demo.sh
# The TUI part is driven by scripts/demo/keys.sh (wtype), started in the background at the end.
set -u
P=$'\e[38;2;124;156;255m❯\e[0m '
type_cmd() {
  printf '%s' "$P"
  local s="$1" i
  for ((i = 0; i < ${#s}; i++)); do printf '%s' "${s:i:1}"; sleep 0.02; done
  sleep 0.25
  printf '\n'
  eval "$s"
  sleep "${2:-2.2}"
}
clear
sleep 0.8
type_cmd 'kaf topics' 1.6
type_cmd 'kaf topic describe orders' 2.6
clear
type_cmd 'kaf consume orders -p 0 -n 1' 1.8
type_cmd 'kaf consume payments -p 0 -n 1' 2.2
clear
type_cmd "kaf consume orders -o jsonl | jq -c 'select(.value.total > 420)' | kaf produce big-orders --input jsonl" 1.2
type_cmd 'kaf consume big-orders -o jsonl | jq -c "[.key, .value.total]"' 2
type_cmd 'kaf groups --lag' 2
clear
printf '%s' "$P"; for c in 'k' 'a' 'f' ' ' 'u' 'i'; do printf '%s' "$c"; sleep 0.06; done; sleep 0.4; printf '\n'
"$(dirname "$0")/keys.sh" 1.5 &
exec kaf ui
