#!/usr/bin/env bash
# A short walk through the CLI against one broker: what the broker-compat matrix runs for
# brokers where the test suites do not apply (Kafka 2.1, 2.3) and after the suites on others.
#
#   KAF=target/debug/kaf KAF_TEST_BROKERS=localhost:9194 scripts/ci/smoke.sh
#
# SMOKE_SKIP: comma separated steps to skip: configs, truncate, groups.
set -euo pipefail

kaf_bin=${KAF:-target/debug/kaf}
brokers=${KAF_TEST_BROKERS:-localhost:9092}
skip=",${SMOKE_SKIP:-},"
topic="ci-smoke-$(date +%s)-$$"
group="$topic-g"

kaf() { "$kaf_bin" -b "$brokers" "$@"; }
step() { echo "--- $*" >&2; }
skipped() { case "$skip" in *",$1,"*) echo "--- skipped: $1" >&2; return 0 ;; *) return 1 ;; esac; }
cleanup() { kaf -y topic delete "$topic" > /dev/null 2>&1 || true; kaf -y group delete "$group" > /dev/null 2>&1 || true; }
trap cleanup EXIT

step "nodes, doctor"
kaf nodes
kaf doctor --no-probes --no-registry > /dev/null

step "topic create and list"
kaf topic create "$topic" -p 2
grep -qx "$topic" <<< "$(kaf topics "$topic" -o name)"
grep -q "\"name\": *\"$topic\"" <<< "$(kaf topic describe "$topic" -o json)"

step "produce (keyed, tombstone) and consume"
printf 'one\ntwo\nthree\n' | kaf produce "$topic" -k k1
kaf produce "$topic" -k k1 --tombstone
[ "$(kaf consume "$topic" | grep -c .)" -ge 3 ]
kaf query "$topic" -k k1 > /dev/null
grep -q '"topic"' <<< "$(kaf consume "$topic" --offset oldest -l 1 -o jsonl)"

if ! skipped configs; then
  step "topic configs"
  kaf topic add-config "$topic" retention.ms 3600000
  grep -q retention.ms <<< "$(kaf topic describe "$topic" --all-configs)"
  kaf topic rm-config "$topic" retention.ms
fi

if ! skipped groups; then
  step "consumer groups"
  kaf consume "$topic" -g "$group" --commit -y > /dev/null
  grep -qx "$group" <<< "$(kaf groups -o name)"
  kaf group describe "$group" > /dev/null
  kaf group commit "$group" -t "$topic" --offset oldest --all-partitions -y
  kaf topic lag "$topic" > /dev/null
  kaf -y group delete "$group"
fi

if ! skipped truncate; then
  step "truncate"
  kaf topic truncate "$topic" -y
fi

step "delete"
kaf -y topic delete "$topic"
echo "smoke test passed against $brokers"
