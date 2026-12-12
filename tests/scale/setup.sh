#!/usr/bin/env bash
# Scale fixture for RFC 0010 "Huge datasets beyond records".
#
#   tests/scale/setup.sh setup    [kafka|redpanda|BROKERS]
#   tests/scale/setup.sh members  [kafka|redpanda|BROKERS]   # live group members, foreground
#   tests/scale/setup.sh schemas  [REGISTRY_URL]              # SCALE_SUBJECTS subjects (default 5000)
#   tests/scale/setup.sh teardown [kafka|redpanda|BROKERS] [REGISTRY_URL]
#
# Everything is named scale-*. Sizes: SCALE_TOPICS (10000), SCALE_GROUPS (5000),
# SCALE_MILLION (1000000), SCALE_P1000, SCALE_P2000, SCALE_MEMBERS, SCALE_SUBJECTS.
# Total broker disk is a few GB at most; `teardown` removes it all.
set -euo pipefail
cd "$(dirname "$0")/../.."
cmd=${1:?usage: setup.sh setup|members|schemas|teardown [target]}
target=${2:-kafka}
case "$target" in
  kafka) brokers=localhost:9092 ;;
  redpanda) brokers=localhost:19092 ;;
  *) brokers=$target ;;
esac
run() { nice -n 19 ionice -c3 "$@"; }
fixture() {
  run cargo build --locked -q -p kaf-client --example scale_fixture
  run target/debug/examples/scale_fixture "$@"
}
registry=${KAF_TEST_SCHEMA_REGISTRY:-http://localhost:18081}
subjects() {
  local url=$1 n=${SCALE_SUBJECTS:-5000}
  seq 0 $((n - 1)) | xargs -P 8 -I{} sh -c '
    curl -s -o /dev/null -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      --data "{\"schema\":\"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"R{}\\\",\\\"fields\\\":[{\\\"name\\\":\\\"a\\\",\\\"type\\\":\\\"string\\\"}]}\"}" \
      "$0/subjects/scale-topic-$(printf %05d {})-value/versions"' "$url"
}
case "$cmd" in
  setup) fixture setup "$brokers" ;;
  members) fixture hold "$brokers" ;;
  schemas) subjects "${2:-$registry}" ;;
  teardown)
    fixture teardown "$brokers"
    url=${3:-$registry}
    for s in $(curl -s "$url/subjects" | tr -d '[]"' | tr ',' '\n' | grep '^scale-' || true); do
      curl -s -o /dev/null -X DELETE "$url/subjects/$s"
      curl -s -o /dev/null -X DELETE "$url/subjects/$s?permanent=true"
    done ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
