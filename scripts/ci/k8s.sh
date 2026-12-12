#!/usr/bin/env bash
# Runs kaf's Kubernetes live tests against the k3d cluster of crates/kaf-k8s/tests/k3d/setup.sh,
# which must exist (the `k8s` job in ci.yml creates it). Unlike a plain `cargo test`, this fails when
# a test skipped itself (the suites skip without KAF_TEST_K8S_* and would pass green) or when fewer
# tests ran than expected.
#
#   crates/kaf-k8s/tests/k3d/setup.sh && scripts/ci/k8s.sh
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

export KUBECONFIG="$PWD/target/kaf-test.kubeconfig"
[ -f "$KUBECONFIG" ] || { echo "no $KUBECONFIG: run crates/kaf-k8s/tests/k3d/setup.sh first" >&2; exit 1; }
export KAF_TEST_K8S_CONTEXT=k3d-kaf-test
export KAF_TEST_K8S_NAMESPACE=k8s-kafka
export KAF_TEST_K8S_VIA=k8s://k3d-kaf-test/k8s-kafka
export KAF_TEST_K8S_BOOTSTRAP=kafka-bootstrap.k8s-kafka.svc:19092

log=$(mktemp)
trap 'rm -f "$log"' EXIT

# Test names and counts are fixed on purpose: a renamed or removed live test must update this list.
run() {
  local want=$1
  shift
  cargo test --locked "$@" -- --nocapture --test-threads=1 2>&1 | tee "$log"
  grep -q "^test result: ok. $want passed; 0 failed; 0 ignored" "$log" ||
    { echo "::error::expected exactly $want passing tests from: cargo test $*" >&2; exit 1; }
  if grep -q 'skipped:' "$log"; then
    echo "::error::a Kubernetes live test skipped itself (see 'skipped:' above)" >&2
    exit 1
  fi
}

run 3 -p kaf-k8s --test live
run 2 -p kaf-core --test k8s_tunnel
