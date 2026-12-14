#!/usr/bin/env bash
# Runs kaf's Kubernetes live tests against the k3d cluster of crates/kaf-k8s/tests/k3d/setup.sh,
# which must exist (the `k8s` job in ci.yml creates it). Unlike a plain `cargo test`, this fails when
# a test skipped itself (the suites skip without KAF_TEST_K8S_* and would pass green) or the exact
# counts below do not match.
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

# Require uncolored libtest summaries, even when CI sets CARGO_TERM_COLOR=always.
run() {
  local want=$1
  shift
  cargo test --locked "$@" -- --color never --nocapture --test-threads=1 2>&1 | tee "$log"
  grep -q "^test result: ok. $want passed; 0 failed; 0 ignored" "$log" ||
    { echo "::error::expected exactly $want passing tests from: cargo test $*" >&2; exit 1; }
  if grep -q 'skipped:' "$log"; then
    echo "::error::a Kubernetes live test skipped itself (see 'skipped:' above)" >&2
    exit 1
  fi
}

run 3 -p kaf-k8s --test live
run 2 -p kaf-core --test k8s_tunnel
run 1 -p kaf-core --test k8s_provider
run 1 -p kaf --test k8s_clusters
run 1 -p kaf-tui --test k8s_manage
run 1 -p kaf-app-gpui --bin kaf-app-gpui it::k8s::
