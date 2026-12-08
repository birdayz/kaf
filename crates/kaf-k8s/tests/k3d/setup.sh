#!/usr/bin/env bash
# Creates the k3d cluster for kaf's Kubernetes tunnel tests (RFC 0007): a
# 3-broker KRaft StatefulSet whose brokers advertise pod DNS names, so they are
# only reachable from the host through kaf's tunnel.
#
#   crates/kaf-k8s/tests/k3d/setup.sh           # create
#   crates/kaf-k8s/tests/k3d/setup.sh delete    # delete
#
# Then:
#   export KUBECONFIG=$PWD/target/kaf-test.kubeconfig
#   KAF_TEST_K8S_CONTEXT=k3d-kaf-test KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf-k8s --test live
#   KAF_TEST_K8S_VIA=k8s://k3d-kaf-test/k8s-kafka KAF_TEST_K8S_BOOTSTRAP=kafka-bootstrap.k8s-kafka.svc:19092 \
#       cargo test -p kaf-core --test k8s_tunnel
#   kaf --via k8s://k3d-kaf-test/k8s-kafka -b kafka-bootstrap.k8s-kafka.svc:19092 topics
set -euo pipefail
cd "$(dirname "$0")"
kubeconfig="$(git rev-parse --show-toplevel)/target/kaf-test.kubeconfig"
image=apache/kafka:4.1.1

if [[ ${1:-} == delete ]]; then
  k3d cluster delete kaf-test
  rm -f "$kubeconfig"
  exit
fi

# Don't touch ~/.kube/config. The relaxed eviction/GC thresholds keep the node
# schedulable on nearly full developer disks.
k3d cluster create kaf-test --no-lb --wait \
  --k3s-arg '--disable=traefik@server:0' \
  --k3s-arg '--disable=metrics-server@server:0' \
  --k3s-arg '--kubelet-arg=eviction-hard=imagefs.available<200Mi,nodefs.available<200Mi@server:0' \
  --k3s-arg '--kubelet-arg=image-gc-high-threshold=100@server:0' \
  --k3s-arg '--kubelet-arg=image-gc-low-threshold=99@server:0' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false
mkdir -p "$(dirname "$kubeconfig")"
k3d kubeconfig get kaf-test >"$kubeconfig"
chmod 600 "$kubeconfig"

# `k3d image import` fails on multi-platform images from Docker's containerd
# store; import a single-platform export directly.
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
docker save --platform linux/amd64 "$image" |
  docker exec -i k3d-kaf-test-server-0 ctr -n k8s.io image import -

KUBECONFIG="$kubeconfig" kubectl apply -f kafka.yaml
KUBECONFIG="$kubeconfig" kubectl -n k8s-kafka rollout status statefulset/kafka --timeout=180s
