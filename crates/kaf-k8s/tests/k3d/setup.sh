#!/usr/bin/env bash
# Creates the k3d cluster for kaf's Kubernetes tests (RFC 0007):
#  - a 3-broker KRaft StatefulSet whose brokers advertise pod DNS names, so
#    they are only reachable from the host through kaf's tunnel, with a
#    plaintext listener (9092) and a mutual-TLS listener (9095, certificates
#    generated here and stored in Secrets);
#  - a stand-in Schema Registry (jwebserver) behind the `schema-registry` Service;
#  - Strimzi-shaped Kafka/KafkaUser resources (strimzi-fake.yaml).
#
#   crates/kaf-k8s/tests/k3d/setup.sh           # create
#   crates/kaf-k8s/tests/k3d/setup.sh delete    # delete
#
# Then (CI: scripts/ci/k8s.sh does all of this and fails if a test was skipped):
#   export KUBECONFIG=$PWD/target/kaf-test.kubeconfig
#   KAF_TEST_K8S_CONTEXT=k3d-kaf-test KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf-k8s --test live
#   KAF_TEST_K8S_VIA=k8s://k3d-kaf-test/k8s-kafka KAF_TEST_K8S_BOOTSTRAP=kafka-bootstrap.k8s-kafka.svc:19092 \
#       cargo test -p kaf-core --test k8s_tunnel
#   kaf --via k8s://k3d-kaf-test/k8s-kafka -b kafka-bootstrap.k8s-kafka.svc:19092 topics
#   kaf config add k8s my-cluster --listener tls       # mutual TLS from k8s-secret: references
set -euo pipefail
cd "$(dirname "$0")"
kubeconfig="$(git rev-parse --show-toplevel)/target/kaf-test.kubeconfig"
image=apache/kafka:4.1.1
# CI pins the node image (rancher/k3s) so the cluster does not move with k3d's default.
k3s_image=${KAF_TEST_K3S_IMAGE:-}

if [[ ${1:-} == delete ]]; then
  k3d cluster delete kaf-test
  rm -f "$kubeconfig"
  exit
fi

# Don't touch ~/.kube/config. The relaxed eviction/GC thresholds keep the node
# schedulable on nearly full developer disks.
k3d cluster create kaf-test --no-lb --wait \
  ${k3s_image:+--image "$k3s_image"} \
  --k3s-arg '--disable=traefik@server:0' \
  --k3s-arg '--disable=metrics-server@server:0' \
  --k3s-arg '--kubelet-arg=eviction-hard=imagefs.available<200Mi,nodefs.available<200Mi@server:0' \
  --k3s-arg '--kubelet-arg=image-gc-high-threshold=100@server:0' \
  --k3s-arg '--kubelet-arg=image-gc-low-threshold=99@server:0' \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false
mkdir -p "$(dirname "$kubeconfig")"
k3d kubeconfig get kaf-test >"$kubeconfig"
chmod 600 "$kubeconfig"
export KUBECONFIG="$kubeconfig"

# `k3d image import` fails on multi-platform images from Docker's containerd
# store; import a single-platform export directly.
docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
docker save --platform linux/amd64 "$image" |
  docker exec -i k3d-kaf-test-server-0 ctr -n k8s.io image import -

# Certificates: a CA, a broker certificate for the pod DNS names and a client
# certificate (private keys in PKCS#8, as Kafka's and kaf's PEM loaders want).
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
(
  cd "$tmp"
  openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 30 -subj '/CN=kaf-test-ca' 2>/dev/null
  san='DNS:*.kafka.k8s-kafka.svc.cluster.local,DNS:*.kafka.k8s-kafka.svc,DNS:kafka-bootstrap.k8s-kafka.svc,DNS:kafka-bootstrap.k8s-kafka.svc.cluster.local'
  openssl req -newkey rsa:2048 -nodes -keyout broker.key -out broker.csr -subj '/CN=kafka' 2>/dev/null
  openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 -out broker.crt \
    -extfile <(printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth' "$san") 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -keyout user.key -out user.csr -subj '/CN=kaf-client' 2>/dev/null
  openssl x509 -req -in user.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 -out user.crt \
    -extfile <(printf 'extendedKeyUsage=clientAuth') 2>/dev/null
  cat broker.key broker.crt >keystore.pem
)
kubectl create namespace k8s-kafka
kubectl -n k8s-kafka create secret generic kafka-server-tls \
  --from-file=keystore.pem="$tmp/keystore.pem" --from-file=ca.pem="$tmp/ca.crt"
# The Secrets Strimzi would create, which kaf's discovery references.
kubectl -n k8s-kafka create secret generic my-cluster-cluster-ca-cert --from-file=ca.crt="$tmp/ca.crt"
kubectl -n k8s-kafka create secret generic kaf-client \
  --from-file=ca.crt="$tmp/ca.crt" --from-file=user.crt="$tmp/user.crt" --from-file=user.key="$tmp/user.key"

kubectl apply -f kafka.yaml
# The first apply creates the CRDs (the resources fail until they are established).
kubectl apply -f strimzi-fake.yaml || true
kubectl wait --for=condition=established crd/kafkas.kafka.strimzi.io crd/kafkausers.kafka.strimzi.io --timeout=60s
kubectl apply -f strimzi-fake.yaml
kubectl -n k8s-kafka rollout status statefulset/kafka --timeout=180s
kubectl -n k8s-kafka rollout status deployment/schema-registry --timeout=120s
