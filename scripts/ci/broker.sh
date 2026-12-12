#!/usr/bin/env bash
# One broker of docs/broker-compat.md in Docker, for the broker-compat matrix
# (.github/workflows/compat.yml) and for reproducing a row locally.
#
#   scripts/ci/broker.sh names             # the supported rows
#   scripts/ci/broker.sh start kafka-3.4   # starts it, waits until it answers
#   scripts/ci/broker.sh env kafka-3.4     # KAF_TEST_* variables for the test suites
#   scripts/ci/broker.sh mode kafka-3.4    # "full" (test suites) or "smoke" (CLI smoke test only)
#   scripts/ci/broker.sh stop kafka-3.4
#
# PORT (default 9194) is the Kafka port on localhost; KAF (a built kaf binary, default
# target/debug/kaf) is used to wait for readiness when it exists.
set -euo pipefail

port=${PORT:-9194}
kaf=${KAF:-target/debug/kaf}
prefix="kaf-ci"
registry_port=${REGISTRY_PORT:-18181}

# name -> kind:version. kind: zk = Confluent Platform images (cp 5.1=2.1, 5.3=2.3, 5.4=2.4,
# 6.2=2.8, 7.0=3.0, 7.4=3.4, 7.6=3.6), kraft = apache/kafka, redpanda.
declare -A spec=(
  [kafka-2.1]=zk:5.1.0 [kafka-2.3]=zk:5.3.0 [kafka-2.4]=zk:5.4.0 [kafka-2.8]=zk:6.2.0
  [kafka-3.0]=zk:7.0.0 [kafka-3.4]=zk:7.4.0 [kafka-3.6]=zk:7.6.0
  [kafka-3.7]=kraft:3.7.0 [kafka-4.1]=kraft:4.1.1
  [redpanda-23.1]=redpanda:v23.1.21 [redpanda-23.3]=redpanda:v23.3.18 [redpanda-latest]=redpanda:latest
)

usage() { sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
name=${2:-}
[ -n "$name" ] || [ "${1:-}" = names ] || usage
if [ "${1:-}" != names ] && [ -z "${spec[$name]:-}" ]; then
  echo "unknown broker '$name'; known: $(printf '%s ' "${!spec[@]}" | tr ' ' '\n' | sort | tr '\n' ' ')" >&2
  exit 2
fi
kind=
version=
if [ "${1:-}" != names ]; then
  kind=${spec[$name]%%:*}
  version=${spec[$name]#*:}
fi

start_zk() {
  docker network inspect "$prefix-net" > /dev/null 2>&1 || docker network create "$prefix-net" > /dev/null
  docker run -d --name "$prefix-zk" --network "$prefix-net" \
    -e ZOOKEEPER_CLIENT_PORT=2181 "confluentinc/cp-zookeeper:$version" > /dev/null
  docker run -d --name "$prefix-broker" --network "$prefix-net" -p "$port:$port" \
    -e KAFKA_BROKER_ID=1 -e "KAFKA_ZOOKEEPER_CONNECT=$prefix-zk:2181" \
    -e "KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:$port" -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$port" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    "confluentinc/cp-kafka:$version" > /dev/null
}

start_kraft() {
  # As in compose.yaml, on $port.
  docker run -d --name "$prefix-broker" -p "$port:$port" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=PLAINTEXT://:$port,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$port" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    "apache/kafka:$version" > /dev/null
}

start_redpanda() {
  docker run -d --name "$prefix-broker" -p "$port:$port" -p "$registry_port:$registry_port" \
    "redpandadata/redpanda:$version" redpanda start --mode dev-container --smp 1 --memory 1G \
    --overprovisioned --check=false \
    --kafka-addr "PLAINTEXT://0.0.0.0:$port" --advertise-kafka-addr "PLAINTEXT://localhost:$port" \
    --schema-registry-addr "0.0.0.0:$registry_port" > /dev/null
}

# Test-suite switches for what a broker cannot do (docs/broker-compat.md, notes 5 and 10/11).
test_env() {
  echo "KAF_TEST_BROKER_ROW=$name"
  echo "KAF_TEST_BROKERS=localhost:$port"
  case "$name" in
    kafka-2.* ) echo "KAF_TEST_NO_TOPIC_IDS=1" ;;
    redpanda-23.*) echo "KAF_TEST_NO_TOPIC_IDS=1" ;;
  esac
  if [ "$kind" = redpanda ]; then
    echo "KAF_TEST_REDPANDA_BROKERS=localhost:$port"
    echo "KAF_TEST_SCHEMA_REGISTRY=http://localhost:$registry_port"
    echo "KAF_TEST_REGISTRY_URL=http://localhost:$registry_port"
  fi
}

case "${1:-}" in
  names) printf '%s\n' "${!spec[@]}" | sort ;;
  mode)
    # Kafka 2.1 and 2.3 run the CLI smoke test only: the suites need 2.4+ (compat doc).
    case "$name" in kafka-2.1 | kafka-2.3) echo smoke ;; *) echo full ;; esac
    ;;
  env) test_env ;;
  stop)
    docker rm -f "$prefix-broker" "$prefix-zk" > /dev/null 2>&1 || true
    docker network rm "$prefix-net" > /dev/null 2>&1 || true
    ;;
  start)
    "$0" stop "$name"
    "start_$kind"
    echo "waiting for $name on localhost:$port ..." >&2
    for i in $(seq 120); do
      if (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; then
        if [ ! -x "$kaf" ] || "$kaf" -b "localhost:$port" nodes > /dev/null 2>&1; then
          echo "$name is up after about $((i * 2))s" >&2
          exit 0
        fi
      fi
      sleep 2
    done
    docker logs --tail 50 "$prefix-broker" >&2 || true
    echo "$name did not come up" >&2
    exit 1
    ;;
  *) usage ;;
esac
