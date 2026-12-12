default: check

# fmt, clippy and tests
check:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace

# Every integration suite against the compose services, as CI does (docs/ci.md)
test-all:
    docker compose --profile redpanda --profile sasl up -d --wait --wait-timeout 300
    KAF_TEST_BROKERS=localhost:9092 KAF_TEST_SASL_BROKERS=localhost:9094 \
    KAF_TEST_REDPANDA_BROKERS=localhost:19092 KAF_TEST_SCHEMA_REGISTRY=http://localhost:18081 \
    KAF_TEST_REGISTRY_URL=http://localhost:18081 cargo test --workspace --no-fail-fast
    KAF_TEST_BROKERS=localhost:9092 KAF_TEST_SCHEMA_REGISTRY=http://localhost:18081 CI=1 KAF=target/debug/kaf \
    python3 scripts/check-readme.py

# Licenses, advisories, bans (deny.toml; needs cargo-deny)
deny:
    cargo deny check

# The installers against a fake release on localhost
test-install:
    scripts/ci/test-install.sh
    scripts/ci/test-install-ps1.sh

# One row of docs/broker-compat.md: start it, run the CLI smoke test, stop it (e.g. just compat kafka-3.4)
compat NAME:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build -p kaf
    trap 'scripts/ci/broker.sh stop {{NAME}}' EXIT
    scripts/ci/broker.sh start {{NAME}}
    eval "$(scripts/ci/broker.sh env {{NAME}} | sed 's/^/export /')"
    KAF=target/debug/kaf scripts/ci/smoke.sh

# Start a local Kafka (localhost:9092)
up:
    docker compose up -d kafka

# Start Redpanda with Schema Registry (localhost:19092, :18081)
up-redpanda:
    docker compose --profile redpanda up -d

# Start Kafka with SASL (PLAIN, SCRAM) on localhost:9094, user kaf / kaf-secret
up-sasl:
    docker compose --profile sasl up -d --wait

down:
    docker compose --profile redpanda --profile sasl down

# Man pages and completions of the debug build into target/assets
assets:
    cargo build -p kaf
    cargo run -p xtask -- assets --kaf target/debug/kaf --out target/assets

# Build the container image from source
docker:
    docker build -t kaf:dev .

# End-to-end benchmarks against a local broker (see docs/performance.md)
bench what="startup" *args:
    nice -n 19 ionice -c3 scripts/bench.py {{what}} {{args}}

# Micro benchmarks of the record hot paths
bench-micro:
    cargo bench -p kaf-core

install:
    cargo install --path crates/kaf-cli --locked
