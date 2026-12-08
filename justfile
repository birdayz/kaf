default: check

# fmt, clippy and tests
check:
    cargo fmt --all --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace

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
