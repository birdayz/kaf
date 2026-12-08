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

install:
    cargo install --path crates/kaf-cli --locked
