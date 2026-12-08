# Kaf
Kafka CLI inspired by kubectl & docker

[![CI](https://github.com/birdayz/kaf/actions/workflows/ci.yml/badge.svg)](https://github.com/birdayz/kaf/actions/workflows/ci.yml)
![AUR version](https://img.shields.io/aur/version/kaf-bin)

![asciicinema](asciicinema.gif)

> **kaf 2 is being rewritten in Rust on this branch.** CLI, terminal UI, desktop app
> and MCP server, with first-class Schema Registry, Confluent Cloud, Redpanda Cloud,
> MSK and Kubernetes support. The design lives in [docs/](docs/README.md); the last Go
> release is [v0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14).

## Status

Working today: config (reads existing `~/.kaf/config` files), `nodes`, `topics`,
`topic partition-for`, `completion`. Everything else is specified in the RFCs and
being built.

## Build from source

```sh
cargo install --path crates/kaf-cli --locked
```

## Usage

```sh
kaf topics                                   # localhost:9092 with no config at all
kaf config add-cluster local -b localhost:9092
kaf config use-cluster local
kaf nodes
kaf topics -o json                           # also: yaml, jsonl, tsv, name, wide
kaf topics -o name | grep '^tmp-'
kaf topic partition-for orders customer-42   # which partition each client's partitioner picks
```

## Development

```sh
just up       # local Kafka on :9092 (docker compose)
just check    # fmt, clippy, tests
```

## Configuration
See the [examples](examples) folder; all kaf 0.2 configs keep working.

## Sponsors
### [Redpanda](https://github.com/redpanda-data/redpanda)
- The streaming data platform for developers
- Single binary w/no dependencies
- Fully Kafka API compatible
- 10x lower P99 latencies, 6x faster transactions
- Zero data loss by default
### [Zerodha](https://zerodha.tech)
