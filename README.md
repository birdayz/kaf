<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="kaf" src="assets/brand/wordmark-on-light.svg" height="96">
  </picture>
</p>

<p align="center">Kafka CLI, TUI and desktop app, inspired by kubectl &amp; docker</p>

[![CI](https://github.com/birdayz/kaf/actions/workflows/ci.yml/badge.svg)](https://github.com/birdayz/kaf/actions/workflows/ci.yml)
![AUR version](https://img.shields.io/aur/version/kaf-bin)

![asciicinema](asciicinema.gif)

kaf is one small, static binary that talks to Kafka the way `kubectl` talks to Kubernetes:
short verbs, sensible defaults, output that works in pipes. kaf 2 is a from-scratch rewrite
in Rust with four front ends on one core:

| | |
|---|---|
| **CLI** | `kaf topics`, `kaf consume`, `kaf produce`, `kaf group ...`: scriptable, `-o json` everywhere |
| **TUI** | `kaf ui`: a k9s-style explorer for topics, groups, records and schemas |
| **MCP server** | `kaf mcp`: lets AI agents (Claude, Cursor, VS Code, ...) inspect and, if you allow it, operate your clusters |
| **Cloud and Kubernetes onboarding** | Confluent Cloud, Redpanda Cloud, Amazon MSK, Azure Event Hubs and in-cluster Strimzi / Redpanda / Confluent for Kubernetes, with Schema Registry |

Coming from kaf 0.2? Your config and your muscle memory keep working; read
[what changed and why](docs/migrating-from-0.2.md).

## Install

| | |
|---|---|
| Homebrew (macOS, Linux) | `brew install birdayz/tap/kaf` |
| Shell script (macOS, Linux) | `curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh \| sh` |
| PowerShell (Windows) | `irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 \| iex` |
| Arch Linux (AUR) | `yay -S kaf-bin` |
| kubectl plugin ([Krew](docs/krew.md)) | `kubectl krew install kaf`, then `kubectl kaf topics` |
| Container | `docker run --rm -it --network host ghcr.io/birdayz/kaf topics` |
| Prebuilt, via cargo | `cargo binstall kaf --git https://github.com/birdayz/kaf` |
| From source | `cargo install --git https://github.com/birdayz/kaf --tag v2.0.0 --locked kaf` |

Or download an archive from the [releases page](https://github.com/birdayz/kaf/releases):
static Linux binaries (x86_64, aarch64), a universal macOS binary and a Windows build,
each with man pages and shell completions. Every release has a `SHA256SUMS` file; the
install scripts verify it.

The container image has no shell and runs as a non-root user. Mount your config to use it
with clusters you added: `-v ~/.kaf:/home/nonroot/.kaf`.

### Shell completion

```sh
source <(kaf completion bash)                  # ~/.bashrc
source <(kaf completion zsh)                   # ~/.zshrc
kaf completion fish | source                   # ~/.config/fish/config.fish
kaf completion powershell | Out-String | Invoke-Expression   # $PROFILE
kaf completion elvish                          # eval (kaf completion elvish | slurp)
```

Besides commands and flags, TAB completes the names of your clusters (from the config),
topics and consumer groups (asked of the cluster with a 1.5 s limit, cached for 30 s; when
the cluster is unreachable you simply get no suggestions). Package installs (Homebrew, AUR)
set completion up for you.

## Quickstart

### Zero config

With a broker on `localhost:9092` there is nothing to configure:

```sh
kaf topics
kaf topic create orders -p 3
echo '{"id":1,"total":12.5}' | kaf produce orders -k customer-42
kaf consume orders
kaf groups --lag
```

`consume` prints record metadata to stderr and the value to stdout, so
`kaf consume orders | jq .total` just works. Piped output is exact and line-oriented
(one record or row per line, no color); on a terminal it is a rich table or a highlighted record.

```sh
kaf topics -o json                             # also: yaml, jsonl, tsv, name, wide
kaf topics -o name | grep '^tmp-' | xargs -n1 kaf topic delete -y
kaf consume orders -o jsonl | jq -c 'select(.value.total > 100)' | kaf produce big-orders --input jsonl
kaf topic partition-for orders customer-42     # which partition each client's partitioner picks
```

### Add a cluster

```sh
kaf config add                                  # interactive wizard, then a connectivity check
kaf config add-cluster local -b localhost:9092  # kaf 0.2 style, still works
kaf config use-cluster local                    # or: kaf config select-cluster
kaf -c prod topics                              # one-off cluster
KAF_BROKERS=b1:9092,b2:9092 kaf topics          # no config at all
kaf doctor                                      # DNS, TCP, TLS, SASL, metadata, listeners: what is wrong?
```

The config lives in `~/.kaf/config` (`KAF_CONFIG` or `--config` to move it), is written
with mode `0600`, and every kaf 0.2 config works unchanged. Passwords can be inline,
`env:NAME`, `cmd:op read ...` or in the OS keychain (`keyring:`); the wizard uses the
keychain by default. See [examples/](examples) for every auth flavor.

### Cloud providers

```sh
# Confluent Cloud (paste the client.properties from the console with --from, or give the key)
kaf config add confluent prod --bootstrap pkc-abc12.eu-central-1.aws.confluent.cloud:9092 \
    --api-key KEY --api-secret env:CC_SECRET --sr-url https://psrc-xyz.aws.confluent.cloud \
    --sr-api-key SRKEY --sr-api-secret env:CC_SR_SECRET
kaf config import ccloud                        # from the ccloud CLI

# Redpanda Cloud
kaf config add redpanda rp --bootstrap seed-abc.byoc.prd.cloud.redpanda.com:9092 \
    --user app --password env:RP_PASSWORD
kaf config import rpk                           # all profiles of rpk.yaml

# Amazon MSK (IAM through the AWS credential chain; or --auth scram|tls)
kaf config add msk orders --bootstrap b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098 --profile data-prod

# Azure Event Hubs, and anything else that speaks Kafka
kaf config add eventhubs eh --connection-string 'Endpoint=sb://...'
kaf config add generic corp --bootstrap k1:9093 --security-protocol SASL_SSL \
    --sasl-mechanism SCRAM-SHA-512 --username app --password env:KAFKA_PASSWORD
kaf config import properties client.properties  # Java / librdkafka client.properties
```

### Kubernetes

kaf finds Strimzi, Redpanda Operator and Confluent for Kubernetes clusters in your kubeconfig
and connects through the Kubernetes API: no `kubectl port-forward`, nothing installed in the
cluster, in-cluster broker addresses just work.

```sh
kaf k8s ls -A                                   # what is there?
kaf config add k8s kafka/my-cluster             # saves k8s/kafka/my-cluster (credentials stay in the cluster's Secrets)
kaf -c k8s/kafka/my-cluster topics
kubectl kaf topics                              # as a kubectl plugin: current context and namespace
kaf --via ssh://bastion topics                  # SSH bastion; also socks5://host:port
```

### Terminal UI

`kaf ui` opens the cluster in a full-screen explorer: topics, partitions, a live message
browser with JSON folding and search, consumer groups with lag, brokers, Schema Registry,
and confirmed mutations. `kaf ui --demo` shows everything with sample data, no cluster needed.

### MCP server for AI agents

```sh
kaf mcp install claude-code                     # also: claude-desktop, cursor, vscode (--print shows the snippet)
kaf mcp install cursor --clusters dev,staging --allow-write
kaf mcp tools --all-clusters                    # what would an agent see?
```

Read-only by default. `--allow-write` adds produce, create topic, alter config and offset
resets; `--allow-admin` adds deletions. Tools above the allowed tier are not even listed,
mutations dry-run first, and `--audit-log FILE` records every change. Clusters marked
`read-only: true` in the config stay read-only for agents.

### Schema Registry

```sh
kaf schemas                                     # subjects (Confluent and Redpanda)
kaf schema describe orders-value@latest
kaf schema register orders-value -f order.avsc  # checks compatibility first with --dry-run
kaf consume orders                              # Avro, Protobuf and JSON Schema are decoded automatically
```

## The kaf vibe

- **Zero config to start**: `kaf topics` works on a fresh machine with a local broker.
- **kubectl-like verbs and nouns**: `kaf topics`, `kaf topic describe X`, `kaf group describe X`, `kaf config use-cluster X`.
- **Great pipes**: stdout is data, stderr is diagnostics; `consume` and `produce` round-trip (`-o jsonl`, `--input jsonl`).
- **Safe by default**: destructive commands preview and confirm on a terminal (`-y` to skip, never prompts without a TTY),
  `--dry-run` where it makes sense, secrets are never printed.
- **Helpful failures**: errors say what failed and what to try; `kaf doctor` walks the connection step by step.
- **Fast and small**: one static binary, no JVM, no C toolchain, starts in milliseconds.

Every command has examples: `kaf --help`, `kaf consume --help`. The manual pages
(`man kaf`, `man kaf-topic`, ...) ship with the packages.

## Documentation

- [Migrating from kaf 0.2](docs/migrating-from-0.2.md)
- [Changelog](CHANGELOG.md)
- [Design: RFCs](docs/README.md) and the [kaf 0.2 audit](docs/kaf-0.2-audit.md)
- [kubectl plugin and Krew](docs/krew.md), [releasing](docs/releasing.md)
- [Configuration examples](examples)

## Development

```sh
just up       # local Kafka on :9092 (docker compose)
just check    # fmt, clippy, tests
```

The last Go release is [v0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14).

## Sponsors
### [Redpanda](https://github.com/redpanda-data/redpanda)
- The streaming data platform for developers
- Single binary w/no dependencies
- Fully Kafka API compatible
- 10x lower P99 latencies, 6x faster transactions
- Zero data loss by default
### [Zerodha](https://zerodha.tech)
