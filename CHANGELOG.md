# Changelog

All notable changes to kaf. The format follows [Keep a Changelog](https://keepachangelog.com/),
versions follow [Semantic Versioning](https://semver.org/). The release workflow publishes the
section of the tagged version as the release notes (`cargo run -p xtask -- changelog --version X.Y.Z`).

## [Unreleased]

### Added

- **Manifests and ACLs** (issue #6, RFC 0011): `kaf apply -f FILE` and `kaf delete -f FILE`
  reconcile topics, ACL bindings and consumer groups declared in YAML/JSON (multi-document,
  `-` for stdin, `--dry-run`); `-o yaml` output of `topics`, `topic describe`, `groups`,
  `group describe` and the new `acls` feeds straight back into `apply`. New `kaf acls` and
  `kaf acl create|delete` manage ACL bindings.

### Changed

- README rewritten; its examples are run against a broker by `scripts/check-readme.py`. The kaf 0.2
  recording (`asciicinema.gif`) is replaced by a recording of kaf 2 (`docs/img/kaf-demo.gif`).

## [2.0.0] - UNRELEASED

kaf 2 is a from-scratch rewrite in Rust (the Go code is gone; the last Go release is
[v0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14)). Your `~/.kaf/config` and your
commands keep working. **Read [Migrating from kaf 0.2](docs/migrating-from-0.2.md)**: a few
behaviors changed on purpose because they were wrong. The reasons are in the
[kaf 0.2 audit](docs/kaf-0.2-audit.md).

### Added

- **Terminal UI**: `kaf ui`. Topics, partitions, live record browser with JSON folding,
  search and export, consumer groups with lag, brokers, Schema Registry, confirmed mutations,
  themes and icon sets. `kaf ui --demo` needs no cluster.
- **MCP server**: `kaf mcp` for Claude, Cursor, VS Code and other agents; read-only by
  default, write and admin tiers, dry-runs, audit log, `kaf mcp install <client>`.
- **Cloud onboarding**: `kaf config add` (wizard) and `add confluent|redpanda|msk|eventhubs|generic|k8s`;
  `config import ccloud|rpk|properties`; `config edit|view`; secrets in the OS keychain
  (`keyring:`), `env:` and `cmd:` references. Amazon MSK with IAM (native `AWS_MSK_IAM`, AWS
  credential chain), SCRAM and mutual TLS.
- **Kubernetes**: discovery of Strimzi, Redpanda Operator, Confluent for Kubernetes and plain
  Services (`kaf k8s ls`); built-in tunnel through the Kubernetes API, no port-forward; the
  `kubectl kaf` plugin ([Krew](docs/krew.md)). Also `--via ssh://...` and `--via socks5://...`.
- **Schema Registry** (Confluent and Redpanda): `kaf schemas`, `kaf schema ls|describe|versions|get|register|check|diff|compat|mode|delete|contexts|for-topic|export|import`;
  Avro, Protobuf and JSON Schema decoding and encoding with prefix, GUID and header-based IDs and
  contexts.
- `kaf doctor`: step-by-step connectivity diagnosis (DNS, TCP, TLS, ApiVersions, SASL, metadata,
  advertised listeners, permissions, Schema Registry) with concrete hints.
- Output for every command: `-o table|wide|tsv|name|json|jsonl|yaml`, `--no-headers`, `--color`;
  records as `pretty|value|jsonl|json-each-row|json|raw|hex|base64` or a kcat-style `--format`.
  Rich tables on a terminal, exact line-oriented data in pipes.
- Partitioners that match other clients (`java`, `librdkafka`, `kafkajs`, `sarama`, ...), a per-cluster
  default, `kaf topic partition-for` and `partition-check`.
- `produce`: tombstones, null keys, `-K` key separator, `--transactional-id`, compression, `--acks`,
  Schema Registry encoding, MiniJinja templates. `consume`: `--key`, `--grep`, `--max-messages`,
  timestamps and relative times in `--offset`, `--read-committed`.
- `topic truncate` (DeleteRecords), `topic partition-for`, `topic describe` with sizes, and `--dry-run`
  on mutations.
- **Shell completion** with cluster, topic and group names (bash, zsh, fish, PowerShell, elvish),
  man pages (`man kaf`, `man kaf-topic`, ...) and `--help` examples for the main commands.
- **Distribution**: static Linux binaries (x86_64, aarch64), a universal macOS binary and a Windows
  build; install scripts, Homebrew tap, AUR `kaf-bin`, Krew, `cargo binstall`, and a container image
  (`ghcr.io/birdayz/kaf`, distroless, non-root).

### Changed

- Piped `consume` prints one value per line; on a terminal records are highlighted.
  `-o json-each-row` keeps the kaf 0.2 schema.
- Default partitioner is Java's (murmur2), keyless records use a null key and are spread
  over partitions (audit P1, P3). `--partitioner sarama` reproduces kaf 0.2.
- `topic create` uses broker defaults for partitions and replication (T4).
- `--template` uses MiniJinja instead of Go templates with sprig.
- Destructive commands confirm on a terminal and need `-y` otherwise.
- Errors go to stderr; usage errors exit 2.

### Fixed

Everything in the [audit](docs/kaf-0.2-audit.md), among others:

- **Data loss and wrong data**: `topic add-config` reset all other configs, `rm-config` wrote back
  defaults (T1, T2); `group commit` joined the group with a fake member and defaulted to partition 0
  (G1, G2); no tombstones (P2); json-each-row dropped partition and timestamp (P4); invalid
  `--hex`/`--timestamp` were sent anyway (P6, P7).
- **Hangs**: `consume`, `query` and `group peek` could wait forever at the end of the log (C1-C3).
- **Wrong numbers**: lag for uncommitted partitions and transactional topics, "Total" of offsets,
  groups without members missing from `topic lag` (G5-G8).
- **Security**: SSL configured without TLS block connected in plaintext, SCRAM downgrade to PLAIN,
  SASL_SSL ignoring client certificates, expiring MSK/OAuth tokens, world-readable config file,
  `--config` writing elsewhere (S1-S7).
- Shell completion no longer blocks or prints errors when the cluster is unreachable (X4).

### Removed

- The Go implementation, `godownloader.sh` and Go templates. `--broker-version` and `version:` in the
  config are accepted and ignored (the protocol version is negotiated).

[Unreleased]: https://github.com/birdayz/kaf/compare/v2.0.0...HEAD
[2.0.0]: https://github.com/birdayz/kaf/releases/tag/v2.0.0
