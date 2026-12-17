# Changelog

All notable changes to kaf. The format follows [Keep a Changelog](https://keepachangelog.com/),
versions follow [Semantic Versioning](https://semver.org/). The release workflow publishes the
section of the tagged version as the release notes (`cargo run -p xtask -- changelog --version X.Y.Z`).

## [Unreleased]

### Changed

- Desktop: topics open at the last 100 offsets per partition and follow new records,
  instead of filling the buffer from the earliest record.
- Desktop: discovery is opt-in. Startup no longer probes the kube context or rpk logins;
  **+** opens the manual form (with **Test**), and **From a provider** discovers clusters.

### Added

- Desktop message browser: a **Read** row for what Kafka fetches (partitions; from last N
  offsets, a timestamp, an offset, a consumer group's committed offsets, earliest or end;
  to follow, the current end, before a time or N offsets) and a **Filter** row whose terms
  become chips: `k:`, `v:`, `k=`, `v~regex`, `h:name=value` and `-` to negate.

## [1.1.0-rc.2] - 2026-12-15

### Fixed

- The macOS dmg gets an explicit size, so the desktop app's disk image builds again.

## [1.1.0-rc.1] - 2026-12-15

### Added

- **Cluster providers** (RFC 0011): `kaf provider ls|add k8s|status|edit|remove` and
  `kaf clusters [ls]|discover|import|add|edit|rename|remove|use|sync`. A kube context is a
  provider; imported entries keep a `source:` link and `clusters sync` refreshes them. The
  `config` spellings stay.
- **Cluster management in `kaf ui`** (RFC 0011): Clusters is grouped by provider and discovers
  in the background; dimmed rows import with `enter` (`space`/`i` several, `I` all of a
  provider), asking only for missing credentials. Suggested providers from the kubeconfig are
  one key away. A Providers screen (`P`) adds, edits, removes and re-logs in providers, and
  clusters can be added, edited, renamed, removed, made read-only and synced. Changes go to the
  config file at once; the UI reloads it when another kaf process writes it.

- **Redpanda Cloud provider** (RFC 0011): `kaf provider add redpanda-cloud` reuses your rpk
  login (`rpk cloud auth token`) per organization, and `kaf clusters import` brings in its
  serverless clusters with no credentials: Kafka and the Schema Registry use the Cloud token
  (`provider:NAME`, fetched per connection). kaf only reads from Redpanda Cloud. `kaf doctor`
  checks the provider login and the cluster first; `config import rpk` links serverless profiles
  to a matching provider; `kaf ui` and the desktop app suggest rpk's organizations. Dedicated and
  BYOC clusters are added by hand with `kaf config add redpanda`.
- OAUTHBEARER client credentials can request an OAuth audience: `SASL.audience` and
  `--oauth-audience` for `config add-cluster` / `config add generic` (required by
  Redpanda Cloud).

### Fixed

- `config import rpk` imports serverless profiles without a matching redpanda-cloud provider as
  OAUTHBEARER with `cmd:rpk cloud auth token` for Kafka and the Schema Registry, instead of an
  entry that cannot authenticate. It warns that the token is rpk's current login, expires and
  must match the profile's org.
- `kaf ui` connects through a cluster's `via` tunnel, so tunneled and Kubernetes clusters open.

## [1.0.0] - 2026-12-14

kaf 1.0 is the first stable release. The CLI, terminal UI, desktop app and MCP server
share the cluster profiles in `~/.kaf/config`.

### Added

- **Terminal UI**: `kaf ui`. Topics, partitions, live record browser with JSON folding,
  search and export, consumer groups with lag, brokers, Schema Registry, confirmed mutations,
  themes and icon sets. `kaf ui --demo` needs no cluster.
- **Desktop app**: `kaf desktop` opens the native GPUI app. Browse messages, produce records,
  compare schema versions and inspect consumer lag. `kaf desktop --synthetic` needs no cluster.
  Install the companion with `sh kaf-installer.sh --desktop` on Linux x86_64 (AppImage) or
  macOS (universal DMG). The macOS app is unsigned. The CLI works without it.
- **MCP server**: `kaf mcp` for Claude, Cursor, VS Code and other agents; read-only by
  default, write and admin tiers, dry-runs, audit log, `kaf mcp install <client>`.
- **Cloud onboarding**: `kaf config add` (wizard) and `add confluent|redpanda|msk|eventhubs|generic|k8s`;
  `config import ccloud|rpk|properties`; `config edit|view`; secrets in the OS keychain
  (`keyring:`), `env:` and `cmd:` references. Amazon MSK with IAM (native `AWS_MSK_IAM`, AWS
  credential chain), SCRAM and mutual TLS.
- **Kubernetes**: discovery of Strimzi, Redpanda Operator, Confluent for Kubernetes and plain
  Services (`kaf k8s ls`); built-in tunnel through the Kubernetes API, no port-forward; the
  `kubectl kaf` plugin ([installation](https://github.com/birdayz/kaf/blob/v1.0.0/docs/krew.md)).
  Also `--via ssh://...` and `--via socks5://...`.
- **Schema Registry** (Confluent and Redpanda): `kaf schemas`, `kaf schema ls|describe|versions|get|register|check|diff|compat|mode|delete|contexts|for-topic|export|import`;
  Read and write Avro, Protobuf and JSON Schema records in the CLI, terminal UI and desktop app.
  Keys and values can use different formats. kaf supports numeric IDs, GUIDs and named contexts.
- `kaf doctor`: step-by-step connectivity diagnosis (DNS, TCP, TLS, ApiVersions, SASL, metadata,
  advertised listeners, permissions, Schema Registry) with concrete hints.
- Output for data commands: `-o table|wide|tsv|name|json|jsonl|yaml`, `--no-headers`, `--color`;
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
  x86_64 build. Download `kaf-installer.sh` (Linux and macOS) or `kaf-installer.ps1` (Windows) from
  the release assets. Both installers check SHA-256 checksums.

### Changed

- The [quick start](https://github.com/birdayz/kaf/blob/v1.0.0/README.md#quick-start) includes a
  new terminal recording and examples you can run against a local broker.
- Piped `consume` prints one value per line; on a terminal records are highlighted.
  `consume --exact -o jsonl` preserves the original key, value and header bytes without decoding.
- Default partitioner is Java's (murmur2), keyless records use a null key and are spread
  over partitions (audit P1, P3). `--partitioner sarama` selects FNV-1a.
- `topic create` uses broker defaults for partitions and replication (T4).
- `--template` uses MiniJinja.
- Destructive commands confirm on a terminal and need `-y` otherwise.
- Errors go to stderr; usage errors exit 2.

### Fixed

Highlights from the [behavior audit](https://github.com/birdayz/kaf/blob/master/docs/kaf-audit.md):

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

- Manual broker version selection. kaf negotiates the protocol version and ignores
  `--broker-version` and `version:` in the config.

[Unreleased]: https://github.com/birdayz/kaf/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/birdayz/kaf/releases/tag/v1.0.0
