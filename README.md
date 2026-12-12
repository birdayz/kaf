<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="kaf" src="assets/brand/wordmark-on-light.svg" height="96">
  </picture>
</p>

<p align="center">A Kafka client with a CLI, terminal UI, MCP server and native desktop preview.</p>

<p align="center">
  <a href="https://github.com/birdayz/kaf/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/birdayz/kaf/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
</p>

kaf is a command line client for Apache Kafka and Kafka-compatible brokers such as Redpanda,
Confluent Cloud, Amazon MSK and Azure Event Hubs. It is for people who operate or develop against
Kafka and want to list topics, read and write records, check consumer group lag, inspect schemas
or find out why a connection fails, without a JVM and without a configuration step for a local
broker.

kaf 2 is a rewrite of kaf 0.2 (Go) in Rust. Existing 0.2 configs and commands keep working; the
places where 0.2 behaved incorrectly were changed on purpose and are listed in
[Migrating from kaf 0.2](docs/migrating-from-0.2.md).

- **CLI** with kubectl-like verbs: `kaf topics`, `kaf topic describe`, `kaf consume`, `kaf produce`, `kaf groups`.
- **Unix pipes.** stdout is data, stderr is diagnostics. `-o json|jsonl|yaml|tsv|name|wide` on every command; `consume` and `produce` round-trip.
- **Schema Registry** (Confluent and Redpanda): Avro, Protobuf and JSON Schema are decoded when consuming and encoded when producing.
- **Authentication:** SASL PLAIN, SCRAM, OAuth bearer, Amazon MSK IAM, mutual TLS. Secrets can live in the OS keychain.
- **Cloud and Kubernetes onboarding:** `kaf config add` for Confluent Cloud, Redpanda Cloud, MSK, Event Hubs; discovery of Strimzi, Redpanda Operator and Confluent for Kubernetes clusters, reached through the Kubernetes API without `kubectl port-forward`.
- **`kaf doctor`** walks a connection step by step (DNS, TCP, TLS, SASL, metadata, advertised listeners) and says which step failed.
- **TUI:** `kaf ui` browses topics, records, consumer groups, brokers and schemas.
- **MCP server:** `kaf mcp` gives AI agents read-only access to a cluster by default; writes are opt-in.
- **One `kaf` binary** for the CLI, TUI and MCP server on Linux, macOS and Windows. Statically linked on Linux; no JVM.
- **[Desktop preview](docs/gui-spikes/gpui.md)** (separate binary): browse messages, compare schema versions and preview group offset resets.

<p align="center">
  <img alt="Terminal recording: kaf topics, topic describe, consume with a JSON and an Avro record, a jsonl pipeline, groups --lag, and kaf ui" src="docs/img/kaf-demo.gif" width="860">
</p>

kaf 2 has no release yet; the current version is 2.0.0-alpha.0. Until v2.0.0 is published, the
latest GitHub release is still the Go version 0.2.14, and every install method marked "from v2.0.0"
(including `releases/latest` URLs and the existing `kaf-bin` AUR package, Homebrew formula and
container tags) installs or pulls that old version or nothing. Check `kaf --version` after
installing.

## Desktop preview

![kaf desktop message browser with schema chips and record detail](docs/gui-spikes/img/gpui-messages-chips-dark.png)

Run `cargo run --release -p kaf-app-gpui -- --synthetic` to try it without a broker.
Omit `--synthetic` to use your kaf config; `--cluster NAME` selects a cluster and `--via URL` overrides its route.
The preview has been exercised on Linux/Wayland. See [build dependencies](docs/ci.md#desktop-app-gpui)
and [measurements and limitations](docs/gui-spikes/gpui.md#measurements) before building.

## Install

| Method | Command | |
|---|---|---|
| From source | `cargo install --path crates/kaf-cli --locked` (in a checkout) | works today |
| Homebrew (macOS, Linux) | `brew install birdayz/tap/kaf` | from v2.0.0 |
| Install script (Linux, macOS) | `curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh \| sh` | from v2.0.0 |
| PowerShell (Windows) | `irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 \| iex` | from v2.0.0 |
| Arch Linux (AUR) | `yay -S kaf-bin` (release binaries) or `yay -S kaf-git` (builds the default branch) | from v2.0.0 |
| Cargo, prebuilt | `cargo binstall kaf --git https://github.com/birdayz/kaf` | from v2.0.0 |
| Cargo, from source | `cargo install --git https://github.com/birdayz/kaf --tag v2.0.0 --locked kaf` | from v2.0.0 |
| Container | `docker run --rm -it --network host ghcr.io/birdayz/kaf topics` | from v2.0.0 |
| kubectl plugin | `kubectl krew install kaf`, then `kubectl kaf topics` ([Krew](docs/krew.md)) | from v2.0.0 |

Release archives (static Linux x86_64 and aarch64, macOS universal, Windows x86_64) contain the
binary, man pages and shell completions, and come with a `SHA256SUMS` file that the install
scripts verify. How releases are built and signed: [docs/releasing.md](docs/releasing.md).

The container image has no shell and runs as a non-root user. To use clusters from your config,
mount it: `-v ~/.kaf:/home/nonroot/.kaf`.

Shell completion (also completes cluster names from your config, and topic and group names from
the cluster, with a 1.5 s limit; Homebrew and AUR packages install it for you):

```sh
source <(kaf completion bash)                 # ~/.bashrc
source <(kaf completion zsh)                  # ~/.zshrc
kaf completion fish | source                  # ~/.config/fish/config.fish
```

## Quick start

kaf talks to `localhost:9092` when there is no config. A local broker for trying things out:
`docker compose up -d kafka` in this repository.

The outputs below are what you get in a pipe: exact, line-oriented, no color. On a terminal the
same commands print formatted tables and highlighted records (see the recording above). The
examples on this page are run against a real broker by [`scripts/check-readme.py`](scripts/check-readme.py).

### Topics, produce, consume

<!-- check -->
```console
$ kaf topic create orders -p 3
$ echo '{"id":1,"total":12.5}' | kaf produce orders -k customer-42
$ kaf consume orders
{"id":1,"total":12.5}
$ kaf consume orders -o jsonl
{"topic":"orders","partition":0,"offset":0,"timestamp":"…","timestamp_type":"create","headers":[],"key":"customer-42","value":{"id":1,"total":12.5},"value_encoding":"json"}
```

`consume` stops at the end of the log unless you pass `-f`. On a terminal it prints metadata
(`orders/0@0 · … · key customer-42`) and a highlighted value; in a pipe it prints the value, one per
line. `-o jsonl` keeps key, headers and timestamp.

<!-- check -->
```console
$ kaf topics
NAME     PARTITIONS   REPLICAS
…
orders            3          1
…
$ kaf topic describe orders
orders                                              3 partitions · RF 1 · delete
────────────────────────────────────────────────────────────────────────────────
Records   ≈1      Size   100             Retention   7d
Leaders   1:3     ISR    all in sync     ID          …

PARTITION   LEADER   REPLICAS   ISR   LOW   HIGH   RECORDS   SIZE
        0        1   1          1       0      1         1   100
        1        1   1          1       0      0         0   0
        2        1   1          1       0      0         0   0
…
$ kaf topic partition-for orders customer-42
PARTITIONER          PARTITION   DEFAULT
java                         0   true
librdkafka                   2   false
librdkafka-murmur2           0   false
sarama                       0   false
sarama-reference             2   false
```

The default partitioner is the Java client's murmur2, so `kaf produce -k` puts a key on the
partition your Java, Kafka Streams, franz-go and Redpanda clients use. `partition-for` shows what
other clients would choose.

### Pipelines

[See a terminal example: filter orders with `jq` and check group lag](docs/img/cli-pipeline.png).

<!-- check -->
```console
$ kaf topic create big-orders -p 3
$ echo '{"id":2,"total":480}' | kaf produce orders -k customer-17
$ kaf consume orders -o jsonl | jq -c 'select(.value.total > 100)' | kaf produce big-orders --input jsonl
$ kaf consume big-orders -o jsonl | jq -c '[.key, .value.total]'
["customer-17",480]
$ kaf topics -o json | jq -r '.[] | select(.name == "orders") | .partitions'
3
```

`--input jsonl` keeps key, headers, timestamp and partition of each record; `--ignore-partition`
re-partitions into a topic with a different layout. Deleting several topics:
`kaf topics -o name | grep '^tmp-' | xargs -n1 kaf topic delete -y`. Commands that delete
or overwrite ask for confirmation on a terminal and refuse to run without `-y` when stdin is not a
terminal.

### Consumer groups

<!-- check -->
```console
$ kaf consume orders -g billing --commit -y > /dev/null
$ echo '{"id":3,"total":20}' | kaf produce orders -k customer-42
$ kaf groups --lag
NAME      STATE   TYPE      MEMBERS   LAG
…
billing   Empty   classic         0     1
…
$ kaf group describe billing
billing   Empty · classic · 0 members

TOPIC    PARTITION   COMMITTED   END   LAG   MEMBER
orders           0           1     2     1   -
…
Total lag  1
```

Lag is measured against the last stable offset. `kaf group commit` moves a group's offsets
(with a plan and `--dry-run`); `kaf consume -g` reads as the group and warns before joining one
that has live members.

### Infrastructure as code: manifests, apply, ACLs

Topics, ACLs and consumer groups can be declared in a YAML (or JSON) manifest and reconciled
with `kaf apply -f`, kubectl style. `produce` and `consume` stay separate commands.

```yaml
apiVersion: kaf/v1
kind: Topic
metadata:
  name: orders
spec:
  partitions: 3
  replicationFactor: 1
  configs:
    retention.ms: "604800000"
---
kind: Acl
spec:
  resourceType: topic
  resourceName: orders
  principal: User:alice
  operation: read
---
kind: ConsumerGroup
metadata:
  name: billing
spec:
  offsets:
    - {topic: orders, partition: 0, offset: 0}
```

```sh
kaf apply -f infrastructure.yaml --dry-run   # preview: would create / configured / unchanged
kaf apply -f infrastructure.yaml
kaf topics -o yaml | kaf apply -f -          # get output feeds straight back into apply
kaf delete -f infrastructure.yaml -y         # remove what the manifest declares
kaf acls --topic orders                      # list ACL bindings (-o json|yaml|...)
kaf acl create --topic orders --principal User:bob --operation write
```

See [examples/manifests/orders.yaml](examples/manifests/orders.yaml) and
[RFC 0011](docs/rfc/0011-manifests-and-apply.md) for the format and the apply semantics
(partitions only grow, configs are set but never pruned, a group manifest without offsets
only checks that the group exists).

### Schema Registry

Set `schema-registry-url` on the cluster or pass `--schema-registry URL` (or `KAF_SCHEMA_REGISTRY`).

<!-- check sr -->
```console
$ kaf schema register payments-value -f examples/schemas/payment.avsc --dry-run
✓ would register payments-value as a new version (compatible)
$ kaf schema register payments-value -f examples/schemas/payment.avsc
✓ registered payments-value version 1 (id …)
$ kaf topic create payments
$ echo '{"id":7,"order_id":2,"amount":99.5,"currency":"EUR"}' | kaf produce payments --value-schema payments-value
$ kaf consume payments
{"id":7,"order_id":2,"amount":99.5,"currency":"EUR"}
$ kaf schema ls
SUBJECT          TYPE   VERSION     ID   REFS
…
payments-value   avro         1   …      0
…
$ kaf schema describe payments-value@latest
{"type":"record","name":"Payment","namespace":"shop","fields":[{"name":"id","type":"long"},{"name":"order_id","type":"long"},{"name":"amount","type":"double"},{"name":"currency","type":"string"}]}
```

Consuming decodes Avro, Protobuf and JSON Schema by the schema ID in each record (4-byte IDs,
GUIDs, IDs in headers). `kaf schema check`, `diff`, `compat`, `export` and `import` are described in
[RFC 0005](docs/rfc/0005-schema-registry.md).

### Add a cluster

`kaf config add` starts a wizard that saves the cluster, stores secrets in the OS keychain and
runs a connectivity check. For scripts, name the provider:

```sh
kaf config add confluent prod --bootstrap pkc-abc12.eu-central-1.aws.confluent.cloud:9092 \
    --api-key KEY --api-secret env:CC_SECRET \
    --sr-url https://psrc-xyz.aws.confluent.cloud --sr-api-key SRKEY --sr-api-secret env:CC_SR_SECRET
kaf config add redpanda rp --bootstrap seed-abc.byoc.prd.cloud.redpanda.com:9092 --user app --password env:RP_PASSWORD
kaf config add msk orders-msk --bootstrap b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098 --profile data-prod
kaf config add eventhubs eh --connection-string 'Endpoint=sb://…'
kaf config add generic corp --bootstrap k1:9093 --security-protocol SASL_SSL \
    --sasl-mechanism SCRAM-SHA-512 --username app --password env:KAFKA_PASSWORD
kaf config import ccloud            # also: rpk, properties FILE
```

The 0.2 form still works, and `kaf doctor` explains a failing connection:

<!-- check -->
```console
$ kaf config add-cluster local -b localhost:9092
Added cluster "local" and made it current.
✓ Connected in …: 1 broker, … topics
$ kaf config get-clusters
CURRENT   NAME    BROKERS          AUTH   PROVIDER
*         local   localhost:9092   -      -
$ kaf -c local doctor
STATUS   CHECK                  TARGET           MS    SUMMARY                          HINT
ok       config                 -                 …    PLAINTEXT · no authentication    -
ok       dns                    localhost:9092    …    …                                -
ok       tcp                    localhost:9092    …    connected to …                   -
skip     tls                    localhost:9092    -    not used (PLAINTEXT)             -
ok       api_versions           localhost:9092    …    …                                -
skip     sasl_handshake         localhost:9092    -    not used (PLAINTEXT)             -
ok       metadata               -                 …    1 broker · controller 1 · …      -
ok       advertised_listeners   -                 …    1 of 1 reachable: localhost:9092 -
ok       client                 -                 …    connected; …                     -
ok       describe_topics        -                 …    … topic… visible                 -
ok       list_groups            -                 …    … consumer group… visible        -
```

## Configuration

The config file is `~/.kaf/config` (YAML). Every kaf 0.2 file loads unchanged; unknown keys
survive a rewrite. kaf writes it with mode `0600`. `kaf config view` prints it with secrets redacted,
`kaf config edit` opens it in `$EDITOR` and validates before saving.

<!-- check yaml -->
```yaml
current-cluster: prod
clusters:
  - name: prod
    brokers: [b1.example.com:9093, b2.example.com:9093]
    security-protocol: SASL_SSL
    SASL:
      mechanism: SCRAM-SHA-512
      username: app
      password: env:KAFKA_PASSWORD     # or cmd:op read op://vault/kafka/password, keyring:kaf/prod/password
    TLS:
      cafile: /etc/ssl/kafka-ca.pem
    schema-registry-url: https://registry.example.com
    read-only: true                    # kaf ui and kaf mcp refuse writes on this cluster
```

More flavors (SASL_PLAINTEXT, OAuth, MSK IAM, client certificates, Schema Registry basic auth):
[examples/](examples).

| Variable | Flag | Meaning |
|---|---|---|
| `KAF_CONFIG` | `--config` | Config file |
| `KAF_CLUSTER` | `-c, --cluster` | Cluster from the config for this invocation |
| `KAF_BROKERS` | `-b, --brokers` | Bootstrap servers; no config needed |
| `KAF_SCHEMA_REGISTRY` | `--schema-registry` | Schema Registry URL |
| `KAF_VIA` | `--via` | Tunnel: `k8s://`, `ssh://`, `socks5://`, or `direct` |
| `KAF_CACHE` | `--cache` | Local record cache: `auto`, `on`, `off` ([RFC 0010](docs/rfc/0010-record-cache.md)) |
| `KAF_SECRET_STORE` | `--secret-store` | Where `config add` stores secrets: `auto`, `keyring`, `inline` |
| `KAF_LOG` | `-v`, `-vv` | Debug and protocol traces on stderr |
| `NO_COLOR`, `CLICOLOR_FORCE` | `--color` | Color control |

Secret values in the config are literal, or a reference: `env:NAME`, `cmd:COMMAND` (stdout) or
`keyring:SERVICE/NAME/FIELD`. kaf never prints secrets.

## Kubernetes

kaf finds Strimzi, Redpanda Operator and Confluent for Kubernetes clusters in your kubeconfig and
connects through the Kubernetes API. Nothing is installed in the cluster, and in-cluster broker
addresses work. Details: [RFC 0007](docs/rfc/0007-kubernetes-and-tunneling.md).

```sh
kaf k8s ls -A                          # clusters in all namespaces
kaf config add k8s kafka/my-cluster    # saves k8s/kafka/my-cluster; credentials stay in the cluster's Secrets
kaf -c k8s/kafka/my-cluster topics
kubectl kaf topics                     # as a kubectl plugin: current context and namespace
kaf --via ssh://bastion topics         # SSH bastion; also socks5://host:port
```

## Terminal UI

`kaf ui` (or `kaf ui -c prod`) opens a full-screen browser. `kaf ui --demo` shows sample data
without a cluster.

<p align="center">
  <img alt="kaf ui: message browser of an Avro topic with the schema chip and the folded record pane" src="docs/img/tui-messages.png" width="760">
</p>

| Key | Action |
|---|---|
| `1` … `5` | Topics, Groups, Schemas, Nodes, Clusters |
| `enter`, `esc` | Open, back |
| `/` | Filter the list (in Messages: find, then `n` / `N`) |
| `m` | Message browser of the selected topic |
| `f`, `s`, `P` | Messages: follow, seek (same syntax as `consume --offset`), choose partitions |
| `e`, `y` | Messages: export as jsonl, copy value |
| `p`, `c`, `d` | Produce, create topic, delete topic (confirmed; refused on `read-only` clusters) |
| `ctrl-k` | Command palette |
| `?`, `q` | Help for the current view, quit |

## MCP server

`kaf mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server over stdio for
Claude, Cursor, VS Code and other agents.

<!-- check -->
```console
$ kaf mcp install claude-code --print
{
  "mcpServers": {
    "kaf": {
      "type": "stdio",
      "command": "…",
      "args": [
        "mcp"
      ]
    }
  }
}
```

`kaf mcp install claude-code|claude-desktop|cursor|vscode` writes that entry into the client's
config. Without flags an agent can only read: list topics and groups, consume a bounded number of
records, check schemas, run diagnostics. `--allow-write` adds produce, create topic, alter config and
offset resets; `--allow-admin` adds deletions. Tools above the allowed tier are not listed,
mutations are dry-runs first, `--audit-log FILE` records changes, and clusters with `read-only: true`
stay read-only. `kaf mcp tools [--allow-write]` shows what an agent would see. See
[RFC 0004](docs/rfc/0004-mcp-server.md).

## Output formats

| `-o` | Output |
|---|---|
| `table` (default), `wide` | Aligned columns on a terminal; plain aligned columns in a pipe; `wide` adds columns |
| `json`, `jsonl`, `yaml` | The same data as structured output; `jsonl` is one object per line |
| `tsv`, `name` | Tab-separated rows for `awk` and `cut`; one name per line for `xargs` |
| `pretty`, `value` | Records: metadata and highlighted value (terminal default); value only, one per line (pipe default) |
| `raw`, `hex`, `base64`, `json-each-row` | Records: bytes unchanged; encodings; the kaf 0.2 record format |

Also `--columns`, `--sort`, `--no-headers`. Exit codes: 0 success, 1 general error, 2 usage error,
3 not found, 4 authentication or authorization failure, 5 partial failure.
Specification: [RFC 0009](docs/rfc/0009-output-and-pipelines.md).

## Compatibility

- **kaf 0.2:** configs, commands and flags keep working, with the intentional changes listed in
  [Migrating from kaf 0.2](docs/migrating-from-0.2.md). A table of every 0.2 command and flag
  with its status, checked by a test, is in [docs/compat-0.2.md](docs/compat-0.2.md).
- **Brokers:** developed against Apache Kafka 4.1 and Redpanda. The compatibility matrix covers
  Kafka 2.1 to 3.7 and Redpanda 23.1 and 23.3; the recommended minimum is Kafka 2.4
  ([docs/broker-compat.md](docs/broker-compat.md)).
- **Speed and size:** numbers and method in [docs/performance.md](docs/performance.md).

## Development

```sh
just up                 # Apache Kafka on localhost:9092 (docker compose)
just up-redpanda        # Redpanda on :19092 and its Schema Registry on :18081
just check              # fmt, clippy, tests
KAF_TEST_BROKERS=localhost:9092 cargo test --workspace      # includes the broker tests
KAF_TEST_BROKERS=localhost:9092 scripts/check-readme.py     # runs the examples in this file
```

Without `KAF_TEST_BROKERS` the broker tests skip themselves. The design is specified in the RFCs
([docs/README.md](docs/README.md)); read [AGENTS.md](AGENTS.md) before changing code. Changes are
listed in [CHANGELOG.md](CHANGELOG.md). The last Go release is
[v0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14).

## License

Apache License 2.0, see [LICENSE](LICENSE).

## Sponsors

kaf is supported by:

- [Redpanda](https://github.com/redpanda-data/redpanda), a Kafka API compatible streaming data platform
- [Zerodha](https://zerodha.tech)
