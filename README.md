<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="kaf" src="assets/brand/wordmark-on-light.svg" height="96">
  </picture>
</p>

<p align="center">A CLI and terminal UI for Apache Kafka and Redpanda. No JVM required.</p>

<p align="center">
  <a href="https://github.com/birdayz/kaf/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/birdayz/kaf/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
</p>

<p align="center">
  <a href="https://nerden.de/kaf/">Documentation</a> · <a href="#install">Install</a> · <a href="#quick-start">Quick start</a> · <a href="docs/user-guide.md">User guide</a> · <a href="docs/migrating-from-0.2.md">Migrating from 0.2</a>
</p>

<p align="center">
  <img alt="Terminal recording: kaf topics, topic describe, consume with a JSON and an Avro record, a jsonl pipeline, groups --lag, and kaf ui" src="docs/img/kaf-demo.gif" width="860">
</p>

## Install

**kaf 2 is in alpha.** The [stable release](https://github.com/birdayz/kaf/releases/tag/v0.2.14) is 0.2.14.
Install kaf 2 with [Rust](https://rustup.rs/) 1.95 or newer and try it without a broker:

```sh
cargo install --git https://github.com/birdayz/kaf --locked kaf
kaf ui --demo
```

## Quick start

With no config, kaf connects to `localhost:9092`. To start a local broker, run
`docker compose up -d kafka` from a checkout of this repository.

Create a topic and send an order. Read the value with kaf and extract the key with [jq](https://jqlang.org/):

<!-- check -->
```console
$ kaf topic create demo-orders
$ echo '{"id":42,"total":19.95}' | kaf produce demo-orders -k customer-7
$ kaf consume demo-orders -o value
{"id":42,"total":19.95}
$ kaf consume demo-orders -o jsonl | jq -r '.key'
customer-7
```

In a pipe, `kaf consume` writes just the values. Use `-o jsonl` to keep keys, headers,
partitions and timestamps. [See a pipeline in action.](docs/img/cli-pipeline.png)

```sh
kaf topics                            # List topics
kaf groups --lag                      # Find groups falling behind
kaf doctor                            # Diagnose connection failures
kaf consume demo-orders --tail 10 -f  # Follow from the last 10 offsets per partition
```

For another broker, use `kaf -b broker:9092 topics` or save a connection with
[`kaf config add`](docs/user-guide.md#add-a-cluster).

## Infrastructure as code: manifests, apply, ACLs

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

## Terminal UI

Run `kaf ui`, select a topic and press `m` to browse messages. Press `/` to search or `?` for help.

<p align="center">
  <img alt="kaf ui: message browser of an Avro topic with the schema chip and the folded record pane" src="docs/img/tui-messages.png" width="760">
</p>

## Desktop preview

Browse messages, compare schemas and preview offset resets in the [native desktop app](docs/gui-spikes/gpui.md).
To try it with sample data, install the [build dependencies](docs/ci.md#desktop-app-gpui) and run this from a checkout:

```sh
cargo run --release -p kaf-app-gpui -- --synthetic
```

![kaf desktop message browser with schema chips and record detail](docs/gui-spikes/img/gpui-messages-chips-dark.png)

## Documentation

- [Pipelines](docs/user-guide.md#pipelines) · [Consumer groups](docs/user-guide.md#consumer-groups) · [Schema Registry](docs/user-guide.md#schema-registry)
- [Configuration](docs/user-guide.md#configuration) · [Kubernetes](docs/user-guide.md#kubernetes) · [MCP server](docs/user-guide.md#mcp-server) (read-only by default)
- [Broker compatibility](docs/broker-compat.md) · [Changelog](CHANGELOG.md) · [All docs](docs/README.md)

---

[Apache 2.0](LICENSE) · Supported by [Redpanda](https://github.com/redpanda-data/redpanda) and [Zerodha](https://zerodha.tech).
