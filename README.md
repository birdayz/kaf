<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/wordmark-on-dark.svg">
    <img alt="kaf" src="assets/brand/wordmark-on-light.svg" height="96">
  </picture>
</p>

<p align="center">A CLI, terminal UI and desktop app for Apache Kafka and Redpanda. No JVM required.</p>

<p align="center">
  <a href="https://github.com/birdayz/kaf/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/birdayz/kaf/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
</p>

<p align="center">
  <a href="https://nerden.de/kaf/">Documentation</a> · <a href="#install">Install</a> · <a href="#quick-start">Quick start</a> · <a href="docs/user-guide.md">User guide</a> · <a href="#desktop-app">Desktop app</a> · <a href="docs/migrating-from-0.2.md">Migrating from 0.2</a>
</p>

<p align="center">
  <img alt="Terminal recording: kaf topics, topic describe, consume with a JSON and an Avro record, a jsonl pipeline, groups --lag, and kaf ui" src="docs/img/kaf-demo.gif" width="860">
</p>

## Install

### Install script

On Linux and macOS, install the [stable CLI (0.2.14)](https://github.com/birdayz/kaf/releases/tag/v0.2.14):

```sh
curl -fsSL https://raw.githubusercontent.com/birdayz/kaf/v0.2.14/godownloader.sh | sh -s -- -b "$HOME/.local/bin" v0.2.14
```

The [script](https://github.com/birdayz/kaf/blob/v0.2.14/godownloader.sh) checks the download's SHA-256 checksum.
Add `~/.local/bin` to your `PATH` if needed, then run `kaf --version`.

### Package managers

| Platform | Stable CLI |
| --- | --- |
| Arch Linux ([AUR](https://aur.archlinux.org/packages/kaf-bin)) | `yay -S kaf-bin` |
| macOS or Linux ([Homebrew](https://formulae.brew.sh/formula/kaf)) | `brew install kaf` |
| Windows ([Scoop](https://github.com/ScoopInstaller/Main/blob/master/bucket/kaf.json)) | `scoop install kaf` |

### Developers: kaf 2 alpha

The examples below use **kaf 2**, which is not yet released. The stable CLI does not include
the terminal UI, desktop app or Schema Registry commands. To build the CLI and terminal UI
with [Rust](https://rustup.rs/) 1.95 or newer:

```sh
cargo install --git https://github.com/birdayz/kaf --locked kaf
```

Run `kaf --version` to check which binary is on your `PATH`, then try `kaf ui --demo` without a broker.
For `kaf desktop`, [build the CLI and desktop app together](docs/gui-spikes/gpui.md#run-it).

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

## Terminal UI

Run `kaf ui`, select a topic and press `m` to browse messages. Press `/` to search or `?` for help.

<p align="center">
  <img alt="kaf ui: message browser of an Avro topic with the schema chip and the folded record pane" src="docs/img/tui-messages.png" width="760">
</p>

## Desktop app

Run `kaf desktop` to browse the same clusters as the CLI. Open a topic to inspect messages,
compare schema versions or edit a copy of a record. In **Consumer groups**, open a group
and select a partition to inspect records near its committed offset.

[Build the desktop app](docs/gui-spikes/gpui.md#run-it), then try it from the checkout without a broker:

```sh
./target/release/kaf desktop --synthetic --cluster staging --open orders
```

![kaf desktop message browser with schema chips and record detail](docs/gui-spikes/img/gpui-messages-chips-dark.png)

## Documentation

- [Pipelines](docs/user-guide.md#pipelines) · [Consumer groups](docs/user-guide.md#consumer-groups) · [Schema Registry](docs/user-guide.md#schema-registry)
- [Configuration](docs/user-guide.md#configuration) · [Kubernetes](docs/user-guide.md#kubernetes) · [MCP server](docs/user-guide.md#mcp-server) (read-only by default)
- [Broker compatibility](docs/broker-compat.md) · [Changelog](CHANGELOG.md) · [All docs](docs/README.md)

---

[Apache 2.0](LICENSE) · Supported by [Redpanda](https://github.com/redpanda-data/redpanda) and [Zerodha](https://zerodha.tech).
