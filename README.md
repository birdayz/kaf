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

kaf 1.0 is the first Rust version. The CLI includes the terminal UI and MCP server.
The [desktop app](docs/gui-spikes/gpui.md#run-it) is optional. Upgrading from Go? See [Migrating from 0.2](docs/migrating-from-0.2.md).

### Install script

On Linux and macOS, download `kaf-installer.sh` from a [kaf 1.0 release](https://github.com/birdayz/kaf/releases).
If you only see [0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14), [build from source](#developers) instead.
Run this in the download directory:

```sh
sh kaf-installer.sh --version v1.0.0
```

Add `~/.local/bin` to your `PATH` if needed. To install both the CLI and the desktop app,
add `--desktop` on Linux x86_64 or macOS.

On Windows x86_64, if your PowerShell execution policy allows unsigned scripts from the web,
download `kaf-installer.ps1` from the same release and run `.\kaf-installer.ps1 -Version v1.0.0`.

Otherwise, download `kaf_v1.0.0_windows_amd64.zip` and `SHA256SUMS` from the same release.
In that directory, paste this block into PowerShell to verify and extract the ZIP without
running a script or changing your policy:

```powershell
& {
    $ErrorActionPreference = 'Stop'
    $zip = 'kaf_v1.0.0_windows_amd64.zip'
    $sha = [Security.Cryptography.SHA256]::Create()
    $digest = $sha.ComputeHash([IO.File]::ReadAllBytes("$PWD\$zip"))
    $hash = [BitConverter]::ToString($digest).Replace('-', '')
    $sums = [IO.File]::ReadAllLines("$PWD\SHA256SUMS")
    if ($sums -notcontains "$hash  $zip") { throw 'Checksum mismatch' }
    if ([IO.Directory]::Exists("$PWD\kaf")) { throw 'Choose a directory without a kaf folder' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [IO.Compression.ZipFile]::ExtractToDirectory("$PWD\$zip", "$PWD\kaf")
    .\kaf\kaf.exe --version
}
```

Run `.\kaf\kaf.exe` or add the extracted folder to your `PATH`.

Both installers check SHA-256 checksums. See [Verifying a download](docs/releasing.md#verifying-a-download)
for signature and provenance checks.

### Package managers

| Platform | CLI |
| --- | --- |
| Arch Linux ([AUR](https://aur.archlinux.org/packages/kaf-bin)) | `yay -S kaf-bin` |
| macOS or Linux ([Homebrew tap](https://github.com/birdayz/homebrew-kaf)) | `brew install birdayz/kaf/kaf` |

Run `kaf --version`. If a package still supplies 0.2, use the [installer](#install-script) or build from source.

### Developers

To install the CLI and terminal UI, use [Rust](https://rustup.rs/) 1.95 or newer.
For the desktop app, [install both executables together](docs/gui-spikes/gpui.md#run-it) instead.

```sh
cargo install --git https://github.com/birdayz/kaf --locked kaf
```

Check that `kaf --version` shows 1.0. If it still shows 0.2, put Cargo’s bin directory
(normally `~/.cargo/bin`) first on your `PATH`.

## Quick start

Try `kaf ui --demo` without a broker, or use a test cluster for the following commands.
With no configuration, kaf connects to `localhost:9092`. To start a temporary broker with Docker,
run this in a separate terminal and wait for Kafka to start:

```sh
docker run --rm -p 127.0.0.1:9092:9092 apache/kafka:4.1.1
```

In a new shell, clear connection overrides and use an empty config so the examples
write to the local broker, not a saved cluster. Close this shell when you finish.

```sh
unset KAF_CLUSTER KAF_BROKERS KAF_VIA KAF_SCHEMA_REGISTRY KAF_KUBECTL_PLUGIN
KAF_CONFIG=$(mktemp) || exit 1
export KAF_CONFIG
```

Create a topic, send an order and extract its key with [jq](https://jqlang.org/):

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

[Install the desktop app](docs/gui-spikes/gpui.md#run-it), then open the sample `orders` topic without a broker:

```sh
kaf desktop --synthetic --cluster staging --open orders
```

![kaf desktop message browser with schema chips and record detail](docs/gui-spikes/img/gpui-messages-chips-dark.png)

## Documentation

- [Pipelines](docs/user-guide.md#pipelines) · [Consumer groups](docs/user-guide.md#consumer-groups) · [Schema Registry](docs/user-guide.md#schema-registry)
- [Configuration](docs/user-guide.md#configuration) · [Kubernetes](docs/user-guide.md#kubernetes) · [MCP server](docs/user-guide.md#mcp-server) (read-only by default)
- [Broker compatibility](docs/broker-compat.md) · [Changelog](CHANGELOG.md) · [All docs](docs/README.md)

---

[Apache 2.0](LICENSE) · Supported by [Redpanda](https://github.com/redpanda-data/redpanda) and [Zerodha](https://zerodha.tech).
