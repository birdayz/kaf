# kaf documentation

Read the [documentation site](https://nerden.de/kaf/) or open the [quick start](../README.md#quick-start)
and [user guide](user-guide.md) in this repository.

All specification for kaf lives in this directory as RFCs. An RFC is the source of
truth for a feature or design decision. Code that contradicts an accepted RFC is a
bug in one or the other: fix the code or amend the RFC in the same change.

## Process

- RFCs are numbered (`NNNN-short-title.md`) and never renumbered.
- Status moves `Draft` → `Accepted` → `Implemented` (or `Rejected` / `Superseded by NNNN`).
- Open questions stay in the RFC's *Open questions* section until decided; a decision
  is recorded inline with the date.
- Small amendments edit the RFC directly. Changes that reverse a decision get a new RFC.

## Index

| RFC | Title | Status |
|-----|-------|--------|
| [0001](rfc/0001-rust-rewrite.md) | kaf 2: Rust rewrite — goals, architecture, Kafka client, plan | Accepted (partially implemented) |
| [0002](rfc/0002-cli-and-config.md) | CLI surface, configuration and cloud onboarding | Accepted (partially implemented) |
| [0003](rfc/0003-tui-and-gui.md) | TUI, native app and design system | Accepted (desktop preview) |
| [0004](rfc/0004-mcp-server.md) | Integrated MCP server | Accepted (implemented, stdio only) |
| [0005](rfc/0005-schema-registry.md) | Schema Registry (Confluent, Redpanda; GUIDs, header IDs, contexts) | Accepted (implemented; open questions remain) |
| [0006](rfc/0006-partitioning-and-produce.md) | Partitioning and produce semantics | Accepted (implemented; open questions remain) |
| [0007](rfc/0007-kubernetes-and-tunneling.md) | Kubernetes and network tunneling (no server) | Accepted (implemented; open questions remain) |
| [0008](rfc/0008-kafka-protocol-as-protobuf.md) | The Kafka protocol as generated protobuf | Deferred |
| [0009](rfc/0009-output-and-pipelines.md) | Output, record formats and Unix pipelines | Accepted (implemented; open questions remain) |
| [0010](rfc/0010-record-cache.md) | Record cache and huge datasets | Implemented |
| [0011](rfc/0011-manifests-and-apply.md) | Manifests, `apply`/`delete -f` and ACL commands | Accepted (implemented) |

Guides:

- [Native desktop preview](gui-spikes/gpui.md): usage, screenshots, measurements and limitations.
- [Migrating from kaf 0.2](migrating-from-0.2.md): every intentional behavior change, with the reason.
- [kaf 0.2 to kaf 2 compatibility](compat-0.2.md): every 0.2 command, alias and flag with its
  status. Generated and verified by `crates/kaf-cli/tests/compat_0_2.rs`.
- [Broker compatibility](broker-compat.md): what works on which Kafka and Redpanda version.
- [Performance and footprint](performance.md): numbers, release profile, benchmarks.
- [kubectl plugin and Krew packaging](krew.md), [releasing](releasing.md) and
  [continuous integration](ci.md).

Background: the [kaf 0.2 audit](kaf-0.2-audit.md) lists every known bug and protocol issue in
the Go implementation, with the RFC that resolves it.
