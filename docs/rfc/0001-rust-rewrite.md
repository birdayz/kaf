# RFC 0001: kaf 1.0 — Rust rewrite

- Status: Accepted (partially implemented)
- Created: 2026-12-08
- Branch: `rust-rewrite`

> **Implementation status (2026-12).** Implemented: the workspace and crate split (`kaf-client`, `kaf-core`, `kaf-codec`, `kaf-cli`, `kaf-tui`, `kaf-mcp`, `kaf-k8s`, `kaf-tunnel`, `kaf-cache`, `kaf-design`, `kaf-app-gpui`, `kaf-doctor`) behind krafka (vendored, see `vendor/krafka/PATCHES.md`), the `kaf` binary with TUI and MCP, the GPUI desktop app launched by `kaf desktop`, `kaf doctor`, exit codes, and the release workflow.
> Not (fully) done: `--timeout` and `cluster info` from RFC 0002; MSK cluster lookup; M3 (onboarding verified on real cloud accounts) is not claimed. Interactive testing of the desktop app has covered Linux/Wayland only (RFC 0003). The open questions below are mostly still open or decided inline.

## Summary

Rewrite kaf from scratch in Rust as one product with four front ends sharing one core:

| Front end | Entry point | Purpose |
|-----------|-------------|---------|
| CLI | `kaf <verb> ...` | Today's kaf, same muscle memory, scriptable output |
| TUI | `kaf ui` | k9s-style interactive explorer in the terminal |
| Desktop app | `kaf desktop` | Native GPUI browser for messages, consumer groups and schemas (RFC 0003) |
| MCP | `kaf mcp` | Lets AI agents inspect (and, if allowed, operate) clusters |

First-class, near-zero-effort setup for Confluent Cloud, Redpanda Cloud and Amazon MSK
(RFC 0002), on top of everything kaf already supports.

## Motivation

kaf is liked because it is small, fast and feels like `kubectl`/`docker` for Kafka.
The Go code base (~4.5k lines) has aged:

- **Global mutable state.** Flags, config, the schema cache and the proto registry are
  package globals shared across cobra commands (`currentCluster`, `protoType`, `reg`...).
  Commands cannot be reused as a library, tested in isolation, or driven from a TUI/GUI.
- **`errorExit` everywhere.** Library-level code calls `os.Exit`, including inside
  goroutines. No structured errors, no cleanup, no hints.
- **Output is only tabwriter text.** No `-o json` for most commands, so scripting means
  parsing tables.
- **Protocol and correctness bugs.** The full list, verified against the sarama
  source, is in [the kaf 0.2 audit](../kaf-0.2-audit.md). Highlights:
  - `produce` without `-k` sends an empty, non-null key, so **all keyless records go
    to one partition** (P1); tombstones are impossible (P2).
  - `topic add-config` uses non-incremental AlterConfigs and **resets all other topic
    configs** (T1); `rm-config` writes back defaults and sensitive values (T2).
  - `consume` without `-f` and `query` can **hang forever** (C1, C2).
  - `group commit` joins the group with a fake member and silently defaults to
    partition 0 (G1, G2); lag is wrong for uncommitted partitions (G5).
  - `security-protocol: SSL` without a `TLS:` block connects in **plaintext**;
    SCRAM can be downgraded to PLAIN (S1, S2); the config file is world-readable (S5).
- **Duplicated, ad hoc TLS/SASL setup** and a process-wide singleton token provider.
- **Templates are Go templates + sprig**, a Go-only dependency we can't carry over 1:1.

A rewrite (rather than refactor) is justified because we also want a TUI, a GUI and an
MCP server. All of them need a clean, async, embeddable core, which the current
structure cannot provide.

## The kaf vibe (design principles)

These are requirements, not aspirations. Reviews should reject changes that violate them.

1. **Zero config to start.** With no config file, kaf talks to `localhost:9092`.
   `kaf topics` must work on a fresh machine with a local broker.
2. **Muscle memory is preserved.** Every kaf 0.2 command and flag keeps working or
   fails with a message naming its replacement (RFC 0002 has the parity table).
3. **kubectl-like verbs and nouns.** `kaf topics`, `kaf topic describe X`,
   `kaf groups`, `kaf group describe X`, `kaf config use-cluster X`.
4. **Unix pipes are first class.** `produce` reads stdin, `consume` writes stdout,
   diagnostics go to stderr, `json-each-row` round-trips between them.
5. **Human output by default, machine output on request.** Every listing/describe
   command supports `-o table|json|yaml` (plus `json-each-row` for records).
6. **Fast.** Startup under 20 ms; `kaf topics` on a local broker under 100 ms.
   Single static CLI binary, no runtime dependencies, no JVM, no C toolchain to build.
   Measurements, the release profile and how to reproduce them: [performance](../performance.md).
7. **Safe by default.** Destructive operations confirm on a TTY, support
   `--dry-run` where meaningful, and never print secrets.
8. **Slick.** The TUI and the native app are best in class in look, feel and speed
   (RFC 0003 quality bar). Polish is a feature, reviewed like correctness.
9. **Helpful failures.** Errors say what failed, why, and what to try
   ("SASL authentication failed. Redpanda Cloud uses SCRAM-SHA-256; this cluster is
   configured for PLAIN. Run `kaf doctor`.").

## Goals

- Kubernetes is first class: discover Strimzi/Redpanda/CFK clusters from the kube
  context and connect through built-in tunnels with zero manual setup (RFC 0007).
- Feature parity with kaf 0.2 (RFC 0002, parity table), fixing the bugs above.
- One-command onboarding for Confluent Cloud, Redpanda Cloud, Amazon MSK (incl.
  Serverless and IAM), Azure Event Hubs, and local/self-hosted clusters.
- `kaf doctor`: step-by-step connectivity diagnosis (DNS → TCP → TLS → SASL →
  ApiVersions → Metadata → ACL probes).
- Reads existing `~/.kaf/config` files unchanged.
- Shared core used by CLI, TUI, GUI and MCP; no front end talks to Kafka directly.
- First-class Schema Registry (Confluent and Redpanda): browse/manage schemas and
  decode/encode Avro, Protobuf and JSON Schema in every front end, including
  header-based and GUID schema IDs and contexts (RFC 0005).
- Partitioning that matches whatever client wrote the data, and explains itself
  (RFC 0006).
- Linux, macOS, Windows; x86_64 and aarch64.

## Non-goals (for 1.0)

- Kerberos/GSSAPI authentication (kaf 0.2 never exposed it). Revisit on demand.
- Managing Kafka Connect, ksqlDB, or cloud control planes beyond what onboarding
  needs (listing clusters, fetching bootstrap URLs, creating credentials).
- ACL management and quotas (candidates for 1.x).
- Being a general-purpose Rust Kafka client library. `kaf-client` is internal
  (`publish = false`) until it proves itself.
- Load generation/benchmarking beyond `produce --repeat`.

## Architecture

> Amended by RFC 0007: everything is in-process (no RPC layer, no server);
> unreachable clusters are tunneled inside the client (Kubernetes port-forward, SSH).
> The crate list there supersedes the one below.

```
                ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐
 front ends     │ kaf-cli  │ │ kaf-tui  │ │ desktop  │ │ kaf-mcp  │
                └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘
                     └────────────┴─────┬──────┴────────────┘
                                ┌───────▼────────┐
 domain                         │    kaf-core    │  operations, typed results,
                                │                │  config/profiles, onboarding
                                └──┬─────────┬───┘
                        ┌──────────▼──┐   ┌──▼──────────┐
 infrastructure         │ kaf-client  │   │  kaf-codec  │  schema registry,
                        │ (wire, auth)│   │             │  avro/proto/json/msgpack
                        └─────────────┘   └─────────────┘
```

### Workspace layout

```
Cargo.toml                 workspace, shared lints/deps, edition 2024
crates/
  kaf-client/              facade over the Kafka engine (krafka, see below): connect,
                           TLS, SASL, metadata, produce, fetch, groups, admin APIs;
                           plus step-wise probes for `kaf doctor`
  kaf-codec/               Schema Registry client + decoders/encoders
  kaf-core/                Config, cluster profiles, onboarding providers, high-level
                           operations (list topics, describe group with lag, reset
                           offsets plan/apply, consume streams...) returning typed data
  kaf-cli/                 `kaf` binary: clap, renderers, prompts, completion
  kaf-tui/                 ratatui app, linked into `kaf ui`
  kaf-mcp/                 MCP server, linked into `kaf mcp`
  kaf-design/              design tokens used by the TUI (RFC 0003); the desktop app has its own palette
  kaf-app-gpui/            GPUI desktop app, packaged as `kaf-desktop` (RFC 0003)
crates/xtask/              release archives, package files, man pages and completions (see docs/releasing.md)
docs/                      RFCs (this directory)
```

The `kaf` binary contains CLI, TUI and MCP (cargo features `tui`, `mcp`, `aws`,
all default-on). `kaf desktop` launches `kaf-desktop` as a separate process so the
CLI stays small and has no graphics dependencies. In a workspace build it can run
the adjacent `kaf-app-gpui` binary instead. Both executables link the same core.

### Core API shape

`kaf-core` exposes an async API with plain data in and out; front ends only render.

```rust
let cluster = Cluster::connect(&profile).await?;          // lazy, cheap to clone
let topics: Vec<TopicSummary> = cluster.topics().list(ListTopics::default()).await?;
let group: GroupDetail = cluster.groups().describe("dispatcher", WithLag::Yes).await?;
let plan: OffsetResetPlan = cluster.groups()
    .plan_reset("dispatcher", &["orders"], ResetTo::Timestamp(ts)).await?;
cluster.groups().apply_reset(&plan).await?;               // front ends confirm in between
let mut stream = cluster.consume(ConsumeSpec { .. }).await?;  // impl Stream<Item = Result<Record>>
```

Rules:

- No printing, no prompts, no `process::exit` below the front-end crates.
- All result types are `serde::Serialize` (drives `-o json/yaml`, MCP, GUI state).
- Mutations are split into *plan* and *apply* where the effect is not obvious
  (offset resets, config changes, partition reassignment), so every front end can show
  a preview and ask for confirmation.
- Every operation takes a deadline; cancellation via dropping the future or a
  `CancellationToken` for streams.

### Runtime, errors, logging

- `tokio` multi-threaded runtime; `kaf-cli` uses a current-thread runtime for plain
  commands to keep startup cheap.
- Libraries: `thiserror` enums with Kafka error codes preserved. CLI: `miette`-style
  rendering with hints. Exit codes: 0 ok, 1 error, 2 usage, 3 not found, 4 auth,
  5 partial failure. (Implemented in `kaf-cli/src/exit.rs`, 2026-12: 3 for a missing
  topic/group/registry subject, 4 for authentication or authorization failures, 5 for
  `groups`/`group describe` results that are incomplete; errors keep their code when a hint
  is added to the message. `miette` rendering is not used: plain `error:`/`hint:` lines.)
- `tracing`; `-v` = debug, `-vv` = protocol trace (request/response summaries,
  secrets redacted).

## Kafka client decision

**librdkafka / `rdkafka` is rejected.** It brings a C build (cmake, OpenSSL/cyrus-sasl
for static builds, painful cross-compiles and Windows), an opaque string-config API,
and the Rust `AdminClient` (0.40) lacks list/describe groups, list offsets,
incremental alter configs, offset delete and reassignments, all of which kaf needs.
Nothing in kaf 1.0 links librdkafka, including as a fallback.

### Pure-Rust candidates (surveyed 2026-12-08)

| Crate | State | Fit for kaf |
|-------|-------|-------------|
| **krafka** 0.33 (MIT/Apache-2.0) | Created Feb 2026, ~45 releases, very active; ~127k lines; one main author (≈500 of ≈510 commits), 35 stars | Producer (idempotent default, transactions), consumer (classic + KIP-848), share groups, and an `AdminClient` covering everything kaf needs: list/describe groups, `consumer_group_lag`, list/alter/delete group offsets, incremental alter configs, create partitions, reassignments, delete records, describe log dirs/cluster/features, ACLs, SCRAM users, quotas. rustls TLS/mTLS, SASL PLAIN/SCRAM/OAUTHBEARER, built-in OIDC client credentials, MSK IAM (feature `aws-msk`). Murmur2 + KIP-794 sticky partitioner, custom partitioner trait. In-process fake broker for tests. Tested against Redpanda. **Officially supports Apache Kafka 3.9+**. |
| **kafka-protocol** 0.18 | Mature codec crate, all APIs and versions, compression | Codecs only: we would write connections, routing, retries, fetch, group membership ourselves |
| **rskafka** 0.6 | Last release Mar 2025 | No consumer groups, minimal admin |
| **samsa** 0.1, **kafka**/**rustfs-kafka** | Small, inactive or sync-first | Not viable |

### Decision (proposed)

**Use krafka as the engine behind a kaf-owned facade** (`kaf-client`), with
`kafka-protocol` as the fallback.

- `kaf-client` exposes only what kaf needs (connect, metadata, produce, fetch,
  admin calls, group APIs) as kaf types. krafka types never leak into `kaf-core` or
  front ends, so the engine can be replaced without touching CLI/TUI/GUI/MCP.
- Pin krafka to an exact version; upgrade deliberately. Upstream fixes rather than
  forking where possible.
- `kaf doctor` needs step-by-step visibility (DNS, TCP, TLS, SASL, ApiVersions)
  that a high-level client may not expose. Doctor implements those steps itself
  (tokio + rustls + `kafka-protocol` codecs for SaslHandshake/ApiVersions), which
  also gives us that machinery if we ever have to leave krafka.

### Spike before accepting (part of M1, ~1 week)

Using krafka through the facade, verify against real clusters:

1. Confluent Cloud (PLAIN), Redpanda Cloud (SCRAM-256), MSK provisioned (IAM, and a
   2.8/3.x cluster), MSK Serverless, Event Hubs, local Kafka 4.x and Redpanda.
2. **Older brokers.** krafka targets 3.9+. kaf must at least list/describe/consume/
   produce on 2.8 and 3.x (still common on MSK and self-hosted). Measure what breaks;
   fixing it upstream is acceptable, abandoning those users is not.
3. Every admin call in the RFC 0002 parity table, incl. KIP-848 group describe.
4. Consume semantics kaf needs: assign-without-group, seek by offset/timestamp,
   stop at high watermark, `read_committed`, raw access to headers and key/value bytes.
5. Startup cost and binary size (`ring` needs a C compiler; `aws-msk` pulls
   `aws-lc-sys`/CMake — check static musl and Windows builds in CI).

**Outcome of item 2 (2026-12-08, see [broker-compat.md](../broker-compat.md)):** kaf was run
against Apache Kafka 2.1, 2.3, 2.4, 2.8, 3.0, 3.4, 3.6, 3.7 and Redpanda 23.1 and 23.3
(integration suites plus a smoke test of every CLI command). krafka needs no fork: from
Kafka 2.4 everything works, 2.2–2.3 lose `group delete-offsets` (and 2.3's LeaveGroup is
unreliable), 2.1 also loses `consume -g` and topic config changes. Defects found were
kaf's own and are fixed in kaf: DescribeCluster fallback to Metadata (Redpanda ≤ 23.3,
Kafka < 2.8), `-1` partition/replica defaults before 2.4, a 30 s timestamp lookup past
the log end before 3.0, `kaf doctor` against brokers before 2.4, and "needs Kafka X.Y+"
messages for missing APIs. Three krafka issues are drafted in
`docs/upstream/` (timestamp lookup retry, DescribeCluster fallback, default RF).

Exit: if any of 1–4 fails in a way we can't fix upstream within the spike, switch to
our own client on `kafka-protocol` (scope recorded in the appendix below).

### Appendix: own client on kafka-protocol (fallback scope)

tokio TCP + `tokio-rustls` (`rustls-platform-verifier` for OS trust store), pipelined
requests, per-broker pools, ApiVersions negotiation; SASL PLAIN/SCRAM/OAUTHBEARER/
MSK IAM (`aws-msk-iam-sasl-signer`) with KIP-368 re-auth; metadata cache with
error-driven refresh; leader-routed produce/fetch/list-offsets; FindCoordinator for
group APIs; fan-out `ListGroups`; classic-protocol group member (Join/Sync/
Heartbeat/Leave, range assignor) for `consume -g`; admin APIs listed in RFC 0002.

## Codecs and Schema Registry

First-class; specified in **RFC 0005**: Confluent and Redpanda Schema Registry,
prefix (ID and GUID) and header-based schema IDs, contexts, data contracts,
Avro/Protobuf/JSON Schema, `kaf schema` commands.

## Produce and partitioning

Specified in **RFC 0006**: Java-compatible default, named partitioners matching other
clients, per-cluster default, `kaf topic partition-for` and key-routed lookups.

## Security

- Config written with mode `0600`; warn if an existing config is group/world readable.
- Secrets may be stored inline (compatible), as `env:NAME`, `cmd:...` (e.g.
  `op read ...`), or in the OS keychain (`keyring:`). Onboarding defaults to the
  keychain where available.
- Secrets are redacted in logs, `-o json` output of config commands, error messages
  and MCP responses. Sensitive topic configs stay masked as returned by the broker.

## Testing

- Unit tests per crate; protocol round-trip tests for every request type we use.
- Integration tests with `testcontainers` against Apache Kafka 4.x (KRaft), Apache
  Kafka 3.x, and Redpanda (latest), with an auth matrix: plaintext, TLS, mTLS,
  SASL PLAIN, SCRAM-256/512, OAUTHBEARER (with a mock IdP).
- CLI golden tests (`assert_cmd` + `insta` snapshots) for every command and output
  format; json-each-row compatibility tests against kaf 0.2 output fixtures.
- TUI snapshot tests via ratatui's `TestBackend`; desktop view tests via GPUI's
  `TestAppContext`; MCP tests via an `rmcp` client.
- Nightly cloud smoke tests (Confluent Cloud, Redpanda Cloud, MSK Serverless) with CI
  secrets; skipped locally.
- `cargo clippy -D warnings`, `cargo deny` (licenses, advisories), MSRV pinned.

## Distribution and migration

**Version decision (2026-12-13).** The Rust rewrite is the first stable release after
the 0.2 series. It ships as `v1.0.0`, not a second major release.

- Binary name stays `kaf`; version `1.0.0`. Config path stays `~/.kaf/config`
  (env `KAF_CONFIG` overrides; XDG path considered, see open questions).
- Release (amended 2026-12, implemented in `.github/workflows/release.yml`,
  `publish.yml`, `crates/xtask`, `packaging/`; see [releasing](../releasing.md)): GitHub
  releases (static musl Linux x86_64/aarch64, macOS universal, Windows x86_64) with man
  pages, shell completions and `SHA256SUMS`, shell and PowerShell installers, Homebrew
  tap, AUR `kaf-bin`, Krew, `cargo binstall`, and a distroless multi-arch container image.
  **Deviation:** a hand-written workflow and `xtask` instead of cargo-dist (the Krew
  manifest fixes the archive names and layout; man pages, completions and the universal
  binary go into the archives; see "Why not cargo-dist" in the releasing guide).
  **Deviation:** `cargo install kaf` from crates.io is not possible while the workspace
  crates are internal (open question 5); `cargo install --git` and `cargo binstall`
  work. The desktop release targets are a Linux x86_64 AppImage and a universal
  macOS disk image containing `Kaf.app`. No Windows desktop package is built.
- The Go code stays on the branch until CLI parity (M2), then `cmd/`, `pkg/`,
  `go.mod` and `godownloader.sh` are deleted. The last Go release is tagged
  `v0.2.14` and remains installable.
- `kaf 0.2 → 1.0` migration notes for the intentional behavior changes (partitioner
  default, header filter semantics, templates, ...): [migrating-from-0.2](../migrating-from-0.2.md)
  (a page of its own instead of the README, since the list grew past "a few").

## Milestones

| | Milestone | Exit criteria |
|-|-----------|---------------|
| M0 | RFCs accepted | 0001–0004 Accepted, open questions resolved or deferred |
| M1 | Client foundation | krafka spike passed (or fallback chosen); connect + TLS + SASL (PLAIN/SCRAM/OAuth/IAM), metadata; `kaf nodes`, `kaf topics`, `kaf doctor` against all test clusters |
| M2 | CLI parity | every row of the RFC 0002 parity table green; Go code removed |
| M3 | Cloud onboarding | `kaf config add` flows for Confluent, Redpanda, MSK verified on real accounts |
| M4 | MCP | `kaf mcp` with read tools, write tiers, install helpers |
| M5 | TUI | `kaf ui` screens per RFC 0003 |
| M6 | Desktop app | `kaf desktop` launches the GPUI app with topics, messages, groups and schemas (RFC 0003) |
| M7 | 1.0 release | packaging, docs, migration notes |

M4, M5 and M6 can run in parallel once M2's core API is stable.

## Open questions

1. Accept krafka behind a facade (pending the M1 spike), with `kafka-protocol` as the
   fallback. rdkafka is out (decided 2026-12-08).
2. **Decided 2026-12-12:** one `kaf` binary with TUI and MCP built in, plus a
   separate `kaf-desktop` executable launched by `kaf desktop`.
3. Keep `~/.kaf/config` only, or also honor `$XDG_CONFIG_HOME/kaf/config.yaml`?
4. Minimum supported broker: **Kafka 2.4+ (decided 2026-12-08, measured)**. The proposed
   2.1 baseline (KIP-896, the Java clients' floor) is not reachable with krafka, which
   speaks JoinGroup v4+ (2.2), IncrementalAlterConfigs (2.3) and OffsetDelete (2.4); on
   2.1–2.3 kaf degrades with explicit "needs Kafka X.Y+" errors rather than failing
   obscurely. Redpanda 23.2+ in full (23.1 lacks DeleteRecords). See
   [broker-compat.md](../broker-compat.md).
5. Do we publish `kaf-client` to crates.io eventually?
6. License stays Apache-2.0 (assumed).
