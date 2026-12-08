# RFC 0007: kaf API (ConnectRPC), `kaf serve` and Kubernetes

- Status: Draft
- Created: 2026-12-08
- Depends on: RFC 0001; amends its architecture section

## Summary

All of kaf's functionality is defined once as a **protobuf API** (`kaf.v1`) served
over **ConnectRPC**. Every front end (CLI, TUI, app, MCP) talks to a `Backend`
handle that is either **in-process** (direct async calls, no serialization) or
**remote** (Connect client to a `kaf serve` instance, e.g. inside Kubernetes). Front
ends cannot tell the difference.

This makes Kubernetes a first-class environment: Kafka clusters on Kubernetes are
usually reachable only from inside the cluster, so kaf runs a server there and the
laptop front ends connect to it, with the tunnel set up automatically.

## Why ConnectRPC

- One schema (protobuf) for every front end, the server and third parties; `buf lint`
  and `buf breaking` keep it honest.
- Connect serves **Connect, gRPC and gRPC-Web from one endpoint**: `curl` with JSON
  works, `grpcurl`/`buf curl` work (reflection), and a future browser UI can call it
  directly (connect-web) without a proxy.
- Works over HTTP/1.1 (proxies, port-forwards, ingresses) and HTTP/2.
- `connectrpc` 0.9 (Rust, connectrpc.org) passes the Connect conformance suite;
  messages via `buffa`. Pre-1.0: pin versions.

## The in-process question

`connectrpc` generates server traits whose methods receive *views* over encoded
request bytes (`OwnedView<FooRequestView>`), and a concrete client struct. Calling the
generated server trait in-process would encode every request, and wrapping the tower
service in-memory would also serialize every response, including record streams.
So we add one thin hand-written layer:

```
         CLI   TUI   App   MCP                     (front ends)
           \    |     |    /
            Arc<dyn Backend>                        kaf-api: trait Backend,
             /            \                         owned buffa message types
   LocalBackend          RemoteBackend
   (kaf-core)            (generated Connect client)
       │                       │ HTTP: Connect / gRPC / gRPC-Web
       │                ┌──────▼───────┐
       │                │  kaf serve   │  ConnectAdapter: impls the generated
       │                │              │  service traits, view → owned, delegates
       │                └──────┬───────┘  to its own LocalBackend
       ▼                       ▼
   kaf-client (krafka facade) → Kafka
```

- `trait Backend` (in `kaf-api`) has one async method per RPC, taking and returning
  the **owned** buffa message types; server-streaming RPCs return
  `BoxStream<Result<Msg, ApiError>>`.
- **LocalBackend** (`kaf-core`) implements it directly on top of `kaf-client`.
  In-process calls are plain function calls: no encoding, no HTTP, no copies of
  record payloads (`bytes::Bytes` end to end).
- **RemoteBackend** implements it with the generated Connect client.
- **ConnectAdapter** (in `kaf-server`) implements the generated server traits by
  converting the request view to the owned message (requests are small) and calling
  a `LocalBackend`. Because it must implement every generated method, adding an RPC
  to the proto fails compilation until all three implementations handle it.
- Protobuf messages are the domain types at the API boundary. krafka types stay
  inside `kaf-client`; `kaf-core` maps them to `kaf.v1` messages.
- Code generation in `build.rs` with `connectrpc-build`, fed a descriptor set
  compiled by `protox` (pure Rust), so building kaf needs no `protoc` or `buf`.
  `buf` is used only in CI for lint and breaking-change checks.

## API shape (`proto/kaf/v1/`)

| Service | RPCs (initial) |
|---------|----------------|
| `ClusterService` | `GetCluster`, `ListBrokers`, `DescribeBroker`, `Diagnose` (doctor, server-stream of steps) |
| `TopicService` | `ListTopics`, `DescribeTopic`, `CreateTopic`, `DeleteTopics`, `AlterTopicConfig`, `CreatePartitions`, `DeleteRecords`, `PartitionFor`, `PartitionCheck` |
| `GroupService` | `ListGroups`, `DescribeGroup`, `PlanOffsetReset`, `ApplyOffsetReset`, `DeleteGroup`, `DeleteGroupOffsets`, `TopicLag` |
| `RecordService` | `Consume` (server-stream), `Produce` (unary batch), `ProduceStream` (client-stream), `GetRecord` |
| `SchemaService` | subjects, versions, get by ID/GUID, register, check, compat, mode, delete, contexts (RFC 0005) |
| `ProfileService` | `ListClusters` (configured profiles, no secrets), `GetServerInfo` (version, access tier, capabilities) |

Conventions: every request carries an optional `cluster` (profile name; default =
server's default); list RPCs paginate (`page_size`, `page_token`); mutations
with non-obvious effects are plan/apply pairs or take `dry_run`; errors use Connect
codes plus a `kaf.v1.ErrorDetail` (Kafka error code, hint, docs link).

Records: key/value/header values are `bytes` plus optional decoded representation
(`DecodedValue`: JSON text, format, schema reference per RFC 0005). Null and empty are
distinct (`optional bytes`).

**Consume and the browse model.** `Consume` takes a spec (topic, partitions, start
position per partition, end condition: `follow` / `snapshot-end` / count / time,
filters, decode options, isolation). Seeking in the TUI/app cancels the stream and
starts a new one with new start positions; the server never keeps per-client
browsing state. Each streamed batch includes per-partition positions so a client can
resume exactly.

## `kaf serve`

Same binary. Serves Connect/gRPC/gRPC-Web, gRPC health (`connectrpc-health`),
reflection, MCP over Streamable HTTP (RFC 0004, same access tiers), and `/metrics`.

```sh
kaf serve                                  # 127.0.0.1:7820, current cluster, read tier
kaf serve --listen 0.0.0.0:7820 --clusters prod,staging --allow-write
```

- **Access tiers** `read` / `write` / `admin`, as in RFC 0004, enforced in the
  server per RPC; `GetServerInfo` tells clients the tier so front ends hide actions
  they can't perform.
- **Client authentication:** none on loopback; otherwise required, one of bearer
  tokens (static), OIDC (JWT validation), or Kubernetes ServiceAccount tokens
  (TokenReview). TLS via rustls (file or Kubernetes secret mount).
- Kafka credentials live only on the server (mounted secrets / env); remote clients
  never see them.
- Stateless (except caches), so several replicas behind a Service just work.

### Front ends against a server

```sh
kaf --server https://kaf.internal.example.com topics
kaf config add-server prod-k8s --url https://kaf.internal.example.com --token-cmd '...'
kaf ui -c prod-k8s
```

A config entry can be a Kafka cluster (as before) or a **server** (`server:` URL plus
client auth). Selecting a server-backed entry switches the `Backend` to
RemoteBackend; nothing else changes. Feature parity is guaranteed because both paths
implement the same trait.

## Kubernetes

Goal: from a laptop with a working kubeconfig, **`kaf -c k8s/<ns>/<cluster> topics`
just works**, no kubectl, port-forward or manual secrets.

### Discovery

`kaf` uses the kubeconfig (via `kube-rs`, no kubectl needed) and discovers Kafka
clusters from operator CRDs in the current context:

| Operator | Resource | What kaf reads |
|----------|----------|----------------|
| Strimzi | `kafkas.kafka.strimzi.io`, `kafkausers.kafka.strimzi.io` | listeners + bootstrap from `.status.listeners`, cluster CA secret, KafkaUser SCRAM/TLS secrets |
| Redpanda Operator | `redpandas.cluster.redpanda.com` | Kafka/SR listeners, TLS and SASL config, superuser/user secrets |
| Confluent for Kubernetes | `kafkas.platform.confluent.io` | listeners, TLS, credentials secrets |
| Plain `kaf serve` deployments | Services labeled `app.kubernetes.io/name=kaf` | server URL |

`kaf k8s ls` lists what it finds across namespaces; `kaf config add k8s` (wizard,
also `kaf config add` → "Kubernetes") creates entries named `k8s/<ns>/<name>`.
The user picks which KafkaUser/credentials to use; kaf stores a reference to the
Secret, not the secret itself.

### Connectivity modes (chosen automatically, overridable)

1. **Direct** — the cluster has an external listener reachable from the laptop
   (LoadBalancer/NodePort/ingress): kaf connects directly, credentials read from the
   Secret at connect time.
2. **Tunnel to an existing `kaf serve`** — kaf port-forwards to the kaf Service
   through the Kubernetes API (kube-rs, no kubectl) and uses RemoteBackend.
3. **Ephemeral server** — no external listener and no kaf server installed: kaf
   starts a short-lived `kaf serve` pod in the namespace (like `kubectl debug`),
   with the cluster's internal bootstrap and the chosen credentials mounted from the
   Secret, port-forwards to it, and deletes it on exit (TTL + owner cleanup as a
   safety net). Requires RBAC to create pods/port-forward in that namespace; kaf
   checks with SelfSubjectAccessReview first and explains what's missing.

Kafka's advertised listeners are why a plain port-forward to a broker doesn't work
(clients get redirected to in-cluster broker addresses); running kaf inside the
cluster sidesteps that completely.

### Installing a permanent server

- Container image `ghcr.io/birdayz/kaf` (multi-arch, distroless, non-root,
  read-only rootfs), same binary.
- Helm chart `charts/kaf` and plain manifests: Deployment, Service, ServiceAccount,
  optional Ingress/Gateway route, NetworkPolicy, PodDisruptionBudget;
  `values.yaml` maps directly to cluster profiles (bootstrap + Secret refs).
- `kaf k8s install [--namespace ns] [--cluster strimzi/my-cluster]` renders and
  applies the same manifests (`--dry-run` prints YAML).
- Readiness/liveness via gRPC health; Prometheus metrics; JSON logs.

### kubectl plugin

`kubectl kaf ...` (binary also installed as `kubectl-kaf`, distributed via Krew)
defaults to the current kube context/namespace.

### TUI and app

Clusters view groups entries by source (config, Kubernetes context, servers). The
header shows the kube context and namespace (like k9s), and connection mode
(direct / tunnel / ephemeral).

## Crates (amends RFC 0001)

```
proto/kaf/v1/*.proto
crates/
  kaf-api/       generated buffa messages + Connect stubs, trait Backend, ApiError,
                 RemoteBackend (Connect client)
  kaf-client/    krafka facade (unchanged)
  kaf-codec/     Schema Registry & decoders (RFC 0005)
  kaf-core/      config/profiles, LocalBackend implementing Backend
  kaf-server/    ConnectAdapter, auth, tiers, health, MCP-over-HTTP mount
  kaf-k8s/       discovery, tunnels, ephemeral server, install
  kaf-mcp/       MCP tools implemented on top of Backend (local or remote)
  kaf-tui/, kaf-app/, kaf-design/
  kaf-cli/       `kaf` binary: CLI commands, `ui`, `mcp`, `serve`, `k8s`
```

## Open questions

1. Default port (proposed 7820) and image name.
2. Ephemeral server: acceptable default when nothing else works, or opt-in only?
3. Should `kaf serve` also offer a small built-in web UI later (connect-web), given
   the API makes it cheap?
4. Server auth for 2.0: bearer + Kubernetes TokenReview first, OIDC later?
