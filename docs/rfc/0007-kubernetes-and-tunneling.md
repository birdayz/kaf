# RFC 0007: Kubernetes and network tunneling (no server)

- Status: Accepted (implemented; open questions remain)
- Created: 2026-12-08
- Depends on: RFC 0001

> **Implementation status (2026-12).** Implemented: `k8s://` port-forward tunneling (`kaf-k8s`, `kaf-tunnel`), Strimzi/CFK discovery, system `ssh -W` tunnels, doctor tunnel steps and the kubectl/Krew plugin; see the implementation notes. Live Kubernetes tests run in CI.
> Not implemented: a built-in SSH client (system `ssh` by decision), automatic discovery without `config add` (open question). The desktop app (RFC 0003) uses the configured routes for Kafka and Schema Registry.

## Summary

kaf stays a **local, in-process tool**: CLI, TUI, desktop app and MCP (stdio) all link
`kaf-core` directly. There is no RPC layer and no server component.

Clusters that are not directly reachable (Kubernetes, private VPCs) are reached by
**tunneling inside kaf's own Kafka client**: every broker connection goes through an
in-process SOCKS5 endpoint that dials through a Kubernetes port-forward or an SSH
bastion. Goal: with a working kubeconfig, **`kaf -c k8s/<ns>/<cluster> topics` just
works**, with no kubectl, no port-forward commands and nothing deployed in the cluster.

## Decision history

- 2026-12-08: An earlier draft proposed a ConnectRPC API (`kaf.v1`), a `kaf serve`
  server and in-cluster ephemeral pods. **Rejected** for 1.0:
  - kaf's appeal is one local binary; a server adds a schema, three implementations
    per operation (local, remote, adapter), server auth, access tiers and deployment.
  - The main extra use case (shared server with central credentials and a web UI) is
    what Redpanda Console and AKHQ already do.
  - The reachability problem it solved is solved more simply below.
- Plain TCP proxies / `kubectl port-forward` to the bootstrap service were rejected
  because of advertised listeners: after bootstrapping, clients connect to the
  brokers' advertised addresses (in-cluster DNS names), which a single forwarded port
  cannot serve without rewriting Metadata/FindCoordinator responses.

## In-process API discipline

`kaf-core` exposes an async Rust API (plain data in and out, `serde`-serializable
results, `Stream`s for records, no callbacks or UI types) used by every front end.
This keeps a future RPC layer possible without a rewrite, but none is planned.

## Tunneling design

kaf's client (krafka) supports a SOCKS5 proxy for all broker connections and passes
the **broker hostname** to the proxy (remote resolution via `tokio-socks`). kaf
starts a SOCKS5 listener on `127.0.0.1:<random>` inside the process and points the
client at it. For each `CONNECT host:port` it decides how to dial:

| `via` | How a connection to `host:port` is made |
|-------|-------------------------------------------|
| (none) | direct TCP (no SOCKS listener is started) |
| `k8s://[context]/[namespace]` | resolve `host` to a pod (below), open a port-forward stream to `pod:port` through the Kubernetes API (kube-rs, WebSocket/SPDY), splice |
| `ssh://[user@]bastion[:port]` | `ssh -W host:port bastion` with the system `ssh` (reuses `~/.ssh/config`, agent, keys, `ProxyJump`; see open question 1) |
| `socks5://host:port` | external SOCKS5 proxy (e.g. `ssh -D`, corporate proxy), no local listener needed |

Because the client still connects to the *original* hostname, **TLS hostname
verification and SNI work unchanged**, which a forwarded `localhost:port` would break.

### Mapping broker hostnames to pods (`k8s://`)

Broker addresses on Kubernetes are almost always per-pod DNS names of a headless
Service: `<pod>.<service>.<namespace>.svc[.cluster.local]`.

1. Parse `<pod>.<service>.<namespace>`; verify the pod exists and backs the service
   (EndpointSlices, matching `hostname` + `subdomain`).
2. Otherwise, if `host` is `<service>.<namespace>.svc...` (bootstrap / ClusterIP),
   pick a ready pod behind the Service and map the Service port to the target port.
3. Otherwise fail with a clear message naming the address and what was tried.

Covers Strimzi (`<cluster>-kafka-<id>.<cluster>-kafka-brokers.<ns>.svc`, and node
pools `<cluster>-<pool>-<id>...`), the Redpanda Operator / Helm chart
(`<name>-<n>.<name>.<ns>.svc.cluster.local`), Confluent for Kubernetes and plain
StatefulSets. Port-forward streams are multiplexed per pod and reconnected on pod
restarts.

### Configuration

```yaml
clusters:
  - name: k8s/kafka/my-cluster
    brokers: [my-cluster-kafka-bootstrap.kafka.svc:9093]
    via: k8s://prod-eu/kafka            # context/namespace; empty = current
    security-protocol: SASL_SSL
    SASL:
      mechanism: SCRAM-SHA-512
      username: my-user
      password: k8s-secret:kafka/my-user#password   # read at connect time
    TLS:
      cafile: k8s-secret:kafka/my-cluster-cluster-ca-cert#ca.crt
  - name: msk-private
    brokers: [b-1.prod.abc123.c2.kafka.eu-west-1.amazonaws.com:9098]
    via: ssh://ec2-user@bastion.example.com
```

Global flag `--via` (env `KAF_VIA`) overrides per invocation; `--via direct` disables a
configured tunnel. Secret references (`k8s-secret:ns/name#key`)
join `env:`, `cmd:` and `keyring:` (RFC 0002); secrets are never copied into the config.

## Kubernetes discovery and onboarding

kaf reads the kubeconfig (kube-rs) and discovers clusters from operator resources:

| Operator | Resources | What kaf reads |
|----------|-----------|----------------|
| Strimzi | `kafkas.kafka.strimzi.io`, `kafkanodepools`, `kafkausers` | listeners/bootstrap from `.status.listeners`, auth type per listener, cluster CA secret, KafkaUser SCRAM/TLS secrets |
| Redpanda Operator | `redpandas.cluster.redpanda.com`, `users.cluster.redpanda.com` | Kafka and Schema Registry listeners, TLS/SASL, user secrets |
| Confluent for Kubernetes | `kafkas.platform.confluent.io` | listeners, TLS, credential secrets |
| Unknown / Helm | Services with Kafka ports (9092/9093) | bootstrap only; user supplies auth |

- `kaf k8s ls [--all-namespaces]` lists discovered clusters and listeners.
- `kaf config add` → "Kubernetes" (and `kaf config add k8s`) picks context, cluster,
  listener (prefers internal listeners + tunnel, or an external listener if reachable)
  and credentials (KafkaUser list), then runs the doctor checks and saves the entry
  as `k8s/<ns>/<cluster>` with `via` and secret references.
- Schema Registry on Kubernetes (Redpanda's built-in SR, Confluent SR) is discovered
  where the operator exposes it and reached through the same tunnel. SR is HTTP, so
  the SR client dials through the same in-process dialer.
- Required RBAC: read the operator resources, `get` the referenced Secrets,
  `create` on `pods/portforward`. kaf checks with SelfSubjectAccessReview up front
  and names whatever is missing.
- `kaf doctor` reports the tunnel as a step (context reachable → pod resolved →
  port-forward opened) before TLS/SASL.

### kubectl plugin

The binary is also installable as `kubectl-kaf` (Krew). Invoked as `kubectl kaf`, it
defaults to the current kube context/namespace and discovered clusters, e.g.
`kubectl kaf topics` in a namespace with a single Kafka cluster. Behavior and
packaging: [docs/krew.md](../krew.md).

### TUI and desktop app

Save the cluster with `kaf config add k8s` before selecting it in `kaf ui` or
`kaf desktop`. For example, `kaf desktop --cluster k8s/kafka/my-cluster` uses the saved
`via` route for both brokers and Schema Registry. `--via` or `KAF_VIA` overrides
the route for **all** clusters in the desktop app. Grouping by source and showing
the kube context, namespace and connection path in the header remain design goals.

### Implementation notes (2026-12-08)

Decisions made while implementing, deviating from or refining the text above:

- **SOCKS5 listener auth.** The in-process listener on `127.0.0.1:<random>` requires a
  random per-process username/password (RFC 1929), so other local users can't borrow
  kaf's cluster access while it runs. CONNECT only; IPv4, IPv6 and domain targets.
- **One port-forward per Kafka connection**, not one multiplexed stream per pod. The
  Kafka client opens few long-lived connections, and kube's port-forward API gives one
  stream per port and request; resolving the pod for every new connection is what makes
  restarts work: a new connection after a broker pod restart maps to the new pod
  (verified: `kaf consume -f` kept receiving records across a restart of 2 of 3
  brokers). Errors reported on the port-forward error channel surface as read errors.
- **Address mapping** also covers short names resolved in the via namespace like
  in-cluster DNS search paths (`svc`, `svc.ns`, `pod.svc`, `pod.svc.ns`), custom
  cluster domains (anything after `.svc`), and brokers advertising pod IPs. Service
  ports map to target ports through EndpointSlices (named and numeric `targetPort`).
  Addresses outside the cluster fail with a hint instead of being dialed directly.
- **via syntax.** `k8s://` context names may contain `/` (EKS ARNs): the namespace is
  the part after the last `/`; `kaf config add k8s` always writes both explicitly.
  `socks5://[user:pass@]host:port` is passed to the Kafka client as its proxy (no
  local listener); the password is never printed.
- **SSH** runs one `ssh -W` process per connection (`-T -a -x`,
  `ExitOnForwardFailure=yes`, destination after `--`); `ControlMaster auto` in
  `~/.ssh/config` shares one SSH session. ssh's stderr becomes the error message.
  `KAF_SSH` overrides the binary. This resolves open question 1 for 1.0.
- **`k8s-secret:` references** are read with the via's kube context (current context
  otherwise); see "In-memory PEM" below for TLS settings.
- **Crates.** The port-forward dialer lives in `kaf-k8s` and implements
  `kaf_tunnel::Dialer`, so `kaf-tunnel` has no Kubernetes dependency.
- **Discovery** lists Strimzi listeners from `spec` joined with `status.listeners`
  (bootstrap from status; computed when not reconciled yet), the cluster CA unless a
  listener uses custom certificates, and KafkaUsers (SCRAM password secrets). Redpanda:
  the internal Kafka listener and Schema Registry from `clusterSpec` with chart
  defaults, users from `users.cluster.redpanda.com`; external listeners are not listed
  yet. CFK: internal/external endpoints from `status.listeners`, the CA from
  `spec.tls`, Schema Registry from `schemaregistries`; credentials are not discovered
  (JAAS files), `--username/--password` supply them. Plain Services: ports named
  `*kafka*`/`*broker*` or 9092–9094 (not controller/metrics/admin ports); a headless
  Service is folded into a ClusterIP Service with the same selector. CRDs that are not
  installed are skipped; forbidden lists become one warning naming the resources.
- **`kaf config add k8s [NS/]NAME`** is non-interactive (`--context`, `-n`,
  `--listener`, `--user`, `--username/--password`, `--name`, `--use`, plus the
  common `--force`, `--no-check`, `--secret-store`). It checks RBAC with
  SelfSubjectAccessReview (services get, endpointslices list, pods get,
  pods/portforward create, get on each referenced Secret) and names every missing rule,
  then saves and runs the connectivity check through the tunnel. Listener choice:
  internal before external, SCRAM/none before PLAIN before mTLS/OAuth. mTLS listeners
  use the Strimzi user's certificate Secret (see below).
- **`kaf doctor`** with a via runs Config → **Tunnel** (start the route, map every
  bootstrap server, e.g. `kafka-bootstrap.kafka.svc:9092 → pod kafka/kafka-2:9092`, and
  open one connection) → kaf client → probes. The raw DNS/TCP/TLS/SASL steps use direct
  sockets and are skipped; the client step covers them end to end.
- **Schema Registry through the tunnel:** `kaf_codec::registry::RegistryConfig` has a
  `proxy` (SOCKS5, host names resolved by the proxy) and `kaf doctor` uses it. Wiring it
  into `kaf schema` and record decoding (they build clients via
  `Profile::registry_client`, which does not know about started routes) is open.
- **Schema Registry through the tunnel.** The registry client takes the cluster's
  SOCKS5 endpoint (`socks5h`, so the proxy resolves in-cluster names and TLS still
  verifies the original host) from the same started route as the Kafka client: one
  tunnel per `via` per command. Routes start *lazily* (a local listener, no I/O)
  and load the kubeconfig on first use or `Route::ready()`, so a registry client can
  be built synchronously anywhere. Commands that need the registry (`schema`,
  `schemas`, consume/produce/query decoding and encoding) go through `Ctx::registry()`.
  A registry URL that is not an in-cluster address fails with a hint; `--via direct`
  disables the tunnel. Discovery reports a Redpanda or Confluent Schema Registry
  (and its CA); `config add k8s` writes the URL, the CA reference and, for Redpanda,
  the Kafka user as registry credentials (RFC 0002). Failures of the tunnel are
  appended to the command's error (`; tunnel: ...`).
- **In-memory PEM for `k8s-secret:`.** `TLS.cafile`, `TLS.clientfile` and
  `TLS.clientkeyfile` (and the registry's `TLS.cafile`) accept `k8s-secret:`
  references that are held in memory only (zeroized client key, redacted in
  `Debug`); nothing is written to disk. This supersedes the 0600 cache file of the
  first iteration. `clientfile` and `clientkeyfile` must be both files or both
  references. Strimzi mutual-TLS users (`user.crt`/`user.key` in the user Secret)
  are therefore supported by `config add k8s` (`--user` picks one).
- **kubectl plugin mode** (`kubectl-kaf` as `argv[0]`): current context/namespace,
  the single discovered cluster by default, `--context`/`--namespace` spellings (not
  after the `schema`/`schemas` subcommand or `--`, where `--context` is the Schema
  Registry context: use `--kube-context`/`--kube-namespace` there);
  see docs/krew.md. A "Kubernetes" entry in the interactive `kaf config add` wizard
  walks through context, cluster, listener and user.
- **Done in RFC 0011:** TUI grouping by provider (kube context). **Not done yet:** discovered clusters appearing without
  `config add` outside the plugin (open question 2), Schema Registry tools in
  `kaf mcp` (they can use `Profile::schema_registry_via`), Schema Registry client
  certificates from Secrets, discovery of Redpanda external listeners and of
  Confluent for Kubernetes credentials, OAuth/LDAP listeners in `config add k8s`.

## Crates (amends RFC 0001)

```
crates/
  kaf-client/   krafka facade; SOCKS5 configuration
  kaf-tunnel/   in-process SOCKS5 listener + dialers (direct, k8s port-forward, ssh)
  kaf-k8s/      kube-rs discovery, secret references, RBAC checks
  kaf-codec/    Schema Registry & decoders (RFC 0005)
  kaf-core/     config/profiles, operations API used by all front ends
  kaf-mcp/      MCP server (stdio)
  kaf-tui/, kaf-app-gpui/, kaf-design/
  kaf-cli/      `kaf` binary
```

## Open questions

1. Built-in SSH client (`russh`) vs. shelling out to the system `ssh` (`-W`/`-D`),
   which reuses users' existing SSH config, agents and jump hosts for free.
   Decided 2026-12-08: system `ssh -W` for 1.0; built-in later if needed.
2. Should discovered Kubernetes clusters appear automatically (no `config add`), like
   k9s contexts, under `k8s/<context>/<ns>/<name>`?
   [RFC 0011](0011-cluster-providers.md) makes Kubernetes a cluster provider (one per kube
   context, operators as kinds); discovered clusters appear without an import once providers
   are live (its phase 5).
