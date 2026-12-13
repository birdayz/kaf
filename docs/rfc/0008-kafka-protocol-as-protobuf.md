# RFC 0008: The Kafka protocol as generated protobuf

- Status: Deferred (2026-12-08)
- Created: 2026-12-08
- Depends on: RFC 0007

> **Deferred.** RFC 0007 dropped the RPC layer and `kaf serve` for 1.0, which removes the
> gateway use case. A `kaf raw <api>` debugging command built directly on the
> `kafka-protocol` crate (JSON in/out) remains a candidate for 1.x. The design below is
> kept for when an RPC/gateway layer is reconsidered.

## Summary

Generate protobuf definitions for the **entire Kafka protocol** from Apache Kafka's
upstream message specs (`clients/src/main/resources/common/message/*.json`), the
same source Kafka's Java client, `kafka-protocol` (Rust) and, via its DSL,
franz-go's `kmsg` are generated from. Expose them as a ConnectRPC service so every
Kafka API is callable through `kaf serve`, the CLI, TUI, app and MCP, with
JSON in and out.

This is a **second, lower layer** next to the curated `kaf.v1` API, not a
replacement:

| Layer | Package | Audience | Example |
|-------|---------|----------|---------|
| Curated | `kaf.v1` | front ends, users | `DescribeGroup` → lag per partition, members, plan/apply resets |
| Protocol | `kafka.protocol.v1` (generated) | power users, debugging, agents, gaps in the curated API | `Metadata`, `DescribeLogDirs`, `OffsetForLeaderEpoch` exactly as Kafka defines them |

## Why

- **Complete coverage on day one.** Any Kafka API, including new KIPs, is reachable
  as soon as we bump the spec version, before kaf has a curated command for it.
- **A Kafka gateway over HTTP.** Through `kaf serve` (RFC 0007), every Kafka API is
  reachable through one HTTP endpoint with Connect/gRPC/gRPC-Web and JSON. That
  sidesteps the advertised-listeners problem on Kubernetes and private networks,
  and makes Kafka scriptable with `curl`.
- **Debugging.** `kaf raw metadata '{"topics":[{"name":"orders"}]}' --broker 2
  --version 12` shows exactly what a broker answers.
- **Agents.** One MCP tool can issue any protocol request (tier-gated), so agents
  aren't limited to what we curated.

Spec facts (Kafka trunk, 2026-12-08): 203 JSON files, 95 API keys; request
`listeners`: 49 broker-only, 30 broker+controller, 12 controller-only, 4 none.
Primitive types: `int8`, `int16`, `uint16`, `int32`, `int64`, `float64`, `bool`,
`string`, `bytes`, `uuid`, `records`, arrays and structs.

## Generator (`xtask gen-kafka-proto`)

Input: upstream specs **vendored and pinned** to a Kafka release
(`proto/kafka/spec/4.x.y/*.json`, Apache-2.0, with NOTICE). Outputs:

1. `proto/kafka/protocol/v1/<api>.proto`: request, response and nested structs per API.
2. Rust conversions between the generated buffa messages and `kafka-protocol` crate
   types (which do the version-aware wire encoding), plus an API table: key, name,
   valid versions, routing, access tier.
3. A field-number lock file.

### Type mapping

| Kafka | Protobuf |
|-------|----------|
| `int8`, `int16`, `int32` | `int32` |
| `uint16` | `uint32` |
| `int64` | `int64` |
| `float64` | `double` |
| `bool` | `bool` |
| `string` | `string` (nullable ⇒ `optional string`) |
| `bytes` | `bytes` (nullable ⇒ `optional bytes`) |
| `uuid` | `string` (canonical UUID text; JSON-friendly) |
| `records` | `bytes` (raw record batches; decoding is the curated layer's job) |
| `[]T` | `repeated T`; nullable arrays get a wrapper message to keep null ≠ empty |
| struct / `commonStructs` | nested message (named after the Kafka struct; prefixed with the API name on collision) |
| field present only in some versions | `optional`, so "not set" differs from the default value |
| tagged fields | ordinary fields (the version decides tagged vs not on the wire) |

Names: Kafka `PascalCase` fields → `snake_case`; Kafka `about` texts → proto comments
(so `buf`/IDE docs and MCP tool descriptions come straight from upstream).

### Versions

Proto messages are **version-less**: the union of all fields across all versions.
Per call, the server negotiates the highest version both sides support (ApiVersions),
or uses an explicit `version`. If the request sets a field the chosen version can't
carry, the call fails with `FAILED_PRECONDITION` naming the field and the minimum
version, unless `allow_drop_fields` is set. Responses report the version used.

### Field-number stability

Kafka specs don't promise append-only field order, so numbers are not derived from
position. `proto/kafka/protocol/v1/fields.lock` maps `Message.field → number`;
new fields get the next free number, removed fields become `reserved`. Numbers are
never reused. `buf breaking` in CI enforces it.

## Service

```proto
service KafkaProtocolService {
  rpc Metadata(MetadataCall) returns (MetadataResult);
  rpc DescribeLogDirs(DescribeLogDirsCall) returns (DescribeLogDirsResult);
  // ... one RPC per exposed API key
}
message MetadataCall {
  CallOptions options = 1;      // cluster, target, version, allow_drop_fields, timeout
  MetadataRequest request = 2;  // generated
}
message MetadataResult {
  CallInfo info = 1;            // broker, version used, latency, throttle time
  MetadataResponse response = 2;
}
```

**Routing** (`CallOptions.target`): `auto` (default), `any`, `broker: id`,
`controller`, `group_coordinator: id`, `txn_coordinator: id`. `auto` uses a
per-API routing table (hand-maintained, not in the spec): any broker for
metadata/describe APIs and KRaft-forwarded admin APIs; the coordinator for group and
transaction APIs; the leader for partition-scoped APIs (Produce, Fetch, ListOffsets,
DeleteRecords, OffsetForLeaderEpoch, DescribeProducers), where multi-partition
requests are split per leader and responses merged; per-broker for
`DescribeLogDirs`/`ListGroups`-style APIs when `fan_out: true`.

**Exposed APIs:** client-facing APIs on the `broker` listener. Not exposed:
`SaslHandshake`/`SaslAuthenticate` (the server authenticates its own
connections), controller-only and inter-broker APIs (e.g. `WriteTxnMarkers`,
broker registration/heartbeats). The table is reviewed on every spec bump.

**Access tiers** (RFC 0004/0007), per API in the table: `read` (Metadata,
ApiVersions, Fetch, ListOffsets, Describe\*, List\*, OffsetFetch, FindCoordinator,
...), `write` (Produce, CreateTopics, CreatePartitions, config alters,
OffsetCommit, group membership APIs, transactions, ...), `admin` (Delete\*,
reassignments, ElectLeaders, ACL/SCRAM/quota/feature changes, ...). Unknown or new
APIs default to `admin` until classified.

## Front ends

- CLI: `kaf raw <api> [JSON|-] [--broker N|--controller|--coordinator G] [--version V]`,
  `kaf raw ls` (APIs with versions supported by the cluster), output JSON/YAML.
- TUI/app: a "Protocol" view: pick an API, edit the request as a form generated from
  the schema (docs inline from upstream `about`), send, inspect the response tree.
- MCP: `kafka_request` tool (`api`, `request`, `target`), tier-gated; requests
  above the read tier also require the matching server flag.

## Implementation notes

- Wire layer `kaf-wire`: tokio + rustls connections, SASL (PLAIN, SCRAM,
  OAUTHBEARER, MSK IAM via `aws-msk-iam-sasl-signer`), ApiVersions negotiation,
  correlation IDs, `kafka-protocol` codecs. krafka doesn't expose raw requests
  (its network module is private), so this layer is ours. `kaf doctor` uses the
  same layer, and it is the starting point if we ever leave krafka (RFC 0001).
- Credentials and connections come from the same profile as the curated layer.
- Generated code lives in its own crate (`kaf-protocol-api`), behind a cargo
  feature (`raw`, default on) to contain compile time.

## Testing

- Round-trip property tests for every message and every valid version:
  proto → `kafka-protocol` → wire bytes → `kafka-protocol` → proto.
- Generator golden tests; `buf lint` + `buf breaking` on generated protos.
- Integration: every read-tier API against Kafka 4.x, 3.x and Redpanda; mutating APIs
  against disposable containers.
- Spec bump procedure: vendor new specs → regenerate → review new APIs' routing and
  tier → `buf breaking` passes → changelog entry.

## Milestone

Generator and `kaf raw` land with M2 (the wire layer is needed for `kaf doctor` in
M1 anyway). Gateway exposure via `kaf serve` with M4/M5.

## Open questions

1. Single proto package with collision prefixes (proposed), or one package per API
   (`kafka.protocol.v1.metadata`)?
2. `uuid` as string (proposed, JSON-friendly) or 16-byte `bytes`?
3. Should `records` optionally decode into structured batches in the raw layer
   (`decode_records: true`), or stay bytes-only?
4. Track Kafka trunk or only releases (proposed: releases)?
