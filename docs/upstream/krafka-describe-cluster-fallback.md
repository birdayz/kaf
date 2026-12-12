# krafka: `describe_cluster` fails on brokers without DescribeCluster, and the broker list is not public

Draft issue for krafka (0.33.1).

## Problem

`AdminClient::describe_cluster` sends DescribeCluster (KIP-700, Kafka 2.8+) and fails with
`UnknownApiVersion: broker … supports no DescribeCluster version in v0..=v2` on:

- Redpanda 23.1 and 23.3 (checked; the API is missing there),
- Apache Kafka before 2.8 (2.4 checked; 2.1 and 2.3 too).

Every one of these brokers answers Metadata with the same data (cluster ID, controller
ID, brokers with host/port/rack), and krafka already has it in `ClusterMetadata`
(`brokers()`, `controller()`, `cluster_id()`). But no public API exposes that cache, so
an application cannot do the fallback itself: kaf has to enable the
`internal` feature and call `krafka::__private::kafka_metadata`.

## Repro

```sh
docker run -d -p 19092:19092 redpandadata/redpanda:v23.3.18 redpanda start --mode dev-container \
  --smp 1 --memory 1G --overprovisioned --check=false \
  --kafka-addr PLAINTEXT://0.0.0.0:19092 --advertise-kafka-addr PLAINTEXT://localhost:19092
```
```rust
let kafka = krafka::Kafka::builder("localhost:19092").connect().await?;
kafka.admin().describe_cluster(Default::default()).await?; // Err(UnknownApiVersion)
```

## Expected vs actual

Expected: a result (as Java's `Admin.describeCluster`, which falls back to Metadata
requests when the broker has no DescribeCluster). Actual: an error that a user sees as
"cannot list the brokers" on a perfectly usable cluster.

## Proposed fix

When ApiVersions shows no usable DescribeCluster version, build `ClusterDescription`
from a forced Metadata refresh (`authorized_operations: None`, `is_fenced: false`).
Optionally also make a read-only accessor for the cached brokers/controller/cluster ID
part of the public API (e.g. `Kafka::cluster()`), so clients do not need `internal`.
