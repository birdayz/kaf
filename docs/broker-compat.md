# Broker compatibility

The table records the 2026-12-08 runs against real brokers in Docker, with the
2026-12-12 Redpanda 23.x findings in notes 11 and 13. kaf uses krafka 0.33.1,
which officially targets Apache Kafka 3.9+. Each broker
got the `kaf-client`, `kaf-core`, `kaf` (CLI), `kaf-mcp`, `kaf-doctor` and `kaf-tui`
integration tests (`KAF_TEST_BROKERS` = that broker; the TUI's live test is the `kaf ui`
check) and a scripted smoke test of every CLI command (nodes, topics, topic
create/describe/add-config/set-config/rm-config/update/truncate/lag/delete, groups, group
describe/commit/delete-offsets/peek/delete, consume incl. `-g`, `--read-committed`,
timestamps, produce incl. all compressions, `--acks leader`, tombstone and
`--transactional-id`, query, doctor).

**Recommended minimum: Apache Kafka 2.4** for the CLI. Disk caching requires
topic IDs (Kafka 2.8+); on older brokers kaf reads directly from the broker.
Kafka 2.2/2.3 are usable with the gaps listed below; before 2.2 consumer groups
do not work. Redpanda 23.1 lacks `topic truncate`, and both 23.x rows have
limitations on group offset deletion and Schema Registry support (notes 11 and 13).
The 2.1–2.3 limits follow from the API
versions krafka requires and were each confirmed on a real broker, but 2.2 itself was
not run.

Legend: ✅ works · ⚠️ degraded (see note) · ❌ fails with a clear error

| Feature | Kafka 2.1 | 2.3 | 2.4 | 2.8 | 3.0 | 3.4 | 3.6 | 3.7 (KRaft) | Redpanda 23.1 | Redpanda 23.3 |
|---|---|---|---|---|---|---|---|---|---|---|
| nodes / doctor / topics / describe | ✅ 12 | ✅ 12 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ 1 | ✅ 1 |
| topic create (broker-default partitions/RF) | ⚠️ 2 | ⚠️ 2 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| topic add/set/rm-config | ❌ 3 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| topic update (add partitions) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| topic truncate (DeleteRecords) | ✅ | ✅ | ✅ | ✅ 4 | ✅ | ✅ | ✅ | ✅ | ❌ 5 | ✅ |
| produce (all codecs, acks, tombstone) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| produce `--transactional-id` + `--read-committed` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ 6 |
| consume (offset, time, tail, `@ms`, past-end) | ✅ | ✅ | ✅ | ✅ 4 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| consume `-g` (group member) | ❌ 7 | ⚠️ 8 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| query | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| groups / group describe / peek / topic lag | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| group commit (admin, empty group) | ✅ | ⚠️ 8 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| group delete-offsets | ❌ 9 | ❌ 9 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ⚠️ 13 | ⚠️ 13 |
| group delete | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `kaf ui` (live test), MCP tools | ➖ | ➖ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ 1 | ✅ 1 |
| Test suites (client/core/cli/mcp/doctor/tui) | ➖ | ➖ | 1 fail 10 | pass | pass | pass | pass | pass | pass except truncate 5 | pass 11 |

➖ = not run on that broker (smoke test only). Kafka 2.1/2.3 ran only the smoke test.

Notes:

1. **DescribeCluster is missing** on Redpanda ≤ 23.3 (and Kafka < 2.8): krafka's
   `describe_cluster` failed with `UnknownApiVersion`, which broke `kaf nodes`,
   `kaf doctor`'s client check, the TUI and `kaf config add`. kaf bug, fixed: on that error
   `Client::describe_cluster` falls back to the Metadata response (brokers, controller,
   cluster ID) through krafka's `internal` feature, because krafka's public API has no
   broker list. Upstream draft: [krafka-describe-cluster-fallback.md](upstream/krafka-describe-cluster-fallback.md).
   Kafka 2.4–2.7 have no DescribeCluster either and take the same path (2.4 verified).
2. **`-1` ("broker default") partitions/replication factor is rejected before Kafka 2.4**
   (KIP-464): `INVALID_REPLICATION_FACTOR: Replication factor must be larger than 0`.
   kaf bug, fixed: `create_topic` retries with `num.partitions` and
   `default.replication.factor` read from the first broker's config. Verified on 2.1.
   Upstream draft: [krafka-create-topics-defaults.md](upstream/krafka-create-topics-defaults.md).
3. IncrementalAlterConfigs needs Kafka 2.3. kaf says so:
   `the broker does not support the IncrementalAlterConfigs API (needs Kafka 2.3+ …)`. No
   fallback to the legacy AlterConfigs (it replaces all configs, audit T1/T2).
4. **Timestamp lookups past the end took the whole 30 s timeout** on brokers before 3.0
   (no MaxTimestamp, ListOffsets v7). kaf already answered those from the watermarks plus
   MaxTimestamp on newer brokers; on older ones it fell back to krafka's plain lookup,
   which retries "no such offset" until the deadline. Fixed in kaf: that fallback is
   bounded to 3 s and a "no such offset" answer then resolves to the end offset (so
   `consume --offset @FUTURE` and `topic truncate --before FUTURE` cost ~3 s on 2.x and
   are instant on 3.0+). Real fix is upstream:
   [krafka-timestamp-lookup-retry.md](upstream/krafka-timestamp-lookup-retry.md).
5. Redpanda 23.1 has no DeleteRecords (added in 23.2). kaf: `the broker does not support
   the DeleteRecords API (needs Kafka 0.11+ or a newer Redpanda)`; the truncate test
   skips itself.
6. Redpanda 23.x: each transaction writes a fence batch that takes an offset (the last
   stable offset of an open transaction is one higher than Kafka's), and read_uncommitted
   readers do not see records of aborted transactions. Both are broker behaviour; the
   tests accept them.
7. JoinGroup v4 (Kafka 2.2) is the lowest version krafka speaks:
   `the broker does not support the JoinGroup API (needs Kafka 2.2+)`. Reading without a
   group, `group commit`, `group describe` and `peek` work on any version.
8. On 2.3 `consume -g` works, but the member is still in the group after kaf exits
   (LeaveGroup is not honored; the group is Stable until the session times out), so a
   `group commit`/`delete` within that window gives `NON_EMPTY_GROUP`. Not seen on 2.4+.
9. OffsetDelete needs Kafka 2.4.
10. Kafka 2.4: the one failing test asserted a topic ID. On rows with
    `KAF_TEST_NO_TOPIC_IDS=1` the cache tests now check the broker-only path
    if no IDs are returned. The table shows the original failure. On 2026-12-12
    the 2.4 smoke test and all eight cache tests passed on Confluent Platform 5.4.0,
    including a real log compaction. The same checks passed on 2.8 and 3.0.
11. Redpanda 23.1.21 and 23.3.18 have no topic IDs. Their registries reject
    JSON Schema registration (HTTP 422) and listing subjects within a context
    (HTTP 404). Use flat subjects with Avro or Protobuf on these versions.
    Redpanda 23.3 also lacks KIP-848.
12. `kaf doctor` failed on Kafka before 2.4 ("CompactArray length is negative"): those
    brokers answer ApiVersions v3 with UNSUPPORTED_VERSION in the v0 body layout, which
    doctor's raw wire client decoded with the v3 layout before it could retry at v0. kaf
    bug, fixed in `kaf-doctor/src/wire.rs` (verified on 2.3; 2.1 shares the path).
13. Redpanda 23.1.21 and 23.3.18 refuse OffsetDelete for groups created only by
    admin commits, even when `group describe` shows Empty with no members.
    The broker returns `GROUP_SUBSCRIBED_TO_TOPIC` and leaves the offsets intact.
    Do not delete the whole group unless you intend to remove **all** its offsets.

## Differences that are not bugs

- **Invalid config value:** Kafka before 3.x answers `INVALID_REQUEST` (42), later ones
  `INVALID_CONFIG` (40). The message names the key either way.
- **Deleting a group's last offsets deletes the group** on Kafka ≤ 3.7 (classic
  coordinator): the group is gone from `kaf groups` and a following `group delete` says
  "not found". 4.x keeps the empty group.
- **No topic IDs** before Kafka 2.8 and on Redpanda < 24: `topic describe` shows `-`.
- **Record counts are approximate** everywhere (high − low), as before.
- A transactional/idempotent `produce` works on every tested version, including 2.1.

## Not covered

MSK (IAM, Serverless), Event Hubs and Confluent Cloud (RFC 0001 spike item 1) need
real accounts. SASL/TLS were only tested on the 4.1 broker (`docker compose --profile
sasl`); older brokers were PLAINTEXT. KIP-848 group describe needs Kafka 4.0+ and is
skipped by the tests elsewhere. Kafka 3.9 (krafka's own baseline) was not run
separately: 3.7 and 4.1 bracket it. Kafka 2.2 and 2.5–2.7 were not run.

## Reproducing

CI runs every row weekly (`.github/workflows/compat.yml`, `scripts/ci/broker.sh`, see [ci.md](ci.md)); `just compat kafka-3.4` runs one row locally. The manual commands:

```sh
# ZooKeeper-era brokers: Confluent images, cp 5.1=2.1, 5.3=2.3, 5.4=2.4, 6.2=2.8, 7.0=3.0, 7.4=3.4, 7.6=3.6
docker network create compat-net
docker run -d --name compat-zk --network compat-net -e ZOOKEEPER_CLIENT_PORT=2181 confluentinc/cp-zookeeper:7.4.0
docker run -d --name compat-kafka --network compat-net -p 9194:9194 \
  -e KAFKA_BROKER_ID=1 -e KAFKA_ZOOKEEPER_CONNECT=compat-zk:2181 \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9194 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9194 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  confluentinc/cp-kafka:7.4.0
KAF_TEST_BROKERS=localhost:9194 cargo test -p kaf-client -p kaf-core -p kaf -p kaf-mcp -p kaf-doctor -p kaf-tui
# 3.7: apache/kafka:3.7.0 in KRaft mode as in compose.yaml. Redpanda: redpandadata/redpanda:v23.1.21 or
# v23.3.18 with `redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned --check=false`.
```
