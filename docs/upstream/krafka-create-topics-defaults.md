# krafka: `NewTopic` with default partitions / replication factor fails before Kafka 2.4

Draft issue for krafka (0.33.1).

## Problem

`NewTopic::new(name, -1, -1)` ("use the broker defaults", KIP-464) is rejected by
brokers before Kafka 2.4:

```
INVALID_REPLICATION_FACTOR: Replication factor must be larger than 0.
```

(seen on Kafka 2.1 and 2.3; 2.4+ and Redpanda are fine). The CreateTopics request itself
negotiates fine (v2+), only the `-1` sentinel is unknown to those brokers.

## Repro

```rust
let kafka = krafka::Kafka::builder("localhost:9092").connect().await?; // Kafka 2.3
let admin = kafka.admin();
let r = admin.create_topics([NewTopic::new("t", -1, -1)?], Default::default()).await?;
// r["t"] == Err(Broker { code: InvalidReplicationFactor, .. })
```

## Expected vs actual

Expected: the topic is created with the broker's `num.partitions` and
`default.replication.factor`, or a clear "needs Kafka 2.4+ for default partitions/replicas".
Actual: the generic error above; its usual meaning (RF larger than the broker count) points
the user at the wrong thing.

## Proposed fix

If CreateTopics v < 5 (Kafka 2.4 introduced the sentinel with v4/v5, check against the
protocol schema) and a sentinel is used, either return an `InvalidRequest`-style error
naming the 2.4 requirement, or resolve the defaults from DescribeConfigs of one broker
(what kaf does: `kaf-client` `broker_topic_defaults`) and send explicit values.
