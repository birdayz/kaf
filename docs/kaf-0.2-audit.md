# kaf 0.2 audit

Every behavior of the Go implementation (v0.2.14, sarama v1.43.2) was reviewed against
the Kafka protocol and what users expect. Each finding links to the RFC that resolves
it. Claims about sarama were verified in its source.

Severity: **C** = wrong data / data loss / security, **B** = wrong result or hang,
**M** = misleading, slow or missing.

## Produce

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| P1 | C | Without `-k`, records get an **empty, non-null key** (`StringEncoder("")`). sarama's hash partitioner only randomizes on a *nil* key, so **every keyless record goes to the same partition**. | Null key unless `-k` is given; keyless records use sticky partitioning (RFC 0006). |
| P2 | C | **No way to produce a tombstone** (null value); empty input becomes an empty value. Compacted topics cannot be managed. | `--tombstone`, `"payload": null` in json-each-row (RFC 0002). |
| P3 | B | Default partitioner is sarama's FNV-1a with sarama's own sign handling: keyed records land on different partitions than with Java, librdkafka, franz-go or Redpanda clients. | Java murmur2 default, named partitioners for every major client (RFC 0006). |
| P4 | B | `--input json-each-row`: the record's `partition` is set but **ignored** (sarama honors it only with the manual partitioner); `timestamp` is ignored too. | Honored, unless overridden by flags (RFC 0002). |
| P5 | B | `--avro-schema-id` encodes the raw line, not the template output. | Encoding pipeline runs on the final value (RFC 0005). |
| P6 | B | Invalid `--hex` input prints an error **to stdout** and sends the undecoded bytes anyway. | Hard error, nothing sent. |
| P7 | B | Invalid `--timestamp` is silently replaced by now. | Hard error; accepts RFC 3339, epoch ms, relative. |
| P8 | M | One synchronous request per record; `--repeat` and large inputs are slow. | Pipelined, batched producer; summary at the end. |
| P9 | M | Lines over 64 KiB fail with `token too long` unless `--line-length-limit` is set. | No default line limit (bounded by `max.message.bytes`, reported clearly). |
| P10 | M | Producer not idempotent; retries can duplicate or reorder. | Idempotent by default, `acks=all`. |

## Consume, query, peek

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| C1 | B | Without `-f`, a partition stops when it sees offset `HWM-1`. If the log ends with a **transaction control record** (or the requested offset ≥ HWM), it **hangs forever**. | End offsets (HWM, or LSO with read_committed) are snapshotted at start; a partition is done when its fetch position reaches that offset, not when a specific record is seen. |
| C2 | B | `kaf query` only checks for the end inside the *key matched* branch: it **never terminates** unless the last record has the searched key. | `query` = `consume --key` with C1 semantics; can read only the key's partition (RFC 0006). |
| C3 | B | `group peek` never terminates when fewer than `--after` records exist. | Same end-offset semantics. |
| C4 | B | `--header k:v` requires every *header of the record* to match a filter, so records with extra headers never match. | Every *filter* must match some header. |
| C5 | C | `consume -g G` joins the real group, **triggering a rebalance of production consumers**, and silently has no effect on progress without `--commit`. | Warns when the group has active members, requires `--yes` to join a live group; without `-g`, never joins. |
| C6 | M | `--tail N` computes `HWM-N`; with compaction/transactions this yields fewer than N records. | Documented as "last N offsets"; TUI/GUI fetch backwards until N records. |
| C7 | M | Null vs empty key/value are indistinguishable in all outputs; binary keys/values become lossy strings in `json-each-row`. | `null` preserved; `*_encoding: base64` for non-UTF-8 (RFC 0002). |
| C8 | M | Timestamp type (CreateTime vs LogAppendTime) is dropped; `-o json` shows headers as base64 byte arrays. | Both fixed in record output schema. |
| C9 | B | Event Hubs header heuristic: any header starting with byte `0x83` reads 8 bytes **without a length check (panic)**; bytes `0xA1` are reinterpreted for all clusters. | AMQP header decoding only for `provider: eventhubs`, bounds-checked. |
| C10 | M | Protobuf decoding ignores Schema Registry framing (magic byte, ID, message indexes); SR decoding is Avro only, 4-byte ID only. | RFC 0005. |
| C11 | M | `--offset` has no timestamp support for consume (only for `group commit`). | Timestamps and relative times everywhere. |

## Groups

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| G1 | C | `group commit` **joins the group with a fake member** to commit; racy and triggers rebalances. | Admin `OffsetCommit` (generation -1, empty member) after verifying the group is empty, i.e. what Kafka's own tool does. |
| G2 | C | `group commit`: `--partition` defaults to **0, not -1**, so the "must provide --partition/--all-partitions" check never fires; partition 0 is reset silently. | Explicit target required. |
| G3 | B | `group commit --offset <timestamp>` after the last record returns -1 and the partition is **skipped**; should resolve to the end offset. | ListOffsets semantics: timestamp past end ⇒ end offset. |
| G4 | B | `group delete` with no argument deletes group `""`. | Argument required. |
| G5 | B | Lag = `HWM - committed` even when nothing is committed (`-1`) ⇒ lag `HWM+1`; partitions assigned but never committed are missing. | Lag computed against log start for uncommitted partitions, shown as such. |
| G6 | B | Lag uses HWM even for `read_committed` consumers; with transactions lag never reaches 0. | LSO-based lag option, default for transactional topics. |
| G7 | M | `group describe` "Total" sums offsets (meaningless). | Total lag only. |
| G8 | B | `topic lag` ignores groups without active members, i.e. exactly the stopped consumers with lag. | Uses committed offsets (`OffsetFetch`) for all groups. |
| G9 | M | Member assignments decoded as consumer protocol for all groups; Connect/Streams groups show nothing. KIP-848 groups unsupported. | Protocol-aware decoding; `ConsumerGroupDescribe`. |

## Topics and configs

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| T1 | C | `topic add-config` uses **non-incremental AlterConfigs with one key**: Kafka replaces the full config set, **resetting every other topic config to default**. | IncrementalAlterConfigs SET. |
| T2 | C | `topic rm-config` writes back all returned entries **including defaults, read-only and sensitive ones** (sensitive values come back null ⇒ set empty). | IncrementalAlterConfigs DELETE. |
| T3 | B | `topic set-config` splits on `,` and `=`: values containing commas (`cleanup.policy=compact,delete`) are impossible; malformed pairs are silently dropped. | Repeatable `k=v` args, split on first `=`, hard errors. |
| T4 | B | `topic create` always sets `cleanup.policy` explicitly and defaults `-r 1`, which fails on Confluent Cloud and most production clusters. | Broker defaults unless given. |
| T5 | M | `kaf topics` sends DescribeConfigs for **all topics** (sarama `ListTopics`): slow on large clusters, fails without DescribeConfigs ACLs. | Metadata only. |
| T6 | M | "Summed HighWatermark" is presented as if it were a message count. | Show LWM, HWM and an *approximate* record count (`HWM-LWM`). |
| T7 | M | Protocol version pinned to Kafka 1.1. | ApiVersions negotiation. |

## Security and config

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| S1 | C | `security-protocol: SSL` **without a `TLS:` block connects in plaintext**. | Protocol is authoritative. |
| S2 | C | SASL configured with empty `security-protocol` and mechanism SCRAM: SCRAM is only wired for `SASL_*`, so sarama's default **PLAIN sends the password**. | Mechanism is authoritative; never downgrade. |
| S3 | B | `SASL_SSL` ignores client certificates (mTLS + SASL impossible). | Unified TLS config. |
| S4 | C | MSK IAM token generated once and treated as static: connections fail after ~15 min. OAuth provider is a process-wide singleton. | Per-connection providers with refresh and KIP-368 re-auth. |
| S5 | C | Config written `0644` (passwords world-readable), directory `0755`. | `0600`/`0700`, warning on existing files. |
| S6 | B | `--config FILE` is read, but writes **always go to `~/.kaf/config`**; a nonexistent `--config` silently falls back to the default. | Same path for read and write; missing file is an error unless creating. |
| S7 | B | `config import ccloud` looks for a cluster named "confluent cloud" but adds "ccloud" ⇒ duplicate entry on every import. | Idempotent upsert by name. |

## General

| # | Sev | Finding | Resolution |
|---|-----|---------|------------|
| X1 | M | Global mutable state; library code calls `os.Exit`, including inside goroutines. | RFC 0001 architecture. |
| X2 | M | Top-level errors printed to stdout; exit code always 1. | stderr, exit code table (RFC 0001). |
| X3 | M | Only tables; no machine-readable output for admin commands. | `-o json|yaml` everywhere. |
| X4 | M | Shell completion contacts the cluster and calls `errorExit` on failure. | Short timeout, cached, silent on failure. |

## What stays (the reasons people use kaf)

- Short kubectl-style commands, `config use-cluster` / `select-cluster` contexts.
- Works with zero config against `localhost:9092`.
- `consume` metadata to stderr and value to stdout, so `kaf consume t | jq` just works.
- Pretty, colored JSON by default.
- `json-each-row` piping between `consume` and `produce`.
- One static binary.
