# Migrating from kaf 0.2 to kaf 1.0

kaf 1.0 is the first Rust version. It reads your existing config and accepts the 0.2 commands.
Check the [script checklist](#checklist-for-scripts) before switching, especially if you rely
on partitioning, templates or non-interactive writes. The IDs below (P1, T1, ...) refer to the
[kaf 0.2 audit](kaf-0.2-audit.md), which has the details and the Kafka protocol background.
The commands and flags are specified in [RFC 0002](rfc/0002-cli-and-config.md) (Δ rows),
output in [RFC 0009](rfc/0009-output-and-pipelines.md).

For a flag-by-flag table that is checked by an executable test suite, see
[compat-0.2.md](compat-0.2.md).

The last Go release, [v0.2.14](https://github.com/birdayz/kaf/releases/tag/v0.2.14), stays
installable if you need it.

## What stays the same

- **The config file.** `~/.kaf/config` is read unchanged: `current-cluster`, `clusters[]` with
  `name`, `brokers`, `SASL`, `TLS`, `security-protocol`, `schema-registry-url`,
  `schema-registry-credentials`, `version` (ignored, see below). Unknown keys survive a rewrite.
  New keys (`provider`, `read-only`, `aws`, `partitioner`, `via`, ...) are additive; kaf 0.2 can still
  read files written by kaf 1.0 if the cluster doesn’t use new features.
- **Zero config.** Without a config, kaf talks to `localhost:9092`.
- **The commands.** `topics`, `topic ls|describe|create|delete|add-config|rm-config|set-config|update|lag`,
  `groups`, `group ls|describe|delete|delete-offsets|commit|peek`, `nodes`, `consume`, `produce`,
  `query`, `config add-cluster|add-eventhub|use-cluster|select-cluster|get-clusters|current-context|remove-cluster|import ccloud`,
  `completion`. Flags (`-b`, `-c`, `-f`, `-n`, `-l`, `-p`, `-g`, `--commit`, `--header`, `--offset`,
  `--proto-*`, `--decode-msgpack`, `--input`, `--input-mode`, `--line-length-limit`, `--avro-schema-id`, `--noconfirm`,
  `--broker-version`, `--eh-connstring`, ...) keep their meaning, or fail with a message naming the replacement.
  `--noconfirm` and `--raw` are still accepted (hidden aliases of `-y` and `-o raw`).
- **Pipes.** `consume` prints the value to stdout and metadata to stderr on a terminal, so
  `kaf consume t | jq` works; `-o json-each-row` and `produce --input json-each-row` keep the exact kaf 0.2
  schema (now also carrying partition and timestamp, see P4).
- `-l/--limit-messages` is still *per partition*; `consume` still exits at the end unless `-f`; `kaf query` still exists.
- **One CLI binary.** It now includes `kaf ui`, `kaf mcp`, `kaf doctor`, `kaf schema`, `kaf k8s`
  and `kaf config add`. The [desktop app](gui-spikes/gpui.md#run-it) is a separate executable.

## Changes you may notice

### Producing

| Change | Why | If you need the old behavior |
|---|---|---|
| **No `-k` means a null key**, not an empty one (P1). Keyless records are spread over all partitions (sticky, like the Java client) instead of all landing in one. | kaf 0.2 sent an empty non-null key, which every hash partitioner sends to the same partition. | `-k ''` sends an empty key. |
| **The default partitioner is Java's murmur2** (P3). Keyed records land on the partition the Java client, Kafka Streams, franz-go and Redpanda's clients choose. | kaf 0.2 used sarama's FNV-1a, which matches no mainstream client, so `kaf produce` put a key on a different partition than your applications did. | `--partitioner sarama`, or `partitioner: sarama` on the cluster. `jvm`, `rand`, `rr`, `hash` still work as aliases. Set the cluster's `partitioner:` to what your services use (`librdkafka`, `kafkajs`, ...); `kaf topic partition-for` shows what each would pick. |
| **Tombstones are possible**: `--tombstone`, or `"payload": null` in json-each-row (P2). | Empty input used to become an empty value, so compacted topics could not be managed. | |
| **`partition` and `timestamp` in json-each-row input are honored** (P4). Flags (`-p`, `--timestamp`) override them. | They were silently ignored, so `consume -o json-each-row \| produce` did not copy records faithfully. | `--ignore-partition` re-partitions with the partitioner (e.g. into a topic with another partition count). A partition that does not exist is an error, not a silent drop. |
| **Invalid `--hex` / `--timestamp` are errors** and nothing is sent (P6, P7). | kaf 0.2 printed the error on stdout and sent the undecoded bytes, or replaced a bad timestamp with now. | |
| `--avro-schema-id` encodes the final value, after `--template` (P5). | It used to encode the raw line. | |
| **Idempotent producer, `acks=all`, batched and pipelined** (P8, P10). Prints a summary on a terminal. | One synchronous request per record was slow and retries could duplicate or reorder. | `--acks leader` or `--acks none` (both disable idempotence). |
| **No default line limit** (P9). | 64 KiB lines failed with `token too long`. Now bounded by the broker's `max.message.bytes`, reported clearly. | `--line-length-limit BYTES`. |
| **`--template` is MiniJinja, not Go templates + sprig.** `{{ i }}`, `{{ line }}`, `uuid()`, `now()`, `now_ms()`, `rand_int(a, b)`, `env("X")` and filters. | Go templates and sprig are Go-only. | Rewrite `{{ .Count }}`-style templates; there is no automatic conversion. |

### Consuming

| Change | Why |
|---|---|
| **`consume` always terminates at the end of the log** unless `-f` (C1). The end offset of each partition (high watermark, or last stable offset with `--read-committed`) is read at the start; a partition is done when its position reaches it. kaf 0.2 waited for the record at `HWM-1` and hung forever if the log ended with a transaction marker. Same for `query` (C2) and `group peek` (C3). | Correctness. |
| **`--header k:v` filters mean "each filter matches some header"** (C4). | kaf 0.2 required every header of the record to match a filter, so records with extra headers never matched. `--header KEY` (no value) matches on presence. |
| **`consume -g GROUP` no longer silently joins a live group** (C5): it warns when the group has active members and needs `-y` to proceed; without `-g` it never joins a group. With `-g`, progress is only committed with `--commit`. | Joining a production group triggers a rebalance of its real consumers. |
| `--offset` takes timestamps and relative times everywhere (C11): `2026-01-02T15:04:05Z`, `@EPOCH_MS`, `-1h`. A bare negative integer is an error pointing to `-n` (kaf 0.2's `-1`/`-2` still mean newest/oldest). | Parity with `group commit`. |
| `-n/--tail N` is documented as "the last N offsets" of each partition (C6); with compaction or transactions you may see fewer records. The TUI fetches backwards until it has N. | It was never exactly N records. |
| **Event Hubs header decoding only for `provider: eventhubs`**, bounds-checked (C9). | The heuristic ran for every cluster and could panic. |
| Protobuf and Avro through the Schema Registry honor the wire format: magic byte, 4-byte IDs, GUIDs, header-carried IDs, protobuf message indexes (C10). | kaf 0.2 decoded only Avro with 4-byte IDs. |

### Output

| Change | Why |
|---|---|
| **Piped `consume` prints one value per line** (`-o value`, the pipe default): JSON is compacted to one line, null values are empty lines, metadata is not printed. On a terminal you get a highlighted record with metadata (`-o pretty`). | kaf 0.2 always pretty-printed JSON over many lines, which broke `grep`, `awk`, `xargs`. Use `-o jsonl` to tell null from empty and to keep keys, headers and timestamps. |
| **`-o json` of records** keeps the kaf 0.2 shape (one object per line) but with headers as strings (C8). `-o jsonl` is the new, richer record schema, including the timestamp type; `json-each-row` is unchanged for old pipelines. | Headers were base64 byte arrays; CreateTime/LogAppendTime was dropped. |
| **Null and empty are different, binary is not mangled** (C7): `-o jsonl` has `null` and `key_encoding`/`value_encoding` (`base64` for non-UTF-8). | json-each-row mangled non-UTF-8 data. Old readers are unaffected for text data: the new fields are optional. |
| **Tables are plain aligned columns when piped**, exact values, no color; `-o tsv` is safe for values with spaces; `-o name` for xargs. Errors go to **stderr** (X2). | Group IDs with spaces broke `awk`; errors on stdout polluted pipes. |
| Exit codes: 0 success, 1 general error, 2 usage error, 3 not found, 4 authentication or authorization failure, 5 partial failure (e.g. one broker could not list its groups). | kaf 0.2 reported errors with exit code 1. |
| Colors follow `--color`, `NO_COLOR` and `CLICOLOR_FORCE`. | |

### Topics

| Change | Why |
|---|---|
| **`topic add-config` and `rm-config` change only the keys you name** (T1, T2): IncrementalAlterConfigs SET / DELETE. | kaf 0.2 used the non-incremental AlterConfigs: *adding one config reset every other config of the topic to its default*, and `rm-config` wrote back defaults, read-only and sensitive values. |
| `topic set-config` splits each pair on the first `=`; a comma starts a new pair only before `name=`. So `cleanup.policy=compact,delete` works, and malformed pairs are errors (T3). Also repeatable: `set-config T k=v k=v`. | Values with commas or `=` were impossible. |
| `topic create` uses the **broker defaults** for partitions and replication, and no longer sets `cleanup.policy` unless you pass `--compact` / `--topic-config` (T4). `--config` is the global config-file flag, so topic configs are `--topic-config k=v`. | Hard-coded `-r 1` fails on Confluent Cloud and most production clusters. |
| `topic delete` and `group delete` **preview and confirm on a terminal**; `-y` (or `--noconfirm`) skips, and without a TTY and without `-y` they refuse to run (G4: a name is required). Globs (`'tmp-*'`) work and never match internal topics. `--dry-run` shows the plan. | A typo should not delete production topics. Scripts need `-y`. |
| `kaf topics` asks for metadata only (T5); `topic describe` shows low/high watermarks, an *approximate* record count (`HWM-LWM`, not the sum of watermarks) and sizes (T6). | |
| `topic lag` includes groups that have committed offsets but no active members (G8) and shows their state. | Stopped consumers are exactly the ones with lag. |
| The protocol version is negotiated; `--broker-version` and `version:` in the config are accepted and ignored (T7). | |

### Consumer groups

| Change | Why |
|---|---|
| **`group commit` no longer joins the group** (G1): it commits through the admin API and only for groups without active members; it shows a plan and supports `--dry-run`. | The fake member join raced with, and rebalanced, real consumers. |
| **An explicit partition selection is required**: `-p`, `--all-partitions` or `--offset-map` (G2). | `--partition` defaulted to 0, so partition 0 was reset by accident. |
| `--offset` also takes timestamps, relative times and `+N`/`-N` shifts; a time after the last record means the end offset, targets outside the log are clamped (G3). | The partition used to be skipped. |
| **Lag is right** (G5-G7): uncommitted partitions are measured from the log start and shown as such; lag is against the last stable offset by default (`--read-uncommitted` for the high watermark); the group total is the total *lag*, not a sum of offsets. | |
| `groups` queries all brokers and reports the ones that fail (G9); columns are NAME, STATE, TYPE, MEMBERS (kaf 0.2: CONSUMERS); `--lag` adds a LAG column. Connect, Streams and KIP-848 `consumer` groups are decoded by their protocol. | |

### Security and configuration

| Change | Why |
|---|---|
| **`security-protocol` is authoritative** (S1, S2): `SSL` without a `TLS:` block uses TLS with the OS trust store instead of plaintext; the configured SASL mechanism is used as written and never downgraded to PLAIN; an explicit `security-protocol` that cannot carry the configured `SASL` section (e.g. `SSL` plus `SASL`) is an error instead of silently doing something else. With `security-protocol` empty, `TLS` set means SSL and `SASL` set means SASL_PLAINTEXT (the 0.2 behavior), except `AWS_MSK_IAM`, which implies SASL_SSL. | These sent credentials or data in the clear. |
| TLS settings including client certificates apply to `SASL_SSL` too (S3). | mTLS plus SASL was impossible. |
| **MSK IAM and OAuth tokens are refreshed** per connection (S4); MSK IAM uses the native `AWS_MSK_IAM` mechanism with the AWS credential chain (profiles, SSO). | Tokens were generated once and expired after ~15 minutes. |
| **The config is written with mode `0600`** (directory `0700`); existing files keep the mode you gave them (S5). Secrets can be `env:NAME`, `cmd:...` or `keyring:` references; `config add` stores secrets in the OS keychain when there is one. `config view` redacts secrets. | Passwords were world-readable. |
| `config remove-cluster` asks before removing the cluster and its keychain secrets. Use `-y` (or `--noconfirm`) in scripts. | The keychain may hold the only copy of a password. |
| `--config FILE` is used for reads **and** writes, and a missing file you named is an error (S6). | Writes always went to `~/.kaf/config`. |
| `config import ccloud` is an idempotent upsert of the cluster `ccloud` (S7). | It added a duplicate on every import. |
| `config add-cluster` checks connectivity after adding (`--no-check` skips); it gains the auth flags (`--sasl-mechanism`, `--username`, `--password`, `--ca-file`, ...). `config get-clusters` has no `ls` alias; `config ls` is `select-cluster`, as in 0.2. Existing names are an error unless `--force`. | |
| `config add-eventhub` takes the broker host from the connection string's `Endpoint=`, so sovereign clouds work. | 0.2 always appended `.servicebus.windows.net`. |
| Shell completion no longer calls the cluster without limits or exits with an error into your prompt (X4): see [Shell completion](user-guide.md#shell-completion). `kaf completion SHELL` prints a registration script (re-run your shell setup line if you pasted the old, static script). | |

## Checklist for scripts

1. Anything that **deletes** (`topic delete`, `group delete`, `group delete-offsets`, `topic truncate`) needs `-y` when stdin is not a terminal.
2. `group commit` needs `-p N`, `--all-partitions` or `--offset-map`.
3. If something compares where keys land, set `--partitioner sarama` (kaf 0.2 placement) or the partitioner your producers really use.
4. `kaf consume` into a pipe prints values only; use `-o json-each-row` (old schema) or `-o jsonl` when you parsed metadata.
5. `--template` files need rewriting for MiniJinja.
6. Parse tables with `-o tsv`/`-o jsonl`/`-o name`, not by column position (columns are stable and new ones are only appended, but names changed in places, e.g. CONSUMERS is now MEMBERS).

Found a difference that is not listed here? That is a bug in either kaf or this page:
[open an issue](https://github.com/birdayz/kaf/issues).
