# RFC 0002: CLI surface, configuration and cloud onboarding

- Status: Draft
- Created: 2026-12-08
- Depends on: RFC 0001

## Summary

Defines the `kaf` command tree, global flags, output formats, the config file format
(backward compatible with kaf 0.2), and the onboarding flows for Confluent Cloud,
Redpanda Cloud, Amazon MSK and Azure Event Hubs.

## Global flags and environment

| Flag | Env | Meaning |
|------|-----|---------|
| `--config PATH` | `KAF_CONFIG` | Config file (default `~/.kaf/config`) |
| `-c, --cluster NAME` | `KAF_CLUSTER` | Use this cluster for one invocation |
| `-b, --brokers a:9092,b:9092` | `KAF_BROKERS` | Override bootstrap servers (no config needed) |
| `--schema-registry URL` | `KAF_SCHEMA_REGISTRY` | Override Schema Registry URL |
| `-o, --output FORMAT` | | `table` (default), `json`, `yaml`; per-command extras |
| `--no-headers` | | Omit table header row (kaf 0.2 flag, now global) |
| `--timeout DURATION` | `KAF_TIMEOUT` | Overall request deadline (default 30s) |
| `-y, --yes` | | Skip confirmation prompts |
| `-v` / `-vv` | `KAF_LOG` | Debug / protocol trace to stderr |
| `--color auto\|always\|never` | `NO_COLOR` | Color control |

Resolution order for every setting: flag → env → selected cluster in config →
built-in default (`localhost:9092`, no auth).

## Output

> Superseded in detail by RFC 0009 (output, record formats and Unix pipelines).

- Tables are the default on a TTY and when piped (unchanged kaf behavior). Columns are
  stable; new columns are only appended.
- `-o json` emits one JSON document; `-o yaml` the same as YAML. Field names are
  `snake_case` and part of the public contract (versioned with the binary).
- Records (`consume`, `group peek`, `query`) support `--output`:
  `default` (human: headers, key, partition, offset, timestamp on stderr; value on
  stdout, pretty/colored JSON), `raw`, `hex`, `json`, `json-each-row`, plus new
  `base64`. `--raw` stays as a hidden alias for `--output raw`.
- `json-each-row` keeps the exact kaf 0.2 schema so pipelines keep working:

  ```json
  {"topic":"t","partition":0,"offset":0,"timestamp":"2025-07-04T12:53:46.841+02:00",
   "headers":[{"key":"h1","value":"hv1"}],"key":"1","payload":"{\"data\":1}"}
  ```

  Non-UTF-8 keys/payloads/headers: new optional fields `key_encoding`/
  `payload_encoding` (`base64`) instead of lossy strings. Absent means UTF-8, so old
  readers are unaffected for text data.

## Command tree and parity with kaf 0.2

Legend: **=** same behavior, **Δ** intentional change (documented in migration notes),
**+** new.

### Topics

| kaf 0.2 | kaf 2 | | Notes |
|---------|-------|-|-------|
| `topics`, `topic ls\|list` | same | = | adds `-o`, `--internal`, name filter arg (glob) |
| `topic describe T` | same | Δ | adds size (DescribeLogDirs), low watermarks, approximate record count, consumer groups with lag; `--all-configs` shows defaults (audit T6) |
| `topic create T -p -r --compact` | same | = | adds repeatable `--topic-config k=v` (split on the first `=`; `--config` is taken by the global config-file flag); `-p` and `-r` default to the broker defaults (`-1`) instead of 1; `--dry-run` (validate only) |
| `topic delete T` | same | Δ | confirms on TTY (`-y` skips); accepts several topics / globs with preview; `--dry-run`. Globs never match internal topics |
| `topic add-config T K V` | same | Δ | IncrementalAlterConfigs SET; 0.2 reset all other configs (audit T1) |
| `topic rm-config T A,B` | same | Δ | IncrementalAlterConfigs DELETE (audit T2) |
| `topic set-config T k=v,...` | same | Δ | also repeatable `k=v` args; values may contain `,` and `=` (audit T3). Rule: each pair splits on its first `=`; a comma starts a new pair only if followed by `name=` (`[A-Za-z0-9._-]+=`), otherwise it belongs to the value. Values containing `,name=` need `add-config` |
| `topic update T -p N --partition-assignments` | same | = | with `-p`: one replica list per new partition; without: one per existing partition (reassignment). krafka 0.33 cannot send assignments in CreatePartitions, so new partitions are created and then reassigned (they are empty, no data moves) |
| `topic lag T` | same | Δ | includes groups with committed offsets but no active members; shows state |
| | `topic truncate T [--before OFFSET\|TIME]` | + | DeleteRecords, with plan preview; `--before` takes an offset (plain integers are always offsets; partitions ending below it are emptied), RFC 3339, relative (`-1h`) or `end` (default); `-p` limits partitions; `--dry-run` |
| | `topic partition-for T KEY`, `topic partition-check T` | + | RFC 0006 |

### Consume / produce / query

| kaf 0.2 | kaf 2 | | Notes |
|---------|-------|-|-------|
| `consume T` | same | = | default `--offset oldest`, exits at end unless `-f` |
| `--offset oldest\|newest\|N` | same | + | also `earliest`/`latest`, RFC 3339 timestamps, relative times (`-1h`, `-15m`) |
| `-f`, `-n/--tail`, `-l/--limit-messages`, `-p`, `-g`, `--commit`, `--read-committed` | same | = | `-l` stays *per partition* (kaf 0.2 semantics); new `--max-messages` for a global cap |
| `--header k:v` | same | Δ | record matches when **each filter** matches a header (fixes 0.2) |
| `--proto-include/--proto-exclude/--proto-type/--key-proto-type` | same | = | compiled with protox, no protoc needed |
| `--decode-msgpack` | same | = | alias of `--value-format msgpack` |
| | `--key K`, `--grep RE` | + | filters; `kaf query` becomes sugar for these |
| | `--value-format/--key-format auto\|string\|json\|avro\|protobuf\|msgpack\|hex\|base64` | + | `auto` uses SR wire-format detection |
| `produce T` | same | = | stdin, one record per line |
| `-k`, `--raw-key`, `-H`, `-n/--repeat`, `-p`, `--partitioner`, `--timestamp`, `--input-mode line\|full`, `--input default\|hex\|json-each-row`, `--line-length-limit`, `--avro-schema-id`, `--avro-key-schema-id`, proto flags | same | = | |
| default partitioner (sarama FNV-1a; keyless ⇒ one partition, audit P1) | `java` | Δ | null key by default; named partitioners incl. `sarama` for 0.2 placement; per-cluster default (RFC 0006) |
| | `--tombstone`, `--null-key` | + | audit P2 |
| `--template` (Go text/template + sprig) | same flag | Δ | MiniJinja: `{{ i }}`, `uuid()`, `now()`, `rand_int(a,b)`, `env("X")`, filters |
| | `--value-schema`, `--key-schema`, `--schema-id-in prefix\|prefix-guid\|header` | + | SR encoding (RFC 0005) |
| | `--compression`, `--acks` | + | |
| `query T -k K --grep G` | same | = | |

### Groups

| kaf 0.2 | kaf 2 | | Notes |
|---------|-------|-|-------|
| `groups`, `group ls` | same | Δ | queries all brokers; columns NAME, STATE, CONSUMERS, + LAG with `--lag` |
| `group describe G [-t T] [--no-members]` | same | = | adds protocol type `consumer` (KIP-848) groups |
| `group delete G` | same | Δ | confirms on TTY |
| `group delete-offsets G -t T [-p\|--all-partitions\|--offset-map] [--noconfirm]` | same | = | `--noconfirm` = `-y` |
| `group commit G -t T --offset X [-p\|--all-partitions\|--offset-map] [--noconfirm]` | same | Δ | admin OffsetCommit (no fake member join); `--offset` also takes timestamps, relative times, `+N`/`-N` shifts; `--dry-run`; `-t` repeatable |
| `group peek G [-t] [-p] [-B] [-A]` | same | = | |

### Cluster and config

| kaf 0.2 | kaf 2 | | Notes |
|---------|-------|-|-------|
| `nodes`, `node ls` | same | = | adds rack, `-o` |
| | `node describe ID` | + | broker configs |
| | `cluster info` | + | cluster ID, controller, broker version/flavor (Kafka / Redpanda / MSK / Confluent) |
| | `doctor` | + | connectivity diagnosis, see below |
| `config add-cluster N -b ... [--broker-version]` | same | Δ | gains auth flags; `--broker-version` accepted and ignored (ApiVersions negotiation) |
| `config add-eventhub N --eh-connstring` | same | = | |
| `config use-cluster N` | same | = | |
| `config select-cluster` (alias `ls`) | same | = | fuzzy picker |
| `config get-clusters` | same | = | adds provider and brokers columns |
| `config current-context` | same | = | |
| `config remove-cluster N` | same | = | also removes keychain secrets |
| `config import ccloud` | same | = | plus `import rpk`, `import properties FILE` |
| | `config add` | + | interactive onboarding wizard |
| | `config edit`, `config view` | + | `view` redacts secrets |
| `completion bash\|zsh\|fish\|powershell` | same | = | dynamic completion of clusters, topics, groups (cached briefly) |
| | `schema ...`, `schemas` | + | Schema Registry management (RFC 0005) |
| | `ui` | + | TUI (RFC 0003) |
| | `mcp` | + | MCP server (RFC 0004) |

## Configuration file

kaf 2 reads every valid kaf 0.2 config unchanged, and writes files that kaf 0.2 can
still read as long as no new-only features are used for that cluster. Unknown keys are
preserved on write.

```yaml
current-cluster: prod
clusters:
  # kaf 0.2 shape — unchanged
  - name: local
    brokers: [localhost:9092]

  # new optional keys (all additive)
  - name: prod
    provider: confluent            # confluent | redpanda | msk | eventhubs | generic
    brokers: [pkc-abc12.eu-central-1.aws.confluent.cloud:9092]
    security-protocol: SASL_SSL
    SASL:
      mechanism: PLAIN
      username: ABCDEFGHIJKLMNOP
      password: keyring:kaf/prod/sasl  # or inline, env:NAME, cmd:op read op://...
    schema-registry-url: https://psrc-xyz.eu-central-1.aws.confluent.cloud
    schema-registry-credentials:
      username: SRKEY
      password: keyring:kaf/prod/sr
    read-only: true                  # refuse mutating commands for this cluster
    mcp:
      access: read                   # read | write | admin (RFC 0004)

  - name: msk
    provider: msk
    brokers: [boot-abc.c2.kafka-serverless.eu-west-1.amazonaws.com:9098]
    security-protocol: SASL_SSL
    SASL:
      mechanism: AWS_MSK_IAM
    aws:
      profile: data-prod             # optional; default credential chain otherwise
      region: eu-west-1              # optional; derived from broker hostname
```

Kept keys and spellings from 0.2: `current-cluster`, `clusters[].name`, `brokers`,
`version` (ignored), `SASL` (`mechanism`, `username`, `password`, `clientID`,
`clientSecret`, `tokenURL`, `scopes`, `token`, `version`), `TLS` (`cafile`,
`clientfile`, `clientkeyfile`, `insecure`), `security-protocol`,
`schema-registry-url`, `schema-registry-credentials`.

Behavioral notes:

- `security-protocol` empty + `TLS` set ⇒ SSL; empty + `SASL` set ⇒ SASL_PLAINTEXT
  (0.2 behavior). Onboarding always writes it explicitly.
- `read-only: true` makes mutating commands fail early in every front end.

## Onboarding

Target: **from zero to `kaf topics` against a managed cluster in under a minute,
without reading docs.** Every flow ends by running the same checks as `kaf doctor`
and selecting the new cluster.

### `kaf config add` (wizard)

```
$ kaf config add
? Where is your cluster?  › Local / self-hosted
                            Confluent Cloud
                            Redpanda Cloud
                            Amazon MSK
                            Azure Event Hubs
? ...provider-specific questions...
✓ DNS  ✓ TCP  ✓ TLS  ✓ SASL/SCRAM-SHA-256  ✓ Metadata (3 brokers, 42 topics)
Added cluster "orders-prod" and made it current.
```

Each provider is also available non-interactively for scripts:

### Confluent Cloud

```sh
kaf config add confluent NAME --bootstrap pkc-...:9092 --api-key K --api-secret S \
    [--sr-url URL --sr-api-key K --sr-api-secret S]
kaf config add confluent NAME --from client.properties   # file from the Cloud console
kaf config import ccloud                                  # ~/.ccloud/config (0.2 compat)
```

- Pasting the *Clients → client.properties* snippet into the wizard is accepted and
  parsed (`bootstrap.servers`, `sasl.jaas.config`, `schema.registry.url`,
  `basic.auth.user.info`).
- Defaults: SASL_SSL, PLAIN, OS trust store.
- Optional (open question 1): log in through the Confluent Cloud API to list
  environments/clusters and create an API key, so the user only picks from a list.

### Redpanda Cloud

```sh
kaf config add redpanda NAME --bootstrap seed-...:9092 --user U --password P \
    [--mechanism SCRAM-SHA-256|SCRAM-SHA-512] [--sr-url URL]
kaf config import rpk [PROFILE]          # reads rpk profiles (rpk.yaml)
```

- Defaults: SASL_SSL, SCRAM-SHA-256, OS trust store; Schema Registry credentials
  default to the Kafka credentials (Redpanda SR uses the same users).
- Importing rpk profiles covers users who already ran `rpk cloud login`.
- Optional (open question 1): browser/device-code login to the Redpanda Cloud API,
  list clusters, fetch bootstrap and SR URLs, optionally create a SCRAM user.

### Amazon MSK

```sh
kaf config add msk NAME --bootstrap b-1.x.kafka.eu-west-1.amazonaws.com:9098 [--profile P]
kaf config add msk NAME --cluster-arn arn:aws:kafka:...          # resolves bootstrap brokers
kaf config add msk                                                # wizard lists clusters
```

- Defaults: IAM auth (`AWS_MSK_IAM` over SASL_SSL, port 9098), default AWS credential
  chain (env, profiles, SSO, IMDS), region derived from the broker hostname.
- With `--cluster-arn` or in the wizard, kaf uses the AWS Kafka API
  (`ListClustersV2`, `GetBootstrapBrokers`) to find the right endpoint for the chosen
  auth mode (IAM / SCRAM / TLS), provisioned and Serverless. This pulls in the AWS
  SDK, gated by the `aws` cargo feature (on by default).
- SCRAM (secrets in Secrets Manager) and mTLS clusters are supported by the same
  command with `--auth scram|tls`.
- `kaf doctor` recognizes the common failure (`Access denied` from IAM policy)
  and prints the missing `kafka-cluster:*` action.

### Azure Event Hubs

Unchanged: `kaf config add-eventhub NAME --eh-connstring '...'`, also offered in the
wizard.

### `kaf doctor`

Runs against the selected cluster (or `-c`) and prints one line per step with timing:
DNS resolution per bootstrap host → TCP connect → TLS handshake (certificate chain,
SNI, SAN match, expiry) → ApiVersions (detects Kafka / Redpanda / MSK flavor where
possible) → SASL handshake + authenticate → Metadata → advertised listeners
(every broker's advertised address resolves and accepts connections from here,
incl. TLS name checks) → full client connection → permission probes (describe
topics, list groups). Each failure prints a concrete hint. `-o json` for support
tickets (secrets never included).

Amended 2026-12 (implementation):

- ApiVersions runs *before* SASL: the protocol requires it (KIP-35/KIP-152 clients
  send ApiVersions first, and SaslAuthenticate's version comes from it).
- DNS → SASL run per bootstrap server; a failing bootstrap server is a warning when
  another one works (clients need only one). Doctor stops at the first failure that
  makes later steps meaningless.
- When SASL is not configured and the Metadata request is dropped, doctor probes the
  listener with SaslHandshake to say "this listener requires SASL (mechanisms...)".
- Permission probes only warn; they never fail the run.
- Flags: `--no-probes`, `--step-timeout DURATION` (per network step, default 10s;
  not `--timeout`, which is reserved for the global flag). Exit code 1 when a check
  fails. Live spinner view on a terminal, one table row per step in pipes
  (`-o tsv|jsonl|name|wide` also work), the full report with `-o json|yaml`.

## Open questions

1. Cloud API logins (Confluent, Redpanda) for picking clusters and minting
   credentials: in scope for 2.0, or 2.1? Static credentials + import cover the
   basic flow without any cloud API code.
2. Should mutating commands confirm on a TTY by default (proposed), or keep 0.2's
   no-prompt behavior for `topic delete` / `group delete`?
3. `topic create -r` default: broker default (proposed; works on 1-broker dev and
   3-broker clouds) vs. 0.2's hard-coded 1 (fails on most managed clusters).
4. Default secret storage for onboarding: OS keychain (proposed) vs. inline like 0.2.
   Keychain is unavailable on headless Linux; fall back to inline with `0600`.
5. Keep `kaf query` as a separate command, or alias it to `consume --key/--grep`?
