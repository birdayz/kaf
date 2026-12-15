# RFC 0002: CLI surface, configuration and cloud onboarding

- Status: Accepted (partially implemented)
- Created: 2026-12-08
- Depends on: RFC 0001

> **Implementation status (2026-12).** Implemented: the command tree and command-line compatibility, config file and profiles, `kaf config add` onboarding flows and `kaf doctor`.
> Not implemented: the global `--timeout` flag (each operation has its own deadline), `kaf cluster info`, and MSK `--cluster-arn` lookup / cluster-listing wizard (it fails with a hint to use `aws kafka get-bootstrap-brokers`). Onboarding against real cloud accounts is not claimed as verified here.

## Summary

Defines the `kaf` command tree, global flags, output formats, the backward-compatible
config file format, and the onboarding flows for Confluent Cloud, Redpanda Cloud,
Amazon MSK and Azure Event Hubs.

## Global flags and environment

| Flag | Env | Meaning |
|------|-----|---------|
| `--config PATH` | `KAF_CONFIG` | Config file (default `~/.kaf/config`) |
| `-c, --cluster NAME` | `KAF_CLUSTER` | Use this cluster for one invocation |
| `-b, --brokers a:9092,b:9092` | `KAF_BROKERS` | Override bootstrap servers (no config needed) |
| `--schema-registry URL` | `KAF_SCHEMA_REGISTRY` | Override Schema Registry URL |
| `-o, --output FORMAT` | | `table` (default), `json`, `yaml`; per-command extras |
| `--no-headers` | | Omit the table header row |
| `--timeout DURATION` | `KAF_TIMEOUT` | Overall request deadline (default 30s) |
| `-y, --yes` | | Skip confirmation prompts |
| `--kube-context NAME`, `--kube-namespace NAME` | `KAF_KUBE_CONTEXT`, `KAF_KUBE_NAMESPACE` | Where Kubernetes discovery looks (`kaf k8s`, `kaf config add k8s`, `kubectl kaf`) [default: current kube context and namespace] |
| `--via URL` | `KAF_VIA` | Tunnel broker connections: `k8s://[context]/[namespace]`, `ssh://[user@]host[:port]`, `socks5://host:port`, or `direct` (RFC 0007) |
| `-v` / `-vv` | `KAF_LOG` | Debug / protocol trace to stderr (`tracing`; `KAF_LOG` is an `EnvFilter` directive and wins over `-v`) |
| `--color auto\|always\|never` | `NO_COLOR` | Color control |

`--timeout` is specified here but not implemented yet (each operation has its own deadline).
Added by the 2026-12 review: `--columns NAMES` and `--sort [-]COLUMN` (RFC 0009) apply to every table
(`table`, `wide`, `tsv`); JSON/YAML output is never reshaped.

Resolution order for every setting: flag → env → selected cluster in config →
built-in default (`localhost:9092`, no auth).

## Output

> Superseded in detail by RFC 0009 (output, record formats and Unix pipelines).

- Tables are the default on a TTY and when piped. Columns are
  stable; new columns are only appended.
- `-o json` emits one JSON document; `-o yaml` the same as YAML. Field names are
  `snake_case` and part of the public contract (versioned with the binary).
- Records (`consume`, `group peek`, `query`) support `--output`:
  `default` (human: headers, key, partition, offset, timestamp on stderr; value on
  stdout, pretty/colored JSON), `raw`, `hex`, `json`, `json-each-row`, and
  `base64`. `--raw` stays as a hidden alias for `--output raw`.
- `json-each-row` uses this stable schema:

  ```json
  {"topic":"t","partition":0,"offset":0,"timestamp":"2025-07-04T12:53:46.841+02:00",
   "headers":[{"key":"h1","value":"hv1"}],"key":"1","payload":"{\"data\":1}"}
  ```

  Non-UTF-8 keys/payloads/headers: optional fields `key_encoding`/
  `payload_encoding` (`base64`) instead of lossy strings. Absent means UTF-8, so
  text-only pipelines need no encoding fields.

## Command tree

Commands, aliases and flags from the preceding implementation remain supported
unless an error explicitly names their replacement. The [CLI compatibility tests](../../crates/kaf-cli/tests/)
check the command set against a snapshot of the original registrations. The tables
summarize the current CLI contract.

### Topics

| Command or option | Notes |
|-------------------|-------|
| `topics`, `topic ls\|list` | supports `-o`, `--internal` and a name filter (glob) |
| `topic describe T` | shows size (DescribeLogDirs), low watermarks, approximate record count, consumer groups with lag; `--all-configs` shows defaults (audit T6) |
| `topic create T -p -r --compact` | supports repeatable `--topic-config k=v` (split on the first `=`; `--config` is taken by the global config-file flag); `-p` and `-r` default to the broker defaults (`-1`); `--dry-run` (validate only) |
| `topic delete T` | confirms on TTY (`-y` skips); accepts several topics / globs with preview; `--dry-run`. Globs never match internal topics |
| `topic add-config T K V` | IncrementalAlterConfigs SET; does not change other configs (audit T1) |
| `topic rm-config T A,B` | IncrementalAlterConfigs DELETE (audit T2) |
| `topic set-config T k=v,...` | accepts repeatable `k=v` args; values may contain `,` and `=` (audit T3). Rule: each pair splits on its first `=`; a comma starts a new pair only if followed by `name=` (`[A-Za-z0-9._-]+=`), otherwise it belongs to the value. Values containing `,name=` need `add-config` |
| `topic update T -p N --partition-assignments` | with `-p`: one replica list per new partition; without: one per existing partition (reassignment). krafka 0.33 cannot send assignments in CreatePartitions, so new partitions are created and then reassigned (they are empty, no data moves) |
| `topic lag T` | includes groups with committed offsets but no active members; shows state; `--read-uncommitted` measures against the high watermark instead of the LSO |
| `topic truncate T [--before OFFSET\|TIME]` | DeleteRecords, with plan preview; `--before` takes an offset (plain integers are always offsets; partitions ending below it are emptied), RFC 3339, relative (`-1h`) or `end` (default); `-p` limits partitions; `--dry-run` |
| `topic partition-for T KEY`, `topic partition-check T` | RFC 0006 |

### Consume / produce / query

| Command or option | Notes |
|-------------------|-------|
| `consume T` | default `--offset oldest`, exits at end unless `-f` |
| `--offset oldest\|newest\|N` | also `earliest`/`latest`, RFC 3339 timestamps, relative times (`-1h`, `-15m`) |
| `-f`, `-n/--tail`, `-l/--limit-messages`, `-p`, `-g`, `--commit`, `--read-committed` | `-l` caps messages *per partition*; `--max-messages` caps the total. Group consumption stops at the end of the partitions unless `-f` is set |
| `--header k:v` | record matches when **each filter** matches a header; additional record headers are allowed (audit C4). Filters are comma-separated; a comma splits only before `KEY:` |
| `--proto-include/--proto-exclude/--proto-type/--key-proto-type` | compiled with protox, no protoc needed |
| `--decode-msgpack` | alias of `--value-format msgpack` |
| `--key K`, `--grep RE` | filters; `kaf query` is shorthand for these |
| `--value-format/--key-format auto\|string\|json\|avro\|protobuf\|json-schema\|msgpack` | `auto` uses SR wire-format detection. For encoded output use `-o hex` or `-o base64` |
| `produce T` | stdin, one record per line; the `Sent record to partition P at offset O.` summary is printed to stderr only on a terminal (stdout is data, RFC 0009) |
| `-k`, `--raw-key`, `-H`, `-n/--repeat`, `-p`, `--partitioner`, `--timestamp`, `--input-mode line\|full`, `--input lines\|jsonl\|hex\|base64`, `--line-length-limit`, `--avro-schema-id`, `--avro-key-schema-id`, proto flags | |
| default partitioner | `java` by default; a null key uses sticky partitioning (audit P1). Named partitioners include `sarama` (FNV-1a with Sarama sign handling); the default is configurable per cluster (RFC 0006) |
| `--tombstone`, `--null-key` | audit P2 |
| `--template` | MiniJinja: `{{ i }}`, `uuid()`, `now()`, `rand_int(a,b)`, `env("X")`, filters; a leading-dot variable expression (`{{ .i }}`) fails with a hint naming the MiniJinja spelling |
| `--value-schema`, `--key-schema`, `--schema-id-in prefix\|prefix-guid\|header` | SR encoding (RFC 0005) |
| `--compression`, `--acks` | |
| `query T -k K --grep G` | |

Implementation notes (records, amended with the implementation):

- `consume --offset` accepts `oldest|earliest`, `newest|latest`, an offset, an RFC 3339
  time, a local date/time, `@EPOCH_MS` and relative times (`-1h`). A bare negative
  integer other than `-1` (newest) or `-2` (oldest) is an error that points to `-n`.
  With `-g` only `oldest|newest` apply (partitions without a commit); the group starts at its
  committed offsets. `-n/--tail N` means "the last N offsets" (audit C6).
- `consume --key`/`query` read only the key's partition unless `-p` or `--all-partitions`.
- `-o value` (pipe default) prints null values as an empty line; use `-o jsonl` to tell null
  from empty. `--header KEY` (no value) matches on presence.
- `produce --input` is `lines|jsonl|hex|base64` (`default` and `json-each-row` are aliases);
  `--acks 0|1|all`; `--acks` below `all` disables idempotence (Kafka requires `acks=all`).
- `produce --template` also exposes `line` (input line number) and `now_ms()`.
- The decode hook is `kaf_core::record::decode::ValueDecoder` (`prepare` is awaited before
  `decode`, so Schema Registry lookups can be async); decoders are chained in `DecoderChain`.

### Groups

| Command or option | Notes |
|-------------------|-------|
| `groups`, `group ls` | queries all brokers (failed brokers are reported, exit 5: partial failure); columns NAME, STATE, TYPE, MEMBERS; adds LAG with `--lag`; `-o wide` adds PROTOCOL, COORDINATOR |
| `group describe G [-t T] [--no-members]` | supports `consumer` protocol groups (KIP-848); an unknown group is an error naming `kaf groups` |
| `group delete G...` | group required; confirms on TTY; refuses non-empty groups |
| `group delete-offsets G -t T [-p\|--all-partitions\|--offset-map] [--noconfirm]` | `--noconfirm` = `-y` |
| `group commit G -t T --offset X [-p\|--all-partitions\|--offset-map] [--noconfirm]` | accepts `-o` as a short form of `--offset` here (`-o` is `--output` elsewhere): a `-o` value that is not an output format is the offset; admin OffsetCommit (no fake member join); `--offset` also takes timestamps, relative times, `+N`/`-N` shifts (targets outside the log are clamped; a time after the last record means the end offset); an explicit partition selection (`-p`, `--all-partitions` or `--offset-map`) is required; plan preview, `--dry-run`; `-t` repeatable |
| `group peek G [-t] [-p] [-B] [-A]` | |

### Cluster and config

| Command or option | Notes |
|-------------------|-------|
| `nodes`, `node ls` | includes rack and supports `-o` |
| `node describe ID [--all-configs]` | broker configs (non-default ones unless `--all-configs`); implemented in the 2026-12 review |
| `cluster info` | cluster ID, controller, broker version/flavor (Kafka / Redpanda / MSK / Confluent). *Not implemented yet*: `kaf nodes -o json` and `kaf doctor` (flavor) cover the pieces; the MCP `cluster` tool has the combined view |
| `doctor` | connectivity diagnosis, see below |
| `config add-cluster N -b ... [--broker-version]` | supports auth flags (`--security-protocol --sasl-mechanism --username --password --token --client-id --client-secret --token-url --oauth-audience --scopes --ca-file --client-cert --client-key --insecure --aws-profile --aws-region`); `--broker-version` accepted and ignored (ApiVersions negotiation); runs the connectivity check |
| `config add-eventhub N --eh-connstring` | |
| `config use-cluster N` | |
| `config select-cluster` (alias `ls`) | fuzzy picker; lists clusters instead when stdout is not a TTY or `-o` is given |
| `config get-clusters` | includes provider and brokers columns; no alias (`ls` selects a cluster) |
| `config current-context` | |
| `config remove-cluster N` | confirms on a TTY (`-y`/`--noconfirm` skips; refuses without a TTY unless `-y`); also removes keychain secrets |
| `config import ccloud` | idempotent upsert of cluster `ccloud` (audit S7); plus `import rpk [PROFILE]`, `import properties FILE` |
| `config add` | interactive onboarding wizard |
| `config edit`, `config view` | `view` redacts secrets |
| `config detect-sr [NAME]` | probes for a Schema Registry next to the brokers (RFC 0005); add/import do it automatically unless `--no-sr-probe` |
| `completion bash\|zsh\|fish\|powershell\|elvish` | prints a small registration script (clap_complete dynamic completion: the shell calls `COMPLETE=SHELL kaf -- ...` on TAB), so subcommands, flags and the names of clusters (from the config, no network), topics and groups (1.5 s deadline, cached 30 s, failures cached 10 s, silent) complete (audit X4) |
| `schema ...`, `schemas` | Schema Registry management (RFC 0005) |
| `ui` | TUI (RFC 0003) |
| `desktop` | Launch the GPUI desktop app (RFC 0003); `--synthetic` uses generated data and `--help` shows app options |
| `mcp` | MCP server (RFC 0004) |

`kaf desktop` passes `--config`, `-c`/`--cluster` and `--via` to the app. Place
desktop-specific options after `desktop`. Use a saved cluster profile for broker and
Schema Registry addresses: the launcher rejects `--brokers`, `--schema-registry`,
`--kube-context`, `--kube-namespace`, their environment variables and `kubectl kaf`
plugin mode rather than silently ignoring a connection setting.

## Configuration file

Existing valid configs using the base profile keys load unchanged. kaf writes files
that remain readable by clients supporting only those keys, provided no optional
features are configured for that cluster. Unknown keys are preserved on write.

```yaml
current-cluster: prod
clusters:
  # Base profile
  - name: local
    brokers: [localhost:9092]

  # Optional keys (all additive)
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

Base profile keys and spellings: `current-cluster`, `clusters[].name`, `brokers`,
`version` (ignored), `SASL` (`mechanism`, `username`, `password`, `clientID`,
`clientSecret`, `tokenURL`, `scopes`, `token`, `version`), `TLS` (`cafile`,
`clientfile`, `clientkeyfile`, `insecure`), `security-protocol`,
`schema-registry-url`, `schema-registry-credentials`.

Additional keys: `provider`, `read-only`, `aws` (`profile`, `region`),
`SASL.audience` (new-only, inside the `SASL` block, below) and
`SASL.extensions` (map of OAUTHBEARER SASL extensions, e.g. Confluent Cloud's
`logicalCluster` and `identityPoolId`).

Secret values (`SASL.password`, `SASL.clientSecret`, `SASL.token`,
`schema-registry-credentials.password`) may be inline or a reference:
`env:NAME`, `cmd:COMMAND` (trimmed stdout), `keyring:SERVICE/ACCOUNT` (OS
keychain; the service ends at the first `/`; kaf writes `keyring:kaf/CLUSTER/FIELD`).
`k8s-secret:` is reserved (RFC 0007).

Behavioral notes:

- `security-protocol` empty + `TLS` set ⇒ SSL; empty + `SASL` set ⇒ SASL_PLAINTEXT
  except for `AWS_MSK_IAM`, which implies SASL_SSL. Onboarding always
  writes it explicitly.
- `TLS` settings, including client certificates, apply to SASL_SSL too (mTLS plus
  SASL, audit S3).
- OAUTHBEARER: `token` is a static token; otherwise `clientID`, `clientSecret` and an
  `https://` `tokenURL` use the OAuth 2.0 client credentials grant (KIP-768), scopes
  sent space-separated. The optional `audience` is sent as the `audience` form
  parameter of the token request (Auth0-style providers such as Redpanda Cloud
  require it). `config import properties` maps no equivalent: librdkafka's
  `sasl.oauthbearer.config` belongs to its unsecure JWT and
  `sasl.oauthbearer.assertion.claim.aud` to its client assertion, and the Java
  client-credentials retriever has clientId, clientSecret and scope only.
  Tokens are cached per client and refreshed before expiry.
- `AWS_MSK_IAM` uses the native MSK IAM SASL mechanism. Credentials come from the AWS default chain or
  `aws.profile` and are fetched per connection (cached until 5 minutes before
  expiry, audit S4). Region: `aws.region` → broker hostname
  (`*.kafka.REGION.amazonaws.com`, `*.kafka-serverless.REGION...`) → AWS config chain.
  Without the `aws` cargo feature only `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/
  `AWS_SESSION_TOKEN` are read and profiles are an error.
- `read-only: true` makes mutating commands fail early in every front end.

## Onboarding

Target: **from zero to `kaf topics` against a managed cluster in under a minute,
without reading docs.** Every flow ends by running the same checks as `kaf doctor`
and selecting the new cluster.

### Common behavior of all add/import commands

Implemented 2026-12-08 (auth work area):

- Existing names are an error unless `--force` (the wizard asks instead).
- Template placeholders such as `{{ CLUSTER_API_KEY }}` from the Confluent console
  are rejected with a pointer to the field; entries are validated before saving.
- Secrets (open question 4, decided): `--secret-store auto|keyring|inline` (env
  `KAF_SECRET_STORE`, default `auto`). `auto` stores inline secrets in the OS keychain
  as `keyring:kaf/NAME/FIELD` and falls back to inline (config file is `0600`) with a
  warning when no keychain is available. Values given as `env:`/`cmd:`/`keyring:`
  references are stored as-is. `remove-cluster` deletes the `keyring:kaf/NAME/...`
  entries kaf created.
- After saving, a quick check (connect, describe cluster, list topics; 10 s) prints
  one line. On failure the entry is kept and `kaf doctor -c NAME` is suggested; the
  command still succeeds. `--no-check` skips it. (The full step-by-step
  `kaf doctor` output in the wizard example below is the target once doctor exists.)
- `config add PROVIDER` and the wizard make the new cluster current;
  `add-cluster`/`add-eventhub` only when no cluster is current or with `--use-it`;
  imports only when no cluster is current.
- Commands that add clusters create an explicit `--config` file that does not exist
  yet (audit S6 still applies to every other command).
- Imports are idempotent upserts by name (audit S7). An existing entry of the same
  name is only replaced if it came from the same source (`provider` matches;
  `ccloud` also accepts entries without a provider), otherwise it is skipped with a
  warning unless `--force`.
- `config import rpk [PROFILE]` imports all profiles of `rpk.yaml` (OS config dir,
  `--file` to override) or one; `--name` renames a single profile. Serverless
  profiles (`kafka_api.sasl.mechanism: CLOUD-OIDC`, `cloud_cluster.cluster_type:
  TYPE_SERVERLESS` or none) use the token of the org's redpanda-cloud provider
  (`provider:NAME`, RFC 0011) when one is configured. Without one they become
  SASL_SSL/OAUTHBEARER with `token: cmd:rpk cloud auth token`, and Schema Registry
  uses the same token as a bearer token (HTTPS only: a plain-http registry URL gets
  no token and a warning). The note warns that this is rpk's current Cloud login and
  that it expires, names the profile's org and rpk's current login org (or says rpk
  has none) when they differ, and, with the redpanda-cloud feature, suggests
  `kaf provider add redpanda-cloud`. Dedicated/BYOC cloud profiles without a SASL
  user keep the warning.
  `config import properties FILE [--name]` maps Java and librdkafka keys
  (`bootstrap.servers`,
  `security.protocol`, `sasl.mechanism(s)`, `sasl.jaas.config`, `sasl.username`,
  OAuth `sasl.oauthbearer.*`, PEM `ssl.*.location`, `schema.registry.url`,
  `basic.auth.user.info`); JKS/PKCS12 stores produce a warning.
- `config edit` edits a private temporary copy in `$VISUAL`/`$EDITOR` and replaces
  the file atomically only when it parses and every cluster validates (secrets are
  not resolved); on errors it offers to edit again. The text is kept as written.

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
kaf config import ccloud                                  # ~/.ccloud/config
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
  Serverless profiles keep using that login: Kafka gets OAUTHBEARER and Schema
  Registry gets bearer auth, both through `cmd:rpk cloud auth token`. The token
  belongs to rpk's *current* Cloud login, so it expires and is only valid for
  that login's org; the import warns when the profile's
  `cloud_cluster.auth_org_id` differs from rpk's `current_cloud_auth_org_id`.
  Re-run `rpk cloud login` when it expires. With a redpanda-cloud provider for
  the org (RFC 0011), the import uses its org-scoped `provider:NAME` token instead.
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
- *Not implemented yet (2026-12-08):* `--cluster-arn` fails with a hint to run
  `aws kafka get-bootstrap-brokers`, and the wizard asks for the bootstrap brokers
  instead of listing clusters. Planned:
  with `--cluster-arn` or in the wizard, kaf uses the AWS Kafka API
  (`ListClustersV2`, `GetBootstrapBrokers`) to find the right endpoint for the chosen
  auth mode (IAM / SCRAM / TLS), provisioned and Serverless. This pulls in the AWS
  SDK, gated by the `aws` cargo feature (on by default).
- SCRAM (secrets in Secrets Manager) and mTLS clusters are supported by the same
  command with `--auth scram|tls` (`--user/--password`; `--client-cert/--client-key
  [--ca-file]`). kaf warns when the broker port doesn't match the auth mode
  (9098/9198 IAM, 9096/9196 SCRAM, 9094/9194 TLS).
- `kaf doctor` recognizes the common failure (`Access denied` from IAM policy)
  and prints the missing `kafka-cluster:*` action.

### Azure Event Hubs

Use `kaf config add-eventhub NAME --eh-connstring '...'`, also offered in the
wizard and as `kaf config add eventhubs NAME --connection-string '...'`. The broker is
taken from the connection string's `Endpoint=sb://HOST/` (port 9093), so sovereign
clouds work too.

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
- Schema Registry (added 2026-12): when the cluster has a `schema-registry-url`, doctor
  appends **Registry net** (DNS → TCP → TLS to the registry, with the certificate chain
  for https) and **Registry** (through `kaf-codec`'s client: global mode, subject count,
  contexts, whether the GUID endpoint exists, schema types, and the configured context).
  Registry failures fail the run; an unknown configured context only warns. With a
  `via` tunnel the raw registry checks are skipped and the API check goes through the
  tunnel's SOCKS5 proxy (`RegistryConfig::proxy`). `--no-registry` skips these steps,
  `--registry-only` runs only them.
- `diagnose` is `Send` (`Observer: Send + Sync`), so it can be spawned on a multi-threaded
  runtime (the MCP server does).
- Flags: `--no-probes`, `--step-timeout DURATION` (per network step, default 10s;
  not `--timeout`, which is reserved for the global flag). Exit code 1 when a check
  fails. Live spinner view on a terminal, one table row per step in pipes
  (`-o tsv|jsonl|name|wide` also work), the full report with `-o json|yaml`.

## Open questions

1. Cloud API logins (Confluent, Redpanda) for picking clusters and minting
   credentials: in scope for 1.0, or 1.1? Static credentials + import cover the
   basic flow without any cloud API code.
   Answered 2026-12-14 by [RFC 0011](0011-cluster-providers.md): in scope, as cluster providers.
2. Should mutating commands confirm on a TTY by default (proposed), or omit
   confirmation for `topic delete` / `group delete`?
3. `topic create -r` default: broker default (proposed; works on 1-broker dev and
   3-broker clouds) vs. a fixed value of 1 (fails on most managed clusters).
4. ~~Default secret storage for onboarding~~ Decided 2026-12-08: OS keychain when
   available, inline (`0600`) fallback; `--secret-store` / `KAF_SECRET_STORE`
   override (see "Common behavior").
5. Keep `kaf query` as a separate command, or alias it to `consume --key/--grep`?
