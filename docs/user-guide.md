# kaf user guide

[Install kaf](../README.md#install) · [Connect to a cluster](#add-a-cluster) · [Configuration](#configuration) · [Kubernetes](#kubernetes) · [Terminal UI](#terminal-ui) · [Desktop app](#desktop-app) · [MCP server](#mcp-server)

Run `kaf --version` to check which version is on your `PATH`.
See [release channels](releasing.md#channels) for packaging details.

## Working with records

Start a fresh [test broker](../README.md#quick-start) on `localhost:9092`. These examples
write records and commit group offsets. In a new shell, clear connection overrides and
use an empty config so writes cannot go to a saved cluster:

```sh
unset KAF_CLUSTER KAF_BROKERS KAF_VIA KAF_SCHEMA_REGISTRY KAF_KUBECTL_PLUGIN
KAF_CONFIG=$(mktemp) || exit 1
export KAF_CONFIG
```

Run the examples in order in this shell, then close it. They show piped output and use
[jq](https://jqlang.org/).

[Topics](#topics-and-records) · [Pipelines](#pipelines) · [Consumer groups](#consumer-groups) · [Schema Registry](#schema-registry) · [Output formats](#output-formats)

### Topics and records

<!-- check -->
```console
$ kaf topic create orders -p 3
$ echo '{"id":1,"total":12.5}' | kaf produce orders -k customer-42
$ kaf consume orders
{"id":1,"total":12.5}
$ kaf consume orders -o jsonl
{"topic":"orders","partition":0,"offset":0,"timestamp":"…","timestamp_type":"create","headers":[],"key":"customer-42","value":{"id":1,"total":12.5},"value_encoding":"json"}
```

`consume` stops at the end of the log unless you pass `-f`. On a terminal it prints metadata
(`orders/0@0 · … · key customer-42`) and a highlighted value; in a pipe it prints the value, one per
line. `-o jsonl` includes the key, headers and timestamp.

<!-- check -->
```console
$ kaf topics
NAME     PARTITIONS   REPLICAS
…
orders            3          1
…
$ kaf topic describe orders
orders                                              3 partitions · RF 1 · delete
────────────────────────────────────────────────────────────────────────────────
Records   ≈1      Size   100             Retention   7d
Leaders   1:3     ISR    all in sync     ID          …

PARTITION   LEADER   REPLICAS   ISR   LOW   HIGH   RECORDS   SIZE
        0        1   1          1       0      1         1   100
        1        1   1          1       0      0         0   0
        2        1   1          1       0      0         0   0
…
$ kaf topic partition-for orders customer-42
PARTITIONER          PARTITION   DEFAULT
java                         0   true
librdkafka                   2   false
librdkafka-murmur2           0   false
sarama                       0   false
sarama-reference             2   false
```

The default partitioner is the Java client's murmur2, so `kaf produce -k` puts a key on the
partition your Java, Kafka Streams, franz-go and Redpanda clients use. `partition-for` shows what
other clients would choose.

### Pipelines

![Filter orders with jq and check consumer group lag](img/cli-pipeline.png)

<!-- check -->
```console
$ kaf topic create big-orders -p 3
$ echo '{"id":2,"total":480}' | kaf produce orders -k customer-17
$ kaf consume orders -o jsonl | jq -c 'select(.value.total > 100)' | kaf produce big-orders --input jsonl
$ kaf consume big-orders -o jsonl | jq -c '[.key, .value.total]'
["customer-17",480]
$ kaf topics -o json | jq -r '.[] | select(.name == "orders") | .partitions'
3
```

`--input jsonl` uses the recorded timestamp and partition. To repartition into a topic with a
different layout, add `--ignore-partition`. Decoded keys and values are re-encoded. This can
change the key bytes used for compaction and partitioning. For example, replaying Protobuf
records from early Rust builds can move message indexes from the key into its schema header.

To copy committed records without decoding, use a destination with the same partition count
and a byte-preserving pipe. On Windows, use PowerShell 7.4 or newer or `cmd.exe`. Older
PowerShell versions can change non-ASCII text. In Bash scripts, use `set -o pipefail` to
detect errors on either side of the pipe. A failed copy can leave partial results.

<!-- check replay -->
```console
$ kaf topic create orders-copy -p 3
$ kaf consume orders --read-committed --exact -o jsonl | kaf produce orders-copy --input jsonl
```

Commands that delete or overwrite ask for confirmation on a terminal and refuse to run
without `-y` when stdin is not a terminal.

### Consumer groups

<!-- check -->
```console
$ kaf consume orders -g billing --commit -y > /dev/null
$ echo '{"id":3,"total":20}' | kaf produce orders -k customer-42
$ kaf groups --lag
NAME      STATE   TYPE      MEMBERS   LAG
…
billing   Empty   classic         0     1
…
$ kaf group describe billing
billing   Empty · classic · 0 members

TOPIC    PARTITION   COMMITTED   END   LAG   MEMBER
orders           0           1     2     1   -
…
Total lag  1
```

Lag is measured against the last stable offset. `kaf group commit` moves a group's offsets
(with a plan and `--dry-run`); `kaf consume -g` reads as the group and warns before joining one
that has live members.

### Schema Registry

kaf reads and writes all three built-in Confluent formats: Avro, Protobuf and JSON Schema.
Keys and values can use different schemas. On consume, kaf looks up each schema from the
record headers or payload prefix. Use `-o jsonl` to see `key_schema` and `value_schema`.

Set `schema-registry-url` on the cluster or pass `--schema-registry URL`. For a local test,
keep Kafka running and start Redpanda in a separate terminal for its Schema Registry:

```sh
docker run --rm -p 127.0.0.1:18081:8081 redpandadata/redpanda:v26.2.7 redpanda start --mode dev-container --smp 1
```

In the [local test shell](#working-with-records), change to an empty directory. Download
the example schemas and point kaf at the test registry:

<!-- check sr -->
```sh
for file in payment.avsc refund.proto customer.json; do
  curl -fsSLO "https://raw.githubusercontent.com/birdayz/kaf/master/examples/schemas/$file"
done
export KAF_SCHEMA_REGISTRY=http://localhost:18081
```

**Avro.** Register [Payment](../examples/schemas/payment.avsc) once, then produce by subject.
Use `payments-value@1` to pin a version, or `auto` to use the topic's default value subject.

<!-- check sr -->
```console
$ kaf schema register payments-value -f payment.avsc --dry-run
✓ would register payments-value as a new version (compatible)
$ kaf schema register payments-value -f payment.avsc
✓ registered payments-value version 1 (id …)
$ kaf topic create payments
$ echo '{"id":7,"order_id":2,"amount":99.5,"currency":"EUR"}' | kaf produce payments --value-schema payments-value
$ kaf consume payments
{"id":7,"order_id":2,"amount":99.5,"currency":"EUR"}
$ kaf schema ls
SUBJECT          TYPE   VERSION     ID   REFS
…
payments-value   avro         1   …      0
…
$ kaf schema describe payments-value@latest
{"type":"record","name":"Payment","namespace":"shop","fields":[{"name":"id","type":"long"},{"name":"order_id","type":"long"},{"name":"amount","type":"double"},{"name":"currency","type":"string"}]}
```

**Protobuf.** `--register` registers the [schema file](../examples/schemas/refund.proto) under
`refunds-value`. Use `--proto-type` to pick a message when the file defines more than one.
The JSON mapping uses camelCase field names and strings for 64-bit integers.

<!-- check sr -->
```console
$ kaf topic create refunds
$ echo '{"paymentId":"p7","cents":"9950"}' | kaf produce refunds --value-schema-file refund.proto --register --proto-type shop.Refund
$ kaf consume refunds
{"paymentId":"p7","cents":"9950"}
```

**JSON Schema.** `--validate` checks the document against the [registered schema](../examples/schemas/customer.json).
On produce, a mismatch stops the send. On consume, kaf warns and displays the data as ordinary
JSON, text or binary unless encryption rules require masking. JSON whitespace can change.
Use `--exact -o jsonl` for the original bytes.
Use `--value-format json-schema` for registry-framed JSON and `--value-format json` for plain JSON.

<!-- check sr -->
```console
$ kaf topic create customers
$ echo '{"id":7,"name":"Ada"}' | kaf produce customers --value-schema-file customer.json --register --validate
$ kaf consume customers --value-format json-schema --validate
{"id":7,"name":"Ada"}
```

For keys, use `--key-schema`, `--key-schema-file` and `--key-proto-type`. By default, kaf writes a
numeric schema ID in the payload prefix. If the registry supplies GUIDs, `--schema-id-in header`
keeps framing out of the payload, including Protobuf message indexes. Use `prefix-guid` only
when consumers understand GUID prefixes. Custom registry plugins are not built-in codecs.

**Contexts.** Run `kaf schema contexts` to list them and `kaf schema ls --context billing` to list
subjects in `.billing`. A qualified subject selects a context independently of where the schema
ID is stored. For example, `kaf produce orders --value-schema ':.billing:orders-value' --schema-id-in header`
writes the GUID in the record header with no magic byte in the value. Headers are detected
automatically on consume. Numeric IDs can repeat across contexts. Set `context: .billing` in the
cluster's `schema-registry:` block to look up IDs there first and resolve unqualified subjects.

Compatibility checks and registration previews can include the previous schema in the
registry’s explanation. Review the output before sharing it.

For `schema register` and `schema check`, an unqualified reference uses the context of the
schema being registered or checked. For example, `--ref shop.Address=address@latest` on
`:.billing:orders-value` selects the latest version of `:.billing:address`. To use another
named context, qualify the reference, as in `--ref shop.Address=:.shared:address@2`.
Confluent 8.4.1 rejects explicit references from a named context to the default context
(`:.:address`, error 42201). Register the dependency in the same context instead.

When copying records, keep the schema metadata from `-o jsonl` with each key and value. It
identifies the schema and distinguishes Avro JSON bytes from decimal text. Numeric IDs can
refer to different schemas in different registries. On automatic replay, kaf checks the
format and the recorded GUID. Without a GUID, kaf checks the recorded context instead. This
cannot distinguish two schemas of the same format, context and ID in different registries.
Choosing a destination with `--key-schema` or `--value-schema` overrides these checks. For Protobuf
decoded with local files, copy framed records with `consume --exact -o jsonl` to retain the
schema ID and message indexes.

When kaf detects encryption rules, it displays protected fields as `<encrypted>`. If kaf can't
resolve the protected fields or the format, framing, decoding or validation check fails, it
masks the entire key or value. kaf suppresses payload details in codec errors for these
schemas, but it doesn't encrypt or decrypt data.

`produce` rejects masked JSONL only when you keep the `encrypted` metadata in `key_schema` or
`value_schema`. Don't replay masked `json`, `json-each-row` or JSONL without that metadata:
it can publish the literal text `<encrypted>`. Use `consume --exact -o jsonl` to copy the
original bytes without decoding or masking them.

Close the local test shell to restore your usual config and registry settings.

**Backups and migration.** This example needs a registry with contexts, such as Confluent
Schema Registry. Select the registry you want to migrate and replace `billing` and `staging`
with the source and destination contexts. Use a fresh, private directory: the schema
inspector redacts sensitive properties and summarizes rules, but backup files contain
full contracts. Check the dry run before registering the active versions in the destination:

```sh
kaf schema export ./billing-backup --context billing
kaf schema import ./billing-backup --context staging --dry-run
kaf schema import ./billing-backup --context staging
```

Import registers dependencies first and updates reference versions. It does not preserve
numeric IDs. A dry run cannot check a schema against dependencies that have not yet
been registered.

When moving JSON Schemas from Redpanda to Confluent, compare each `$ref` with its
reference name. Redpanda can store `/address.json` for `address.json` without changing
the name. Confluent rejects that mismatch with error `42201`. Use the same path in both
places and check the base URI first: a leading slash can change the target.

See [RFC 0005](rfc/0005-schema-registry.md) for compatibility checks, diffs and
registry settings.

## Add a cluster

`kaf config add` walks you through saving and testing a connection. It uses the OS keychain
when available. For Azure Event Hubs, enter the connection string at the masked prompt
instead of putting it in your shell history.

For scripts, choose your provider below and replace the sample connection details.
`env:NAME` reads a secret from the named environment variable.

**Confluent Cloud**

```sh
kaf config add confluent prod --bootstrap pkc-abc12.eu-central-1.aws.confluent.cloud:9092 \
    --api-key KEY --api-secret env:CC_SECRET \
    --sr-url https://psrc-xyz.aws.confluent.cloud --sr-api-key SRKEY --sr-api-secret env:CC_SR_SECRET
```

**Redpanda**

```sh
kaf config add redpanda rp --bootstrap seed-abc.byoc.prd.cloud.redpanda.com:9092 --user app --password env:RP_PASSWORD
```

**Amazon MSK**

```sh
kaf config add msk orders-msk --bootstrap b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098 --profile data-prod
```

**Other Kafka clusters**

```sh
kaf config add generic corp --bootstrap k1:9093 --security-protocol SASL_SSL \
    --sasl-mechanism SCRAM-SHA-512 --username app --password env:KAFKA_PASSWORD
```

To import existing settings, use `kaf config import ccloud`, `kaf config import rpk`
or `kaf config import properties FILE`.

To add a local broker directly and check the connection, use `add-cluster` and `doctor`:

<!-- check -->
```console
$ kaf config add-cluster local -b localhost:9092
Added cluster "local" and made it current.
✓ Connected in …: 1 broker, … topics
$ kaf config get-clusters
CURRENT   NAME    BROKERS          AUTH   PROVIDER
*         local   localhost:9092   -      -
$ kaf -c local doctor
STATUS   CHECK                  TARGET           MS    SUMMARY                          HINT
ok       config                 -                 …    PLAINTEXT · no authentication    -
ok       dns                    localhost:9092    …    …                                -
ok       tcp                    localhost:9092    …    connected to …                   -
skip     tls                    localhost:9092    -    not used (PLAINTEXT)             -
ok       api_versions           localhost:9092    …    …                                -
skip     sasl_handshake         localhost:9092    -    not used (PLAINTEXT)             -
ok       metadata               -                 …    1 broker · controller 1 · …      -
ok       advertised_listeners   -                 …    1 of 1 reachable: localhost:9092 -
ok       client                 -                 …    connected; …                     -
ok       describe_topics        -                 …    … topic… visible                 -
ok       list_groups            -                 …    … consumer group… visible        -
```

## Configuration

kaf stores its configuration in `~/.kaf/config` (YAML). It creates the file with mode `0600`
and preserves unknown keys when saving. `kaf config view` redacts secrets.
`kaf config edit` opens the file in `$EDITOR` and validates it before saving.

<!-- check yaml -->
```yaml
current-cluster: prod
clusters:
  - name: prod
    brokers: [b1.example.com:9093, b2.example.com:9093]
    security-protocol: SASL_SSL
    SASL:
      mechanism: SCRAM-SHA-512
      username: app
      password: env:KAFKA_PASSWORD     # or cmd:op read op://vault/kafka/password, keyring:kaf/prod/password
    TLS:
      cafile: /etc/ssl/kafka-ca.pem
    schema-registry-url: https://registry.example.com
    read-only: true                    # kaf ui, kaf desktop and kaf mcp refuse writes on this cluster
  - name: cloud-serverless
    brokers: [example.redpanda.com:9092]
    security-protocol: SASL_SSL
    SASL:
      mechanism: OAUTHBEARER
      clientID: my-client
      clientSecret: env:OAUTH_CLIENT_SECRET
      tokenURL: https://idp.example.com/oauth/token
      # Optional; sent as the token request's `audience` form parameter.
      audience: cloudv2-production.redpanda.cloud
      scopes: [kafka]
```

More flavors (SASL_PLAINTEXT, OAuth, MSK IAM, client certificates, Schema Registry basic auth):
[examples/](../examples).

| Variable | Flag | Meaning |
|---|---|---|
| `KAF_CONFIG` | `--config` | Config file |
| `KAF_CLUSTER` | `-c, --cluster` | Cluster from the config for this invocation |
| `KAF_BROKERS` | `-b, --brokers` | Bootstrap servers; no config needed |
| `KAF_SCHEMA_REGISTRY` | `--schema-registry` | Schema Registry URL |
| `KAF_VIA` | `--via` | Tunnel: `k8s://`, `ssh://`, `socks5://`, or `direct` |
| `KAF_CACHE` | `--cache` | Local record cache: `auto`, `on`, `off` ([RFC 0010](rfc/0010-record-cache.md)) |
| `KAF_SECRET_STORE` | `--secret-store` | Where `config add` stores secrets: `auto`, `keyring`, `inline` |
| `KAF_RPK` | | The `rpk` binary kaf asks for Redpanda Cloud tokens [default: `rpk` on `PATH`] |
| `KAF_LOG` | `-v`, `-vv` | Debug and protocol traces on stderr |
| `NO_COLOR`, `CLICOLOR_FORCE` | `--color` | Color control |

Secret values in the config are literal, or a reference: `env:NAME`, `cmd:COMMAND` (stdout) or
`keyring:SERVICE/NAME/FIELD`, or `provider:NAME` for a token of a configured provider (fetched
per connection). kaf never prints secrets.

## Kubernetes

kaf finds Strimzi, Redpanda Operator and Confluent for Kubernetes clusters in your kubeconfig and
connects through the Kubernetes API. Nothing is installed in the cluster, and in-cluster broker
addresses work. Details: [RFC 0007](rfc/0007-kubernetes-and-tunneling.md).

```sh
kaf k8s ls -A                          # clusters in all namespaces
kaf config add k8s kafka/my-cluster    # saves k8s/kafka/my-cluster; credentials stay in the cluster's Secrets
kaf -c k8s/kafka/my-cluster topics
```

A kube context is a cluster provider ([RFC 0011](rfc/0011-cluster-providers.md)). `kaf clusters`
lists your entries grouped by provider. Imported entries remember where they came from, so
`clusters sync` can refresh them:

```sh
kaf clusters discover                          # every provider; ADDED names the entry, if any
kaf clusters import my-context kafka/my-cluster   # works without setup for any kube context
kaf provider add k8s prod-eu --context prod-eu -n kafka
kaf clusters import prod-eu --all
kaf clusters sync --dry-run                    # what changed in the cluster since the import
```

The `config` commands keep working: `config add-cluster`, `use-cluster` and `remove-cluster`
do the same as `clusters add NAME -b ...`, `clusters use` and `clusters remove`, and
`config add k8s` links its entry to the context's provider like `clusters import`, so
`clusters sync` refreshes it too (unless another provider has the context's name).

To use kaf as a [kubectl plugin](krew.md), put a link named `kubectl-kaf` to the `kaf`
executable on your `PATH`. Then `kubectl kaf topics` uses kubectl’s current context and namespace.
For an SSH tunnel instead of Kubernetes, use `kaf --via ssh://bastion topics`.

## Redpanda Cloud

A Redpanda Cloud organization is a cluster provider for its serverless clusters
([RFC 0011](rfc/0011-cluster-providers.md)). kaf reuses your rpk login: log in once with
`rpk cloud login`, and kaf asks rpk for the token (`rpk cloud auth token`; set `KAF_RPK` if rpk
isn't on your `PATH`). Several organizations work at once: when rpk is logged in to another
one, or rpk isn't found (a desktop app started from a launcher), kaf reads the org's saved login
from rpk.yaml. kaf only reads from Redpanda Cloud.

```sh
kaf provider add redpanda-cloud                # rpk's org; on a terminal, pick one; --org ID|NAME
kaf provider status                            # org, login, token expiry
kaf clusters discover acme                     # serverless clusters, across resource groups
kaf clusters import acme default/sandbox       # no credentials: the Cloud login is the Kafka login
kaf -c acme/default/sandbox topics
```

Imported entries authenticate with the provider's token (`token: provider:acme` for SASL
OAUTHBEARER and the Schema Registry), fetched for every connection. A cluster reachable only
over private networking needs a route into its network, e.g. `--via ssh://bastion`; with both,
public is the default and `--network private` picks the other. `kaf doctor -c acme/default/sandbox`
checks the login and the cluster in Redpanda Cloud before Kafka.

Dedicated and BYOC clusters are not listed: their Kafka listeners don't take the Cloud login.
Add them by hand with a SCRAM user (create one in the Redpanda Cloud console or with rpk):

```sh
kaf config add redpanda prod --bootstrap seed.example.com:9092 --user alice --password env:RP_PASSWORD
```

## Terminal UI

`kaf ui` (or `kaf ui -c prod`) opens a full-screen browser. `kaf ui --demo` shows sample data
without a cluster.

| Key | Action |
|---|---|
| `1` … `5` | Topics, Groups, Schemas, Nodes, Clusters |
| `enter`, `esc` | Open, back |
| `/` | Filter the list (in Messages: find, then `n` / `N`) |
| `m` | Message browser of the selected topic |
| `f`, `s`, `P` | Messages: follow, seek (same syntax as `consume --offset`), choose partitions |
| `e`, `y` | Messages: export as jsonl, copy value |
| `p`, `c`, `d` | Topics: produce, create topic, delete topic |
| `p`, `c` | Messages: produce a new record or a copy of the selected record |
| `S`, `K` | Messages: inspect the value or key schema |
| `C`, `a` | Schemas: choose a context, open registry actions |
| `i`, `d` | Subject: inspect the contract, compare with the previous version |
| `ctrl-k` | Command palette |
| `?`, `q` | Help for the current view, quit |

### Clusters and providers

Clusters (`5`) lists your clusters grouped by provider, like `kaf clusters`: configured providers
first, then kube contexts, then clusters added by hand under "Configured". Opening the view
discovers every provider in the background, including the current kube context, and keeps the
result for five minutes (`r` discovers again). Clusters a
provider found that aren't in the config yet show up as dimmed rows under it. If discovery fails
(a forbidden namespace, an unreachable context, an expired login), the provider row says why
and what to do. At the top, kaf suggests providers it finds on this machine: kube contexts
from your kubeconfig and the organizations of your rpk logins. Nothing logs in until you add one.

| Key | Action |
|---|---|
| `enter` | Switch to a cluster, import a dimmed one, add a suggested provider, or discover a provider again |
| `space`, `i` | Mark discovered clusters, import the marked ones (or the selected one) |
| `I` | Import everything the provider under the cursor found |
| `a` | Add a cluster by hand (like `kaf clusters add NAME -b HOST:PORT`) |
| `e`, `R`, `d` | Edit, rename or remove a cluster (type its name to confirm) |
| `w` | Toggle `read-only` |
| `S` | Sync a cluster, or every cluster of the provider under the cursor, from its provider |
| `P` | Providers |
| `r` | Refresh, check reachability and discover again |

Importing checks the connection right after saving. If a cluster needs credentials kaf can't
find on its own (a SASL listener without a readable user, or several users), kaf asks only for
what is missing: a username and password, or which user. A typed password goes to the OS
keychain if there is one, else into the config file (readable only by you, and the UI says so).
Imports, like everything else here, are saved with the same code as `kaf clusters import`.

Providers (`P` in Clusters) lists configured providers and suggestions. `enter` adds a suggestion
or shows a provider's clusters, `a` adds a kube context by hand, `e` edits, `d` removes (type the
name; the provider's clusters stay unless you tick "Remove all"), and `L` logs in again for
providers with a login of their own. Kubernetes logins belong to the kubeconfig.

`kaf ui` saves every change to the config file at once, starting from the file as it is on disk.
When another kaf process changes the file, the UI reloads it. `read-only` protects a cluster's data,
not its config entry: you can still edit or remove the entry.

### Produce with a schema

Press `Ctrl-G` in the producer to edit schema settings. Select a key and value writer
independently: `auto`, a subject such as `:.billing:orders-value@2`, `id:42` or `guid:UUID`.
Enter a full message name for Protobuf if needed. Choose `prefix`, `prefix-guid` or `header`
for the ID placement. `Ctrl-G` returns to the message. Enter JSON for each schema-backed
field, including quotes around strings. Press `Ctrl-S` to submit.

On a copy, blank schema settings keep the original writers and framing. Masked records and
unresolved schema frames cannot be copied. For an exact byte copy, use the CLI with
`consume --exact -o jsonl`. A `read-only` cluster blocks producing and registry changes.

The [desktop app](gui-spikes/gpui.md#messages-and-schemas) has the same schema options. In either
interface, use **Schemas → Actions** to look up an ID or GUID, check or register a schema
file with references, change compatibility or mode, delete versions, export or import.
Choosing a context in the browser does not change the cluster profile. Check the qualified
subject and destination context before confirming a write.

## Desktop app

[Install the desktop app](gui-spikes/gpui.md#run-it) alongside the CLI. Run `kaf desktop`
for your current cluster, or `kaf desktop --synthetic` to explore sample data without a broker.
To investigate lag, replace `prod` with the name of a saved cluster:

```sh
kaf desktop --cluster prod --view groups
```

Select a group and press Enter. Select a partition and press Enter again to inspect records
near its committed offset. Esc returns to the group. See the [desktop guide](gui-spikes/gpui.md)
for keyboard shortcuts, the record editor and offset resets.

## MCP server

`kaf mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server over stdio for
Claude, Cursor, VS Code and other agents.

<!-- check -->
```console
$ kaf mcp install claude-code --print
{
  "mcpServers": {
    "kaf": {
      "type": "stdio",
      "command": "…",
      "args": [
        "mcp"
      ]
    }
  }
}
```

Omit `--print` to write the entry to the client’s config. Replace `claude-code` with
`claude-desktop`, `cursor` or `vscode` for other clients.

By default an agent can only read: list topics and groups, consume a bounded number of
records, check schemas and run diagnostics. `--allow-write` adds produce, create topic, alter config and
offset resets; `--allow-admin` adds deletions. Tools above the allowed tier are not listed,
mutations are dry-runs first, `--audit-log FILE` records changes, and clusters with `read-only: true`
stay read-only. `kaf mcp tools [--allow-write]` shows what an agent would see. See
[RFC 0004](rfc/0004-mcp-server.md).

## Output formats

| `-o` | Output |
|---|---|
| `table` (default), `wide` | Aligned columns on a terminal; plain aligned columns in a pipe; `wide` adds columns |
| `json`, `jsonl`, `yaml` | The same data as structured output; `jsonl` is one object per line |
| `tsv`, `name` | Tab-separated rows for `awk` and `cut`; one name per line for `xargs` |
| `pretty`, `value` | Records: metadata and highlighted value (terminal default); value only, one per line (pipe default) |
| `raw`, `hex`, `base64` | Record values as unchanged bytes, hexadecimal or Base64 |
| `json-each-row` | One record per line without schema or masking metadata. For byte copies, see [the `consume --exact` pipeline](#pipelines). |

Also `--columns`, `--sort`, `--no-headers`. Exit codes: 0 success, 1 general error, 2 usage error,
3 not found, 4 authentication or authorization failure, 5 partial failure.
Specification: [RFC 0009](rfc/0009-output-and-pipelines.md).

## Shell completion

Cluster names come from the local config. Topic and group lookups have a 1.5 second deadline.
If a lookup fails, completion returns no candidates without printing errors at the prompt.

Add the line for your shell to its startup file:

| File | Line |
|---|---|
| `~/.bashrc` | `source <(kaf completion bash)` |
| `~/.zshrc` | `source <(kaf completion zsh)` |
| `~/.config/fish/config.fish` | `kaf completion fish \| source` |

## Windows ZIP installation

On Windows x86_64, download [the ZIP](https://github.com/birdayz/kaf/releases/download/v1.0.0/kaf_v1.0.0_windows_amd64.zip)
and [`SHA256SUMS`](https://github.com/birdayz/kaf/releases/download/v1.0.0/SHA256SUMS).
In that directory, paste this block into PowerShell to verify and extract the ZIP without
running a script or changing your policy:

```powershell
& {
    $ErrorActionPreference = 'Stop'
    $zip = 'kaf_v1.0.0_windows_amd64.zip'
    $sha = [Security.Cryptography.SHA256]::Create()
    $digest = $sha.ComputeHash([IO.File]::ReadAllBytes("$PWD\$zip"))
    $hash = [BitConverter]::ToString($digest).Replace('-', '')
    $sums = [IO.File]::ReadAllLines("$PWD\SHA256SUMS")
    if ($sums -notcontains "$hash  $zip") { throw 'Checksum mismatch' }
    if ([IO.Directory]::Exists("$PWD\kaf")) { throw 'Choose a directory without a kaf folder' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [IO.Compression.ZipFile]::ExtractToDirectory("$PWD\$zip", "$PWD\kaf")
    .\kaf\kaf.exe --version
}
```

Run `.\kaf\kaf.exe` or add the extracted folder to your `PATH`.

## Compatibility

- **Brokers:** developed against Apache Kafka 4.1 and Redpanda. The compatibility matrix covers
  Kafka 2.1 to 3.7 and Redpanda 23.1 and 23.3; the recommended minimum is Kafka 2.4
  ([broker compatibility](broker-compat.md)).
- **Speed and size:** numbers and method in [performance and footprint](performance.md).
