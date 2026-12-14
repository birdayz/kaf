# RFC 0005: Schema Registry

- Status: Accepted (implemented; open questions remain)
- Created: 2026-12-08
- Depends on: RFC 0001, RFC 0002

> **Implementation status (2026-12).** Implemented in `kaf-codec` and `kaf schema`: the registry client, Avro/Protobuf/JSON Schema/MessagePack codecs, prefix and header IDs, GUIDs, contexts, registry detection and encoding on produce; see the implementation notes.
> Not decided or not implemented: AWS Glue decoding, executing data-contract rules and the produce ID-placement default (open questions below).

## Summary

Schema Registry is a first-class part of kaf, not an add-on for Avro decoding. kaf
browses and manages registries, and decodes/encodes records in every front end, for
both **Confluent Schema Registry** (Platform and Cloud) and **Redpanda Schema
Registry** (built into Redpanda, self-hosted and Cloud), plus anything speaking the
Confluent REST API (Apicurio `ccompat`, Karapace).

Decoding must support the full set of schema identifiers, not just 4-byte IDs (audit C10).

## Wire formats

A record's schema can be identified in four ways. kaf detects all of them, per key and
per value, in this order:

| # | Where | Layout | Registry lookup |
|---|-------|--------|-----------------|
| 1 | Header `__value_schema_id` / `__key_schema_id` | header value `0x01` + 16-byte GUID (also accepts `0x00` + int32 ID) | GUID: `GET /schemas/guids/{guid}`; ID: `GET /schemas/ids/{id}` |
| 2 | Payload prefix V1 | `0x01` + 16-byte GUID + payload | `GET /schemas/guids/{guid}` |
| 3 | Payload prefix V0 (classic) | `0x00` + big-endian int32 ID + payload | `GET /schemas/ids/{id}` |
| 4 | None | payload only | — (heuristics, see Decoding) |

Notes:

- Headers win over prefixes, matching Confluent's `DualSchemaIdDeserializer`. With
  header-based IDs the payload has **no magic byte** at all.
- Protobuf **message indexes** follow the ID (zigzag varint count + indexes; a single
  `0` byte means "first message"). With a prefix, the indexes precede the message in
  the payload. With a header, they follow the ID **inside the header**; the payload
  contains only the message. This matches the [Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format-schema-guid-in-header)
  and allows consumers that do not use Schema Registry to parse the payload.
- GUIDs are a Confluent feature (Platform 8 / Cloud). Redpanda's registry has no GUID
  endpoint (checked against its API spec 2026-12-08); kaf reports "GUID schema IDs not
  supported by this registry" rather than a generic 404.
- AWS Glue Schema Registry framing (`0x03` header version byte + compression byte +
  UUID) is recognized and reported; decoding Glue is out of scope for 1.0.

## Contexts

Schema contexts partition subjects and IDs (used by Schema Linking and multi-tenant
setups). Both Confluent and Redpanda (`/contexts`, `/contexts/{context}/...`) support
them.

- Subjects accept a single canonical qualifier, `:.ctx:subject` or `:.:subject`
  for the default context. Reject nested qualifiers, extra leading dots (`:..:orders`)
  and padded context names rather than normalizing them to another target.
- The default context `.` is normally shown unqualified. When the configured
  context is named, MCP returns default-context subjects as `:.:name`,
  including references and record schema details. Passing a bare name to the next
  tool would select the configured context instead. MCP also keeps `:.:name`
  on references from a named owner even if the configured context is default.
- Cluster config gains `schema-registry.context` (in the `schema-registry:` block,
  see Configuration). Schema ID lookups for that cluster's records are resolved in
  that context first (IDs are only unique per context), then the default context.
  The configured context also scopes unqualified subjects of `kaf schema` commands.
- `kaf schema contexts` lists contexts; `--context` scopes any `kaf schema` command.
  An explicit `--context .` excludes subjects from other contexts even when the
  registry lists them together.
- File references in register and check actions inherit the context of the owning
  subject. Resolve `latest` there before compiling and submitting the schema.
  Preserve an explicit default qualifier (`:.:name`) when the owner is in a
  named context. If the registry rejects that binding, do not retry it as a
  different subject.

## Data contracts

Confluent schemas may carry `metadata` (tags, properties) and a `ruleSet` (domain
rules, migration rules, CEL conditions/transforms, field-level encryption).

- `kaf schema describe`, the TUI and the desktop app show tags, public properties
  and rule summaries. They redact sensitive properties and omit rule expressions,
  parameters, actions and documentation. Export files retain full contracts so
  import can register them without replacing secrets with display placeholders.
- Registry request errors and decoder warnings retain HTTP status and registry
  error codes. They omit server messages, response excerpts and invalid JSON
  values because providers can echo sensitive properties on failure.
- A successful compatibility check can report that the schema is incompatible.
  Checks and registration previews include the registry’s verbose compatibility
  messages verbatim. These can contain the previous schema. Treat the results
  as private, including structured output and tool responses.
- kaf does **not** execute rules in 1.0. When a record's schema has encryption rules,
  encrypted fields are shown as `<encrypted>` with a note, instead of garbage.
  Executing CEL/migration rules and CSFLE decryption (KMS access) are 1.x candidates.

## Decoding

Per key and per value, `--key-format` / `--value-format` (RFC 0002) select the
decoder. `auto` (default):

1. Wire formats 1–3 if a registry is configured and the framing is well-formed.
   The framing is only *accepted* if the lookup succeeds and the payload decodes; a
   plain-text value that happens to start with `0x00` falls through. A lookup failure
   on a well-formed frame is reported once per schema ID, not per record.
   Once an encryption contract is known, format, framing or payload failures
   mask the entire key or value instead of falling through. A selective mask
   also falls back to whole-side masking if a referenced writer changes,
   or carries encryption rules or matching metadata tags the mask did not cover.
2. Local Protobuf if `--proto-type` / `--key-proto-type` is given (also used for
   SR-framed Protobuf when the registry is unreachable). With a recognized
   schema header, a failed local decode never retries as unframed Protobuf.
3. UTF-8 JSON → pretty JSON; other UTF-8 → text; else hex/base64 per output format.

Formats: Avro (`apache-avro`, including references and logical types; output as
Avro-JSON or plain JSON, configurable), Protobuf (`prost-reflect`, schemas and
references compiled at runtime with `protox`, well-known types, canonical JSON
mapping), JSON Schema (payload is JSON; optional validation with `--validate`).

Decoded records carry schema info in structured outputs:

```json
"value_schema": {"format":"avro","id":42,"guid":null,"subject":"orders-value",
                 "version":3,"context":".","source":"prefix-v0"}
```

`subject` and `version` are resolved lazily. `source` is `header`, `prefix-v0`,
`prefix-v1` or `local`. For `local`, an `id` or `guid` means that local
Protobuf descriptors decoded a registry frame. Neither is present on a bare
local message. See JSONL replay below before copying framed messages.

## Encoding (produce)

```sh
kaf produce orders --value-schema orders-value              # latest version of subject
kaf produce orders --value-schema orders-value@3            # pinned version
kaf produce orders --value-schema id:42 --key-schema id:7
kaf produce orders --value-schema auto                      # subject from naming strategy
kaf produce orders --value-schema-file order.avsc --register  # register, then use
kaf produce orders --value-schema orders-value --schema-id-in header   # GUID in header
```

- Input is JSON (one per line or `--input-mode full`), converted to Avro/Protobuf/JSON.
- Subject naming strategies: `topic` (default, `<topic>-value`), `record`,
  `topic-record` (`--subject-strategy`), configurable per cluster.
- ID placement: `prefix` (default; classic V0 int ID), `prefix-guid` or `header`.
  The latter two require GUIDs. JSONL replay also preserves existing numeric
  schema headers, even on registries that return both an ID and a GUID.
  For GUID reads and writes, unqualified reference subjects use the configured
  context. If the GUID endpoint also supplies a numeric ID, kaf verifies the
  ID against the GUID before using that ID or resolving unqualified references
  in the selected context (including fallback to the default context).
  Without unqualified references, a GUID frame remains usable if the numeric
  ID cannot be verified. kaf then omits the ID, subject and version. If the
  endpoints agree on the GUID but disagree on protection metadata, kaf
  masks protected records and refuses to encode. Numeric selections with
  a GUID also check the global endpoint for protection rules when available.
  Subject and file selectors also check the context-local ID, even if the
  subject response omits the GUID. Registration can supply rules or a GUID
  missing from later lookups. kaf compares the available registry responses
  together. It refuses to attach an ID or GUID to a conflicting writer or
  different references. Reference order and duplicate copies of a binding
  do not matter, including for field masks. The import name, qualified
  subject and version must agree. Only local file selectors can request
  the latest dependency. kaf pins those selectors before use and rejects
  nonpositive reference versions anywhere in a registry response.
  A GUID identifies one writer even across contexts, including when a
  registry permits ID reads but denies the global lookup. A concurrent
  response cannot replace a cached GUID writer. Numeric inspection checks
  known GUID bindings without assigning an owner to a global response.
  Check IDs and GUIDs across the whole reference graph, including between
  imports. An ID is local to a context. Multiple references to the same
  writer are valid. A version and its numeric lookup must agree, even
  when a later read supplies a missing GUID. Conflicting GUIDs from active
  versions observed for the same ID and writer in that context make the ID
  ambiguous. ID-only codecs, their imports and schema inspection must all
  reject that ambiguity. Inspection checks the live claims again after
  listing owners. A version's claim alone does not permanently bind a GUID
  to an ID: removing that version can resolve the ambiguity. A selector
  pinned to a subject version checks that version against its numeric and
  global lookups. If verification disproves the version’s claim, discard
  that claim but retain any protection rules. A new, nonconflicting GUID
  alone does not invalidate a compiled writer. A disputed numeric reply
  requires a fresh read. After a conflict or deletion observed by this
  client, compiled codecs check their dependencies, including transitive
  imports, before reuse. File-based checks and
  registration retain those pins through the response. A retry must verify
  them again before sending. A compatibility check against `latest` must
  not reuse a result after the same client observes a possible change to
  the subject's latest version, including through a read of `latest` or
  the active version list. A numbered read alone does not identify the
  latest version. If an active list omits a version, or a reply identifies
  it as missing or deleted, invalidate that version, not its active
  siblings. A missing subject or numbered version on a history read also
  counts as a removal. A successful history list can include soft-deleted
  versions, so it cannot establish the latest active version.
  An older lookup or registration still in flight cannot restore a removed
  version, even if its number was unknown until the reply. A late omission
  must not invalidate a newer registration or its refreshed owner list.
  These checks do not poll the registry for external changes. Use the
  registry URL directly: the client does not follow HTTP redirects.

  A client serializes deletions of the same subject. Time in the queue
  counts toward the request deadline. Cancelling before dispatch or
  receiving a definite refusal preserves the writer. Report the final
  attempt's refusal status even if reading the response body times out.
  An earlier refusal says nothing about a retry. A missing target,
  a successful deletion or an uncertain outcome invalidates the affected
  pins. If a caller cancels an in-flight deletion or registration, finish
  observing that attempt without retrying it. Discard any affected entries
  cached before it completed. After a lost reply, timeout or HTTP 5xx,
  check which versions remain before deleting an explicit version. Do not
  repeat a DELETE of `latest`: it may now name another version.

  When the registry normalizes schema file text, kaf checks the parsed
  writer before adopting its ID or GUID. For example,
  Redpanda may return a JSON Schema `$ref` of `/address.json` for `address.json`.
  kaf accepts this for a standalone writer without a base ID, but not a
  renamed registry binding or a change to literal data. During import, a
  subject referenced by another schema must retain the original `$ref`:
  `leaf.json` and `/leaf.json` can resolve to different schemas when the
  parent loads the document as `dir/mid.json`. Inconsistent protection
  metadata or rules cannot establish a safe field mask. A decoder retains
  known protection across ID and GUID frames without inferring an ID for a
  GUID-only response. A producer also remembers protection discovered on a
  failed selector so later validation errors cannot disclose protected input.
- Auto-registration is **off** by default (`--register` to opt in), matching what
  production registries usually require.
- Partitioning hashes the **serialized** key bytes (incl. the 5-byte prefix), exactly
  like Java serializers do. `kaf topic partition-for` (RFC 0006) takes the same
  `--key-schema` flag so its answer matches.

## `kaf schema` commands

```
kaf schemas | schema ls [--context C] [--deleted] [GLOB]   subjects with latest version, type, ID
kaf schema describe SUBJECT[@VERSION|@latest]            schema, references, metadata, rules
kaf schema versions SUBJECT
kaf schema get id:42 | guid:<uuid>                        lookup by ID/GUID, list subjects using it
kaf schema register SUBJECT -f FILE [--type avro|protobuf|json] [--ref name=subject@v ...] [--normalize]
kaf schema check SUBJECT -f FILE                          compatibility check against latest (or @v)
kaf schema diff SUBJECT@1 SUBJECT@2                       structural diff
kaf schema compat [SUBJECT] [--set BACKWARD|...]          get/set compatibility level
kaf schema mode [SUBJECT] [--set READWRITE|READONLY|IMPORT]
kaf schema delete SUBJECT[@V] [--permanent]               soft delete; --permanent after soft
kaf schema contexts
kaf schema for-topic TOPIC                                subjects used by a topic (naming strategy + sampling)
kaf schema export [--context C] DIR / import DIR          backup/migrate subjects incl. references
```

Destructive commands confirm on a TTY and support `--dry-run`. All support `-o json`.

## Configuration

```yaml
clusters:
  - name: prod
    schema-registry-url: https://psrc-xyz.eu-central-1.aws.confluent.cloud
    schema-registry-credentials: {username: K, password: keyring:kaf/prod/sr}
    schema-registry:                     # new, optional
      context: .billing
      auth: basic | bearer | oauth       # oauth: client credentials, e.g. Confluent Cloud
      token: env:SR_TOKEN                # bearer token (secret reference allowed)
      logical-cluster: lsrc-abc          # Confluent Cloud OAuth (target-sr-cluster header)
      identity-pool: pool-xyz            # Confluent Cloud OAuth
      tls: {cafile: ..., clientfile: ..., clientkeyfile: ..., insecure: false}
      subject-strategy: topic
```

Defaults by provider (RFC 0002 onboarding): Redpanda uses the Kafka SCRAM user for SR
basic auth; Confluent Cloud uses a separate SR API key; Redpanda self-hosted SR is
`http://<broker>:8081` and is probed during `kaf config add`.

### Registry detection (implemented)

`kaf config add` (wizard, `add generic|redpanda|msk|…`, `add-cluster`, `import
properties|rpk`) looks for a registry when the cluster has no `schema-registry-url`
(`kaf-core/src/sr_probe.rs`):

- Candidates: `<scheme>://<host>:8081` for every bootstrap host and every host the
  brokers advertise (best-effort metadata lookup), `https` when the cluster uses TLS
  (`SSL`/`SASL_SSL`/`TLS` block), otherwise `http`. All candidates are probed in
  parallel within one shared 1.5 s budget.
- A candidate counts only if it answers like a registry: `GET /mode` returns
  `{"mode": ...}`, or `GET /subjects` returns a JSON array. Anything else (a web
  server, Kafka, a closed port) is ignored.
- A 401/403 counts only when the body is a registry error (`error_code` 401xx/403xx);
  an unrelated web server behind auth is ignored. Such a registry is reported as
  needing credentials, and an anonymously reachable one wins over it. The probe
  never sends credentials: the Kafka SASL password is not forwarded to a guessed
  endpoint (often plain http); set `schema-registry-credentials` yourself.
- Skipped: clusters with a URL, with `via`, providers `confluent`/`msk`/`eventhubs`, and
  any host under `confluent.cloud`, `redpanda.com` (Redpanda Cloud),
  `servicebus.windows.net` or `amazonaws.com`: their registry URLs cannot be derived.
- Wizard: asks "Found a Schema Registry at … Use it?" (default yes). Non-interactive:
  uses it and prints "Detected Schema Registry at …"; `--no-sr-probe` disables the
  probe.
- `kaf config detect-sr [NAME] [--port N]… [--save]` runs the probe for an existing
  cluster (URL on stdout, `-o json` supported); `--save` writes it to the config.
  `KAF_SR_PROBE_PORTS=18081,8081` overrides the default port list (8081) for setups
  that publish the registry elsewhere, such as the local compose Redpanda (18081).
- Limits: registries behind a tunnel (`via`) are not probed; registries needing OAuth
  or client certificates are reported as requiring credentials.

## Front ends

- TUI and GPUI: browse contexts, subjects, versions, diffs, references and
  contracts. From Messages, open the key or value writer by subject version,
  ID or GUID. The native producer accepts JSON for each schema-backed side,
  separate selectors and Protobuf message names, and a placement override.
  Produce copy uses the same writer and framing checks as CLI JSONL replay.
  It is a logical copy, not byte replay. Reject masked or unresolved sides.
- Both interactive frontends use `kaf-core` to look up IDs and GUIDs, check or
  register local files, set or reset compatibility and mode, soft-delete or
  purge, export, preview an import and import. The worker checks read-only
  policy and typed confirmation before writes. Register a local schema first
  to use it from an interactive producer; there is no implicit registration.
- MCP (RFC 0004): `list_schemas`, `get_schema`, `check_compatibility` (read);
  `register_schema` (write); `delete_schema` (admin). `consume` returns decoded
  values with `value_schema` info.

## Implementation

`kaf-codec` owns: SR REST client (`reqwest` + rustls, retries, auth), caches keyed by
`(context, id)` and GUID, wire-format parsing (fuzzed), decoders/encoders. No existing
crate covers GUIDs, headers and contexts (`schema_registry_converter` 6.1 targets the
classic prefix), so we write our own on top of `apache-avro`, `prost-reflect` and
`protox`.

Tests: wire-format vectors and live tests on Redpanda and a pinned Confluent
`cp-schema-registry` 8.4.1 image. Pinning keeps the GUID API and advertised
formats reproducible. The [CI matrix](../ci.md) uses Confluent's Python client
instead of separate Java/Go fixtures: one client can write and read all three
formats with numeric prefixes, GUID prefixes and GUID headers. It checks keys,
values and the wire bytes after JSONL replay.

## Implementation notes (2026-12-08)

Decisions made while implementing `kaf-codec` and `kaf schema`:

- **Avro JSON.** Default output is plain JSON: unions unwrapped, `date` as
  `YYYY-MM-DD`, timestamps as RFC 3339 UTC (local timestamps without `Z`),
  `time-*` as `HH:MM:SS.fff`, decimals as exact strings, `duration` as
  `{months, days, millis}`. `--avro-json` switches to the Avro JSON encoding.
  `bytes`/`fixed` are strings of code points 0–255 in both styles (Avro spec), so
  JSONL can carry binary data. With `--avro-json`, `key_schema.avro_json` or
  `value_schema.avro_json` is true. This distinguishes physical decimal bytes
  (e.g. `"1"` = 0x31, or 0.49 at scale 2) from decimal text (`"1"` = 1.00).
  Plain input tries the unwrapped value first, then a branch tag. Schema
  defaults are unwrapped physical values. Use Avro JSON when multiple union
  branches accept the same plain value. When a schema contains both maps
  and big-decimals, kaf rejects duplicate map keys before accepting binary
  records or JSON input so an earlier invalid field cannot be overwritten.
  Use canonical field names for writing; Avro aliases are for readers. To
  bound conversion and padding, the codec limits decimal precision, absolute
  scale and physical decimal size (bytes) to 4096 each. This includes
  unscaled digits in physical big-decimals. Plain big-decimal text is also
  limited to 4096 bytes, including sign and decimal point. If only the
  rendered text exceeds that limit, use `--avro-json` to retain the bytes.
  Fields missing from the input take the schema default, or null for nullable
  unions; unknown fields are errors. Like Confluent's Java Avro serializer, kaf
  writes a top-level `bytes` schema (including bytes-backed logical types) without
  the Avro length prefix. Nested bytes retain their length. There is no reliable
  way to distinguish a length written by another serializer from raw data.
  Confluent's Python Avro deserializer 2.16.2 rejects inputs of five bytes or
  fewer before checking the ID. This includes empty bytes with a V0 prefix
  and Avro payloads of up to five bytes with header IDs.
- **JSON Schema references** use the referring document's retrieval URI as
  the base. Absolute names match normalized URIs exactly. Relative names
  match path segments, never text inside a query. Use plain paths without
  parent segments. Distinct names for the same subject version remain
  distinct bindings. Identical name, subject and version bindings coalesce.
  Empty, conflicting or ambiguous names are errors: validation and masking
  must not choose different documents based on lookup order. Dependencies
  must have the writer's format. To bound memory before parsing and copying
  documents, kaf allows up to 1,024 references and 8 MiB of expanded reference
  data per schema. This includes binding names, full dependency responses
  (including metadata) and schema text for additional aliases. JSON validator
  retrievals have the same limits. Before validation kaf separately bounds
  URI expansion and validator compilation. Expansion counts queued nodes,
  inherited base paths and escaping. Compilation counts each reference target
  (including repeated and local references), each node's base URI and escaped
  JSON pointer and repeated copies of inline data such as constants, enum
  values and annotations. These costs can multiply even for a small schema.
  The compilation walk stops at 128 nested schema objects. It also accounts
  for the extra validators built by `unevaluatedItems` and `unevaluatedProperties`
  and rejects recursive filters that it cannot bound. Instance data in
  examples, defaults, constants and enumerations is not a schema unless a
  reference selects it.
- **Protobuf imports.** Each filename must refer to a single qualified
  subject and version across the entire dependency tree. Repeated imports
  of the same pin coalesce. Before lookup, compatibility checking or
  registration, kaf reads any unknown dependencies and rejects conflicting
  pins. Reordering registry references must not change the message type.
- **Protobuf JSON** is the canonical mapping (camelCase names, 64-bit integers as
  strings) with default-valued fields included, so zero values are visible. For
  compatibility with early Rust builds, an ID-only Protobuf header (no index
  bytes) is read with the message indexes at the start of the payload. Message
  indexes count nested types like Confluent's `DescriptorProto` lists (synthetic
  map entry types included). `confluent/meta.proto` and
  `confluent/type/decimal.proto` are built in like the well-known types.
- **`--value-format`/`--key-format`** take `auto|avro|protobuf|json-schema|msgpack|json|string`;
  hex/base64 renderings are `-o hex|base64` (RFC 0009). Explicit formats report
  failures as warnings (once per message), since the record decode hook
  (`ValueDecoder`) cannot fail a record. Ordinary failures, including failed
  JSON Schema validation, fall back to JSON, text or binary rendering. This
  can compact JSON. Use `consume --exact -o jsonl` for the original bytes.
  For schemas with an encryption contract, even field-level encryption,
  failures mask the entire side. Diagnostics may identify invalid public
  header indexes but omit payload-derived details.
- **Bearer auth** reads `schema-registry.token`. **`auth: oauth`** is the OAuth 2.0
  client credentials grant: `schema-registry.client-id`, `client-secret` (secret
  reference allowed), `token-url` and optional `scope`, plus `logical-cluster` and
  `identity-pool` for Confluent Cloud. The token is fetched on first use, cached
  until a minute before `expires_in` and refetched once after a 401.
- **Pipes.** Without `-o`, piped `kaf schema describe`/`get` print only the schema
  text as registered (`kaf schema describe s > s.avsc`); `-o json|yaml` gives the
  full object. `kaf schema compat`/`mode` print the bare level.
- **`for-topic`** samples the last `--sample N` records (default 100, 0 = skip),
  maps the schema IDs of their keys and values to subjects (preferring subjects named
  after the topic when an ID is shared) and adds subjects named after the topic that
  the sample did not show. `found_by` says which (`sample` with a record count, or
  `name`), so record-name-strategy subjects are found too. For GUIDs,
  `get` and `for-topic` query subjects only with a verified context and
  numeric ID. Without one they warn that they cannot list those subjects.
- **Encryption rules.** Schemas whose rule set has enabled `ENCRYPT` rules show the
  fields they cover as `<encrypted>`; the covered fields are those tagged with the
  rule's tags (`confluent:tags` on Avro/JSON Schema fields,
  `(confluent.field_meta).tags` on Protobuf fields, or `metadata.tags` entries keyed
  `full.Record.name.field` or JSON paths like `$.home.ssn`). Selected
  wildcards and unresolved metadata paths mask the whole side. JSON metadata
  paths apply through arrays as well as objects. For field encryption, kaf
  hides each Protobuf `Any` before unpacking it. A message carrying a Protobuf
  extension or a selected field of a well-known Protobuf type (inline tag
  or metadata selector) triggers whole-side masking. Canonical Protobuf JSON
  can replace a message with a scalar, leaving no field name to mask. Synthetic map entries occupy indexes but cannot be
  selected as writer messages. `ENCRYPT_PAYLOAD` shows the whole value as
  `<encrypted>`. kaf follows registered JSON Schema references by name and
  JSON pointer. Ambiguous references (including percent-encoded fragments
  and embedded resource IDs), unsupported schema applicators and excessive
  mask depth or work trigger whole-side masking. Once the registry reports
  encryption rules, an unavailable reference, invalid writer schema or
  indeterminate field mask also means the entire side is masked. `key_schema.encrypted` and `value_schema.encrypted`
  list the paths (`$` for the whole side). kaf warns once per schema and
  omits payload details from codec errors on both consume and produce.
  `produce` rejects masked JSONL sides that retain this metadata, even with
  explicit schema selectors. Legacy `json`, `json-each-row` and JSONL stripped
  of metadata can publish literal placeholders. Do not replay those outputs.
  Use `consume --exact -o jsonl` to copy original bytes. kaf does not execute
  encryption or decryption rules.
- **Identity checks.** A version reply must name the requested qualified subject,
  carry positive version and ID numbers and respect any pinned version. A
  numeric endpoint cannot return a different ID. Reject contradictions before
  caching the writer. Honor encryption evidence even on failed lookups, including
  for already cached writers. Do not publish disputed aliases. Subject lists
  and sample counts belong to the numeric revision that identified the
  writer. Version lists, including soft-deleted history and the owners of
  an ID, must contain only positive versions. Reject malformed owner names
  before filtering valid owners by context. An owner in the preferred
  context rules out a cached fallback to the default context for that ID.
  Registration and deletion can change the list without changing the
  schema ID. Since even a successful deletion need not identify the ID,
  discard affected cached and pending owner lists, including when a read
  reveals an external deletion. Keep lists in other contexts. Removing a
  subject version alone does not retire a shared numeric writer.
  If registration returns only an ID, a follow-up lookup must agree on
  both subject and ID before its version can be used.
- **Missing schemas.** Only HTTP 404 with code 40401 (subject missing) or
  40403 (schema missing) from a schema lookup permits treating it as a new
  registration. For a compatibility check against `latest`, only HTTP 404
  with 40401 means the subject has no versions. For a numeric ID, try the
  default context only after HTTP 404 with 40403 in the selected context.
  Stop using that fallback if the client subsequently finds the ID in
  the selected context. An explicit default-context lookup is independent.
  Treat an override as absent on read or reset only for HTTP 404 with 40408
  (compatibility) or 40409 (mode). Propagate other failures.
- **`export DIR`** writes `DIR/<subject, percent-encoded>/v<N>.json` (subject,
  version, id, guid, type, schema, references, metadata, rule set). An existing
  subject directory is never overwritten. Use a private, trusted directory:
  the backup can contain secrets. New directories and files on Unix are created
  with at most 0700 and 0600 permissions respectively. **`import`**
  registers versions references-first and rewrites reference versions to the
  numbers the target assigns; IDs are not preserved (that needs IMPORT mode).
  Before contacting the destination, both preview and import reject
  nonpositive active versions or reference pins, mismatched dependency
  types in the backup and ambiguous Protobuf imports. Relative reference
  subjects resolve in the source context before remapping. Do not silently
  rewrite JSON reference paths to accommodate another provider. Confluent
  8.4.1 rejects a `$ref` of `/address.json` bound as `address.json` with
  error 42201, even if the source registry accepted it.
  On `--dry-run`, a dependent of a planned registration is also shown as
  `would-register`. Looking it up with the source version would either fail
  or check the wrong schema. A real import stops if it cannot determine a
  destination version needed by a dependent, or if two mappings identify
  conflicting writers for the same destination version, context-local ID
  or global GUID. If registration returns a version but omits the schema of
  a JSON dependency, kaf needs the stored document to verify its references
  before registering a parent. It reads the numbered version unless a
  verified copy is already available.
- **jsonl round trip.** `consume -o jsonl` writes `key_schema`/`value_schema`
  (incl. `message_type` for Protobuf). For registry-resolved keys and values,
  `produce --input jsonl` uses the same ID and placement. Explicit schema
  selectors and `--schema-id-in` override the recorded settings. On automatic
  replay the recorded format must match, and a numeric lookup must match
  the input GUID, or the input context when no GUID was recorded. Without a
  GUID, two registries can have different schemas of the same type at the
  same context and ID. An explicit schema selector replaces that
  identity check. Replacing ordinary headers with `-H` preserves each replayed
  schema header's ID kind. Replacing a key removes its inherited schema headers.
  Use `consume --exact -o jsonl` for byte-for-byte copies: re-encoding can
  change JSON whitespace or the placement of legacy Protobuf indexes.
  When a local descriptor decoded a framed Protobuf message, kaf cannot infer
  the registered message order. It refuses to replay that side unframed;
  copy it with `--exact` or explicitly select its registry schema and type.

## Open questions

1. "Both schema registries" was read as Confluent and Redpanda. Do we need AWS Glue
   decoding in 1.0 (common with MSK)?
2. Should kaf execute data-contract rules (CEL conditions, migrations) on consume?
3. Default ID placement for produce once GUIDs are widespread: stay `prefix` (most
   compatible) or follow the registry's capabilities?
