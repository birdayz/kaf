# RFC 0011: Manifests, `apply` and ACL commands

- Status: Accepted (implemented)
- Created: 2026-12-12
- Depends on: RFC 0002, RFC 0009
- Implements: issue #6 (json/yaml support for automated use)

## Summary

Structured output (`-o json|jsonl|yaml|tsv|name|wide`, RFC 0009) already covers
the read side of automation. This RFC adds the write side, in the kubectl shape
the issue asks for:

- `kaf apply -f FILE` creates or updates what a YAML (or JSON) manifest
  declares, and `kaf delete -f FILE` removes it.
- Kinds: `Topic`, `Acl` and `ConsumerGroup`. Records stay separate:
  `produce`/`consume` are unchanged.
- `kaf acls` and `kaf acl create|delete` manage ACL bindings directly, which
  kaf could not do at all before.
- Get/describe output round-trips: `kaf topics -o yaml`, `kaf topic describe
  T -o yaml`, `kaf groups -o yaml`, `kaf group describe G -o yaml` and
  `kaf acls -o yaml` are all valid input for `kaf apply -f`.

## Manifest format

A file is YAML (JSON is a YAML subset and parses too) with one or more
documents separated by `---`. `-f -` reads stdin; `-f` may be repeated.
Empty documents are skipped; a file with no documents is an error. Parse and
validation errors name the file and the document, and fail before any
connection is made.

Canonical (kubectl-style) form:

```yaml
apiVersion: kaf/v1   # optional, but must be kaf/v1 when present
kind: Topic
metadata:
  name: orders
spec:
  partitions: 3
  replicationFactor: 1
  configs:
    retention.ms: "604800000"
    cleanup.policy: compact
---
kind: Acl
spec:
  resourceType: topic
  resourceName: orders
  principal: User:alice
  operation: read        # host defaults to *, permission to allow,
                         # pattern to literal
---
kind: ConsumerGroup
metadata:
  name: billing
spec:
  offsets:
    - topic: orders
      partition: 0
      offset: 42
```

`{kind: List, items: [...]}` and a top-level list are also accepted, as are
the flat `-o yaml` shapes (no `kind`/`spec` wrapper):

- Topic: `name`, `partitions` (integer, or the partition list from
  `topic describe`), `replication_factor`/`replicationFactor`/`replicas`,
  and `configs` as a mapping, a list of `KEY=VALUE` strings, or the
  `name`/`value`/`source` entries from `topic describe -o yaml`. From
  describe entries only `source: topic` overrides are taken; broker defaults
  are not restated as overrides, and sensitive values are skipped.
  `spec.compact: true` is shorthand for `cleanup.policy=compact`.
- Acl: `resource_type`/`resourceName` etc. (snake_case or camelCase),
  `principal`, `host`, `operation`, `permission_type`, `pattern_type`.
  Enum values are case-insensitive and accept `-` for `_` (`READ`,
  `describe-configs`, `transactional_id`).
- ConsumerGroup: `name` plus `offsets` as a list of
  `{topic, partition, offset}` (the `committed` key from
  `group describe -o yaml` also works; partitions without a commit are
  skipped). The mapping forms `{topic: {partition: offset}}` and
  `{"topic/5": offset}` are accepted too.

Unknown kinds, a wrong `apiVersion`, duplicate configs or offsets, negative
offsets, non-positive partitions/replication, and filter-only ACL values
(`operation: any`, `pattern_type: match`, ...) are errors naming the
document.

## Apply semantics

`kaf apply -f` goes through the manifests in order and prints one row per
object (`-o` formats apply as usual; `-o name` prints `topic/orders` style
refs). Actions are `created`, `configured`, `unchanged` (`would create` and
so on under `--dry-run`), and the run stops at the first failure after
applying the objects before it, whose rows are still printed.

- **Topic**: missing topics are created (broker defaults when partitions or
  replication factor are omitted, then waited on, like `topic create`).
  Existing topics: partitions may only grow (`create_partitions`; shrinking
  is an error), the replication factor must match (Kafka cannot change it
  in place; the error points at `topic update` reassignment), and named
  configs are set with IncrementalAlterConfigs when their topic override
  differs. Configs the manifest does not name are left alone: apply never
  prunes. Deleting an override stays explicit (`topic rm-config`), so a
  manifest applied by mistake cannot silently reset broker defaults.
- **Acl**: a missing binding is created (`CreateAcls`); an existing one is
  `unchanged`. There is no validate-only broker call for ACLs, so a dry run
  only reports.
- **ConsumerGroup**: Kafka has no "create empty group". With offsets, apply
  plans an admin offset commit (never joining the group, audit G1) and
  commits on a terminal-confirmed prompt (`-y` skips) when any offset
  differs; equal offsets are `unchanged`. Without offsets, apply succeeds
  (`unchanged`) only when the group exists, and otherwise errors pointing at
  committing offsets or starting a consumer. This keeps
  `kaf groups -o yaml | kaf apply -f -` useful as an existence check without
  pretending groups can be created from nothing.

## Delete semantics

`kaf delete -f` asks once for the whole file (like other destructive
commands; `-y` skips, and a non-terminal stdin refuses without `-y`), then
deletes each named object: topics via `topic delete` machinery, ACL bindings
by exact filter, groups only when empty. Objects that are already absent are
reported `absent` and are not an error, so delete is idempotent like apply.
`--dry-run` reports `would delete` and changes nothing.

Direct commands remain for one-offs: `kaf topic delete`, `kaf group delete`,
and the new `kaf acl delete` (exact binding flags, confirmed).

## ACL commands

- `kaf acls [--topic T | --group G | --resource-type T --resource-name N]
  [--pattern-type] [--principal] [--host] [--operation] [--permission]`
  lists bindings (DescribeAcls on any broker) with the usual `-o` formats.
- `kaf acl create --topic|--group|--resource-name|--resource-type
  --principal User:alice --operation read [--permission allow|deny]
  [--host *] [--pattern-type literal|prefixed]`
- `kaf acl delete ...` with the same flags deletes the exact binding and
  errors when nothing matches, listing `kaf acls` as the way to find the
  exact pattern/host/operation.

ACL types live in `kaf-client` (`src/acls.rs`) as kaf's own enums; no krafka
type crosses that crate boundary (RFC 0001). Manifest parsing and validation
live in `kaf-core` (`src/manifest.rs`), shared by all front ends, with no
printing or prompting; the CLI applies them.

## Open questions

1. Pruning configs that a manifest no longer names. Set-only is the safe
   default; a future `--prune` could delete topic overrides that are absent
   from the manifest, behind confirmation.
2. Replication factor changes via reassignment in apply. Possible
   (`topic update` already reassigns), but a dry-run plan for data movement
   deserves its own design.
3. Server-side dry run for ACL creation: the protocol has no validate-only
   CreateAcls, so `--dry-run` for ACLs only reports existence.
