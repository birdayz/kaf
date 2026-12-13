# RFC 0004: Integrated MCP server

- Status: Accepted (implemented, stdio only)
- Created: 2026-12-08
- Depends on: RFC 0001, RFC 0002

> **Implementation status (2026-12).** Implemented in `kaf-mcp` / `kaf mcp`: stdio transport, read/write/admin tiers, cluster scoping, tools, resources, prompts, audit and `kaf mcp install <client>`; see the implementation notes.
> Not implemented / undecided: HTTP transport, server-side consume sessions and subscriptions (open questions below).

## Summary

`kaf mcp` runs a Model Context Protocol server that exposes kaf's core operations to
AI agents (Claude Code, Claude Desktop, Cursor, VS Code, ...). It reuses the user's
kaf config and credentials, is read-only by default, and returns bounded, structured
results.

## Transport and startup

- `kaf mcp` — stdio transport (default; what desktop/IDE clients launch).
- Implemented with the official Rust SDK (`rmcp`) in crate `kaf-mcp`.
- `kaf mcp install <client>` writes or prints the client config snippet
  (`claude-code`, `claude-desktop`, `cursor`, `vscode`), e.g.

  ```json
  { "mcpServers": { "kaf": { "command": "kaf", "args": ["mcp", "-c", "prod"] } } }
  ```

## Access control

Three tiers; the effective tier is the **minimum** of the server flag and the
cluster's `mcp.access` config (RFC 0002), and `read-only: true` clusters are always
`read`.

| Tier | Enabled by | Tools |
|------|-----------|-------|
| `read` | default | all inspection and consume tools |
| `write` | `--allow-write` | + produce, create topic, alter topic config, commit/reset group offsets |
| `admin` | `--allow-admin` | + delete topic, delete group, delete offsets, delete records |

- Tools above the effective tier are **not listed** (not just rejected), so agents
  don't plan around them.
- Cluster scope: by default only the current cluster (or `-c NAME`).
  `--clusters a,b` or `--all-clusters` exposes more; tools then take a `cluster`
  argument restricted to that set.
- Mutating tools take `dry_run` (default `true` for offset resets and deletions)
  and return the plan; the agent must call again with `dry_run: false`. Tool
  annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`) are set
  accurately so clients can ask the user.
- Optional audit log (`--audit-log FILE`): one JSON line per mutating call.

## Tools

All tools return `structuredContent` (with an output schema) plus a short text
summary. Results are bounded; truncation is explicit (`truncated: true`,
`next_cursor`).

### Read

| Tool | Arguments | Returns |
|------|-----------|---------|
| `list_clusters` | — | configured clusters in scope (name, provider, brokers; no secrets) |
| `cluster_info` | `cluster?` | cluster ID, controller, brokers, flavor/version |
| `list_topics` | `filter?` (glob, or plain text = substring), `include_internal?`, `limit?`, `cursor?` | name, partitions, replicas (messages and size: `describe_topic`) |
| `describe_topic` | `topic`, `include_default_configs?` | partitions (watermarks, leader, ISR), configs (sensitive masked), groups with lag |
| `list_groups` | `filter?`, `with_lag?` | name, state, members, total lag |
| `describe_group` | `group`, `topics?` | per-partition offsets and lag, members, assignments |
| `topic_lag` | `topic` | groups consuming the topic and their lag |
| `consume` | `topic`, `start?` (earliest/latest/offset/timestamp/relative), `partitions?`, `limit?` (default 20, max 500), `key?`, `grep?`, `headers?`, `decode?`, `max_value_bytes?` (default 4 KiB) | records (decoded where possible), per-partition positions to continue from |
| `get_record` | `topic`, `partition`, `offset` | one full record |
| `list_schemas` | `filter?`, `context?`, `limit?`, `cursor?` | subjects with latest version, type, ID |
| `get_schema` | `subject` + `version?`, or `id` | schema text, type, ID/GUID, references, metadata and rules, versions (or the subjects using an ID) |
| `check_compatibility` | `subject`, `schema`, `schema_type?`, `references?`, `version?` | compatible or not, the registry's reasons, the subject's level |
| `diagnose` | `cluster?` | the `kaf doctor` report |

`consume` never joins a consumer group and never commits offsets.

### Write (`--allow-write`)

| Tool | Notes |
|------|-------|
| `produce` | `topic`, `records` (1–100 of `{value, key?, headers?, partition?, encoding?}`; `value: null` is a tombstone and must be explicit), `schema?` |
| `create_topic` | `name`, `partitions?`, `replication_factor?`, `configs?` (omitted = broker defaults, audit T4); `dry_run` = broker validate-only |
| `alter_topic_config` | incremental set/delete; returns before/after |
| `register_schema` | `subject`, `schema`, `schema_type?`, `references?`; `dry_run` checks existence and compatibility only |
| `reset_group_offsets` | same targets as `kaf group commit`; `dry_run` default true; group must be empty |

### Admin (`--allow-admin`)

`delete_topic`, `delete_group`, `delete_group_offsets`, `delete_records`,
`delete_schema` (soft by default, `permanent?`) — all with `dry_run` default `true`.

## Resources and prompts

- Resources: `kaf://clusters`, `kaf://{cluster}/topics`,
  `kaf://{cluster}/topics/{topic}`, `kaf://{cluster}/groups/{group}` (JSON snapshots;
  same data as the corresponding read tools).
- Prompts: `investigate-lag` (group), `inspect-topic` (topic),
  `debug-connectivity` (cluster) — short templates steering agents to the right
  tools.

## Safety and limits

- Credentials never appear in any result, log or error. Sensitive broker configs stay
  masked.
- Every call has a deadline (default 30 s, `consume` 10 s) and size caps (default
  1 MiB per response).
- Record values are untrusted data: returned as data fields, never interpolated into
  tool descriptions or prompts.
- Errors are MCP tool errors with the same hints as the CLI (`isError: true`), not
  protocol errors, so agents can recover.

## Testing

- Contract tests through an `rmcp` client over stdio against testcontainers clusters:
  tool listing per tier, every tool's schema and bounded output, dry-run behavior.
- Snapshot tests of tool descriptions (they are prompt surface; changes need review).

## Implementation notes (2026-12-08)

Decisions made while implementing `crates/kaf-mcp`; they refine the text above.

- **Tier per cluster.** `mcp.access` is read from the cluster entry
  (`mcp: {access: read|write|admin}`); an invalid value is a startup error, not a
  silent `read`. A tool is listed when any cluster in scope allows its tier; in a
  multi-cluster scope the tool's `cluster` argument is an `enum` of only the
  clusters that allow it. Calling a hidden tool returns an `isError` result naming
  the flag; unknown tool names are protocol errors (MCP spec).
- **Cluster scope.** With one cluster in scope the `cluster` argument is removed
  from every schema. `-c` together with `--clusters`/`--all-clusters` picks the
  default cluster (otherwise `current-cluster` if in scope, else the first).
  `--brokers` only works with a single cluster. Zero config exposes `localhost:9092`
  as cluster `local`.
- **Filters** are globs (`*`, `?`, whole name, kaf-core's matcher) or, without
  wildcards, case-insensitive substrings; no regex (no regex engine in the binary).
- **Positions and times** reuse the CLI grammars: `reset_group_offsets.to` is
  `kaf group commit --offset` (kaf-client `OffsetTarget`), `delete_records.before`
  is `kaf topic truncate --before`, `consume.start` is `kaf consume --offset`
  except that `-N` means the last N offsets of each partition (`--tail`) instead of
  kaf 0.2's `-1`/`-2` aliases. `consume.grep` is a regular expression (as
  `--grep`); `consume.key` reads only the key's partition per the cluster's
  partitioner, like `kaf consume --key`.
- **consume** stops at 80% of its 10 s deadline and returns what it has with
  `truncated: true` and positions, rather than failing with a timeout. Values
  over `max_value_bytes` are returned as the text of their first bytes (never
  as broken JSON) with `value_truncated`; `get_record` returns the full value
  and says why an offset has no record (deleted, compacted, not written yet).
- **produce** uses the cluster's partitioner (RFC 0006), `acks=all`, idempotent;
  a dry run reports the partition of keyed records. `schema` / `key_schema`
  (`SUBJECT[@V]`, `id:N`, `guid:UUID`, `auto`) encode values/keys through
  kaf-core's `RecordEncoder`, exactly like `kaf produce --value-schema`: the
  value must be a JSON document matching the schema, the subject for `auto`
  follows the cluster's `schema-registry.subject-strategy`, and the schema ID
  placement is the encoder's default. Dry runs encode too, so they validate
  values against the schema. Schema files and registration are not offered here:
  use `register_schema`.
- **Schema Registry.** Tools use the cluster's `schema-registry-url`/credentials
  (or `--schema-registry URL` for a single cluster); a cluster without one gets a
  not-found error with a hint. `consume` and `get_record` decode with kaf-core's
  `SchemaDecoder` when the cluster has a registry (Avro, Protobuf, JSON Schema;
  prefix, GUID and header IDs): the result has `value_schema`/`key_schema`
  (format, id, subject, version, context), and decoder problems (unknown schema IDs,
  registry errors) are returned as `warnings`. Retain the raw value unless
  it needs masking. Each cluster shares one cached registry client.
  `get_schema` returns active `versions` for a subject or `used_by` for an ID.
  A list is `null` if not requested or unavailable, and `[]` only if the
  registry reported no results in scope. A malformed owner name or a
  nonpositive version is a tool error. Valid owners in another context
  are out of scope. If the registry confirms that the subject is missing,
  do not return a cached version. A numbered writer must appear in any
  active list returned with it. For `latest` it must also be the highest
  active version. `check_compatibility` reads the optional level before
  asking for a verdict. Bound the time spent on optional lists and levels
  so a slow lookup alone does not prevent returning the writer or verdict.
- **Schema deletion.** `delete_schema` mirrors `kaf schema delete`: soft by
  default, `permanent` soft-deletes first when needed, and a dry run lists
  the versions affected. Report the versions in the registry's reply,
  not the preview. Return the number of distinct versions as `total`. If
  the complete list would exceed the response limit, set `truncated` to
  `true` and show only the first 20 in ascending order. This applies to
  both previews and confirmed deletions. A partial list cannot establish
  that a version is gone. Check a specific version with `dry_run=true`.
  If a purge fails or times out, include a bounded summary of the completed
  soft deletion. Distinguish an unsent request, a refusal
  and an uncertain result. After a lost reply or a failed purge, preview
  `delete_schema` with `permanent=true`, `dry_run=true` and **no version**
  to include soft-deleted versions. For an active-only list use `get_schema`.
  If deletion is still necessary, specify the exact version. Never advise
  retrying the original call after a confirmed soft deletion. Repeating
  `latest` may remove another version.
- **Schema registration.** `register_schema` is idempotent (an identical
  schema returns its existing ID). If registration succeeds with only an
  ID and the optional version lookup times out, return the ID with a null
  version. Still reject a disputed writer or dependency.
  The registry rejects incompatible schemas and the error points at
  `check_compatibility`.
- **`--via`** (global flag, RFC 0007) applies to every cluster in scope and
  replaces their `via`; clusters with `via:` in the config are tunneled too.
  Tunnels start on first use (one per distinct `via`, shared by clusters using it)
  and live as long as the server. The Schema Registry clients go through the same
  tunnel as the cluster's brokers, like in the CLI.
  `kaf mcp install` repeats `--via` and `--schema-registry` (also when set through `KAF_VIA` /
  `KAF_SCHEMA_REGISTRY`) in the client's args, unless the value could carry a secret: it refuses,
  before printing or writing anything, a Schema Registry URL with userinfo, a query string or a
  fragment, a `socks5://` or `socks5h://` URL with userinfo, and an `ssh://` URL with a password.
  The error does not echo the value. Credentials belong in the cluster's config as `env:` or
  `keyring:` references, selected with `-c`, because the launch args end up in client config files,
  `--print` output and `claude mcp add-json` argv.
- **Pagination** cursors are the last name of the previous page, so pages stay
  correct while topics are created or deleted.
- **`alter_topic_config`** waits (up to 2 s, like `kaf topic set-config`) until a
  describe reflects the change, since brokers apply configs asynchronously, so
  the returned "after" values are the effective ones.
- **Dry runs.** `create_topic`/`alter_topic_config` dry runs are broker-side
  validate-only requests (default `false`); resets and deletions default to
  `true` as specified. `delete_topic` takes one exact name (no globs) and refuses
  internal topics. Annotations: `alter_topic_config` and `reset_group_offsets`
  are destructive; `reset_group_offsets` is not idempotent (relative shifts);
  `openWorldHint` is false everywhere.
- **Audit log** lines: time, tool, cluster, effective `dry_run`, arguments with
  record keys/values replaced by their size, ok, summary or error; mode 0600.
- **`describe_topic.groups`** comes from `topic_lag`; it is `null` with a warning
  when group offsets can't be read (e.g. ACLs). Lag is measured against the last
  stable offset (audit G6).
- **`kaf mcp tools`** lists the tools an agent would see for the given flags
  (`-o` formats per RFC 0009).
- **`kaf mcp install`**: `--print` writes the snippet to stdout; otherwise the
  entry is merged into the client's user config (Claude Desktop
  `<config dir>/Claude/claude_desktop_config.json`, Cursor `~/.cursor/mcp.json`,
  VS Code `<config dir>/Code/User/mcp.json` with key `servers`), keeping other
  keys and order and a `.bak` of the previous file; `--file` targets another file
  (e.g. a workspace `.vscode/mcp.json`). Files that are not plain JSON (comments)
  are not rewritten. Claude Code is configured through its CLI
  (`claude mcp add-json --scope user`). The snippet launches the running kaf binary
  by absolute path (GUI clients don't inherit the shell's `PATH`; `--command`
  overrides) and repeats `--config`, `-c`, `--clusters`, tier and audit flags.

## Open questions

1. stdio only for 2.0 (RFC 0007 dropped server components). Revisit HTTP later.
2. Should `consume` support a server-side session (cursor kept by the server) or
   only stateless positions as proposed?
3. Do we want an MCP "watch" capability (resource subscriptions for lag/topic
   changes) in 2.0?
