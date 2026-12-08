# RFC 0004: Integrated MCP server

- Status: Draft
- Created: 2026-12-08
- Depends on: RFC 0001, RFC 0002

## Summary

`kaf mcp` runs a Model Context Protocol server that exposes kaf's core operations to
AI agents (Claude Code, Claude Desktop, Cursor, VS Code, ...). It reuses the user's
kaf config and credentials, is read-only by default, and returns bounded, structured
results.

## Transport and startup

- `kaf mcp` — stdio transport (default; what desktop/IDE clients launch).
- `kaf mcp --http 127.0.0.1:7777` — Streamable HTTP for shared/remote use. Binds to
  loopback unless `--bind` is given explicitly; non-loopback binds require
  `--auth-token` (bearer) and print a warning.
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
| `list_topics` | `filter?` (glob/regex), `include_internal?`, `cursor?` | name, partitions, replicas, messages, size |
| `describe_topic` | `topic`, `include_default_configs?` | partitions (watermarks, leader, ISR), configs (sensitive masked), groups with lag |
| `list_groups` | `filter?`, `with_lag?` | name, state, members, total lag |
| `describe_group` | `group`, `topics?` | per-partition offsets and lag, members, assignments |
| `topic_lag` | `topic` | groups consuming the topic and their lag |
| `consume` | `topic`, `start?` (earliest/latest/offset/timestamp/relative), `partitions?`, `limit?` (default 20, max 500), `key?`, `grep?`, `headers?`, `decode?`, `max_value_bytes?` (default 4 KiB) | records (decoded where possible), per-partition positions to continue from |
| `get_record` | `topic`, `partition`, `offset` | one full record |
| `list_schemas` / `get_schema` | `subject?`, `version?` | Schema Registry subjects / schema text |
| `diagnose` | `cluster?` | the `kaf doctor` report |

`consume` never joins a consumer group and never commits offsets.

### Write (`--allow-write`)

| Tool | Notes |
|------|-------|
| `produce` | `topic`, `value`, `key?`, `headers?`, `partition?`, `schema?`; max 100 records per call |
| `create_topic` | `name`, `partitions`, `replication_factor?`, `configs?` |
| `alter_topic_config` | incremental set/delete; returns before/after |
| `reset_group_offsets` | same targets as `kaf group commit`; `dry_run` default true; group must be empty |

### Admin (`--allow-admin`)

`delete_topic`, `delete_group`, `delete_group_offsets`, `delete_records` — all
with `dry_run` default `true`.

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

## Open questions

1. Expose MCP over HTTP in 2.0, or stdio only first?
2. Should `consume` support a server-side session (cursor kept by the server) or
   only stateless positions as proposed?
3. Do we want an MCP "watch" capability (resource subscriptions for lag/topic
   changes) in 2.0?
