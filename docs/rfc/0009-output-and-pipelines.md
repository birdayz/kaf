# RFC 0009: Output, record formats and Unix pipelines

- Status: Accepted (implemented; open questions remain)
- Created: 2026-12-08
- Depends on: RFC 0002; supersedes its "Output" section where they differ

> **Implementation status (2026-12).** Implemented in `kaf-cli/src/output.rs`: the `Table` model, `-o json|jsonl|yaml|tsv|name|wide`, rich vs. plain rendering, the record formats and `consume | produce` round trips.
> Open: whether piped `consume` defaults to `value` and digit grouping in TTY tables (questions below).

## Summary

kaf output has two audiences with different needs, and kaf serves both properly:

- **A human at a terminal** gets high-fidelity output: aligned tables with semantic
  color, human units, relative times, fitted to the terminal width; records rendered
  with highlighted JSON, hex dumps for binary, clear null/tombstone markers.
- **A pipe** gets clean, stable, line-oriented data with exact values, no color, no
  decoration and nothing on stderr except errors, so `grep`, `awk`, `cut`,
  `sort`, `xargs`, `jq` and `kaf produce` work without surprises.

The rule that decides between them is whether **stdout is a terminal**, overridable
with `-o` and `--color`.

## Output regressions to prevent

- `consume` always pretty-printed JSON values over multiple lines, also into pipes,
  breaking every line-oriented tool.
- Record metadata always went to stderr, so a pipe still printed noise to the
  terminal, and the metadata could not be captured together with the value.
- Tables used tabwriter padding even when piped; group IDs may contain spaces, which
  silently breaks `awk`.
- No machine-readable output for admin commands; `-o json` for records printed
  headers as base64 byte arrays.
- Null vs empty keys/values and binary payloads could not be represented
  (audit C7); `json-each-row` mangled non-UTF-8 data.
- `consume -o json-each-row | produce --input json-each-row` silently dropped the
  partition and timestamp (audit P4).

## Principles

1. stdout is data, stderr is diagnostics. Progress, warnings and summaries go to
   stderr, and only when stderr is a terminal (or with `-v`).
2. Piped output is **one record or row per line**, exact values, stable column order,
   UTC RFC 3339 timestamps, no color, no truncation, no thousands separators.
3. Every command that prints data supports `-o json` (one document) and, where
   lists are involved, `-o jsonl` (one object per line). Field names are snake_case
   and part of the versioned public contract.
4. Null is never confused with empty; bytes are never mangled.
5. Anything `kaf consume` emits in a machine format, `kaf produce` accepts back.
6. Color follows `--color auto|always|never`, `NO_COLOR`, `CLICOLOR_FORCE`.

## Tables (list and describe commands)

### Formats (`-o`)

| `-o` | Output |
|------|--------|
| `table` (default) | TTY: rich table (below). Pipe: plain aligned columns, exact values, header unless `--no-headers` |
| `wide` | table with all columns |
| `tsv` | tab-separated, header row unless `--no-headers`; tabs/newlines in values escaped as `\t`/`\n` |
| `name` | one identifier per line (topic, group, subject, broker ID), for `xargs` |
| `json` | one JSON document |
| `jsonl` | one JSON object per row |
| `yaml` | YAML document |

Also `--columns name,partitions` to select and order columns and `--sort COLUMN`
(prefix `-` for descending). Unknown columns are errors listing the valid ones.
(Implemented 2026-12 as global flags on every list command: names are case-insensitive;
numbers sort numerically; a selected `wide` column is shown without `-o wide`;
`json`/`jsonl`/`yaml`/`name` output is not reshaped.)

### Rich tables on a terminal

- Header row in bold, muted color, no box borders: clean like `gh`/modern `kubectl`.
- Numbers right-aligned with digit grouping (`1,204,332`); sizes in binary units
  (`3.4 GiB`); times relative with absolute on `-o wide` (`2m ago`).
- Semantic color from the design tokens (RFC 0003): group states (Stable green,
  PreparingRebalance/CompletingRebalance yellow, Empty muted, Dead red), lag
  thresholds, under-replicated partitions red, internal topics muted, the current
  cluster highlighted in `get-clusters`.
- Inline bars for distributions (partition size skew, lag per partition):
  `▕██████▋   ▏`.
- Fits the terminal width: columns have priorities; low-priority columns drop first,
  then long text cells are truncated with `…` (never numbers or IDs). `-o wide`
  disables both.
- Unicode-width aware alignment (CJK, emoji in group IDs).

Piped, the same command prints the same columns with exact values and no color, so
`kaf topics | awk '$2 > 12 {print $1}'` works. Values that contain whitespace make
plain columns ambiguous; kaf prints a one-time stderr hint to use `-o tsv`/`jsonl`
when that happens.

### Describe commands

Sections with headings, aligned key/value blocks and nested tables on a terminal;
`-o json/yaml` gives the full structured object.

```
orders                                            12 partitions · RF 3 · compact
─────────────────────────────────────────────────────────────────────────────────
 Records   ≈1,204,332        Size    3.4 GiB         Retention   7d
 Leaders   1:4  2:4  3:4     ISR     all in sync

 PARTITION   LEADER   REPLICAS   ISR     LOW        HIGH   SIZE
         0        1   1,2,3      1,2,3     0     100,234   ▕████████▏ 290 MiB
         1        2   2,3,1      2,3,1     0      99,871   ▕███████▋▏ 288 MiB
 ...
 CONSUMER GROUP        STATE     LAG
 billing               Stable     12
 analytics             Empty   9,120
```

## Records (`consume`, `group peek`, `query`)

### Formats (`-o` / `--output`)

| `-o` | Default when | Output |
|------|--------------|--------|
| `pretty` | stdout is a TTY | per record: dim metadata line (topic/partition@offset, time, key, header count), headers, then the value: highlighted pretty JSON, text, or a hex dump for binary; `∅ null (tombstone)` marker |
| `value` | stdout is a pipe | the value only, one record per line; JSON compacted to one line |
| `jsonl` | | kaf record schema (below), one object per line |
| `json-each-row` | | compatibility format without schema or masking metadata |
| `json` | | one object per line with headers as strings |
| `raw` | | value bytes unchanged, followed by the delimiter |
| `hex`, `base64` | | value encoded, one per line |
| `--format STR` | | kcat-style template: `%t` topic, `%p` partition, `%o` offset, `%k` key, `%s` value, `%T` timestamp (ms), `%h` headers, `%K`/`%S` key/value length, `\n`, `\t`, `\0` |

`-0` / `--delimiter` sets the record delimiter for `value`, `raw`, `hex`,
`base64` (default `\n`); `-0` (NUL) makes values containing newlines safe for
`xargs -0` and `kaf produce -0`.

### The kaf record schema (`-o jsonl`)

```json
{"topic":"orders","partition":3,"offset":1042,
 "timestamp":"2026-12-08T09:15:03.123Z","timestamp_type":"create",
 "headers":[{"key":"trace-id","value":"abc"}],
 "key":"customer-42",
 "value":{"id":7,"amount":12.5},
 "value_encoding":"json",
 "value_schema":{"format":"avro","id":42,"subject":"orders-value","version":3}}
```

- `value`/`key`/header `value`: embedded JSON when the bytes are JSON (or were
  decoded from Avro/Protobuf/JSON Schema), so `jq '.value.amount'` works directly;
  a string for other UTF-8; base64 string for binary. `*_encoding` is `json`,
  `utf8` or `base64` and tells which. An unencoded `null` means a missing key,
  tombstone or null header. With `*_encoding: "json"`, `null` is a JSON document
  (including a schema-decoded null), not a tombstone. `""` means empty.
- `consume --exact -o jsonl` never embeds JSON: values are the original bytes as
  `utf8`/`base64` strings. To copy committed records for a key, scan all partitions:
  `kaf consume T --key K --all-partitions --read-committed --exact -o jsonl`.
  `query` does not accept `--exact`. Use a [byte-preserving pipe](../user-guide.md#pipelines).
- `value_schema`/`key_schema` (RFC 0005) let produce re-encode decoded values with
  the same schema.

### Producing from pipes

Input formats (`--input`):

| `--input` | Meaning |
|-----------|---------|
| `lines` (default) | one value per line (`-0` for NUL-delimited, `--input-mode full` for all of stdin as one value) |
| `jsonl` | kaf record schema; also accepts `json-each-row` objects (detected by field names) |
| `hex`, `base64` | one encoded value per line |

- `-K SEP` / `--key-separator SEP` splits each line into key and value at the first
  `SEP` (kcat `-K`), e.g. `printf 'k1:v1\n' | kaf produce t -K:`.
- From `jsonl`, kaf honors key, value, headers, timestamp, partition and schema info;
  flags override (`-k`, `-H`, `-p`, `--timestamp`); `--ignore-partition`
  re-partitions with the partitioner (e.g. copying to a topic with a different
  partition count). A partition that doesn't exist is an error, not a silent drop.
- Errors name the input line number. Nothing is printed to stdout unless
  `-o jsonl` (per-record result) is given; the summary goes to stderr on a TTY.

### Pipelines this enables

```sh
kaf consume orders -o jsonl | jq -c 'select(.value.amount > 100)' | kaf produce big-orders --input jsonl
kaf consume orders -c prod --read-committed -o jsonl --exact | kaf produce orders -c staging --input jsonl
kaf consume logs -f | grep -i error                       # one value per line
kaf topics -o name | grep '^tmp-' | xargs -n1 kaf topic delete -y
kaf groups -o jsonl | jq -r 'select(.lag > 10000) | .name'
kaf consume events -n 100 --format '%p\t%o\t%k\n' | sort -n | uniq -c
```

## Implementation

- `kaf-cli` has one output module: a `Table` model (columns with alignment, priority,
  semantic style, exact and human renderings per cell) with renderers for rich, plain,
  tsv, json(l), yaml and name; record renderers share the same style tokens as the
  TUI (`kaf-design`, RFC 0003).
- Golden tests for every command × format, rendered at fixed widths with and without
  color; round-trip tests `consume -o jsonl | produce --input jsonl` for null/empty
  keys and values, binary data, headers with null values, and SR-encoded records.

## Open questions

1. `value` as the piped default (proposed) vs. sending "value on stdout,
   metadata on stderr" even when piped.
2. Digit grouping in TTY tables: always (proposed), or locale-dependent?
