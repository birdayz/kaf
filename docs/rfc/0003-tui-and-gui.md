# RFC 0003: TUI, desktop app and design system

- Status: Accepted (partially implemented)
- Created: 2026-12-08
- Depends on: RFC 0001

## Summary

The interactive front ends are where kaf 1.0 wins or loses. `kaf ui` (full-screen
terminal UI) and `kaf desktop` (native desktop app) must feel **best in class**: fast, smooth,
beautiful, and coherent with each other. This RFC defines:

1. a **design system** shared by TUI and app (tokens, layout, motion, copy);
2. the TUI and its rendering/fidelity requirements;
3. the GPUI desktop app, its launch contract and scope;
4. the shared *browse model* in `kaf-core` both front ends render.

The quality bar is the best tools in their category: Zed, Linear, Raycast and
TablePlus for apps; lazygit, btop, k9s, Posting and Yazi for terminals. "Works" is not
the bar; "people show it to colleagues" is.

## Quality bar (acceptance criteria)

These are release blockers, measured in CI or in a review checklist:

| Area | Requirement |
|------|-------------|
| Latency | Key press → frame ≤ 16 ms (p99) at 1M buffered records; no UI-thread I/O ever |
| Smoothness | 60 fps scrolling and transitions in the app; TUI redraws only changed cells, ≤ 60 fps, synchronized output (no tearing/flicker) |
| Perceived speed | Nothing shows a spinner under 150 ms; cached data renders instantly and refreshes in place; skeleton rows, not blank screens |
| Consistency | Same names, colors, icons, shortcuts and record rendering in TUI and app |
| Typography | Aligned numeric columns (tabular figures), human units (`1.2M`, `3.4 GiB`, `2m ago`) with exact values on hover/select |
| Errors | Inline and actionable (same hints as CLI), never modal stack traces |
| Empty states | Every empty view explains itself and offers the next action |
| Accessibility | App: screen reader labels, full keyboard control, contrast ≥ WCAG AA, reduced-motion respected. TUI: works with `NO_COLOR`, monochrome and 16 colors |
| Visual review | Every UI PR includes screenshots/recordings; golden screenshots in CI |

## Design system (`docs/design/`)

The TUI's source of truth is the set of Rust constants in the `kaf-design` crate
(`crates/kaf-design/src/tokens.rs`). The desktop app keeps its
own palette in `kaf-app-gpui/src/theme.rs`, with the same semantic roles but different values;
it does not depend on `kaf-design`. The app checks the contrast of text, syntax, pills
and buttons in its own theme tests, including selection and hover backgrounds. The two
palettes are changed independently until the app consumes `kaf-design` (then the app palette
goes away). Changes to tokens are reviewed like API changes.

> Amended 2026-12-08: the tokens are Rust constants rather than
> `docs/design/tokens.toml` compiled by a build script. Constants are type-checked,
> need no build step or TOML dependency, and are verified by unit tests (normal
> text meets WCAG AA contrast on `bg`, `surface`, `surface-raised` and `selection`,
> muted and semantic text on `bg`; the data palette is distinct). A TOML/JSON export for
> designers can be generated from them if needed.

- **Color.** Semantic roles, not raw colors: `bg`, `surface`, `surface-raised`,
  `border`, `text`, `text-muted`, `accent`, `selection`, `success`, `warning`,
  `danger`, `info`, plus a data palette (8 distinct, colorblind-safe hues for
  partitions/series) and syntax colors (JSON keys, strings, numbers, booleans, null).
  Dark and light themes, both designed (not inverted). Per-cluster accent color
  (e.g. prod = red) shown in the title bar/header to prevent mistakes.
  *Amended 2026-12-08:* an extra role `text-subtle` (placeholders, separators,
  skeletons) sits below `text-muted`. The accent comes from an optional `color:`
  key on the cluster in `~/.kaf/config` (`red`, `orange`, `yellow`, `green`,
  `blue`, `cyan`, `purple`, `gray`; mapped to theme tokens so it works in both
  themes); without it, cluster names containing the word `prod`, `production`,
  `prd` or `live` are shown in `danger`.
- **Terminal mapping.** Truecolor when available (`COLORTERM`), else nearest 256,
  else a hand-picked 16-color mapping per role. Dark/light auto-detected by querying
  the terminal background (OSC 11), overridable.
- **Typography (app).** Bundled UI font (Inter) and monospace (JetBrains Mono), both
  OFL; type scale of 5 sizes; tabular numerals in tables.
- **Spacing & shape.** 4 px grid; radii 6/10; one elevation step for popovers.
  TUI: rounded borders, 1-cell padding, focused pane emphasized by border color only.
- **Brand.** Use the kaf artwork in `assets/brand` in the desktop app and its
  packages. Choose the wordmark or mark for the surface it sits on.
- **Iconography.** Lucide in the app. TUI: Unicode by default, Nerd Font glyphs
  opt-in (`ui.icons: nerd`), ASCII fallback.
- **Motion.** 120–200 ms ease-out for panels and toasts, springs for drag/resize,
  no motion for data updates except a brief highlight on changed values. Respect
  reduced motion. TUI: animation only for spinners, sparklines and highlight fades.
- **Copy.** Sentence case, no jargon where a plain word exists, numbers with units,
  destructive actions name the object ("Delete topic orders").

Review clusters, topics, topic detail, the message browser and consumer groups in
both dark and light themes. See the [desktop screenshots](../gui-spikes/gpui.md#screenshots)
and the TUI screen renderer below.

## Shared browse model (`kaf-core::browse`)

- **RecordBuffer:** bounded ring buffer (default 100k records, configurable) with
  stable indexes, fed by background fetch tasks; pause/resume, seek (offset,
  timestamp, relative time, end), partition selection, backward paging ("load
  older").
- **Filters:** key, header, regex/substring on decoded value, JSONPath/jq-like field
  predicates, partition, time range; incremental as records arrive, with match counts.
- **Decoding:** lazy for visible rows, using `kaf-codec`; cached.
- **Live views:** topic/group/node snapshots with diffing, throughput (records/s,
  bytes/s per partition from watermark deltas), lag history for charts.

Front ends render; they never own Kafka state.

## TUI (`kaf ui`)

ratatui + crossterm, in the `kaf` binary (feature `tui`).

### Rendering and terminal fidelity

- Truecolor, synchronized output (DEC 2026), only changed cells written.
- Kitty keyboard protocol when available (unambiguous `ctrl`/`alt` combos), with
  fallbacks.
- Full mouse support: click to select/focus, wheel scrolling, drag to resize panes,
  hover highlight in tables.
- Clipboard via OSC 52 (works over SSH); hyperlinks via OSC 8 (cloud console links).
- Unicode block/braille charts: sparklines for throughput, lag-over-time area charts.
- Fuzzy matching (`nucleo`) for palette and filters; JSON/Avro/Protobuf syntax
  highlighting with folding.
- Graceful degradation: 80×24 works; narrower layouts collapse columns by priority.

### Layout

```
╭ kaf ── ● prod · confluent · eu-central-1 ── 6 brokers ────────── ⌘ palette ─╮
│ Topics 142   Groups 37   Schemas 210   Nodes 6                             │
├────────────────────────────────────────────────────────────────────────────┤
│  NAME               PARTS  REPL   RECORDS     SIZE    IN/s                 │
│  orders                12     3     1.2M   3.4 GiB    ▁▂▄▆█▆▄  840         │
│▌ payments               6     3     402k   800 MiB    ▁▁▂▂▃▂▂  120         │
│  audit.log             24     3    88.0M  41.2 GiB    ▆▇█▇▆▇█  9.1k        │
╰─ enter open · / filter · p produce · c create · ? help ─────────── q quit ─╯
```

### Views

| View | Content | Drill-in |
|------|---------|----------|
| Clusters | configured clusters, provider, reachability, latency | switch; discover, import, add, edit, rename, remove, sync (keys in RFC 0011) |
| Topics | name, partitions, replicas, records, size, throughput sparkline | Topic |
| Topic | tabs: Partitions (LWM/HWM, leader, ISR, skew bars), Config (non-default, `A` all, diff vs default), Consumers (lag), Schemas | Messages |
| Messages | live table (time, partition, offset, key, value preview, schema chip) + detail pane | Record |
| Record | headers, key, value as folded JSON tree, raw/hex toggle, schema, "produce copy" | — |
| Groups | name, state, members, lag, lag trend | Group |
| Group | per-partition offset/lag bars, members and assignments, lag chart | reset offsets (plan preview) |
| Schemas | subjects → versions → schema, diff between versions, compatibility | — |
| Nodes | id, address, rack, controller, partition leadership counts | configs |

### Interaction

- `:` / `ctrl-k` command palette for every action and view (fuzzy), `/` filter in
  any list, `?` contextual help, `esc` back, vim and arrow keys, `tab` panes.
- Messages: `f` follow, `s` seek, `P` partitions, `e` export, `y` copy, `n/N`
  next/previous match.
- Mutations: `p` produce (editor with JSON validation, key, headers), `c` create
  topic, `d` delete (type name to confirm), `o` reset offsets (plan preview),
  `x` edit config. Disabled with explanation on `read-only` clusters.
- Toasts for results/errors; never block input.

### Testing

Snapshot tests of styled buffers (`TestBackend`, colors included) per view and
theme; `vhs` tapes rendered in CI to GIFs for review and the README.

### Implementation notes (2026-12-08, updated with mutations, schemas and message browser)

What `kaf ui` (crate `kaf-tui`, feature `tui`) does today, and where it differs
from the plan above:

- **Architecture.** One background *session* per cluster on a tokio runtime polls
  topics, groups, nodes and the focused detail and sends snapshots over a channel,
  tagged with an epoch so results from a previous cluster are dropped. The UI loop
  owns pure state (`App`: input → effects, no I/O), coalesces updates and redraws
  only when something changed, at most 60 fps, inside synchronized-output updates.
  Views render plain view models (`kaf_tui::model`), never client types.
- **Live data.** Topics (records and throughput from summed high-watermark deltas;
  watermarks are skipped above 2,000 topics), topic detail (partitions with
  watermarks, sizes, skew, configs, consuming groups), groups with lag and lag
  trend, group detail, nodes, Schemas, and the message browser. `kaf ui --demo`
  shows clearly marked sample data for review.
- **Views and keys.** `1`–`5`: Topics, Groups, Schemas, Nodes, Clusters (Schemas
  sits before Nodes). `s` sorts lists (seek in Messages), `i` internal topics,
  `m` messages, `T` theme, `y` copy (OSC 52).
- **Messages.** A follow-mode consume stream decoded with the Schema Registry
  when the cluster has one (`schema-registry-url`; `kaf-core`'s `SchemaDecoder`),
  else JSON. Records live in `kaf-core::browse::RecordBuffer` (100k by default,
  stable sequence numbers, arrival order or sorted insertion by timestamp across
  partitions, `O`). Table: time, partition, offset, key, **schema chip**
  (`avro #42`), value preview; pane: headers, schema (`S` for the value, `K` for the key) and
  **foldable JSON** (`tab` focuses the pane; `enter`/space fold, `z`/`Z` fold
  all/none; clicking a marker folds). `s` seeks (`consume --offset` syntax), `P`
  picks partitions, `/` **finds** (matches marked, `n`/`N` jump, wrapping),
  `F` **filters** (hides non-matching rows), `e` exports the visible records as
  `kaf` jsonl to `kaf-TOPIC-YYYYMMDD-HHMMSS.jsonl`, `p` produces, `c` produces a
  copy of the selected record. Deviation: `/` is *find* in Messages (vim
  semantics, needed for `n`/`N`); `/` filters in every other list.
- **Schemas.** Subjects (fuzzy filter), then versions (newest first) with the
  schema highlighted (Avro and JSON Schema as JSON, Protobuf with keywords) or, with
  `d`, a line diff against the previous version with 3 lines of context; the
  registry's and each subject's compatibility level and mode are shown. `C` filters
  by context without changing the profile; `i` shows the contract. `a` opens
  the [shared registry actions](0005-schema-registry.md#front-ends). Without
  a registry the tab explains how to configure one.
- **Mutations** (all honor `read-only: true` clusters: the footer says
  "read-only", the keys explain themselves in a toast and no form opens):
  `p` produce (editor pane with live JSON validation naming line and column, key,
  partition, headers, tombstone), `c` create topic (broker defaults unless
  given, audit T4), `d` delete topic (type the name), `x` edit a topic config
  (incremental SET/DELETE only, audit T1/T2), `o` reset a group's offsets: a
  **plan preview** (old → new offset per partition, change, clamping) from
  `plan_offset_commit`, applied only after confirmation, and only for the plan the
  user saw. Failures keep the form open. `Ctrl-G` switches the producer between
  message and schema fields. Produce copy retains both original writer identities
  and their framing unless explicitly overridden. Never submit unresolved frames
  or masked data as editable text.
- **Links and icons.** OSC 8 hyperlinks (cluster provider in the title, console
  link in Clusters, registry URL in Schemas) where a console URL can be derived
  from provider and bootstrap address (Confluent, Redpanda Cloud, MSK region,
  Event Hubs: provider-level, since deep links need account IDs kaf does not
  know); disable with `KAF_HYPERLINKS=0`. Icons: `unicode` (default), `nerd`
  (Font Awesome range glyphs in the tabs, lock, dot) and `ascii` (borders,
  blocks and symbols mapped to ASCII), chosen by `--icons`, `KAF_ICONS` or
  `ui: {icons: nerd}` in the config.
- **Clusters view reachability** is a plain TCP connect to the first broker (3 s
  timeout): it needs no credentials and never runs `cmd:` secret commands.
  Tunneled clusters (`via:`) are not probed. Switching clusters in the TUI does
  not change `current-cluster` in the config.
- **Theme.** `--theme auto|dark|light` (env `KAF_THEME`). `auto` asks the terminal
  with OSC 11 followed by DA1 (stops as soon as the DA1 answer arrives, 250 ms
  timeout), then `COLORFGBG`, then dark. Color depth from `NO_COLOR`, `TERM`,
  `COLORTERM` and known terminals; 256 colors use the nearest cube/gray-ramp entry
  (never the user-themed 0–15), 16 colors a hand-picked mapping per role, no color
  uses bold/dim/reverse. Sparklines use seven levels (`▁`–`▇`) so a full-height
  value doesn't merge with the row below (found in foot).
- **Verified in a real terminal** (foot 1.28 on a headless sway): kitty keyboard
  protocol (ctrl-k arrives as `CSI 107;5 u`), OSC 52 copy (clipboard checked with
  `wl-paste`), OSC 11 dark and light detection, synchronized output, mouse
  reporting and hover, bracketed paste into the editor, live resize, truecolor and
  Nerd Font glyphs. Not verifiable without a pointer device: click and drag (covered
  by unit tests on the mouse handler).
- **Not yet:** per-node leadership counts on live clusters, lag-over-time charts
  beyond the session's own history.
  No hi-fi mocks in `docs/design/` yet; instead
  `cargo run -p kaf-tui --example screens -- out.html` renders every screen in both
  themes at 80×24 and 160×48 for review.

## Desktop app (`kaf desktop`)

### Decision (2026-12-12)

Use **GPUI** for a single native Rust app across platforms. It supports the custom
layout, virtual lists with a million rows and headless tests of the real views.
Pin the framework snapshot because the API is still moving.

`kaf desktop` launches the separately packaged `kaf-desktop` executable. Its
application ID is `kaf-desktop`. Keep the Cargo package and build output named
`kaf-app-gpui` for compatibility: the launcher can use that binary next to `kaf`
in a workspace build. Keep GPUI out of the CLI dependency tree. Forward desktop
arguments, including `--help` and `--synthetic`, to the app (RFC 0002).

### Implementation notes

The [desktop guide](../gui-spikes/gpui.md) covers topics and messages, consumer
lag and offset resets, schema versions and registry actions. The [producer](../gui-spikes/gpui.md#messages-and-schemas)
can send a new record or copy a decoded record with its schemas and framing.
The cluster sidebar's **+** opens the add form. Fixed choices such as security
protocol and SASL mechanism use dropdowns. Test a connection before saving, or
select **From a provider** to discover clusters in the main pane. The sidebar
lists configured clusters and results from saved providers, not suggestions
from local files (RFC 0011).

The desktop app uses local theme tokens and a bounded arena-backed message store.
Moving whole batches into the view avoids a per-record copy on the UI thread.
Real streams stop with a visible notice at the record or byte limit; this is not
a virtual view of the entire topic.

The message browser separates what Kafka fetches from what is shown. There is
no "query": Kafka has no query step, only positions to read from.

- **Read** is Kafka-level, one pill each, the same choices as `kaf consume`:
  **Partitions**; **From** where each partition starts (last N offsets `-n`,
  timestamp, offset, a consumer group's committed offsets, earliest, end); **To**
  where it stops (follow `-f`, the end offsets at read start, before a time, or
  N offsets). Applying a pill restarts the read: a new session, an empty buffer,
  late batches of the old one ignored. Under the pills, each partition shows its
  range and how far the read got.
- **Filter** checks each buffered record and never refetches: committed terms
  are chips, all must match. `text` matches key or value, `k:`/`v:` contain
  (smart case), `k=`/`v=` equal, `k~`/`v~` are regexes, `h:NAME[=VALUE]`
  checks a header (audit C4), `-` negates. Filters survive a new read.

Opening a real topic reads the last 100 **offsets** per partition, then follows
new records (gaps can reduce the count, audit C6). Starting at the beginning can
exhaust the buffer before any recent data is visible. Group jumps keep their
committed-offset context; synthetic and benchmark runs keep their full backfill.
A time start seeks per partition; a time end reads to the end offsets at read
start and keeps records before it, so out-of-order timestamps are not cut off
(audit C11). **From a consumer group** fetches its committed offsets (OffsetFetch)
and reads without joining the group: nothing is committed, no member rebalances.

The quality targets above still apply. Only Linux/Wayland has had interactive
testing. Screen readers, IME and native behavior on other platforms still need
validation. The [historical measurements](../gui-spikes/gpui.md#measurements)
exceeded the frame budget at 5k records/s.

### Target scope

1. Cluster sidebar with onboarding (same providers as RFC 0002) and status. Done (RFC 0011).
2. Topics: list and detail (partitions, configs, consumers with lag, schemas).
3. **Message browser** (the reason to open the app): virtualized table over a live
   stream, seek by offset/time, filters with match counts, JSON tree with syntax
   highlighting, Avro/Protobuf/JSON Schema decoding with schema chips, headers, copy/export,
   produce and "produce copy".
4. Consumer groups with lag charts and offset reset with preview.
5. Schemas browser with version diff.
6. Command palette, full keyboard control, light/dark, HiDPI, native menus,
   notifications (e.g. lag alert while app is open).

### Evaluation criteria

Visual fidelity is now the top criterion.

| # | Criterion | Weight |
|---|-----------|--------|
| 1 | Visual fidelity: can we match the mocks exactly (custom drawing, typography, blur/vibrancy, shadows, animation)? | 5 |
| 2 | Large data views: 1M-row virtualized table, smooth scroll, live appends at 5k/s | 5 |
| 3 | Feels native: menus, shortcuts, text input, IME, drag & drop, file dialogs, window chrome | 4 |
| 4 | Shares Rust core directly (no IPC/serialization of record streams) | 4 |
| 5 | Cross-platform: macOS, Windows, Linux (Wayland + X11) | 3 |
| 6 | Developer velocity and widget availability | 3 |
| 7 | Accessibility | 3 |
| 8 | Maturity, API stability, project health | 3 |
| 9 | Packaging, signing, size | 2 |
| 10 | License compatible with Apache-2.0 distribution | gate |

### Architecture constraints

- GPUI is the only desktop framework. The app (`kaf-app-gpui`) calls
  `kaf-core` directly. Its palette currently uses the same roles as
  `kaf-design` without depending on the crate.
- Tokio runtime owned by the app, never on the UI thread; UI receives snapshots/
  diffs over channels and coalesces updates per frame.
- Same `~/.kaf/config` as the CLI.

## Open questions

1. **Decided 2026-12-12:** one GPUI code base; see the desktop app decision above.
2. Mocks: who designs them? Proposal: we draft them with the design tokens and
   iterate on screenshots; a designer reviews.
3. Should `kaf` with no arguments on a TTY open the TUI? (Proposed: no; print help.)
