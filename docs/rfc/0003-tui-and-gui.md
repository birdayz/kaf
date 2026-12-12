# RFC 0003: TUI, native app and design system

- Status: Accepted (desktop preview)
- Created: 2026-12-08
- Depends on: RFC 0001

## Summary

The interactive front ends are where kaf 2 wins or loses. `kaf ui` (full-screen
terminal UI) and the native desktop app must feel **best in class**: fast, smooth,
beautiful, and coherent with each other. This RFC defines:

1. a **design system** shared by TUI and app (tokens, layout, motion, copy);
2. the TUI and its rendering/fidelity requirements;
3. the native app, its scope, and how the GUI framework is chosen;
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

Single source of truth: Rust constants in the `kaf-design` crate
(`crates/kaf-design/src/tokens.rs`), used by the TUI. The desktop preview keeps its
own palette in `kaf-app-gpui/src/theme.rs`, with the same semantic roles but different values;
it does not depend on `kaf-design`. The preview checks the contrast of text, syntax, pills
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
- **Iconography.** Lucide in the app. TUI: Unicode by default, Nerd Font glyphs
  opt-in (`ui.icons: nerd`), ASCII fallback.
- **Motion.** 120–200 ms ease-out for panels and toasts, springs for drag/resize,
  no motion for data updates except a brief highlight on changed values. Respect
  reduced motion. TUI: animation only for spinners, sparklines and highlight fades.
- **Copy.** Sentence case, no jargon where a plain word exists, numbers with units,
  destructive actions name the object ("Delete topic orders").

Before any framework code: high-fidelity mocks of the 5 key screens (clusters,
topics, topic detail, message browser, consumer group) in dark and light, in
`docs/design/`. Spikes and implementation are judged against these mocks.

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
| Clusters | configured clusters, provider, reachability, latency | switch; `a` add (onboarding wizard as a form) |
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
  (`avro #42`), value preview; pane: headers, schema (`S` opens the subject) and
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
  registry's and each subject's compatibility level and mode are shown. Without a
  registry the tab explains how to configure one.
- **Mutations** (all honor `read-only: true` clusters: the footer says
  "read-only", the keys explain themselves in a toast and no form opens):
  `p` produce (editor pane with live JSON validation naming line and column, key,
  partition, headers, tombstone), `c` create topic (broker defaults unless
  given, audit T4), `d` delete topic (type the name), `x` edit a topic config
  (incremental SET/DELETE only, audit T1/T2), `o` reset a group's offsets: a
  **plan preview** (old → new offset per partition, change, clamping) from
  `plan_offset_commit`, applied only after confirmation, and only for the plan the
  user saw. Failures keep the form open with the broker's reason and hints. A value
  decoded with a schema is produced as plain JSON text (the form says so);
  schema-encoded produce from the TUI is a follow-up.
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
- **Not yet:** schema-encoded produce, Schemas mutations, per-node leadership
  counts on live clusters, lag-over-time charts beyond the session's own history.
  No hi-fi mocks in `docs/design/` yet; instead
  `cargo run -p kaf-tui --example screens -- out.html` renders every screen in both
  themes at 80×24 and 160×48 for review.

## Native app

### Decision (2026-12-12)

Use **GPUI** for one native Rust app (`kaf-app-gpui`), not separate platform shells.
The GPUI and iced prototypes were compared visually. GPUI gave us the desired
custom layout, a virtual list that handles a million rows, and headless tests of
real view behavior. It links the shared Rust core directly. We did not build the
SwiftUI spike: the choice is a single code base rather than a macOS-only app.
Pin the framework snapshot because the API is still moving. See the
[measurements, screenshots and risks](../gui-spikes/gpui.md).

The **preview** is not a claim that the release criteria above are met. Only
Linux/Wayland has had interactive testing. At 5k records/s, median frame CPU time
was 18.5–23 ms. Screen readers, IME, and native behavior on other platforms still
need validation. Onboarding and produce remain CLI operations. The preview uses
local theme tokens and a bounded arena-backed message store, not the TUI ring:
moving whole batches into the view avoids a per-record copy on the UI thread.
Real streams stop with a visible notice at the record or byte limit; this is not
a virtual view of the entire topic. These deviations and the remaining MVP scope
below are follow-ups, not changes to the quality targets.

### Scope (MVP)

1. Cluster sidebar with onboarding (same providers as RFC 0002) and status.
2. Topics: list and detail (partitions, configs, consumers with lag, schemas).
3. **Message browser** (the reason to open the app): virtualized table over a live
   stream, seek by offset/time, filters with match counts, JSON tree with syntax
   highlighting, Avro/Protobuf decoding with schema chips, headers, copy/export,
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

### Candidates

- **gpui** (Zed). GPU-rendered, built for exactly this kind of app (huge lists, rich
  text, instant response); Zed shows the ceiling is very high. Risks: sparse docs,
  API churn, fewer ready-made widgets (third-party component libraries such as
  gpui-component exist), Windows/Linux maturity.
- **iced** (0.14). Elm architecture that fits our async core; wgpu; used by COSMIC.
  Risks: fully custom styling needed for a premium look, rich text/selection
  quality, accessibility, API churn.
- **Native shell.** SwiftUI/AppKit on macOS (best possible macOS feel: vibrancy,
  native table views, VoiceOver), GTK4/libadwaita on Linux, WinUI on Windows, over a
  `kaf-ffi` crate (UniFFI, async). Highest fidelity per platform; cost is one UI
  code base per platform. Realistic as "macOS first" plus one cross-platform Rust
  UI for the rest, or macOS only.
- **Slint**, **egui**, **Tauri/Dioxus**: considered and deprioritized for the
  fidelity goal (Slint: limited custom rendering for this level of polish; egui:
  immediate-mode look and text handling; Tauri: IPC for record streams and webview
  inconsistencies). Revisit only if all three spikes fail.

### Spikes

Three spikes, each implementing the **same mock** (cluster sidebar → topic list
with 10k topics → message browser on 1M records with live tail at 5k records/s,
detail pane with folded JSON, filter box, light/dark): **gpui**, **iced**,
**SwiftUI (macOS)**. Time box: 1 week each.

Recorded in `docs/gui-spikes/` per spike: side-by-side screenshots vs. mock, screen
recordings, frame-time histograms (scroll, live tail, resize), startup time, memory
at 1M records, bundle size, VoiceOver smoke test, IME, LOC and friction log.

The decision above records which parts of this evaluation were completed.

### Architecture constraints

- `kaf-app` depends only on `kaf-core` and `kaf-design` (+ `kaf-ffi` for a
  native shell). The preview (`kaf-app-gpui`) is the exception: it has its own
  palette with the same roles instead of depending on the crate.
- Tokio runtime owned by the app, never on the UI thread; UI receives snapshots/
  diffs over channels and coalesces updates per frame.
- Same `~/.kaf/config` as the CLI.

## Open questions

1. **Decided 2026-12-12:** one GPUI code base; see the native app decision above.
2. Mocks: who designs them? Proposal: we draft them with the design tokens and
   iterate on screenshots; a designer reviews.
3. Should `kaf` with no arguments on a TTY open the TUI? (Proposed: no; print help.)
