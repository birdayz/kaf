# Desktop app

Run `kaf desktop` to browse topics, inspect records, compare schemas and track consumer lag.
The native app uses [GPUI](https://gpui.rs) and shares cluster profiles with the CLI and
[terminal UI](../user-guide.md#terminal-ui).

[![Messages in the orders topic with schema versions and record details](img/gpui-messages-chips-dark.png)](img/gpui-messages-chips-dark.png)

## Run it

Install both the CLI and the desktop app on Linux x86_64 or macOS:

```sh
curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh | sh -s -- --desktop
```

The installer puts the CLI in `~/.local/bin`. Add this directory to your `PATH` if needed.
On Linux it installs an AppImage and a menu entry. On macOS it installs `Kaf.app` in
`~/Applications`. There is no Windows desktop package.

In Bash scripts, [enable `pipefail`](../releasing.md#scripted-installs) to catch download failures.

Run `kaf desktop --help` for launch options.

Open the sample `orders` topic without a broker:

```sh
kaf desktop --synthetic --cluster staging --open orders
```

Press `c` on a record to edit a copy. Sending requires a real cluster.

### Build from source

Use [Rust](https://rustup.rs/) 1.95 or newer. On Linux, install the packages listed in
[gpui-deps.sh](../../scripts/ci/gpui-deps.sh) with your package manager. The list uses
Ubuntu package names.

```sh
cargo install --git https://github.com/birdayz/kaf --locked kaf kaf-app-gpui
```

If you have more than one installation, put Cargo’s bin directory (normally `~/.cargo/bin`)
first on your `PATH`. The CLI looks for the app next to its own executable.

### Connect to a cluster

Run `kaf desktop` without `--synthetic` to open the current cluster. If you have no saved
clusters, the sidebar offers local Kafka (`localhost:9092`) and Redpanda (`localhost:19092`).
Click **+** beside Clusters or press `a` in the sidebar:

- **By hand** opens first. Enter a name and broker addresses, then choose the security protocol
  and SASL mechanism if needed. **Test** checks broker and topic access without saving.
  **Add cluster** saves the entry.
- **From a provider** looks for local kube contexts and rpk logins. Choose a provider, then
  select a context or organization in the main pane. **Test and discover** lists clusters
  without saving. **Add provider** saves the provider, not the clusters. You can also enter
  a Kubernetes context manually and use **Test** before adding it.

The sidebar groups clusters by provider. Only saved providers refresh automatically, at
startup and every five minutes. Clusters available to import appear as dimmed rows. If
refresh fails, the provider row shows the error and what to try.

- Click a dimmed row or press Enter on it to import it. Ctrl-click (Cmd-click on macOS),
  Shift-click or Space marks several for
  **Import**; **Import all** takes everything a provider found. If an import lacks credentials,
  the row asks for just those. The connectivity check reports as a notification.
- Right-click a cluster for edit, rename, read-only, sync and remove, or a provider for refresh,
  log in, sync, edit and remove; Shift F10 opens the menu of the selected row. Removing asks
  for the name.
- Ctrl+0 (Cmd+0 on macOS) moves the keyboard to the sidebar.

Changes are saved like `kaf clusters` saves them. When another process changes the config file,
the sidebar reloads it; a change never overwrites a newer file.

- `--config PATH` or `KAF_CONFIG` selects a config file instead of `~/.kaf/config`.
- `--cluster NAME` or `KAF_CLUSTER` selects the initial cluster instead of `current-cluster`.
  The app checks connectivity to **all** configured clusters, not just the selected one.
- Kafka and Schema Registry connections follow each profile's `via` route. `--via` or
  `KAF_VIA` overrides the route for all clusters (`direct` disables tunnels).
- `read-only: true` blocks Kafka and registry writes on that cluster.

`kaf desktop` requires a saved profile for custom broker, registry and Kubernetes settings.
Unset `KAF_BROKERS`, `KAF_SCHEMA_REGISTRY`, `KAF_KUBE_CONTEXT` and `KAF_KUBE_NAMESPACE`
before launching. For `--synthetic`, also unset `KAF_VIA`.

## Keyboard shortcuts

`Ctrl+K` opens the command palette. `Ctrl+1`, `Ctrl+2` and `Ctrl+3` open Topics, Consumer groups
and Schemas. Use Cmd instead of Ctrl for these shortcuts on macOS. Press `/` to filter a list,
Enter to open the selection and Esc to go back.

The app starts dark unless the OS explicitly prefers light. `--dark` and `--light` override
the theme. Toggle it in the sidebar or with Ctrl+Shift+L (Cmd+Shift+L on macOS) to save
the preference in `~/.config/kaf/app.json`.

## Messages and schemas

Open a topic to read the **last 100 offsets per partition** and follow new records.
Gaps in offsets can mean fewer than 100 records. Synthetic data and benchmarks still
start at the beginning so the full test data set is available.

Two rows above the records:

- **Read** decides what Kafka fetches. Each pill opens a popover; **Apply** (Enter)
  restarts the read, Esc discards the draft. `q` opens **From**; Up/Down change the choice,
  Alt-Left/Right move to the next pill.
  - **Partitions**: tick partitions, or type IDs on topics with more than 128. Type a
    key to see its partition with the cluster's partitioner.
  - **From**: last N offsets (`-n`), timestamp (`-15m`, `17:05`, RFC 3339, epoch ms),
    offset, a consumer group's committed offsets (read only: the group is not joined),
    earliest, or end (new records only).
  - **To**: follow (`-f`), the current end (a snapshot), before a time, or N offsets per
    partition.

  Under the pills, each partition shows its start offset and how far the read got.
- **Filter** (`/`) checks buffered records, instantly, without reading again. Enter turns
  the typed terms into chips; all must match. Backspace in an empty box removes the last
  chip, Esc on the list clears them. Chips stay when the read changes.

  | Term | Matches |
  |---|---|
  | `express` | key or value contains it (smart case) |
  | `k:order-12`, `v:Paris` | key / value contains |
  | `k=order-122997` | key equals |
  | `v~"total":9\d` | value matches the regex |
  | `h:source`, `h:source=checkout` | header present / equal |
  | `-v:pickup` | negates any term |
  | `v:"two words"` | quotes keep spaces |

Press `r` to read the same range again and `f` to toggle the live tail while following.
If the buffer fills, read fewer partitions or start later.

In Messages, `S` opens the value schema and `K` the key schema.

- Press `p` to produce, or `c` in Messages to copy a record. In the editor, `Ctrl-G` jumps
  to the key and value schema selectors. Each side can use `auto`, a subject and optional
  version, `id:42` or `guid:UUID`. Enter JSON for schema-backed fields. For Protobuf,
  specify the full message name when the default is not the one you want.
- `Ctrl-I` cycles ID placement. On a copy, blank settings preserve the original writers
  and framing. `Ctrl-E` toggles an empty key; `Ctrl-T` toggles a tombstone. Use Tab to move
  between fields and Ctrl+Enter (Cmd+Enter on macOS) to send.

[![Record editor with key, value, headers and schema settings](img/gpui-producer-dark.png)](img/gpui-producer-dark.png)

To compare sample versions side by side, run:

```sh
kaf desktop --synthetic --cluster staging --subject orders-value@3 --diff split --light
```

In Schemas, `x` cycles contexts. Open a subject and press `h` to show or hide deleted
versions, even when no active version remains. Press `t` for contract details or `m` to
cycle through Schema, Contract, Diff and Side by side. In either diff view, `b` switches
between Previous and Latest, `v` toggles unchanged lines and `n` or `p` moves between changes.

Long lines wrap to fit each pane. Use Page Up / Page Down to scroll the text and Home / End
to reach its first or last line. These keys keep the selected version. To change versions,
use ↑ / ↓ or `k` / `j`, Shift+Page Up / Shift+Page Down for a page of versions, or `g` / `G`
for the newest / oldest loaded version.

Use ← / → to move through reference lines independently of the schema. Long names wrap.
Press Enter on any line of an outgoing reference to open its exact subject and version.
Referenced by lists the schema IDs that use the selected version. If the registry
can’t return that list, use ← / → to read the error and suggested fix. Press `r`
to retry.

The version list shows the 60 most recent versions plus any older writer you opened
directly. For example, `kaf desktop --subject orders-value@2` pins version 2. Previous
can compare against a version outside this list.

Press `a` to open registry actions. Select an action, fill in the fields and
press Ctrl+Enter (Cmd+Enter on macOS). Registry changes require typed confirmation.
Export files include sensitive metadata: keep them private.

## Inspect lag and reset offsets

Open **Consumer groups** and select a group to see lag by partition. Press Enter on a
partition to inspect messages near its committed offset. Press Esc to return to the group.

[![Consumer group detail with a lag chart and offsets by partition](img/gpui-group-detail-light.png)](img/gpui-group-detail-light.png)

To reset offsets, stop the group's consumers first. Press `o`, choose a target and select
**Preview**. Review the old and new offsets and the partition count before applying.
The app refuses resets while the group has active members.

## Current limits

- When a broker stream reaches one million records or a 512 MiB buffer budget, the app stops
  loading records and shows a notice. Buffered records remain available. This is not a
  limit on process memory.
- Interactive testing covers Linux on Wayland (sway). Linux CI checks startup and error exits
  on X11 with Xvfb. Windows, macOS and client-side window decorations remain untested interactively.
- Not verified with a screen reader, and input methods (IME) are not tested. The text field is a
  small single-line input: no undo/redo, word movement, or multi-line.
- The editor accepts up to 16 KiB per field. For larger records use `kaf produce`.
- Produce copy is for editable records, not raw byte replay. Masked records, unresolved
  frames and binary data cannot be copied into the editor. For an exact copy use
  `kaf consume --exact -o jsonl` in the CLI.
- Table, JSON tree and schema text cannot be selected; use the copy buttons.

## Screenshots

The screenshots show sample data. Select an image to see it at full size.

| View | Dark | Light |
|---|---|---|
| Topics | [10,000 topics](img/gpui-topics-dark.png) | [Topic list](img/gpui-topics-light.png) |
| Messages | [Read and filter rows](img/gpui-read-dark.png) · [Schema chips](img/gpui-messages-chips-dark.png) | [Record details](img/gpui-messages-chips-light.png) |
| Read | [From](img/gpui-read-from-dark.png) | [Partitions and key lookup](img/gpui-read-partitions-light.png) · [To](img/gpui-read-to-light.png) |
| Filtered records | [Three filter chips](img/gpui-filter-dark.png) | [Group billing to the current end](img/gpui-read-group-light.png) |
| Cluster setup | [Security and connection test](img/gpui-security-dark.png) | [Provider selection](img/gpui-provider-light.png) · [Kubernetes discovery](img/gpui-discover-light.png) |
| Producer | [Record editor](img/gpui-producer-dark.png) | |
| Consumer groups | [5,200 groups](img/gpui-groups-dark.png) | [Lag trends](img/gpui-groups-light.png) |
| Group detail | [Lag by partition](img/gpui-group-detail-dark.png) · [4,000 partitions](img/gpui-group-huge-dark.png) | [Lag chart](img/gpui-group-detail-light.png) |
| Reset offsets | [Plan preview](img/gpui-reset-preview-dark.png) · [Active members](img/gpui-reset-refused-dark.png) | [Plan preview](img/gpui-reset-preview-light.png) |
| Group actions | [Read-only cluster](img/gpui-group-readonly-dark.png) · [Delete group](img/gpui-delete-group-dark.png) | |
| Schemas | [5,000 subjects](img/gpui-schemas-dark.png) · [Avro subject](img/gpui-subject-avro-dark.png) | [Subjects](img/gpui-schemas-light.png) |
| Schema diff | [Unified](img/gpui-subject-diff-dark.png) · [Side by side](img/gpui-subject-diff-split-dark.png) | [Unified](img/gpui-subject-diff-light.png) · [Side by side](img/gpui-subject-diff-split-light.png) |
| Connection errors | [Cluster unreachable](img/gpui-groups-unreachable-dark.png) · [Registry 503](img/gpui-schemas-503-dark.png) · [Registry 401](img/gpui-schemas-401-dark.png) | |
| HiDPI | [Schema diff](img/gpui-hidpi-diff-split-dark-2x-crop.png) | [Group detail](img/gpui-hidpi-group-detail-light-2x-crop.png) · [Reset offsets](img/gpui-hidpi-reset-light-2x-crop.png) |

## Tests

The screenshots use a debug build on a virtual sway display with software Vulkan; the read
and filter examples a release build. Those and the setup examples use an isolated Kafka
broker with 3,000 generated orders across three partitions, a consumer group committed
60 offsets behind the end, and a sample kubeconfig. Other examples use synthetic data.
The full window is 1920×1080. Some images are cropped to the controls. The HiDPI examples
are 1920×1200 crops at 2× scale. Tests exercise keyboard actions and simulated clicks.

`--synthetic` generates 10,000 topics, a 1M-record stream at 5k records/s, about 5,200 groups
and 5,000 subjects. `--registry-fault down|401|503|garbage|missing` simulates registry failures.
Use `kaf desktop --synthetic --bench scroll` (or `startup`, `tail`) for benchmarks.
`kaf desktop --licenses` prints the licenses of the bundled fonts and icons.

- The desktop palette is separate from the TUI palette. A headless test checks a 4.5:1 minimum
  contrast ratio for text and JSON syntax on the main surfaces and selected rows, search
  hits, status pills and button labels. This is not a full accessibility audit.
- Unit and view-logic tests run in the normal suite, including GPUI's headless
  `TestAppContext` (no window, no GPU). They feed messages to the real `KafApp`, inspect the commands
  it sends and render every view through the test platform.
- A separate group of tests talks to real brokers and registries (`KAF_TEST_BROKERS`, `KAF_TEST_REDPANDA_BROKERS`,
  `KAF_TEST_SCHEMA_REGISTRY`); they skip when the variables are unset and clean up through
  `kaf-testkit` (prefix `gpui-it-`). The ordinary suite uses a 32-partition group. The
  3,000-partition group test is `#[ignore]`d and runs only in CI's separate step
  (see [ci.md](../ci.md#desktop-app-gpui)).
- Cluster management runs headless against kaf-core's manager with a fake provider type. On the
  k3d cluster of `crates/kaf-k8s/tests/k3d/setup.sh` (`KAF_TEST_K8S_CONTEXT`,
  `KAF_TEST_K8S_NAMESPACE`, see [ci.md](../ci.md#kubernetes-tests)), `it::k8s` imports a cluster and
  connects to it through its `k8s://` route like a session.

---

## Historical performance and design notes

The notes below record the [GPUI decision](../rfc/0003-tui-and-gui.md#decision-2026-12-12).
The measurements and QA results describe the original build, not the current app or the
build used for the screenshots above.

### What was built

- **Cluster sidebar**: clusters from the kaf config (`--config PATH` / `KAF_CONFIG` / `~/.kaf/config`,
  same contract as the CLI), probed in the background; status dot, broker count, latency,
  PROD chip, per-cluster accent on the header, a real *offline* state when a request fails
  after a successful connect (the dot does not stay green during an outage).
- **Topics**: 10k topics (synthetic) or `ListTopics`, virtualized, Unicode-aware fuzzy filter
  with match highlighting, sparklines, skeleton / empty / error states.
- **Message browser**: virtualized table over 1M records (arena-backed buffer), live tail, filter
  with match counts, JSON detail pane with folding; **schema chips** (`avro #101`, from kaf-core's
  `SchemaDecoder` at ingest) in the table and detail pane, `S` or click jumps to the subject version.
- **Consumer groups**: list (state, type incl. KIP-848/share/streams/connect, members, partitions,
  lag, per-group lag trend sparkline, state filter chips, sort by any column, filter) that scales to
  5k+ groups; group detail with lag-over-time chart, stat tiles, per-partition table with
  committed / end / lag bars sorted by lag (4,000 partitions fine), members and assignments
  (range-compressed), streams tasks; refresh every 3 s / 5 s (30 s above 500 groups) with backoff
  after failures; **jump from a partition to the message browser at its committed offset** (reads
  only that partition from just before it; Esc returns to the group).
  Actions (all confirm; read-only clusters disable them with an explanation):
  **reset offsets** with a plan preview table (earliest / latest / offset / timestamp / relative time /
  shift; per partition current → new, change, log range, clamping; non-empty groups are refused with
  the CLI's wording; Enter only *arms* the apply, the button or a second Enter confirms),
  **delete committed offsets**, **delete group** (type the name). Partial failures keep the last good
  values (stale rows + a banner "Lag unavailable for N groups: first error"), a dead broker keeps
  the list with a red banner instead of wiping it.
- **Schemas**: subject list (type, latest version, ID, references; filter, type chips, sort, contexts)
  that scales to 5k subjects (list is one request, details stream in chunks); subject detail with
  version list (latest / deleted badges, "Show deleted"), pretty-printed syntax-highlighted
  schema (Avro, JSON Schema, Protobuf), references (click to navigate) and referenced-by, compatibility
  (own vs inherited) and mode, **diff** (unified or side by side, previous or latest, hunks with 3 lines
  of context and folded gaps, intra-line highlights, `n`/`p` jump between changes, "Show all lines"),
  copy. Failures are classified: not configured / unreachable / credentials rejected (401, 403) /
  server error (5xx) / not a registry (garbage body).
- **Chrome**: breadcrumbs, status bar (connection / offline, buffer, rate, render ms, RSS), command
  palette (Ctrl+K: commands, clusters, topics, groups, subjects, fuzzy), dark and light themes from
  the app's own palette (it does not depend on `kaf-design`; its colors differ from those tokens), Inter +
  JetBrains Mono + Lucide bundled, tabular figures, window controls for client-side decorations.
- **Keyboard**: ↑↓ / `j k`, PgUp/PgDn, Home/End, Enter, Esc (leaves a filter box, then clears it,
  then goes back), `/` filter, `q` read from, `f` live tail, `r` refresh, `o` reset offsets, `d` delete group,
  Shift+D delete offsets, `s` open schema, `n`/`p` next/previous change, Ctrl+1/2/3 views,
  Ctrl+K palette, Ctrl+Shift+L theme.
- **Theme**: starts **dark** unless the OS *explicitly* prefers light (gpui reports "no
  preference" as Light, so the app asks the XDG settings portal / gsettings itself); the toggle
  in the sidebar, Ctrl+Shift+L and the palette change it and the choice is stored in
  `~/.config/kaf/app.json` (`ui.theme`); `--dark` / `--light` override.
- **Data**: `kaf-core` / `kaf-client` / `kaf-codec` used directly (no IPC). Tokio on its own thread,
  bounded channel into the UI. `--synthetic` generates 10k topics, 1M records at 5k/s, 5.2k groups
  (one with 4,000 partitions, a read-only prod cluster, an unreachable DR cluster) and 5k subjects
  (refs, soft-deleted versions, contexts), with `--registry-fault down|401|503|garbage|missing`.

### Measurements

Machine: AMD RX 7900 XTX (Vulkan/RADV), release build (`lto = "thin"`, `codegen-units = 1`,
stripped), run in a headless sway (wlroots GLES2) while other builds were running: treat CPU figures as ±30 %.

| Metric | Result |
|---|---|
| Startup (process → first frame; synthetic, window shown) | 108–111 ms (4 runs, GLES2 compositor); 118–198 ms with a software compositor |
| Idle CPU, 20 s | topics list 0 %; message browser with 1M records 0.2 %; schemas list 0.1 %; groups list 5.2k (30 s refresh) 0.6 %; group detail (3 s refresh) 1 % |
| RSS | 90 MiB with 10k topics / 5.2k groups / 5k subjects; 495–498 MiB with 1M records buffered (buffer itself 404 MiB) |
| Frame CPU time (render → layout → paint recorded), scrolling 2,400 px/s | 1M-row message table p50 8.1 / p99 10.3 ms (max 13–16); 5.2k-group list 5.1 / 6.8; 4,000-partition group 4.5 / 8.4; 5k-subject list 3.9 / 5.1 |
| ↳ same, while the window is being resized (groups list) | p50 4.9, p99 9.4, max 13 ms |
| ↳ building the view tree (`view fn`) | 0.1 ms p50, 0.2 ms p99: all cost is layout/paint |
| **Live tail 5k records/s on top of 1M** | frame CPU p50 **18.5–23 ms**, p99 22–31 ms: **over the 16.7 ms budget** (see below) |
| ↳ live tail at 100 records/s | p50 10 ms, p99 17 ms |
| Substring filter over 1M records | 69 ms, single thread, in 6 ms slices per frame (never blocks input) |
| Fuzzy filter over 10k topic names (UI thread, per keystroke) | 0.4 ms (headless timing test); the group and subject lists use the same matcher on 5k names |
| Group detail with 3,000 partitions, real Kafka | list+plan+apply 147 ms; describe + lag + render data 116 ms |
| 1,500 real groups listed (list + describe + lag), local Kafka | 348 ms total (0.23 ms per group); creating them took 11.7 s |
| 1,200 real subjects: list / enrich (type, latest, id, refs) | 3.5 ms / 175 ms on a local Redpanda registry |
| Release binary | 36.3 MB stripped (includes all of kaf-core/krafka/kube/AWS/Avro/Protobuf) |
| Build | clean release ≈ 5 min with `-j 4` (gpui and ~150 more crates); incremental release of this crate ≈ 2 min |

**Frame intervals are not reported.** On the headless compositors available here the frame
callbacks pace the app at 36–43 ms *independently of the work* (a trivial list shows the same),
so intervals only measure the compositor. Frame CPU time is the usable number; the GPU side was
not measured (no GPU timestamps in gpui).

**Why the live tail is slow:** at 5k records/s every visible row is new on every frame, so gpui
re-shapes ~35 rows × (time, key, syntax-highlighted 180-char JSON, chip) each frame, ~0.5 ms per
row; scrolling reuses shaped lines from its cache. Shortening the preview (280 → 180 chars) helped
by ~20 %. Real fixes are product choices, not framework limits: render follow mode at ≤ 30 fps,
a less rich row while tailing, or a pre-shaped row cache. Not done.

### Test coverage

- **Unit and view-logic tests** (the count has changed since the prototype), including **gpui's headless `TestAppContext`** (no window, no GPU):
  messages are fed to the real `KafApp` the way the backend would, the commands it sends are
  inspected, and every view is rendered through the test platform. Covered: list filter / sort /
  selection across refreshes; Unicode filters; groups surviving outages and partial failures;
  retry backoff; Esc behaviour; jumps from partitions and from schema chips; reset dialog
  (plan → arm → apply, refusal, read-only, delete confirmations); diff hunks, intra-line
  highlights, wrapping, change navigation; registry failure classification; config path handling;
  theme preference parsing.
- **Integration tests against real brokers and registries** (`KAF_TEST_BROKERS`,
  `KAF_TEST_REDPANDA_BROKERS`, `KAF_TEST_SCHEMA_REGISTRY`; skipped when unset; cleanup via
  kaf-testkit, prefix `gpui-it-`): group lifecycle with live krafka members (join, **rebalance** to two
  members, refusals while non-empty, reset with preview + shift + latest + time targets, read-only
  refusal, delete offsets and group) on Kafka 4.1 **and** Redpanda; group deleted between list and detail;
  a **3,000-partition** group (ignored by default, run in CI's separate step; the ordinary suite uses 32 partitions); **1,500 groups**; Avro, JSON Schema and **Protobuf with references**,
  soft-deleted versions, compatibility and mode; **1,200 subjects**; registry down, **401**, **503**,
  garbage body (fake HTTP servers), not configured; schema chips on real wire-format records.
- Not testable here: killing a broker (the QA agent did it with toxiproxy), pointer-driven paths
  (the virtual display has no pointer; QA reached keyboard paths only), screen readers.

### QA

Two rounds by a separate QA agent against real clusters with chaos injection.
No critical bug; the majors were: schemas shown minified on one line (fixed: pretty-print + line diff),
the group list wiped by a broker outage (fixed: last rows kept, stale/offline markers), Unicode
filters never matching (fixed: char-based matching), silent partial failures (fixed: per-group
errors counted and shown), repaint at idle with a real 5k-group list (fixed: no looping animation,
no timer-driven redraws), misleading registry headlines (fixed: 5 failure classes). Minor:
retry backoff, diff hunks and change keys, Esc behaviour, human delete-group error, Enter no longer
rewrites offsets in one keystroke. **Q10 (upstream, harness only):** gpui 0.3.14 panics at startup
(`wayland/client.rs`, `keymap_state.unwrap()` on Modifiers arriving before the Keymap) when a virtual
keyboard created earlier outlives the app instance; QA's harness restarts its keyboard holder. Real
keyboards are not affected as far as tested. Not fixed (upstream).

### Accessibility

- gpui integrates **AccessKit** (the `accesskit` crate, `accesskit_unix` / AT-SPI on Linux); elements take
  `.role()`, `.aria_label()`, `.aria_selected()`, `.aria_toggled()`, `.on_a11y_action()`. The prototype
  labels rows (cluster, topic, group, partition, subject, version, record),
  buttons, switches, palette options and nav links.
- **Not verified with a screen reader** (no Orca run). Open questions: whether a 1M-row virtualized
  list exposes a usable tree (only visible rows exist), whether `StyledText` content is exposed,
  focus movement between the custom text field, lists and dialogs, modal focus trapping.
- Keyboard control is complete but hand-written (actions + key contexts); contexts with a
  text input need `Browse && !TextInput` so list shortcuts don't eat typed letters.
- Reduced motion: `with_animation` renders the end state when `App::reduce_motion` is set; whether
  the Linux backend sets it from the OS was not checked. Idle animations were removed (a looping
  "Refreshing…" pulse made a slow refresh repaint every frame: a QA finding).
- Contrast was not measured for the prototype. The desktop app now has its own
  contrast test (see Tests above).

### IME and text input

- gpui has **no text field widget**. The prototype carries a ~600-line single-line input adapted from gpui's
  `input` example (cursor, selection, clipboard, mouse selection, UTF-16 `EntityInputHandler` with
  marked text, i.e. the IME hook). **IME not tested** (no input method here). Missing: undo/redo, word
  movement/deletion, double-click select, horizontal scrolling of long text, multi-line.
  `gpui-component` ships fuller inputs but is a second version-locked dependency; not adopted.
- Table, JSON tree and schema text are **not selectable**; copy is by button.
- Synthetic typing via `wtype` on the virtual display drops the first character unless preceded by a
  modifier tap (harness quirk, not the app).

### Wayland, HiDPI, dark mode

- Native Wayland (X11 also built); `app_id` set; works tiled, floating, fullscreen on sway. gpui asks for
  server-side decorations and falls back to client-side ones; the prototype draws title-bar drag,
  double-click maximize, a window menu, min/max/close and a resize band for the CSD case
  (**untested** on a CSD compositor such as GNOME; no app-drawn shadow).
- HiDPI: crisp at output scale 2 (crops above), logical-pixel layout, nothing to do per view.
- Dark mode: **default dark**; follows the OS only when it explicitly prefers dark or light (see above);
  user choice persists; both themes designed separately; switching is instant.
- Not exercised: native menus, file dialogs, notifications, drag and drop, X11, Windows, macOS.

### Friction log

1. **Which gpui?** crates.io `gpui` 0.2.2 is stale (Oct 2025); current gpui ships as weekly
   `gpui-pre*` snapshots. 0.3.15/0.3.16 failed to compile on stable rustc 1.99 (unstable
   `str::trim_prefix`), so the app pins `=0.3.14`; APIs changed during the prototype
   (`on_scroll_wheel` → `on_scroll`, `BoxShadow.inset`, `ScrollWheelEvent` → `ScrollEvent`). A git
   dependency on zed is the alternative. No semver promise either way.
2. **The examples are the documentation.** `examples/` in the crate (input, uniform_list, a11y,
   animation, painting) were the only reference; the Tailwind-like fluent API is quick once known.
3. **No widgets.** No text input, buttons, dialogs/modals, popovers, tooltips, tabs, segmented controls,
   scrollbars (uniform_list has none: the prototype shows no scrollbar), tables with selection, menus,
   charts. All hand-built here (`app/widgets.rs`, `input.rs`); line and area charts are paths in a canvas.
4. **Gotchas that cost time:** `KeyBinding::new("secondary-…")` panics on Linux (map the modifier
   yourself); list rows need `w_full()`; `flex` children don't shrink without `min_w_0`; a looping
   animation repaints every frame as long as it is visible; a modal card stretches to `max_h` unless the
   scrim uses `items_start`; `uniform_list` needs uniform heights (variable heights need the more complex
   `list`); long diff lines need manual wrapping into fixed-height rows.
5. **Ownership/borrowing in render code.** `Entity<T>` + `cx.notify()`, `cx.listener` for every
   handler, and building children while borrowing `self` and `cx` forced splitting render functions
   and cloning small state. A learning curve, not a blocker; large views need components (app.rs is
   several thousand lines, as is the groups view).
6. **Testing is a strength:** `TestAppContext` runs the real views headlessly (focus, actions, rendering,
   subscriptions), which made the view-logic tests above cheap and deterministic.
7. **Fonts and text:** bundling Inter / JetBrains Mono works; OpenType features (`tnum`) work;
   `truncate()` gives real ellipsis; highlighted runs via `StyledText`. Shaping cost shows up in
   fast-changing lists (live tail).
8. **Build weight:** ~750 crates, 36 MB binary, 5-minute clean release.

Pleasant: shadows, rounded borders, opacity, gradients, path drawing, easing animations and SVG
icons are all there, so the look is Zed-class with little code; `uniform_list` + scroll handles did
1M rows; the Tokio-thread + channel architecture fit; kaf-core/kaf-client/kaf-codec are used
directly; real Kafka and registries worked first try.

### Open issues / what I'd worry about

- **Accessibility is possible but unproven** (no Orca test; virtualized lists unknown).
- **Dependency risk:** weekly snapshots, pinned version, already broke on a stable toolchain; Zed's
  priorities drive gpui. Budget for periodic hand upgrades.
- **Widget ownership:** text input quality (undo, word movement, IME composition rendering, multi-line),
  selectable text, tables with column resize/selection, menus, tooltips, drag and drop.
- **Live tail at 5k/s costs ~19 ms/frame** on this machine; needs a design decision (throttle or lighter rows).
- **Platforms:** Linux/Wayland only exercised; Windows and X11 untested; CSD frame on GNOME incomplete.
- No frame-interval/GPU measurements (compositor-paced headless setup); no recordings.
- Real-broker outage handling (stale rows, offline marker, backoff) is covered by unit tests and QA's
  toxiproxy runs, not by my own live test (I could not stop a shared broker).

### Verdict (gpui)

gpui produced the closest thing to the "Zed / Linear" look with the least custom drawing, kept the
whole message table and both new views under ~10 ms per frame at 5k–1M rows, idled at ~0 % CPU,
reused kaf-core directly, and provides upstream accessibility and IME hooks. The cost is a moving dependency pinned to a weekly snapshot, a thin widget layer we
must own (text input above all), a larger binary, and accessibility we have not been able to
verify. [RFC 0003](../rfc/0003-tui-and-gui.md) selects **GPUI** for the desktop app.
An Orca/AT-SPI smoke test of a virtualized list and an interactive dialog remains outstanding.
