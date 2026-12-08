# GUI spike: gpui

Throwaway prototype of the kaf desktop app in [gpui](https://gpui.rs) (Zed's UI
framework), built to choose the app framework (RFC 0003 "Native app" → "Spikes").
Code: `crates/kaf-app-gpui` (binary `kaf-app-gpui`, `publish = false`). The same mock
is built in iced by a parallel spike (`docs/gui-spikes/iced.md` on `wip/iced`).

**Status: the spike is complete and committed, but the GPU-dependent measurements
(frame times, startup, idle CPU, HiDPI, resize) are still TODO.** The GPU had to be
released for the user's game after the screenshots were taken. Everything marked
**TODO(gpu)** below is missing, not "good".

## What was built

- **Cluster sidebar**: clusters from `~/.kaf/config` via `kaf_core::config` /
  `kaf_core::profile` (falls back to `localhost:9092` and `localhost:19092`), probed in
  the background (connect + DescribeCluster, 5 s timeout) with a pulsing "connecting"
  dot, status dot, broker count and latency, inline error, PROD chip. Per-cluster accent
  (prod = red bar on top of the header). `--synthetic` shows four fake clusters,
  one unreachable.
- **Topic list**: 10k topics (synthetic) or `Client::list_topics` (real);
  `uniform_list` virtualization; fuzzy filter (own subsequence matcher with word-start
  and run bonuses, matched characters highlighted); keyboard navigation; skeleton, empty
  and error states with hints; throughput sparklines, tabular numerals.
- **Message browser**: virtualized table (time, partition with data-palette dot, offset,
  key, syntax-highlighted value preview) over an arena-backed buffer (one `Vec<u8>`
  per batch plus a 48-byte record struct; stable indexes); live tail toggle (real:
  `consume` with `follow`; synthetic: 5k records/s), follow mode with a "N new · Jump to
  latest" pill when scrolled away; incremental substring filter (smart case, key + value,
  time-boxed to 6 ms per frame, match count and scan progress, matches highlighted in the
  rows).
- **Detail pane**: timestamp (exact + relative), key, size, headers, value as a
  folded/pretty JSON tree with syntax colors, per-container fold toggles, expand / collapse
  all, copy (toast). Non-JSON values are shown as text.
- **Chrome**: breadcrumb header, status bar (connection, buffer size, records/s, load
  time, render ms, RSS), **command palette** (Ctrl+K: commands, clusters, topics; fuzzy),
  dark and light themes from local design tokens (`src/theme.rs`; `kaf-design` does not
  exist yet), Inter + JetBrains Mono + Lucide icons bundled, tabular figures (`tnum`),
  toast and palette enter animations (150-160 ms ease-out), pulsing live dot.
- **Keyboard**: ↑↓ / `j k`, PgUp/PgDn, Home/End / `g G`, Enter open, Esc back/clear,
  `/` filter, `f` live tail, Space detail pane, `y` / Ctrl+C copy, Ctrl+K palette,
  Ctrl+Shift+L theme.
- **Real data**: `kaf-core` and `kaf-client` used directly, no IPC; the Tokio runtime
  lives on its own thread and sends batches over a bounded channel, coalesced per UI
  update. An integration test (`source::tests::kafka_stream_reads_records_and_headers`,
  runs with `KAF_TEST_BROKERS`) creates a topic, produces 50 records with headers and
  reads them through the same stream the app uses; it passes against Kafka (9092) and
  Redpanda (19092).

Run it:

```sh
cargo run --release -p kaf-app-gpui -- --synthetic             # 10k topics, 1M records, 5k/s tail
cargo run --release -p kaf-app-gpui                            # clusters from ~/.kaf/config
cargo run --release -p kaf-app-gpui -- --synthetic --light --open orders
cargo run --release -p kaf-app-gpui -- --synthetic --bench startup|scroll|tail   # prints numbers, quits
```

Flags: `--topics N --records N --rate N --dark|--light --open TOPIC --palette`.

## Screenshots

1920×1080, scale 1, headless sway on the RX 7900 XTX (RADV), release build. PNGs are
quantized to 128 colors to keep them small.

| | |
|---|---|
| Message browser, 1M records, detail pane (dark) ![](img/gpui-messages-dark.png) | Same, light ![](img/gpui-messages-light.png) |
| Topic list, 10k topics, fuzzy filter `pay.stl` (dark) ![](img/gpui-topics-dark.png) | Topic list, light ![](img/gpui-topics-light.png) |
| Live tail at 5k records/s on top of 1M, scrolled away: "12.6k new" pill ![](img/gpui-live-tail-dark.png) | Command palette, fuzzy `ordrs` ![](img/gpui-palette-dark.png) |
| Filter `Grace`: 99,984 matches highlighted ![](img/gpui-messages-filter-dark.png) | |

Not captured: real-Kafka window screenshot, binary values, HiDPI. **TODO(gpu)**.
No recordings (GPU).

## Measurements

Machine: AMD RX 7900 XTX (Vulkan/RADV), release build (`lto = "thin"`,
`codegen-units = 1`, stripped). Screenshots were taken on a shared headless sway while
other work ran, so in-app timings below are indicative only.

| Metric | Result |
|---|---|
| Startup (process → first frame) | **TODO(gpu)**: `--bench startup` prints `first_paint_ms` |
| Idle CPU | **TODO(gpu)** (gpui redraws only on invalidation; the pulsing animations request frames while visible, so "connecting" and "Live" states are not idle) |
| RSS, topic list with 10k topics | 90 MiB (status bar, release) |
| RSS with 1M records buffered | 483–495 MiB (status bar, 3 runs); buffer itself 391 MiB (≈ 311 MiB payload for 1M × ~330 B records + 48 B/record struct, headers extra); baseline ≈ 90 MiB |
| 1M records generated + appended (headless, release) | 0.83 s (generation dominates; in the app this runs off-thread in 25k batches, "loaded in 0.84–1.07 s") |
| Substring filter over 1M records | 69 ms, single-threaded, 99,676 matches for `Grace` (UI shows progress; runs in 6 ms slices per frame, so it never blocks input) |
| Fuzzy filter over 10k topic names | 0.44 ms (UI thread, per keystroke) |
| Render time per frame (render() → paint, 120-frame average from the status bar) | 4–9 ms in topic list / message browser / live tail at 1080p (indicative, shared GPU/CPU, includes layout of the visible ~35 rows + detail pane). Proper p50/p95/p99 over a scripted scroll: **TODO(gpu)** (`--bench scroll|tail`, `KAF_FRAME_LOG=file` dumps per-frame data) |
| Scroll 1M rows, live tail 5k/s: frame interval histogram | **TODO(gpu)** |
| Live tail rate | status bar showed 5000/s on top of 1M; the "N new" pill counted 12.6k records in ~2.5 s of tail while scrolled away |
| Release binary | 38.0 MB stripped (752 crates; includes all of kaf-core / krafka / kube / AWS; fonts 1.8 MB, icons 116 KB). iced spike: 29.5 MB, 594 crates. gpui's own share was not isolated. |
| Lines of code | 5,596 Rust lines incl. 8 tests: app.rs 3,142 (state, navigation, all views) · source.rs 882 (backends + tests) · input.rs 626 (text field) · store.rs 294 · json.rs 279 · theme.rs 151 · main.rs 147 · assets.rs 75 |
| Clean release build | ≈ 2.5 min with `-j 4`-ish and the shared dep cache (first build incl. gpui and its ~150 extra crates: several minutes) |

Method: `--bench` modes print numbers to stderr and quit (`src/app.rs`, `bench_tick`);
the CPU-only numbers are `cargo test --release -p kaf-app-gpui -- --ignored --nocapture headless_timings`.
The scroll bench drives the list's scroll offset at 2,400 px/s bouncing through the
1M rows; the tail bench enables the 5k/s generator. Frame *intervals* come from the
canvas paint callback, so (as in the iced spike) they are paced by the compositor.

## Accessibility

- gpui 0.3 integrates **AccessKit** (the `accesskit` crate and, on Linux,
  `accesskit_unix` / AT-SPI are in the dependency tree), and elements take
  `.role(Role::…)`, `.aria_label()`, `.aria_selected()`, `.aria_toggled()`,
  `.on_a11y_action()`. This is a real difference to iced, which has nothing upstream.
- The spike labels rows (cluster, topic, record), the live-tail switch, buttons and
  palette options. **Not verified with a screen reader** (no Orca run; GPU was off
  limits). Unknowns: whether a 1M-row virtualized list exposes a usable accessibility
  tree (only visible rows exist), whether text in `StyledText` is exposed, focus
  movement between our custom text field and the list.
- The a11y API is recent (the Zed project itself is not accessible yet); treat it as
  "possible, unproven". Reduced motion is respected by `with_animation` (it renders the
  static end state when `App::reduce_motion` is set); who sets that flag from the OS on
  Linux was not checked.
- Keyboard control is complete in the spike but hand-written (actions + key bindings
  with key contexts); there is no tab-stop/focus-ring design for lists.

## IME and text input

- gpui has **no text field widget**. I copied the single-line input from gpui's
  `input` example (626 lines incl. glue): cursor, selection, clipboard, mouse selection,
  grapheme-agnostic char movement, paste. It implements `EntityInputHandler`
  (UTF-16 ranges, marked text with underline), which is the IME hook (fcitx5/ibus via
  text-input-v3 on Wayland, XIM on X11). **IME not tested** (no input method set up).
  Missing: undo/redo, word movement and deletion, double-click select, scrolling of long
  text. `gpui-component` ships a full-featured input (and a rope-based code editor) that
  I did not try.
- Typing works with synthetic input (`wtype`): on the headless sway the *first*
  character of each `wtype` call was dropped unless preceded by a modifier tap
  (`wtype -k Shift_L …`); gpui's keystroke log shows the event never arrived, so it
  looks like a wtype/virtual-keyboard keymap quirk, not an app bug (the iced spike saw
  something similar), but I did not isolate it.
- Text in the table and JSON tree is **not selectable** (same as iced); a
  "select a value and copy it" interaction would have to be built from the text layout
  API (`TextLayout::index_for_position` exists).

## Wayland, HiDPI, dark mode

- Native Wayland (also X11 via features; default build includes both). `app_id` set.
  Works on sway: tiled, fullscreen. Window decorations: gpui asks for server-side
  decorations and falls back to client-side when the compositor has none (GNOME). The
  spike contains title-bar drag, double-click maximize, window-menu and
  minimize/maximize/close buttons plus a 6 px resize band for the CSD case, but that path
  is **untested** (sway uses SSD/none). With CSD gpui also expects the app to draw its own
  shadow/rounded frame, which is not done.
- HiDPI: gpui is scale-aware by design (logical pixels); **TODO(gpu)**: screenshot at
  output scale 2 and check text/icon crispness.
- Dark mode: `window.appearance()` and `observe_window_appearance` are wired to switch
  the theme automatically (backed by the XDG settings portal on Linux) unless
  `--dark|--light` or the toggle overrides it. Not verified on a desktop that flips
  appearance at runtime. Themes switch instantly.
- No native menus/dialogs verified (`cx.set_menus` exists, macOS-centric; file dialogs
  via `cx.prompt_for_paths` use the portal). Not exercised.

## Friction log

Roughly in order of pain:

1. **Which gpui?** crates.io `gpui` is 0.2.2 from October 2025 (stale). Current gpui is
   published as weekly snapshots under `gpui-pre` (+ `gpui-pre-platform` etc.; 0.3.x).
   The newest two (0.3.15/0.3.16) **fail to compile on stable rustc 1.99** (the macro crate
   uses the unstable `str::trim_prefix`); I pinned 0.3.14. The alternative is a git
   dependency on zed-industries/zed (huge, slow clone). Either way: pinned, hand-upgraded,
   no semver promise. API renames showed up even within my week (`on_scroll_wheel` →
   `on_scroll`, `BoxShadow.inset` added, `ScrollWheelEvent` → `ScrollEvent`).
2. **Docs are the examples.** `examples/` in the crate (hello_world, input, uniform_list,
   data_table, a11y, animation) were the real documentation; everything else was reading
   source. Tailwind-like fluent API (`.flex().gap_2().px_4()`) is quick once known.
3. **No text input, no widgets.** Buttons, inputs, lists with selection, popovers, tooltips,
   scrollbars (the `uniform_list` has none: I have no visible scrollbar in the spike!), a
   command palette: all hand-built. `gpui-component` (longbridge, 60+ components, depends on
   `gpui-pre` too, version-locked to a particular snapshot) would fill this; I evaluated but
   did not adopt it to keep full control of the look. Adopting it means tracking *its* gpui pin.
4. **`KeyBinding::new("secondary-…")` panics** at startup on Linux (needs an OS argument it
   doesn't get); mapped it to ctrl/cmd myself.
5. **Layout surprises.** Children of `flex` don't shrink without `min_w_0`; list rows
   needed `w_full()` or collapsed to content width (screenshots 1 and 2 were wrong until I
   fixed it); margins on rows broke `uniform_list`'s fixed-height assumption (wrapped them
   in a padded div). `uniform_list` supports only uniform heights, which is fine here
   (the JSON tree is also uniform), but a variable-height list needs `list` (more complex).
6. **Rendering state in the view struct.** Everything is `Entity<T>` + `cx.notify()`;
   closures need `cx.listener`; borrowing `self` while building children and calling
   `cx` fights the borrow checker (I had to split render functions and clone state). It's
   a learning curve, not a blocker. 3k lines in one file is too much; a real app needs
   components.
7. **Focus/keyboard model is good but manual**: key contexts, actions, `track_focus`. The
   palette, filter inputs and list navigation each needed explicit focus handoff.
8. **Fonts via `add_fonts`**: bundling Inter/JetBrains Mono works; OpenType features
   (`tnum`, `cv11`) work through `font_features`; `truncate()` gives real ellipsis
   (iced can't). Variable fonts were not tried (used static weights).
9. **Build weight**: 752 crates, 38 MB binary; gpui drags in its own http client, wgpu,
   cosmic-text, font-kit, zbus, etc.

What was pleasant:

- **Fidelity tools are right there**: shadows (multi-layer), rounded borders, opacity,
  gradients, real text shaping, animation (`with_animation`, easing, repeat), SVG icons
  with tint. The result looks like a Zed-class app with little effort (see screenshots).
- `uniform_list` + scroll handle did 1M rows with `scroll_to_bottom`, `scroll_to_item`,
  momentum scrolling; per-frame render stayed single-digit ms.
- Same architecture fit as iced: Tokio on a thread, channel into the UI, `cx.spawn` pump with
  coalescing; `kaf-core`/`kaf-client` used directly. Real Kafka worked first try.
- Built-in a11y, IME and clipboard plumbing exist in the framework (unlike iced).

What I'd worry about for a production app:

- **API churn and distribution**: weekly snapshots, pinned versions, a toolchain bug already
  hit (rustc 1.99). Zed's priorities drive the roadmap, not ours.
- **Widgets**: either adopt `gpui-component` (a second moving dependency) or own an
  input, table, menu, tooltip, scrollbar, dialog set. Text input quality (undo, word nav,
  IME composition rendering, multi-line) is the first gap.
- **Platform maturity**: Linux/Wayland worked here; Windows and Linux are second-class in
  Zed. CSD on GNOME needs app-drawn frame; X11, Windows, macOS not tried.
- **Accessibility** exists but is unproven for virtualized lists.
- Binary size (38 MB) and compile times are higher than iced's.

## Not done / still to verify (needs the GPU)

- `--bench startup`, `--bench scroll`, `--bench tail` (frame-time histograms via
  `KAF_FRAME_LOG`), idle CPU (`pidstat`), resize frame times.
- HiDPI (output scale 2), real-Kafka screenshot, binary payload view, recordings.
- Orca smoke test, IME with fcitx5/ibus, CSD on a GNOME-like compositor, X11.
- Consumer groups, schemas, seek by offset/time, produce: out of scope.

## Verdict (gpui)

See the summary in the hand-off message; short version: highest fidelity ceiling and the
only candidate here with accessibility/IME plumbing upstream, at the cost of a moving
dependency, thinner widgets and (so far) unmeasured frame times. Pending the numbers above.
