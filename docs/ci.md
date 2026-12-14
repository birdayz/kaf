# Continuous integration

Workflows live in `.github/workflows/`. Third-party actions are pinned to commit SHAs, with the
version in a comment next to each pin. Workflows start with `permissions: contents: read` and jobs
request additional permissions only where needed. Superseded PR runs are cancelled. The `workflows`
job in `ci.yml` runs `actionlint` and `zizmor`.

| Workflow | When | What |
|---|---|---|
| `ci.yml` | push to `master`, pull requests | `lint` (fmt, Cargo.lock, MSRV consistency), `check` (clippy `-D warnings` and unit tests on Linux, macOS and Windows; the Linux jobs also build the GPUI desktop crate, see [Desktop app](#desktop-app-gpui)), `integration`, `k8s`, `musl`, `msrv`, `deny`, `docs`, `workflows` |
| `packaging.yml` | changes to `README.md`, `docs/user-guide.md`, `docs/releasing.md`, `packaging/`, `scripts/ci/`, `crates/xtask/`, `crates/kaf-app-gpui/`, `Cargo.toml`, `Cargo.lock`, `assets/brand/`, `Dockerfile`, `.dockerignore`, the packaging and release workflows (push to `master` and pull requests), manual | template rendering, local Homebrew tap update, Krew bot comparison and plugin install, AUR packages (srcinfo, namcap, build and install all three), installers (Linux bash and dash, Alpine, macOS, PowerShell), Docker image, AppImage packaging and launch (see [Desktop app](#desktop-app-gpui)) |
| `pages.yml` | pull requests, site changes on `master`, manual | build the documentation, test in Chrome and check links; only `master` deploys to [GitHub Pages](https://nerden.de/kaf/) |
| `compat.yml` | weekly, manual | the integration suites (or a CLI smoke test) against every broker of [broker-compat.md](broker-compat.md) |
| `audit.yml` | weekly, manual | new advisories (`cargo deny`) and external links in the docs |
| `release.yml` | version tags, manual dry runs | build and test release artifacts, including the Windows ZIP and macOS dmg; only tag pushes sign and draft a release |
| `publish.yml` | published releases | [package channels](releasing.md#channels) |

## Documentation site

The site renders the README, user guide, desktop instructions, broker matrix and
changelog. Edit those Markdown files rather than the generated HTML. Templates and styles live
in `site/`. Run these commands from the repository root with [uv](https://docs.astral.sh/uv/).
The browser check uses `google-chrome` or `chromium` on `PATH`, or Playwright’s own browser
(`uv run --locked --project site playwright install chromium`).

```sh
uv run --locked --project site site/build.py
uv run --locked --project site site/test.py
python3 -m http.server 8000 --bind 127.0.0.1 --directory target/site
```

Open <http://127.0.0.1:8000/kaf/>. The build job has read-only access. Only the deploy job in
the `github-pages` environment can publish the checked artifact. The repository's Pages source
is GitHub Actions; the project inherits the account's custom domain.

## Integration tests

The `integration` job starts the services of `compose.yaml` (the same as local development: `docker
compose --profile redpanda --profile sasl up -d --wait`): Apache Kafka 4.1 on 9092, Kafka with
SASL_PLAINTEXT on 9094 (PLAIN, SCRAM-SHA-256/512; user `kaf` / `kaf-secret`), Redpanda on 19092 with its
Schema Registry on 18081. All suites then run with

```sh
KAF_TEST_BROKERS=localhost:9092 KAF_TEST_SASL_BROKERS=localhost:9094 \
KAF_TEST_REDPANDA_BROKERS=localhost:19092 \
KAF_TEST_SCHEMA_REGISTRY=http://localhost:18081 KAF_TEST_REGISTRY_URL=http://localhost:18081 \
cargo test --workspace --locked
```

(without these variables the suites skip; `just test-all` does the same locally). The tests name their
resources with `kaf-testkit` and delete them when done. The job checks for skip diagnostics and requires
the cross-client round trip (via `uv`) and actual log compaction. Only Kubernetes skips are allowed here.
It also runs the marked examples in the [README](../README.md) and [user guide](user-guide.md) against the brokers
(`KAF=target/debug/kaf python3 scripts/check-readme.py` with the same environment), the compatibility
smoke test and a separate **required** desktop scale test before `kaf-test-sweep` checks for leaks. Creating
3,000 partitions at once can delay metadata updates for other topics past their timeouts. The ordinary
suite uses 32 partitions for the same assertions; the scale variant runs alone on the disposable broker.
To reproduce on a dedicated broker: `KAF_TEST_BROKERS=localhost:9092 cargo test --locked -p kaf-app-gpui -- --ignored --exact it::huge_group_with_thousands_of_partitions`.

### Schema Registry contracts

Two contracts use recordings from stock Confluent Schema Registry 8.4.1:

- [Codecs](../crates/kaf-codec/tests/confluent_contract.rs): [33 exchanges](../crates/kaf-codec/tests/fixtures/confluent-8.4.1.json)
  for Avro, Protobuf and JSON Schema with references in a non-default context. The tests
  compare canonical schemas, IDs, GUIDs, versions and framed records.
- [Subject lifecycle](../crates/kaf-codec/tests/confluent_lifecycle.rs): [80 exchanges](../crates/kaf-codec/tests/fixtures/confluent-lifecycle-8.4.1.json)
  for discovery, normalization, compatibility, modes, reference queries, metadata, soft
  and permanent deletion, including errors 40401–40409, 40901 and 42201–42206. Repeating
  a compatibility or mode reset returns 40401 even when the subject exists. A read of the
  unset override returns 40408 or 40409 instead. The stock image accepts a CEL rule set but
  omits it on reads. This is not a test of rule execution.

Offline, a loopback server checks each request in order, including query strings, media
types and JSON bodies. Separate fault tests cover authorization, transient errors, retries,
conflicting metadata and protected fields.

CI sends the same requests to the pinned Confluent container in fresh contexts. It checks
status, media type and full response bodies, accounting for context names, timestamps,
context-dependent GUIDs and schema type list order. Global listings exclude unrelated test
namespaces. The lifecycle test changes settings only on its own subjects. Run provider
tests only against a disposable registry with default settings. When upgrading the image,
compare the recordings with real responses before updating expectations.

```sh
cargo test --locked -p kaf-codec --test confluent_contract --test confluent_lifecycle
KAF_TEST_SCHEMA_REGISTRY=http://localhost:28081 \
  cargo test --locked -p kaf-codec --test confluent_contract --test confluent_lifecycle \
    --test writer_identity --test redpanda --test registry_scope -- --include-ignored --nocapture
```

The cross-client test checks `GET /schemas/types`, then uses Confluent's Python serializers and
kaf to exchange Avro, Protobuf and JSON Schema keys and values in both directions. It compares
the actual bytes and headers after JSONL replay for numeric prefixes, GUID prefixes and GUID
headers. The CLI suite also migrates referenced schemas between contexts, checks a changed
dependency version and replays GUID headers from several contexts on one topic. To run both
suites against a disposable Confluent registry with GUID support:

```sh
KAF_TEST_BROKERS=localhost:9092 KAF_TEST_SCHEMA_REGISTRY=http://localhost:28081 \
  cargo test --locked -p kaf --test schema --test schema_references --test cross_client -- --include-ignored --nocapture
```

The same job runs the TUI and GPUI producer and copy paths against the disposable
Kafka and Confluent pair. Both exercise key and value writers in a named context,
all three formats and all three ID placements. The worker tests send writes to a
read-only session, register schemas on a writable one and verify that partitioning
uses the encoded key. Separate tests cover interactive registry actions, active
and deleted version migration, and masking in a session that registers an
encryption rule even though stock Confluent drops it. The MCP test reads a framed key
and value under a named profile with default-context fallback, then reuses both
returned subjects in `get_schema`.

```sh
export KAF_TEST_BROKERS=localhost:9092 KAF_TEST_SCHEMA_REGISTRY=http://localhost:28081
export KAF_TEST_REGISTRY_URL="$KAF_TEST_SCHEMA_REGISTRY"
cargo test --locked -p kaf-core --lib --test schema_admin -- --ignored confluent_
cargo test --locked -p kaf-tui --test live -- --include-ignored tui_confluent_codec_matrix registry_worker::
cargo test --locked -p kaf-app-gpui -- --include-ignored it::gpui_confluent_codec_matrix it::worker::
cargo test --locked -p kaf-mcp --test mcp -- --exact record_schema_subjects_round_trip_under_a_named_context_live
```

## Kubernetes tests

The `k8s` job runs the suites that skip without a cluster (`kaf-k8s` `live`, `kaf-core` `k8s_tunnel`, `kaf-core` `k8s_provider`, `kaf` `k8s_clusters`, `kaf-tui` `k8s_manage` and `kaf-app-gpui` `it::k8s`:
`k8s_provider`: discovery, the k8s provider's status, discover, entry and refresh, port-forward, `k8s://` via, mutual TLS from `k8s-secret:` references, the Schema Registry through the
tunnel). It installs k3d v5.9.0 (release binary, SHA-256 checked) and creates the cluster with
`crates/kaf-k8s/tests/k3d/setup.sh` (node image `rancher/k3s:v1.32.5-k3s1` via `KAF_TEST_K3S_IMAGE`; a 3-broker
KRaft `apache/kafka:4.1.1`, Strimzi-shaped resources, a Schema Registry stand-in), then runs
`scripts/ci/k8s.sh`. That script sets the `KAF_TEST_K8S_*` variables and, unlike plain `cargo test`, fails when
a test skipped itself or the exact expected counts changed, so these tests cannot pass green unrun. Locally:
`crates/kaf-k8s/tests/k3d/setup.sh && scripts/ci/k8s.sh`; `setup.sh delete` removes the cluster.

## Redpanda Cloud live test

The Redpanda Cloud live tests use your rpk login (`rpk cloud login`) and are read-only: they
create nothing in Redpanda Cloud or on a cluster. They skip unless `KAF_TEST_REDPANDA_CLOUD_RPK=1`,
and no CI lane sets it. rpk.yaml is only read. `KAF_TEST_REDPANDA_CLOUD_ORG` (ID or name) picks the
org [default: rpk's current login]; `KAF_TEST_REDPANDA_CLOUD_SERVERLESS_CLUSTER` (name, path or ID)
picks the cluster [default: the first ready serverless one]. `KAF_REDPANDA_API_URL` and
`KAF_REDPANDA_AUDIENCE` point them at another Cloud environment; `KAF_RPK` at another rpk.

- `cargo test -p kaf-redpanda-cloud --test live -- --nocapture`: login, org check and discovery.
- `cargo test -p kaf --test redpanda_cloud_live -- --nocapture`: through the kaf binary
  (`KAF_TEST_KAF_BIN` to use a prebuilt one): provider add, status, discover, import of a
  serverless cluster, Kafka Metadata and the registry's subjects. Private brokers that don't
  answer are reported and skipped.

The mock tests pin kaf's reading of the REST gateway's paths and JSON shapes, and that kaf sends
nothing but the allowed `GET`s; only these live tests check them against Redpanda Cloud.

## Broker compatibility

`scripts/ci/broker.sh names|start|env|mode|stop NAME` starts one row of the compatibility table in
Docker (Confluent Platform images for Kafka 2.1-3.6, `apache/kafka` for 3.7 and 4.1, Redpanda 23.1, 23.3
and latest). `compat.yml` runs, per row, `scripts/ci/smoke.sh` (a walk through the CLI) and for Kafka 2.4+
and Redpanda the suites of `kaf-client kaf-core kaf kaf-mcp kaf-doctor kaf-tui`.
The script sets `KAF_TEST_BROKER_ROW` so Redpanda 23.1 and 23.3 tests can check
known protocol and registry rejections, not just skip those operations. On brokers
without topic IDs the tests require pass-through reads with no records cached on disk.
To reproduce a row:

```sh
cargo build -p kaf
scripts/ci/broker.sh start kafka-3.4
eval "$(scripts/ci/broker.sh env kafka-3.4 | sed 's/^/export /')"
KAF=target/debug/kaf scripts/ci/smoke.sh
cargo test -p kaf-client -p kaf-core -p kaf -p kaf-mcp -p kaf-doctor -p kaf-tui
scripts/ci/broker.sh stop kafka-3.4
```

## Rust toolchain, MSRV and dependencies

- CI uses the current stable toolchain; `msrv` builds the whole workspace (all targets) with the
  `workspace.package.rust-version`, and `lint` fails if a workspace crate does not inherit it
  (`rust-version.workspace = true`), so the field is never "unused".
- `deny.toml`: permissive licenses only (MPL-2.0 allowed for unmodified dependencies), RustSec advisories
  and yanked crates are errors, duplicate versions are warnings, only crates.io as a source.
  `cargo deny check` locally. A new license or an ignored advisory is a reviewed change to `deny.toml`.
- Caches (`Swatinem/rust-cache`) are written only by runs on the default branch and never in release
  builds.

## Desktop app (GPUI)

`kaf-app-gpui` is part of the workspace, so clippy, tests and the MSRV build compile it. On Linux the jobs
`check`, `integration`, `msrv` and `k8s` first run `scripts/ci/gpui-deps.sh` (X11/Wayland/Vulkan/font/audio/dbus
development packages; keep it in sync with `packaging/desktop/linux/build-in-container.sh`). The view tests use
GPUI's headless `TestAppContext`, so no display or GPU is needed. `CARGO_PROFILE_DEV_DEBUG=line-tables-only`
keeps the debug build small enough for the hosted runners. macOS needs no extra packages (shaders are compiled
at run time, feature `runtime_shaders`).

Linux `check` also runs [a process smoke test](../scripts/ci/gpui-smoke.sh) with Xvfb and Mesa
software rendering. It launches the built CLI and GPUI companion together, checks a successful
startup, and requires a diagnostic and exit code 1 for an unknown topic and a missing registry.
Each launch has a 45-second deadline.

`packaging.yml` job `desktop-linux` builds the AppImage in `ubuntu:22.04` and runs `check-appimage.sh` on it;
it requires the `kaf-app-gpui` build and also runs when `Cargo.toml`, `Cargo.lock` or
`crates/kaf-app-gpui` change. It uses no cargo cache. The static check verifies the packaged binary,
`kaf-desktop` window class and kaf icons without opening a window.

Packaging and Release then run [the packaged app](../scripts/ci/test-appimage.sh) in `ubuntu:26.04`.
The smoke test launches the extracted `AppRun` under Xvfb with Mesa’s software Vulkan driver
(lavapipe). It checks first paint and the same two error exits with the AppImage’s library search path.

## Windows

Windows runs Clippy and unit tests on library and binary targets because some integration tests use
Unix-only APIs. Packaging tests the installer against a local fixture on Windows and Linux.
On Windows it also runs the [ZIP instructions](user-guide.md#windows-zip-installation) under Restricted execution policy with
Windows PowerShell 5.1 and PowerShell 7. The Release workflow tests the actual CLI archive
and user PATH changes in both shells on a disposable GitHub-hosted Windows runner.

## Things CI cannot check

A [Release dry run](releasing.md#cutting-a-release) mounts the dmg on macOS and checks the app
inside it. Launch the app and check its appearance manually. Signing, provenance and drafting
require a tag push; the package channels run only after publication.
