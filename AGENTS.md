# Working on kaf

kaf 1.0 is a from-scratch Rust rewrite of kaf. Read these before changing anything:

- `docs/README.md` and the RFCs in `docs/rfc/`: the specification. Code follows the
  RFCs; if you must deviate, amend the RFC in the same change and say why.
- `docs/kaf-0.2-audit.md`: bugs of kaf 0.2 that must not come back. Reference audit
  IDs (e.g. "audit T1") in code comments and tests where a behavior fixes one.

## Principles

- Keep the kaf vibe (RFC 0001): zero-config start, kaf 0.2 commands and flags keep
  working, kubectl-like verbs, great pipes, fast, safe, helpful errors.
- Challenge kaf 0.2 behavior against the Kafka protocol; don't port bugs.
- Output follows RFC 0009: rich on a terminal, exact and line-oriented in pipes,
  `-o json|jsonl|yaml|tsv|name|wide` everywhere. Use `crates/kaf-cli/src/output.rs`
  (`Table`, `Cell`, `Out::list`, `Out::object`); don't hand-roll printing.
- stdout is data, stderr is diagnostics.

## Architecture

- `kaf-client`: the only crate that uses krafka. No krafka type in its public API.
  Operations are `impl Client` blocks in per-area modules (`cluster.rs`, `topics.rs`,
  `groups.rs`, `records.rs`, ...). Return kaf types (`types.rs` or the module) that
  derive `Serialize`. Map errors with `Error::from_krafka` (keeps Kafka error codes).
- `kaf-core`: config, profiles, partitioners, and operations shared by all front ends.
  No printing, prompting or `process::exit` below the front-end crates.
- `kaf-cli` (binary `kaf`): clap commands in `src/cmd/<area>.rs`; `main.rs` only
  wires subcommands.
- New crates go in `crates/<name>` and use `[lints] workspace = true`. Shared
  dependency versions go in the root `[workspace.dependencies]`.

## Quality bar

- `cargo fmt --all`, `cargo clippy --workspace --all-targets -- -D warnings` and
  `cargo test --workspace` pass before every commit.
- Unit tests for logic; integration tests against real brokers for Kafka behavior.
  Integration tests that need a broker read `KAF_TEST_BROKERS` (e.g.
  `localhost:9092`) and are skipped (return early with a note) when it's unset.
- Destructive commands confirm on a TTY (`-y/--yes` skips; kaf 0.2's `--noconfirm`
  stays as an alias) and never run unconfirmed when stdin is not a TTY unless `-y`.
- Never print secrets. Errors say what failed and what to try.

## Local environment

- `docker compose up -d kafka`: Apache Kafka 4.1 on `localhost:9092` (no auth).
- `docker compose --profile redpanda up -d`: Redpanda on `localhost:19092`,
  Schema Registry on `localhost:18081`.
- `docker compose --profile sasl up -d`: Kafka with SASL_PLAINTEXT on `localhost:9094`
  (PLAIN, SCRAM-SHA-256/512, user `kaf` / `kaf-secret`); SASL integration tests
  read `KAF_TEST_SASL_BROKERS=localhost:9094`.
- Use unique topic/group names (e.g. prefixed with your work area) so parallel work
  on the same broker doesn't collide.
- Integration tests must not leak: use `kaf-testkit` (dev-dependency). `kaf_testkit::unique("prefix")`
  names carry their creation time, and a `kaf_testkit::Cleanup` guard (`.topic()`, `.group()`,
  `.subject()`) deletes what the test registered when it ends, also when it panics. Leftovers of
  killed runs: `cargo run -p kaf-testkit --bin kaf-test-sweep` lists, `-- --delete` removes known test
  prefixes older than an hour (never `scale-*`/`cache-*`).
