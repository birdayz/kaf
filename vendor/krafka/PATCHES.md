# krafka 0.33.1 with kaf patches

Unmodified copy of krafka 0.33.1 (https://github.com/hupe1980/krafka, MIT OR Apache-2.0)
minus examples, tests, benches and the manifest entries for them and the README.
Two code patches (existing behavior is unchanged):

1. `AdminClient::list_topics_recent(options, max_age)`: like `list_topics`, but reuses a fetch
   of every topic made less than `max_age` ago. `Kafka::connect` always makes such a fetch and
   the next one has to wait out the metadata writer's 100 ms backoff, which made `kaf topics`
   take 120 ms instead of 6 ms. New: `ClusterMetadata::fully_refreshed_within` and the
   `last_full_refresh` stamp of the metadata cache.
2. `#![allow(deprecated)]` in lib.rs (the ring provider is deprecated upstream but deliberate).

Drop this directory and the `[patch.crates-io]` entry in the root Cargo.toml once krafka has an
equivalent (e.g. `list_topics` skipping the backoff right after `connect`).
