# krafka: ListOffsets by timestamp past the end retries until the deadline

Draft issue for krafka (0.33.1). Seen from kaf; workaround in
`kaf-client/src/topics.rs` `offsets_for_timestamp`.

## Problem

`AdminClient::list_offsets` with `OffsetSpec::Timestamp(ts)` where no record has a
timestamp ≥ `ts` (a time after the last record, or any time on an empty partition) takes
the whole call timeout and then fails. The broker answers immediately with
`error_code = 0`, `offset = -1` ("no such offset"; Java returns `null` for that
partition). krafka maps `offset < 0` to `ErrorCode::OffsetNotAvailable`
(`admin/offsets.rs`, `list_offsets`), and `OffsetNotAvailable` (78) is retriable
(`error.rs`: it is meant for the "leader not caught up, offset not available yet" error
that a real error code 78 signals), so `fan_out` retries until the deadline.

## Repro

```rust
let kafka = krafka::Kafka::builder("localhost:9092").connect().await?;
let admin = kafka.admin().default_api_timeout(Duration::from_secs(30));
// topic "t" exists with 3 records, or is empty
let t = Instant::now();
let r = admin
    .list_offsets(
        [(TopicPartition::new("t", 0), OffsetSpec::Timestamp(i64::MAX))],
        ListOffsetsOptions::default(),
    )
    .await?;
println!("{:?} after {:?}", r, t.elapsed());
```

## Expected vs actual

- Expected: returns at once with a result that says "no offset at or after this time"
  (not a retriable error), e.g. `Err(Broker(NoSuchOffset))`-like non-retriable error, or
  `Ok` with an `Option<ListedOffset>`/`offset: -1`, so callers can resolve it to the end
  offset (Java's `offsetsForTimes` semantics, what `auto.offset.reset` needs).
- Actual: ~30 s (the call deadline) and then `Err(Broker { code: OffsetNotAvailable })`.
  Measured on Kafka 2.8 as 30.9 s for one lookup. The same happens on every broker; kaf
  avoids it on Kafka 3.0+ by asking for `OffsetSpec::MaxTimestamp` first, which older
  brokers cannot answer.

## Proposed fix

Tell the two cases apart where the response is decoded: an actual error code 78 stays
retriable; `error_code == 0 && offset < 0` for a `Timestamp` spec becomes a non-retriable
outcome. The consumer's offset reset (`consumer/offsets/reset.rs` already special-cases
`OffsetNotAvailable` with offset -1) can then use the same outcome instead of the
retry loop.
