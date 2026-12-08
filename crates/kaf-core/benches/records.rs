//! Hot paths of `kaf consume`: JSON detection, the decode hook and the record
//! encodings. Run with `cargo bench -p kaf-core` (docs/performance.md).

use std::hint::black_box;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use kaf_core::record::decode::DecoderChain;
use kaf_core::record::format::{DecodedRecord, to_json_each_row, to_json_v02, to_jsonl};
use kaf_core::record::json::parse_compact;
use kaf_core::record::{Bytes, Header, Record, TimestampType};

fn small_json() -> Vec<u8> {
    br#"{"id":123456,"user":"user-123","ts":1700000123,"msg":"gdmscayrzvpqnqzhwsdhsbkjwkmqcjsmzhuwoyoz"}"#.to_vec()
}

fn pretty_json() -> Vec<u8> {
    let mut s = String::from("{\n  \"items\": [\n");
    for i in 0..20 {
        s.push_str(&format!(
            "    {{ \"id\": {i}, \"name\": \"item {i}\", \"tags\": [\"a\", \"b\"] }},\n"
        ));
    }
    s.push_str("    null\n  ]\n}\n");
    s.into_bytes()
}

/// ~10 KB of base64 text, like the "large" throughput data set.
fn large_text() -> Vec<u8> {
    (0..10_000)
        .map(|i| b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdef"[i % 32])
        .collect()
}

fn record(value: Vec<u8>, headers: usize) -> Record {
    Record {
        topic: "orders".into(),
        partition: 3,
        offset: 123_456,
        timestamp: 1_700_000_000_123,
        timestamp_type: TimestampType::Create,
        headers: (0..headers)
            .map(|i| Header {
                key: format!("h{i}"),
                value: Some(Bytes::from(format!("value-{i}").into_bytes())),
            })
            .collect(),
        key: Some(Bytes::from(b"user-123".to_vec())),
        value: Some(Bytes::from(value)),
    }
}

fn parse(c: &mut Criterion) {
    let mut g = c.benchmark_group("parse_compact");
    for (name, data) in [
        ("small_json", small_json()),
        ("pretty_json", pretty_json()),
        ("text_10k", large_text()),
        ("plain_text", b"hello world, not json".to_vec()),
    ] {
        g.throughput(Throughput::Bytes(data.len() as u64));
        g.bench_function(name, |b| b.iter(|| parse_compact(black_box(&data))));
    }
    g.finish();
}

fn decode(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let chain = DecoderChain::default();
    let mut g = c.benchmark_group("decode_record");
    for (name, value) in [("small_json", small_json()), ("text_10k", large_text())] {
        let rec = record(value, 0);
        g.bench_function(name, |b| {
            b.iter_batched(
                || rec.clone(),
                |r| rt.block_on(DecodedRecord::decode(black_box(r), &chain)),
                BatchSize::SmallInput,
            )
        });
    }
    g.finish();
}

fn encode(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let chain = DecoderChain::default();
    let mut g = c.benchmark_group("encode");
    for (name, value, headers) in [
        ("small_json", small_json(), 0),
        ("small_json_4_headers", small_json(), 4),
        ("text_10k", large_text(), 0),
    ] {
        let d = rt.block_on(DecodedRecord::decode(record(value, headers), &chain));
        g.bench_function(format!("jsonl/{name}"), |b| {
            b.iter(|| to_jsonl(black_box(&d), false))
        });
        g.bench_function(format!("json_each_row/{name}"), |b| {
            b.iter(|| to_json_each_row(black_box(&d)))
        });
        g.bench_function(format!("json_v02/{name}"), |b| {
            b.iter(|| to_json_v02(black_box(&d)))
        });
    }
    g.finish();
}

criterion_group!(benches, parse, decode, encode);
criterion_main!(benches);
