//! Consumer/provider contract. Replay a real Confluent 8.4.1 conversation
//! offline; verify the same exchanges against the pinned provider in CI.
//! Deliberately separate from mock_registry's synthetic faults and variants.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use kaf_codec::registry::{
    NewSchema, Reference, RegistryClient, RegistryConfig, RegistryError, SchemaType,
};
use kaf_codec::{
    Decoder, DecoderOptions, Encoder, EncoderOptions, IdPlacement, SchemaSelector, SchemaSource,
    Subject, Version,
};
use kaf_testkit::{Cleanup, registry::serve_with, unique};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

const RECORDING: &str = include_str!("fixtures/confluent-8.4.1.json");
const CONTEXT: &str = ".schema-cli-ctx-1797097219101218619";
const MEDIA: &str = "application/vnd.schemaregistry.v1+json";
const ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json; q=0.9, application/json; q=0.5";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    method: String,
    path: String,
    request: Option<Value>,
    status: u16,
    response: Value,
}

impl Exchange {
    fn matches(&self, method: &str, target: &str, head: &str, body: &str) -> bool {
        let header = |name: &str| {
            head.lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim())
        };
        self.method == method
            && self.path == target
            && header("accept") == Some(ACCEPT)
            && match &self.request {
                Some(expected) => {
                    header("content-type") == Some(MEDIA)
                        && serde_json::from_str::<Value>(body).as_ref().ok() == Some(expected)
                }
                None => body.is_empty(),
            }
    }
}

#[test]
fn replay_requires_the_recorded_request_not_just_the_path() {
    let tape: Vec<Exchange> = serde_json::from_str(RECORDING).unwrap();
    let post = tape.iter().find(|step| step.method == "POST").unwrap();
    let head = format!("Accept: {ACCEPT}\r\nContent-Type: {MEDIA}\r\n");
    let body = post.request.as_ref().unwrap().to_string();
    assert!(post.matches("POST", &post.path, &head, &body));
    assert!(!post.matches("GET", &post.path, &head, &body));
    assert!(!post.matches(
        "POST",
        &format!("{}?normalize=true", post.path),
        &head,
        &body
    ));
    assert!(!post.matches("POST", &post.path, &head, "{}"));
    assert!(!post.matches("POST", &post.path, &format!("Accept: {ACCEPT}"), &body));
    assert!(!post.matches("POST", &post.path, &format!("Content-Type: {MEDIA}"), &body));
    let get = &tape[0];
    assert!(!get.matches("GET", &get.path, &head, &body));
}

fn assert_missing<T: std::fmt::Debug>(result: Result<T, RegistryError>, expected: i64) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, RegistryError::Api {status:404,code:Some(code),..} if code == expected),
        "{error}"
    );
}

#[tokio::test]
async fn confluent_client_contract() {
    let tape: Vec<Exchange> = serde_json::from_str(RECORDING).unwrap();
    let total = tape.len();
    let cursor = Arc::new(AtomicUsize::new(0));
    let pos = cursor.clone();
    let mismatch = Arc::new(AtomicBool::new(false));
    let failed = mismatch.clone();
    // Strict order matters: a missing subject becomes readable only after
    // registration. Never return a success for a wrong body, query or retry.
    let server = serve_with(move |method, target, head, body| {
        let i = pos.fetch_add(1, Ordering::SeqCst);
        if let Some(step) = tape.get(i)
            && step.matches(method, target, head, body)
        {
            return (step.status, step.response.to_string(), vec![]);
        }
        failed.store(true, Ordering::SeqCst);
        eprintln!("unexpected registry exchange {i}: {method} {target}");
        (
            400,
            r#"{"error_code":400,"message":"unexpected contract request"}"#.into(),
            vec![],
        )
    })
    .await;
    let mut config = RegistryConfig::new(&server.url);
    config.context = CONTEXT.into();
    let client = Arc::new(RegistryClient::new(config).unwrap());
    let mut types = client.schema_types().await.unwrap();
    types.sort();
    assert_eq!(types, ["AVRO", "JSON", "PROTOBUF"]);
    assert_missing(client.schema_by_guid(Uuid::nil()).await, 40403);
    assert_missing(client.schema_by_id(CONTEXT, 7).await, 40403);
    let decoder = Decoder::new(
        Some(client.clone()),
        DecoderOptions {
            validate: true,
            ..Default::default()
        },
    )
    .unwrap();
    for (ext, ty, import, dependency, writer, payload) in [
        (
            "avsc",
            SchemaType::Avro,
            "shop.Address",
            r#"{"type":"record","name":"Address","namespace":"shop","fields":[{"name":"city","type":"string"}]}"#,
            r#"{"type":"record","name":"Payment","namespace":"shop","fields":[{"name":"to","type":"shop.Address"}]}"#,
            &b"\x0cBerlin"[..],
        ),
        (
            "proto",
            SchemaType::Protobuf,
            "address.proto",
            r#"syntax = "proto3"; package shop; message Address { string city = 1; }"#,
            r#"syntax = "proto3"; package shop; import "address.proto"; message Payment { Address to = 1; }"#,
            &b"\x0a\x08\x0a\x06Berlin"[..],
        ),
        (
            "json",
            SchemaType::Json,
            "address.json",
            r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#,
            r#"{"type":"object","properties":{"to":{"$ref":"address.json"}},"required":["to"]}"#,
            &br#"{"to":{"city":"Berlin"}}"#[..],
        ),
    ] {
        let dep = Subject::in_context(format!("dep-{ext}"), CONTEXT);
        let main = Subject::in_context(format!("main-{ext}"), CONTEXT);
        assert_missing(client.version(&main, Version::Latest, false).await, 40401);
        client
            .register(&dep, &NewSchema::new(ty, dependency), false)
            .await
            .unwrap();
        let mut schema = NewSchema::new(ty, writer);
        schema.references.push(Reference {
            name: import.into(),
            subject: dep.qualified(),
            version: 1,
        });
        let reg = client.register(&main, &schema, false).await.unwrap();
        let again = client.register(&main, &schema, false).await.unwrap();
        let found = client.lookup(&main, &schema, false).await.unwrap();
        assert_eq!((again.id, found.id, found.version), (reg.id, reg.id, 1));
        assert_eq!(reg.version, Some(1));
        assert_eq!(reg.guid, again.guid);
        assert_eq!(reg.guid, found.guid);
        let guid = Uuid::parse_str(reg.guid.as_deref().unwrap()).unwrap();
        let selector = SchemaSelector::parse(&main.qualified(), None).unwrap();
        let value = json!({"to":{"city":"Berlin"}});
        let enc = Encoder::new(
            client.clone(),
            EncoderOptions {
                placement: IdPlacement::Header,
                validate: true,
                ..Default::default()
            },
        );
        let resolved = enc
            .resolve("payments", &selector, false, None)
            .await
            .unwrap();
        let out = enc.encode(&resolved, &value).unwrap();
        let mut header = [&[1][..], guid.as_bytes()].concat();
        let mut prefix = [&[0][..], &reg.id.to_be_bytes()].concat();
        if ty == SchemaType::Protobuf {
            header.push(0);
            prefix.push(0);
        }
        assert_eq!(out.header, Some(("__value_schema_id", header.clone())));
        assert_eq!(out.bytes, payload);
        prefix.extend_from_slice(payload);
        let headers = [("__value_schema_id", Some(header))];
        for (hs, data, source) in [
            (&[][..], prefix.as_slice(), SchemaSource::PrefixV0),
            (&headers[..], payload, SchemaSource::Header),
        ] {
            let decoded = decoder
                .decode("payments", hs, data, false)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(decoded.value, value);
            let meta = decoded.schema.unwrap();
            assert_eq!(meta.source, source);
            assert_eq!(meta.format, ty);
            assert_eq!(meta.guid, reg.guid);
            assert_eq!(meta.context.as_deref(), Some(CONTEXT));
            if source == SchemaSource::Header {
                // The global GUID endpoint does not supply a context-local ID.
                assert_eq!((meta.id, meta.subject, meta.version), (None, None, None));
            } else {
                assert_eq!(
                    (meta.id, meta.subject, meta.version),
                    (Some(reg.id), Some(main.qualified()), Some(1))
                );
            }
        }
    }
    assert!(!mismatch.load(Ordering::SeqCst));
    assert_eq!(cursor.load(Ordering::SeqCst), total);
}

#[tokio::test]
#[ignore = "requires a disposable Confluent Schema Registry 8.4.1; run by the integration job"]
async fn confluent_provider_contract() {
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping provider contract");
        return;
    };
    let guard = Cleanup::registry_only(&url);
    let context = format!(".{}", unique("schema-it-contract"));
    for ext in ["avsc", "proto", "json"] {
        guard.subject(format!(":{context}:main-{ext}"));
        guard.subject(format!(":{context}:dep-{ext}"));
    }
    let tape: Vec<Exchange> = serde_json::from_str(&RECORDING.replace(CONTEXT, &context)).unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut guids = HashMap::<String, String>::new();
    let mut times = HashMap::<String, u64>::new();
    for step in tape {
        let mut path = step.path;
        if let Some(captured) = path.strip_prefix("/schemas/guids/")
            && let Some(live) = guids.get(captured)
        {
            path = format!("/schemas/guids/{live}");
        }
        let endpoint = format!("{}{path}", url.trim_end_matches('/'));
        let req = match (step.method.as_str(), step.request) {
            ("GET", None) => http.get(endpoint),
            ("POST", Some(body)) => {
                assert!(path.starts_with(&format!("/subjects/:{context}:")));
                http.post(endpoint)
                    .header("content-type", MEDIA)
                    .json(&body)
            }
            _ => panic!("invalid contract exchange for {path}"),
        };
        let response = req.header("accept", ACCEPT).send().await.unwrap();
        assert_eq!(response.status().as_u16(), step.status, "{path}");
        assert_eq!(response.headers()["content-type"], MEDIA, "{path}");
        let actual: Value = response.json().await.unwrap();
        let mut expected = step.response;
        // A fresh context changes GUIDs of schemas that reference its subjects.
        // Bind once at registration and require the same GUID on every read.
        if let Some(captured) = expected["guid"].as_str().map(str::to_owned) {
            if step.method == "POST" && path.ends_with("/versions") {
                let live = Uuid::parse_str(actual["guid"].as_str().unwrap()).unwrap();
                assert!(!live.is_nil());
                if expected.get("references").is_none() {
                    assert_eq!(live.to_string(), captured, "{path}");
                }
                guids
                    .entry(captured.clone())
                    .or_insert_with(|| live.to_string());
            }
            let guid = guids[&captured].clone();
            if expected.get("ts").is_some() {
                let timestamp = actual["ts"].as_u64().unwrap();
                assert!(timestamp > 0);
                expected["ts"] = json!(*times.entry(guid.clone()).or_insert(timestamp));
            }
            expected["guid"] = json!(guid);
        }
        if path == "/schemas/types" {
            // The provider returns a set, not an ordered preference list.
            let mut types: Vec<String> = serde_json::from_value(actual).unwrap();
            let mut recorded: Vec<String> = serde_json::from_value(expected).unwrap();
            types.sort();
            recorded.sort();
            assert_eq!(types, recorded);
        } else {
            assert_eq!(actual, expected, "{path}");
        }
    }
    assert_eq!(guids.len(), 6);
    assert_eq!(guids.values().collect::<HashSet<_>>().len(), 6);
}
