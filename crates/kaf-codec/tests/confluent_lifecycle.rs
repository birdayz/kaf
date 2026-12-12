//! RFC 0005: a stock Confluent 8.4.1 subject lifecycle, including rejected
//! writes. Only global listings are projected to the test's own namespace
//! (and the default context in /contexts); scoped responses are complete.
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;
use kaf_codec::registry::{
    NewSchema, Reference, RegistryClient, RegistryConfig, RegistryError, SchemaType,
    SubjectVersionRef,
};
use kaf_codec::{
    Subject,
    Version::{Latest, Number},
};
use kaf_testkit::{Cleanup, now_nanos, unique};
use serde_json::{Value, json};
use uuid::Uuid;

#[path = "common/confluent.rs"]
mod confluent;
use confluent::{ACCEPT, Exchange, MEDIA, replay};

const RECORDING: &str = include_str!("fixtures/confluent-lifecycle-8.4.1.json");
const CONTEXT: &str = ".schema-it-lifecycle-1797104255105209052";
const ADDRESS: &str = "address-value";
const INVOICE: &str = "invoice-value";

#[track_caller]
fn api_error<T: std::fmt::Debug>(result: Result<T, RegistryError>, code: i64) -> String {
    let error = result.unwrap_err();
    assert_eq!(error.status().map(i64::from), Some(code / 100), "{error}");
    assert_eq!(error.error_code(), Some(code), "{error}");
    assert_eq!(error.is_not_found(), code / 100 == 404);
    let RegistryError::Api { message, .. } = error else {
        panic!("expected a registry error, got {error}");
    };
    assert!(!message.is_empty());
    message
}

async fn exercise_overrides(
    client: &RegistryClient,
    address: &Subject,
    next: &NewSchema,
    bad: &NewSchema,
) {
    let subject = Some(address);
    api_error(client.compatibility_level(subject, false).await, 40408);
    assert_eq!(
        client.compatibility_level(subject, true).await.unwrap(),
        "BACKWARD"
    );
    api_error(
        client.set_compatibility_level(subject, "INVALID").await,
        42203,
    );
    let level = "FULL_TRANSITIVE";
    assert_eq!(
        client
            .set_compatibility_level(subject, level)
            .await
            .unwrap(),
        level
    );
    for inherit in [false, true] {
        assert_eq!(
            client.compatibility_level(subject, inherit).await.unwrap(),
            level
        );
    }

    let ok = client
        .check_compatibility(address, Latest, next, true)
        .await
        .unwrap();
    assert!(ok.is_compatible && ok.messages.is_empty());
    let conflict = client
        .check_compatibility(address, Number(1), bad, false)
        .await
        .unwrap();
    assert!(!conflict.is_compatible);
    assert_eq!(conflict.messages.len(), 5);
    assert!(conflict.messages[0].contains("TYPE_MISMATCH"));
    assert!(conflict.messages[1].contains("TYPE_MISMATCH"));
    assert_eq!(conflict.messages[2], "{oldSchemaVersion: 1}");
    assert!(conflict.messages[4].contains(level));
    let reason = api_error(client.register(address, bad, false).await, 40901);
    assert!(reason.contains(&conflict.messages.join(", ")));

    api_error(client.mode(subject, false).await, 40409);
    assert_eq!(client.mode(subject, true).await.unwrap(), "READWRITE");
    api_error(client.set_mode(subject, "INVALID", false).await, 42204);
    assert_eq!(
        client.set_mode(subject, "READONLY", false).await.unwrap(),
        "READONLY"
    );
    for inherit in [false, true] {
        assert_eq!(client.mode(subject, inherit).await.unwrap(), "READONLY");
    }
    api_error(client.register(address, next, false).await, 42205);
    assert_eq!(
        client.set_mode(subject, "READWRITE", true).await.unwrap(),
        "READWRITE"
    );
    assert_eq!(client.mode(subject, false).await.unwrap(), "READWRITE");
    client.delete_mode(address).await.unwrap();
    api_error(client.mode(subject, false).await, 40409);
    assert_eq!(client.mode(subject, true).await.unwrap(), "READWRITE");
    client.delete_compatibility_level(address).await.unwrap();
    api_error(client.compatibility_level(subject, false).await, 40408);
    assert_eq!(
        client.compatibility_level(subject, true).await.unwrap(),
        "BACKWARD"
    );
}

async fn exercise_deletion(client: &RegistryClient, invoice: &Subject, address: &Subject) {
    let first = Number(1);
    // Both kinds of delete must respect the reference to the old version.
    api_error(client.delete_version(address, first, false).await, 42206);
    api_error(client.delete_subject(address, false).await, 42206);
    api_error(client.delete_subject(invoice, true).await, 40405);
    let live = client.version(invoice, first, false).await.unwrap();
    assert!(!live.deleted);
    assert_eq!(client.delete_subject(invoice, false).await.unwrap(), [1]);
    api_error(client.delete_subject(invoice, false).await, 40404);
    api_error(client.version(invoice, first, false).await, 40401);
    let deleted = client.version(invoice, first, true).await.unwrap();
    assert!(deleted.deleted);
    assert_eq!(deleted.guid, live.guid);
    assert_eq!(deleted.references, live.references);
    assert_eq!(
        client.subjects(Some(CONTEXT), false).await.unwrap(),
        [address.qualified()]
    );
    for scope in [Some(CONTEXT), None] {
        assert_eq!(
            client.subjects(scope, true).await.unwrap(),
            [address.qualified(), invoice.qualified()]
        );
    }
    assert!(
        client
            .referenced_by(address, first)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(client.delete_subject(invoice, true).await.unwrap(), [1]);
    api_error(client.version(invoice, first, true).await, 40401);

    // Unlike deleting the entire subject, deleting a version leaves v2 live.
    // Warm the cache before deletion. The delete must evict the live entry,
    // and a subsequent deleted=true read must not repopulate it.
    assert_eq!(client.versions(address, false).await.unwrap(), [1, 2]);
    api_error(client.delete_version(address, first, true).await, 40407);
    let live = client.version(address, first, false).await.unwrap();
    assert!(!live.deleted);
    assert_eq!(
        client.delete_version(address, first, false).await.unwrap(),
        1
    );
    assert_eq!(client.versions(address, false).await.unwrap(), [2]);
    assert_eq!(client.versions(address, true).await.unwrap(), [1, 2]);
    api_error(client.version(address, first, false).await, 40402);
    let deleted = client.version(address, first, true).await.unwrap();
    assert!(deleted.deleted);
    assert_eq!(deleted.guid, live.guid);
    assert_eq!(deleted.metadata, live.metadata);
    api_error(client.version(address, first, false).await, 40402);
    api_error(client.delete_version(address, first, false).await, 40406);
    assert_eq!(
        client.delete_version(address, first, true).await.unwrap(),
        1
    );
    api_error(client.version(address, first, true).await, 40402);
    assert_eq!(client.versions(address, true).await.unwrap(), [2]);
    assert_eq!(client.delete_subject(address, false).await.unwrap(), [2]);
    assert_eq!(client.delete_subject(address, true).await.unwrap(), [2]);
    assert!(
        client
            .subjects(Some(CONTEXT), true)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn confluent_lifecycle_client_contract() {
    let server = replay(RECORDING).await;
    let mut config = RegistryConfig::new(&server.url);
    config.context = CONTEXT.into();
    let client = RegistryClient::new(config).unwrap();
    let address = Subject::in_context(ADDRESS, CONTEXT);
    let invoice = Subject::in_context(INVOICE, CONTEXT);
    assert_eq!(
        client.compatibility_level(None, false).await.unwrap(),
        "BACKWARD"
    );
    assert_eq!(client.mode(None, false).await.unwrap(), "READWRITE");
    assert!(
        client
            .subjects(Some(CONTEXT), true)
            .await
            .unwrap()
            .is_empty()
    );

    let mut original = NewSchema::new(
        SchemaType::Avro,
        r#"{ "name": "billing.Address", "type": "record", "fields": [{"type":"string","name":"city"}] }"#,
    );
    original.metadata = Some(json!({
        "tags": {"billing.Address.city": ["LOCATION"]}, "properties": {"owner":"billing"}
    }));
    original.rule_set = Some(json!({"domainRules":[{
        "name":"notEmpty", "kind":"CONDITION", "mode":"WRITE", "type":"CEL", "expr":"message.city.size() > 0"
    }]}));
    let next = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Address","namespace":"billing","fields":[{"name":"city","type":"string"},{"name":"country","type":"string","default":""}]}"#,
    );
    let bad = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Address","namespace":"billing","fields":[{"name":"city","type":"int"}]}"#,
    );
    let first = client.register(&address, &original, true).await.unwrap();
    assert_eq!((first.id, first.version), (1, Some(1)));
    assert!(first.guid.is_some());
    // Stock CP accepts this ruleSet but doesn't store it. A lookup including
    // the rule misses; dropping only the rule finds the normalized schema.
    api_error(client.lookup(&address, &original, true).await, 40403);
    original.rule_set = None;
    let found = client.lookup(&address, &original, true).await.unwrap();
    assert_eq!(found.subject, address.qualified());
    assert_eq!((found.id, found.version), (first.id, 1));
    assert_eq!(found.guid, first.guid);
    assert_eq!(found.metadata, original.metadata);
    assert!(found.rule_set.is_none());
    assert_eq!(
        found.schema,
        r#"{"type":"record","name":"Address","namespace":"billing","fields":[{"name":"city","type":"string"}]}"#
    );
    api_error(client.lookup(&address, &bad, true).await, 40403);
    let v1 = client.version(&address, Number(1), false).await.unwrap();
    assert_eq!(v1.guid, first.guid);
    assert_eq!(v1.metadata, original.metadata);
    assert!(v1.rule_set.is_none());
    api_error(client.version(&address, Number(7), false).await, 40402);
    let (context, schema) = client.schema_by_id_any_context(first.id).await.unwrap();
    assert_eq!(context, CONTEXT);
    assert_eq!(schema.metadata, original.metadata);
    assert_eq!(schema.schema, found.schema);
    assert_eq!(schema.guid, first.guid);
    let invalid = NewSchema::new(SchemaType::Avro, "not-an-avro-schema");
    api_error(client.register(&address, &invalid, false).await, 42201);
    api_error(client.version(&address, Number(0), false).await, 42202);
    assert_eq!(client.contexts().await.unwrap(), [".", CONTEXT]);
    assert_eq!(
        client.subjects(None, false).await.unwrap(),
        [address.qualified()]
    );
    exercise_overrides(&client, &address, &next, &bad).await;

    let second = client.register(&address, &next, false).await.unwrap();
    assert_eq!((second.id, second.version), (2, Some(2)));
    assert_ne!(second.guid, first.guid);
    let latest = client.version(&address, Latest, false).await.unwrap();
    assert_eq!(latest.guid, second.guid);
    assert_eq!(latest.schema, next.schema);
    // The provider carried metadata forward even though v2 specified none.
    assert_eq!(latest.metadata, original.metadata);

    let mut writer = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Invoice","namespace":"billing","fields":[{"name":"to","type":"billing.Address"}]}"#,
    );
    writer.references.push(Reference {
        name: "billing.Address".into(),
        subject: address.qualified(),
        version: 1,
    });
    let registered = client.register(&invoice, &writer, true).await.unwrap();
    assert_eq!((registered.id, registered.version), (3, Some(1)));
    let info = client.version(&invoice, Latest, false).await.unwrap();
    assert_eq!(info.references, writer.references);
    assert_eq!(info.guid, registered.guid);
    let references = client
        .resolve_references(&info.references, CONTEXT)
        .await
        .unwrap();
    assert_eq!(references.len(), 1);
    assert_eq!(references[0].info.guid, first.guid);
    assert_eq!(
        client.subjects(Some(CONTEXT), false).await.unwrap(),
        [address.qualified(), invoice.qualified()]
    );
    for (id, subject) in [(first.id, &address), (registered.id, &invoice)] {
        assert_eq!(
            client.subjects_for_id(CONTEXT, id).await.unwrap(),
            [SubjectVersionRef {
                subject: subject.qualified(),
                version: 1
            }]
        );
    }
    api_error(client.subjects_for_id(CONTEXT, 99).await, 40403);
    assert_eq!(
        client.referenced_by(&address, Number(1)).await.unwrap(),
        [registered.id]
    );
    assert!(
        client
            .referenced_by(&address, Latest)
            .await
            .unwrap()
            .is_empty()
    );
    exercise_deletion(&client, &invoice, &address).await;
    server.assert_complete();
}

// Check the entire target, not a prefix: no context-root config, global
// writes, extra path segments, encoded separators or untracked subjects.
fn allowed_write(method: &str, target: &str, address: &str, invoice: &str) -> bool {
    let segments: Vec<_> = target.split('/').collect();
    match (method, segments.as_slice()) {
        ("DELETE", ["", "config" | "mode", subject]) | ("PUT", ["", "config", subject]) => {
            *subject == address
        }
        ("PUT", ["", "mode", target]) => {
            *target == address || *target == format!("{address}?force=true")
        }
        ("POST", ["", "subjects", target]) => *target == format!("{address}?normalize=true"),
        (
            "POST",
            [
                "",
                "subjects",
                subject,
                "versions" | "versions?normalize=true",
            ],
        ) => *subject == address || *subject == invoice,
        (
            "POST",
            [
                "",
                "compatibility",
                "subjects",
                subject,
                "versions",
                "1?verbose=true" | "latest?verbose=true&normalize=true",
            ],
        ) => *subject == address,
        (
            "DELETE",
            [
                "",
                "subjects",
                subject,
                "versions",
                "1" | "1?permanent=true",
            ],
        ) => *subject == address,
        ("DELETE", ["", "subjects", target]) => {
            let subject = target.strip_suffix("?permanent=true").unwrap_or(target);
            subject == address || subject == invoice
        }
        _ => false,
    }
}

#[test]
fn lifecycle_writes_are_confined_to_the_guarded_subjects() {
    let address = format!(":{CONTEXT}:{ADDRESS}");
    let invoice = format!(":{CONTEXT}:{INVOICE}");
    let tape: Vec<Exchange> = serde_json::from_str(RECORDING).unwrap();
    for step in tape.iter().filter(|s| s.method != "GET") {
        assert!(allowed_write(&step.method, &step.path, &address, &invoice));
    }
    for path in [
        "/mode".into(),
        "/config".into(),
        "/subjects/address-value".into(),
        format!("/config/:{CONTEXT}:"),
        format!("/mode/:{CONTEXT}:other"),
        format!("/subjects/{address}/../other"),
        format!("/subjects/{address}%2Fother"),
        format!("/subjects/{address}/versions?permanent=true"),
    ] {
        for method in ["POST", "PUT", "DELETE"] {
            assert!(!allowed_write(method, &path, &address, &invoice));
        }
    }
}

#[derive(Default)]
struct Bindings {
    guids: HashMap<Uuid, Uuid>,
    timestamps: HashMap<u64, u64>,
}

impl Bindings {
    fn bind(&mut self, step: &mut Exchange, actual: &Value, started_ms: u128) {
        let expected = &mut step.response;
        if let Some(guid) = expected["guid"].as_str() {
            let captured = Uuid::parse_str(guid).unwrap();
            // Only registration can introduce a new GUID. A qualified reference
            // changes its hash with the context; other schemas retain theirs.
            if step.method == "POST" && step.path.split('?').next().unwrap().ends_with("/versions")
            {
                let live = Uuid::parse_str(actual["guid"].as_str().unwrap()).unwrap();
                assert!(!live.is_nil());
                assert_eq!(live != captured, expected.get("references").is_some());
                self.guids.entry(captured).or_insert(live);
            }
            expected["guid"] = json!(self.guids[&captured].to_string());
        }
        if let Some(captured) = expected["ts"].as_u64() {
            let live = actual["ts"].as_u64().unwrap();
            // Allow one minute of clock skew between the runner and provider.
            assert!(
                (started_ms - 60_000..=now_nanos() / 1_000_000 + 60_000)
                    .contains(&u128::from(live))
            );
            expected["ts"] = json!(*self.timestamps.entry(captured).or_insert(live));
            // Version soft deletion gets a new ts with createTs pointing back
            // to the original. Whole-subject soft deletion retains the old ts.
            if let Some(created) = expected["createTs"].as_u64() {
                assert!(live >= self.timestamps[&created]);
                expected["createTs"] = json!(self.timestamps[&created]);
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires a disposable Confluent Schema Registry 8.4.1; run by the integration job"]
async fn confluent_lifecycle_provider_contract() {
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping lifecycle provider contract");
        return;
    };
    let base = reqwest::Url::parse(&url).unwrap();
    assert!(
        matches!(base.scheme(), "http" | "https")
            && base.path() == "/"
            && base.query().is_none()
            && base.fragment().is_none()
            && base.username().is_empty()
            && base.password().is_none()
    );
    let url = url.trim_end_matches('/');
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let provider: Value = http
        .get(format!("{url}/v1/metadata/version"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(provider["version"], "8.4.1");

    let context = format!(".{}", unique("schema-it-lifecycle"));
    let prefix = format!(":{context}:");
    let guard = Cleanup::registry_only(url);
    // Cleanup runs in registration order. Remove the dependent first.
    let invoice = guard.subject(format!("{prefix}{INVOICE}"));
    let address = guard.subject(format!("{prefix}{ADDRESS}"));
    let tape: Vec<Exchange> = serde_json::from_str(&RECORDING.replace(CONTEXT, &context)).unwrap();
    let mut bindings = Bindings::default();
    let started_ms = now_nanos() / 1_000_000;
    let verify = async {
        for mut step in tape {
            let method = step.method.as_str();
            let path = &step.path;
            if method != "GET" {
                assert!(
                    allowed_write(method, path, &address, &invoice),
                    "unsafe {method} {path}"
                );
            }
            let endpoint = format!("{url}{path}");
            let request = match (method, &step.request) {
                ("GET", None) => http.get(endpoint),
                ("DELETE", None) => http.delete(endpoint),
                ("PUT", Some(body)) => http.put(endpoint).header("content-type", MEDIA).json(body),
                ("POST", Some(body)) => {
                    http.post(endpoint).header("content-type", MEDIA).json(body)
                }
                _ => panic!("invalid contract exchange: {method} {path}"),
            };
            let response = request.header("accept", ACCEPT).send().await.unwrap();
            assert_eq!(response.status().as_u16(), step.status, "{method} {path}");
            assert_eq!(response.headers()["content-type"], MEDIA, "{method} {path}");
            let mut actual: Value = response.json().await.unwrap();
            // CP keeps empty contexts. Ignore unrelated namespaces in global
            // listings, but retain duplicates so the exact comparison catches them.
            match path.as_str() {
                "/contexts" => actual
                    .as_array_mut()
                    .unwrap()
                    .retain(|v| v == "." || v == &context),
                "/subjects" | "/subjects?deleted=true" => actual
                    .as_array_mut()
                    .unwrap()
                    .retain(|v| v.as_str().unwrap().starts_with(&prefix)),
                _ => {}
            }
            bindings.bind(&mut step, &actual, started_ms);
            assert_eq!(actual, step.response, "{} {}", step.method, step.path);
        }
        assert_eq!(bindings.guids.len(), 3);
        assert_eq!(bindings.guids.values().collect::<HashSet<_>>().len(), 3);
    };
    // A provider mismatch while READONLY is active would prevent Cleanup
    // from deleting the subject. Clear our overrides before propagating it.
    if let Err(panic) = AssertUnwindSafe(verify).catch_unwind().await {
        for kind in ["mode", "config"] {
            let path = format!("/{kind}/{address}");
            assert!(allowed_write("DELETE", &path, &address, &invoice));
            let _ = http.delete(format!("{url}{path}")).send().await;
        }
        std::panic::resume_unwind(panic);
    }
}
