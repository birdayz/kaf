//! RFC 0005: a stock Confluent 8.4.1 subject lifecycle, including rejected
//! writes. Only global listings are projected to the test's own namespace
//! (and the default context in /contexts); scoped responses are complete.
use std::panic::AssertUnwindSafe;

use futures::FutureExt;
use kaf_codec::registry::{
    NewSchema, Reference, RegistryClient, RegistryConfig, RegistryError, SchemaType,
    SubjectVersionRef,
};
use kaf_codec::{
    Subject,
    Version::{Latest, Number},
};
use kaf_testkit::{Cleanup, unique};
use serde_json::json;

#[path = "common/confluent.rs"]
mod confluent;
use confluent::{Exchange, Provider, replay};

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
    // The local explanation should identify the target and the corrective
    // action even though the provider’s original text is not safe to print.
    let hint = match code {
        40401 => "subject not found",
        40402 => "version not found",
        40403 => "schema not found",
        40404 => "subject already soft-deleted",
        40405 => "soft-delete the subject before deleting it permanently",
        40406 => "version already soft-deleted",
        40407 => "soft-delete the version before deleting it permanently",
        40408 => "no compatibility setting",
        40409 => "no mode setting",
        40901 => "kaf schema check",
        42201 => "schema type and references",
        42202 => "invalid version",
        42203 => "invalid compatibility level",
        42204 => "invalid registry mode",
        42205 => "not permitted in the current registry mode",
        42206 => "other schemas still reference this schema",
        _ => panic!("missing lifecycle hint for {code}"),
    };
    assert!(message.contains(hint), "error {code}: {message}");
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
    // Check the verbose detail on the wire, not in user-facing diagnostics:
    // Confluent's 40901 message embeds the previous schema.
    let tape: Vec<Exchange> = serde_json::from_str(RECORDING).unwrap();
    let rejected = tape.iter().find(|step| step.status == 409).unwrap();
    assert!(
        rejected.response["message"]
            .as_str()
            .unwrap()
            .contains(&conflict.messages.join(", "))
    );
    assert!(reason.contains("kaf schema check"));
    assert!(!reason.contains("oldSchema"));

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
    // A repeated DELETE gets 40401 even though the subject still exists.
    // Unlike the GET below, this is not a confirmed missing-override code.
    let message = api_error(client.delete_mode(address).await, 40401);
    assert!(message.contains("setting or subject"));
    api_error(client.mode(subject, false).await, 40409);
    assert_eq!(client.mode(subject, true).await.unwrap(), "READWRITE");
    client.delete_compatibility_level(address).await.unwrap();
    api_error(client.delete_compatibility_level(address).await, 40401);
    api_error(client.compatibility_level(subject, false).await, 40408);
    assert_eq!(
        client.compatibility_level(subject, true).await.unwrap(),
        "BACKWARD"
    );
}

async fn exercise_deletion(
    client: &RegistryClient,
    fresh: &RegistryClient,
    invoice: &Subject,
    address: &Subject,
) {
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
    // A definite rejection preserves the live entry. Compare the cache hit
    // with an independent GET before the successful delete evicts it.
    assert_eq!(client.versions(address, false).await.unwrap(), [1, 2]);
    api_error(client.delete_version(address, first, true).await, 40407);
    let live = client.version(address, first, false).await.unwrap();
    let observed = fresh.version(address, first, false).await.unwrap();
    assert!(!live.deleted);
    assert_eq!(json!(live.as_ref()), json!(observed.as_ref()));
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
    let fresh = RegistryClient::new(config.clone()).unwrap();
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
    exercise_deletion(&client, &fresh, &invoice, &address).await;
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

#[tokio::test]
#[ignore = "requires a disposable Confluent Schema Registry 8.4.1; run by the integration job"]
async fn confluent_lifecycle_provider_contract() {
    let Some(mut provider) = Provider::connect().await else {
        return;
    };
    let context = format!(".{}", unique("schema-it-lifecycle"));
    let prefix = format!(":{context}:");
    let guard = Cleanup::registry_only(&provider.url);
    // Cleanup runs in registration order. Remove the dependent first.
    let invoice = guard.subject(format!("{prefix}{INVOICE}"));
    let address = guard.subject(format!("{prefix}{ADDRESS}"));
    let tape: Vec<Exchange> = serde_json::from_str(&RECORDING.replace(CONTEXT, &context)).unwrap();
    let verify = async {
        for mut step in tape {
            let mut actual = provider
                .exchange(&mut step, |method, path| {
                    allowed_write(method, path, &address, &invoice)
                })
                .await;
            let path = &step.path;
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
            assert_eq!(actual, step.response, "{} {}", step.method, step.path);
        }
        provider.assert_guids(3);
    };
    // A provider mismatch while READONLY is active would prevent Cleanup
    // from deleting the subject. Clear our overrides before propagating it.
    if let Err(panic) = AssertUnwindSafe(verify).catch_unwind().await {
        for kind in ["mode", "config"] {
            let path = format!("/{kind}/{address}");
            assert!(allowed_write("DELETE", &path, &address, &invoice));
            let _ = provider
                .http
                .delete(format!("{}{path}", provider.url))
                .send()
                .await;
        }
        std::panic::resume_unwind(panic);
    }
}
