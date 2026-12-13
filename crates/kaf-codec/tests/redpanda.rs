//! Schema Registry integration against a real registry (Redpanda's, or any
//! Confluent-compatible one). Skipped unless KAF_TEST_SCHEMA_REGISTRY is set,
//! e.g. `http://localhost:18081`.

use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference, RegistryClient, RegistryConfig, SchemaType};
use kaf_codec::{
    DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, SchemaSelector, SchemaSource,
    Subject, Version,
};
use serde_json::json;

/// The client and a guard that deletes the registered subjects when the test
/// ends (also on failure).
fn registry(context: &str) -> Option<(Arc<RegistryClient>, kaf_testkit::Cleanup)> {
    let url = match std::env::var("KAF_TEST_SCHEMA_REGISTRY") {
        Ok(u) if !u.is_empty() => u,
        _ => {
            eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping registry test");
            return None;
        }
    };
    let mut cfg = RegistryConfig::new(&url);
    cfg.context = context.to_string();
    let guard = kaf_testkit::Cleanup::registry_only(&url);
    Some((Arc::new(RegistryClient::new(cfg).unwrap()), guard))
}

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("schema-it-{name}"))
}

type Headers = Vec<(String, Option<Vec<u8>>)>;

async fn cleanup(reg: &RegistryClient, subjects: &[Subject]) {
    // Referencing subjects first: a referenced subject can't be deleted.
    for s in subjects {
        let _ = reg.delete_subject(s, false).await;
        let _ = reg.delete_subject(s, true).await;
    }
}

#[tokio::test]
async fn json_schema_with_references_and_validation() {
    let Some((reg, guard)) = registry(".") else {
        return;
    };
    // Cleanup runs in registration order, including on panic. Delete the
    // referencing writer first, or the registry rejects dependency deletion.
    let user = Subject::new(guard.subject(unique("user-value")));
    let addr = Subject::new(guard.subject(unique("address")));
    let r = reg
        .register(
            &addr,
            &NewSchema::new(
                SchemaType::Json,
                r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#,
            ),
            false,
        )
        .await
        .unwrap();
    assert!(r.id > 0);
    let mut s = NewSchema::new(
        SchemaType::Json,
        r#"{"title":"User","type":"object","properties":{"name":{"type":"string"},"home":{"$ref":"address.json"}},"required":["name"]}"#,
    );
    s.references = vec![Reference {
        name: "address.json".into(),
        subject: addr.qualified(),
        version: 1,
    }];
    reg.register(&user, &s, false).await.unwrap();

    let enc = Encoder::new(
        reg.clone(),
        EncoderOptions {
            validate: true,
            ..Default::default()
        },
    );
    let schema = enc
        .resolve(
            "t",
            &SchemaSelector::parse(&user.name, None).unwrap(),
            false,
            None,
        )
        .await
        .unwrap();
    let ok = enc
        .encode(&schema, &json!({"name": "ada", "home": {"city": "Berlin"}}))
        .unwrap();
    // Redpanda roots the $ref in the stored schema but keeps the original
    // binding name. Both file paths must still identify the same writer.
    for register in [false, true] {
        let file = enc
            .from_file("t", &s, Some(user.clone()), register, false, None)
            .await
            .unwrap();
        let value = json!({"name": "ada", "home": {"city": "Berlin"}});
        assert_eq!(enc.encode(&file, &value).unwrap(), ok);
    }
    let bad = enc.encode(&schema, &json!({"name": "ada", "home": {}}));
    assert!(bad.unwrap_err().to_string().contains("city"));

    let d = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            validate: true,
            ..Default::default()
        },
    )
    .unwrap();
    let got = d
        .decode("t", &Headers::new(), &ok.bytes, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        got.value,
        json!({"name": "ada", "home": {"city": "Berlin"}})
    );
    let info = got.schema.unwrap();
    assert_eq!(info.format, SchemaType::Json);
    assert_eq!(info.subject.as_deref(), Some(user.name.as_str()));
    cleanup(&reg, &[user, addr]).await;
}

#[tokio::test]
async fn contexts_scope_ids_and_subjects() {
    let ctx = format!(".{}", unique("ctx"));
    let Some((reg, guard)) = registry(&ctx) else {
        return;
    };
    let name = unique("ctx-value");
    guard.subject(format!(":{ctx}:{name}"));
    let subject = Subject::in_context(name, &ctx);
    let r = reg
        .register(
            &subject,
            &NewSchema::new(SchemaType::Avro, r#"{"type":"string"}"#),
            false,
        )
        .await
        .unwrap();
    assert!(reg.contexts().await.unwrap().contains(&ctx));
    let listed = reg.subjects(Some(&ctx), false).await.unwrap();
    assert_eq!(listed, [subject.qualified()]);
    // IDs resolve in the client's context first (RFC 0005).
    let (found_in, schema) = reg.schema_by_id_any_context(r.id).await.unwrap();
    assert_eq!(found_in, ctx);
    assert_eq!(schema.schema_type, SchemaType::Avro);

    let enc = Encoder::new(
        reg.clone(),
        EncoderOptions {
            context: Some(ctx.clone()),
            ..Default::default()
        },
    );
    let s = enc
        .resolve(
            "t",
            &SchemaSelector::parse(&subject.name, Some(&ctx)).unwrap(),
            false,
            None,
        )
        .await
        .unwrap();
    let bytes = enc.encode(&s, &json!("hello")).unwrap().bytes;
    let d = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let got = d
        .decode("t", &Headers::new(), &bytes, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!("hello"));
    assert_eq!(got.schema.unwrap().context.as_deref(), Some(ctx.as_str()));
    cleanup(&reg, &[subject]).await;
}

#[tokio::test]
async fn protobuf_references_nested_messages_and_compat() {
    let Some((reg, guard)) = registry(".") else {
        return;
    };
    let pay = Subject::new(guard.subject(unique("pay-value")));
    let money = Subject::new(guard.subject(unique("money")));
    reg.register(
        &money,
        &NewSchema::new(
            SchemaType::Protobuf,
            "syntax = \"proto3\"; package common; message Money { string currency = 1; int64 units = 2; }",
        ),
        false,
    )
    .await
    .unwrap();
    let mut s = NewSchema::new(
        SchemaType::Protobuf,
        "syntax = \"proto3\"; package pay; import \"common/money.proto\";
         message Payment { string id = 1; common.Money amount = 2; message Line { int32 n = 1; } repeated Line lines = 3; }
         message Refund { string payment_id = 1; }",
    );
    s.references = vec![Reference {
        name: "common/money.proto".into(),
        subject: money.qualified(),
        version: 1,
    }];
    reg.register(&pay, &s, false).await.unwrap();

    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let d = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            value: DecodeAs::Protobuf,
            ..Default::default()
        },
    )
    .unwrap();
    for (ty, v) in [
        (
            None,
            json!({"id": "p1", "amount": {"currency": "EUR", "units": "5"}, "lines": [{"n": 2}]}),
        ),
        (Some("pay.Refund"), json!({"paymentId": "p1"})),
        (Some("pay.Payment.Line"), json!({"n": 3})),
    ] {
        let schema = enc
            .resolve(
                "t",
                &SchemaSelector::parse(&pay.name, None).unwrap(),
                false,
                ty,
            )
            .await
            .unwrap();
        let bytes = enc.encode(&schema, &v).unwrap().bytes;
        let got = d
            .decode("t", &Headers::new(), &bytes, false)
            .await
            .unwrap()
            .unwrap();
        let info = got.schema.unwrap();
        assert_eq!(
            info.message_type.as_deref(),
            Some(ty.unwrap_or("pay.Payment"))
        );
        assert_eq!(info.source, SchemaSource::PrefixV0);
        for (k, want) in v.as_object().unwrap() {
            assert_eq!(&got.value[k], want, "{ty:?}");
        }
    }

    // Compatibility: removing a field's type change is reported, a new field is fine.
    let compatible = reg
        .check_compatibility(
            &money,
            Version::Latest,
            &NewSchema::new(
                SchemaType::Protobuf,
                "syntax = \"proto3\"; package common; message Money { string currency = 1; int64 units = 2; int32 nanos = 3; }",
            ),
            false,
        )
        .await
        .unwrap();
    assert!(compatible.is_compatible, "{:?}", compatible.messages);
    assert_eq!(
        reg.referenced_by(&money, Version::Number(1))
            .await
            .unwrap()
            .len(),
        1
    );
    cleanup(&reg, &[pay, money]).await;
}

#[tokio::test]
async fn config_mode_and_deletion() {
    let Some((reg, guard)) = registry(".") else {
        return;
    };
    let s = Subject::new(guard.subject(unique("cfg-value")));
    reg.register(
        &s,
        &NewSchema::new(SchemaType::Avro, r#"{"type":"int"}"#),
        false,
    )
    .await
    .unwrap();
    reg.register(
        &s,
        &NewSchema::new(SchemaType::Avro, r#"{"type":"long"}"#),
        false,
    )
    .await
    .unwrap();
    assert!(
        reg.compatibility_level(Some(&s), false)
            .await
            .unwrap_err()
            .is_not_found()
    );
    assert_eq!(
        reg.set_compatibility_level(Some(&s), "FULL").await.unwrap(),
        "FULL"
    );
    assert_eq!(
        reg.compatibility_level(Some(&s), false).await.unwrap(),
        "FULL"
    );
    reg.delete_compatibility_level(&s).await.unwrap();
    assert!(!reg.mode(None, false).await.unwrap().is_empty());

    assert_eq!(reg.versions(&s, false).await.unwrap(), [1, 2]);
    assert_eq!(
        reg.delete_version(&s, Version::Number(1), false)
            .await
            .unwrap(),
        1
    );
    assert_eq!(reg.versions(&s, false).await.unwrap(), [2]);
    assert_eq!(reg.versions(&s, true).await.unwrap(), [1, 2]);
    let deleted = reg.version(&s, Version::Number(1), true).await.unwrap();
    assert!(deleted.deleted);
    reg.delete_subject(&s, false).await.unwrap();
    reg.delete_subject(&s, true).await.unwrap();
    assert!(reg.versions(&s, true).await.unwrap_err().is_not_found());
}

#[tokio::test]
async fn text_that_looks_framed_falls_through() {
    let Some((reg, _guard)) = registry(".") else {
        return;
    };
    let d = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
    // 0x00 + an ID that doesn't exist: shown as raw, reported once.
    let mut v = vec![0, 0x7f, 0xff, 0xff, 0xf0];
    v.extend_from_slice(b"hello");
    for _ in 0..3 {
        assert!(
            d.decode("t", &Headers::new(), &v, false)
                .await
                .unwrap()
                .is_none()
        );
    }
    let w = d.take_warnings();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("lookup failed"), "{w:?}");
}
