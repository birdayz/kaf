//! A browser and a codec can share a registry client. Inspecting a binding
//! must not publish a disputed alias or make a failed read permanent.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, EncoderOptions, IdPlacement, RegistryClient,
    RegistryConfig, RegistryError, SchemaSelector, SchemaType, Subject, Version, wire,
};
use kaf_testkit::registry::{Mock, route, serve};
use serde_json::{Value, json};

const G: &str = "01010101-0101-0101-0101-010101010101";
const GLOBAL: &str = "/schemas/guids/01010101-0101-0101-0101-010101010101";
const LOCAL: &str = "/schemas/ids/7";

fn client(server: &Mock) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap())
}

fn encoder(reg: &Arc<RegistryClient>) -> Encoder {
    Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    )
}

fn count(server: &Mock, path: &str) -> usize {
    let prefix = format!("GET {path} ");
    server
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with(&prefix))
        .count()
}

fn protected(mut reply: Value) -> String {
    reply["ruleSet"] = json!({"encodingRules":[{"name":"private","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD","kind":"TRANSFORM"}]});
    reply.to_string()
}

async fn assert_protected(reg: Arc<RegistryClient>) {
    let decoder = Decoder::new(
        Some(reg),
        DecoderOptions {
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    let frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([0u8, 0, 0, 0, 7]))];
    let decoded = decoder
        .decode("t", &frame, &[0], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decoded.value, ENCRYPTED);
    assert_eq!(decoded.schema.unwrap().encrypted, ["$"]);
}

#[tokio::test]
async fn an_invalid_numeric_binding_is_not_followed_or_cached_but_its_rule_survives() {
    let bad = protected(json!({"schema":"\"int\"", "references":[
        {"name":"D","subject":":.::.other:dep","version":1}
    ]}));
    let mut replies = route("GET", LOCAL, 200, &bad);
    replies
        .responses
        .push_back((200, r#"{"schema":"\"int\""}"#.into(), vec![]));
    let server = serve(vec![replies]).await;
    let reg = client(&server);
    let err = reg.schema_by_id(".", 7).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InvalidResponse { ref message, .. } if message.contains("invalid subject in schema reference")),
        "{err}"
    );
    assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, r#""int""#);
    assert_protected(reg).await;
    assert_eq!(count(&server, LOCAL), 2);
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn numeric_inspection_checks_existing_guid_authority_and_retries_only_the_disputed_id() {
    let writer = json!({"guid":G,"schema":"\"int\""});
    for cached in [false, true] {
        for denied in [false, true] {
            let mut local = route(
                "GET",
                LOCAL,
                200,
                &protected(json!({"guid":G,"schema":"\"string\""})),
            );
            local.responses.push_back((200, writer.to_string(), vec![]));
            let global = if denied {
                route(
                    "GET",
                    GLOBAL,
                    403,
                    r#"{"error_code":40301,"message":"Forbidden"}"#,
                )
            } else {
                route("GET", GLOBAL, 200, &writer.to_string())
            };
            let server = serve(vec![
                local,
                global,
                route("GET", "/schemas/ids/8", 200, &writer.to_string()),
            ])
            .await;
            let reg = client(&server);
            if cached {
                // No authoritative GUID read yet: this inspection alone does not bind G.
                assert_eq!(
                    reg.schema_by_id(".", 7).await.unwrap().schema,
                    r#""string""#
                );
                assert_eq!(count(&server, GLOBAL), 0);
            }
            if denied {
                encoder(&reg)
                    .resolve(
                        "t",
                        &SchemaSelector::parse("id:8", None).unwrap(),
                        false,
                        None,
                    )
                    .await
                    .unwrap();
            } else {
                assert!(
                    reg.schema_by_guid(G.parse().unwrap())
                        .await
                        .unwrap()
                        .id
                        .is_none()
                );
            }
            let err = if cached {
                reg.schema_by_id_any_context(7).await.unwrap_err()
            } else {
                reg.schema_by_id(".", 7).await.unwrap_err()
            };
            assert!(
                matches!(err, RegistryError::InvalidResponse { ref message, .. } if message.contains("conflicting writers for the same schema GUID")),
                "{err}"
            );
            assert_eq!(count(&server, LOCAL), 1);
            assert_eq!(count(&server, GLOBAL), 1);
            let corrected = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(corrected.schema, r#""int""#);
            assert_eq!(corrected.guid.as_deref(), Some(G));
            assert_protected(reg).await;
            assert_eq!(count(&server, LOCAL), 2);
        }
    }
}

fn avro(name: &str, ty: &str) -> String {
    json!({"type":"record","name":name,"fields":[{"name":"n","type":ty}]}).to_string()
}

#[tokio::test]
async fn only_files_can_resolve_latest_and_must_pin_it_before_use() {
    let latest = "/subjects/dep/versions/latest";
    let mid_path = "/subjects/mid/versions/1";
    for nested in [false, true] {
        for version in [-1, 0] {
            let floating = json!({"name":"D","subject":"dep","version":version});
            let mid = json!({"subject":"mid","id":6,"version":1,"schema":avro("Mid", "D"),"references":[floating]});
            let reference = if nested {
                json!({"name":"Mid","subject":"mid","version":1})
            } else {
                floating.clone()
            };
            let root = json!({"guid":G,"schema":avro("R", if nested {"Mid"} else {"D"}),"references":[reference]});
            let dep = |number, ty| {
                json!({"subject":"dep","version":number,"id":number,"schema":avro("D", ty)})
                    .to_string()
            };
            let mut changes = route("GET", latest, 200, &dep(1, "int"));
            changes.responses.push_back((200, dep(2, "string"), vec![]));
            let server = serve(vec![
                route("GET", LOCAL, 200, &root.to_string()),
                route("GET", GLOBAL, 200, &root.to_string()),
                route("GET", mid_path, 200, &mid.to_string()),
                changes,
            ])
            .await;
            let reg = client(&server);
            let enc = encoder(&reg);
            for (number, ty) in [(1, "int"), (2, "string")] {
                for selector in [
                    SchemaSelector::parse("id:7", None).unwrap(),
                    SchemaSelector::Guid(G.parse().unwrap()),
                ] {
                    let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
                    assert!(
                        err.to_string()
                            .contains("positive schema reference version"),
                        "{err}"
                    );
                }
                assert_eq!(count(&server, latest), (number - 1) as usize);
                let mut file = [Reference {
                    name: "D".into(),
                    subject: "dep".into(),
                    version: -1,
                }];
                let docs = reg.resolve_file_references(&mut file, ".").await.unwrap();
                assert_eq!(file[0].version, number);
                assert_eq!(docs[0].info.schema, avro("D", ty));
            }
            assert_eq!(count(&server, latest), 2);
            assert_eq!(count(&server, mid_path), if nested { 4 } else { 0 });
            assert_eq!(count(&server, LOCAL), if nested { 1 } else { 2 });
            assert_eq!(count(&server, GLOBAL), if nested { 1 } else { 2 });
        }
    }
}

#[tokio::test]
async fn an_unpinned_post_reply_is_not_a_usable_registration_or_lookup() {
    let mut schema = NewSchema::new(SchemaType::Avro, avro("R", "D"));
    schema.references.push(Reference {
        name: "D".into(),
        subject: "dep".into(),
        version: 1,
    });
    let reply = json!({"subject":"s","id":7,"version":1,"schema":schema.schema,"references":[
        {"name":"D","subject":"dep","version":-1}
    ]})
    .to_string();
    let server = serve(vec![
        route("POST", "/subjects/s/versions", 200, &reply),
        route("POST", "/subjects/s", 200, &reply),
        route("GET", "/subjects/s/versions/1", 200, &reply),
    ])
    .await;
    let reg = client(&server);
    let subject = Subject::new("s");
    for err in [
        reg.register(&subject, &schema, false).await.unwrap_err(),
        reg.lookup(&subject, &schema, false).await.unwrap_err(),
    ] {
        assert!(
            matches!(&err, RegistryError::WriterConflict(msg) if msg.contains("positive schema reference version")),
            "{err}"
        );
    }
    let err = reg
        .version(&subject, Version::Number(1), false)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("positive schema reference version"),
        "{err}"
    );
    schema.references[0].version = -1;
    assert!(matches!(
        reg.register(&subject, &schema, false).await,
        Err(RegistryError::Config(_))
    ));
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 3);
}
