//! Deliberately inconsistent registry responses, separate from the provider
//! contract. A failed selector may still teach the next row about protection.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, RegistryClient, RegistryConfig, SchemaType};
use kaf_codec::{EncodeSchema, Encoder, EncoderOptions, IdPlacement, SchemaSelector, Subject};
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const G: &str = "01010101-0101-0101-0101-010101010101";
const PII: &str = r#"{"type":"object","properties":{"ssn":{"type":"string","minLength":16}}}"#;
fn rules() -> Value {
    json!({"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]})
}
fn reg(url: &str) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(url)).unwrap())
}
fn encoder(reg: &Arc<RegistryClient>, placement: IdPlacement) -> Encoder {
    Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement,
            validate: true,
            ..Default::default()
        },
    )
}
fn sel(s: &str) -> SchemaSelector {
    SchemaSelector::parse(s, None).unwrap()
}
fn check(enc: &Encoder, s: &EncodeSchema, protected: bool) {
    let error = enc
        .encode(s, &json!({"ssn":"private-123"}))
        .unwrap_err()
        .to_string();
    assert_eq!(error.contains("protected input"), protected, "{error}");
    assert_eq!(error.contains("private-123"), !protected, "{error}");
}

#[tokio::test]
async fn selector_failures_do_not_forget_protection_or_link_an_unverified_guid() {
    for fail in ["metadata", "message", "placement", "identity"] {
        let mut subject = json!({"subject":"s","version":1,"id":7,"schemaType":"JSON","schema":PII,"ruleSet":rules()});
        let mut numeric = json!({"schemaType":"JSON","schema":PII});
        if fail == "metadata" {
            subject["metadata"] = json!({"tags":{"$.ssn":["PII"]}});
            numeric["metadata"] = json!({});
        }
        if fail == "identity" {
            subject["guid"] = json!(G);
            numeric["guid"] = json!("02020202-0202-0202-0202-020202020202");
        }
        let m = serve(vec![
            route(
                "GET",
                "/subjects/s/versions/latest",
                200,
                &subject.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &json!({"schemaType":"JSON","schema":PII}).to_string(),
            ),
        ])
        .await;
        let client = reg(&m.url);
        let enc = encoder(&client, IdPlacement::Prefix);
        let cached = enc.resolve("t", &sel("id:7"), true, None).await.unwrap();
        check(&enc, &cached, false);
        let header = encoder(&client, IdPlacement::Header);
        let error = header
            .resolve(
                "t",
                &sel("s"),
                false,
                (fail == "message").then_some("Missing"),
            )
            .await
            .unwrap_err()
            .to_string();
        let reason = match fail {
            "metadata" => "conflicting protection metadata",
            "identity" => "mismatched schema GUIDs",
            "message" => "only applies to Protobuf",
            _ => "does not return schema GUIDs",
        };
        assert!(error.contains(reason), "{error}");
        check(&enc, &cached, true);
        check(
            &enc,
            &enc.resolve("t", &sel("id:7"), false, None).await.unwrap(),
            true,
        );
        if fail == "identity" {
            let unrelated = header
                .resolve("t", &sel(&format!("guid:{G}")), false, None)
                .await
                .unwrap();
            check(&header, &unrelated, false);
        }
    }
}

#[tokio::test]
async fn protection_propagates_over_earlier_links_in_either_direction_not_between_local_ids() {
    for protect_id in [false, true] {
        let local = json!({"schemaType":"JSON","schema":PII});
        let link =
            json!({"subject":"a","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":PII});
        let mut rule = json!({"subject":"b","version":1,"id":7,"schemaType":"JSON","schema":PII,"ruleSet":rules()});
        if !protect_id {
            rule["guid"] = json!(G);
            rule["id"] = json!(8);
        }
        let other =
            json!({"subject":":.other:a","version":1,"id":7,"schemaType":"JSON","schema":PII});
        let m = serve(vec![
            route("GET", "/subjects/a/versions/latest", 200, &link.to_string()),
            route("GET", "/subjects/b/versions/latest", 200, &rule.to_string()),
            route(
                "GET",
                "/subjects/:.other:a/versions/latest",
                200,
                &other.to_string(),
            ),
            route(
                "GET",
                "/contexts/.other/schemas/ids/7",
                200,
                &local.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route("GET", "/schemas/ids/8", 200, &local.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &local.to_string(),
            ),
        ])
        .await;
        let client = reg(&m.url);
        let enc = encoder(&client, IdPlacement::Prefix);
        let header = encoder(&client, IdPlacement::PrefixGuid);
        let guid = sel(&format!("guid:{G}"));
        let id_only = enc.resolve("t", &sel("id:7"), true, None).await.unwrap();
        let guid_only = header.resolve("t", &guid, true, None).await.unwrap();
        assert_eq!(id_only.info.guid, None);
        assert_eq!(guid_only.info.id, None);
        let a = header.resolve("t", &sel("a"), false, None).await.unwrap();
        check(&header, &a, false);
        check(&enc, &id_only, false);
        check(&header, &guid_only, false);
        let b = enc.resolve("t", &sel("b"), false, None).await.unwrap();
        check(&enc, &b, true);
        check(&enc, &id_only, true);
        check(&header, &guid_only, true);
        check(
            &header,
            &header.resolve("t", &guid, false, None).await.unwrap(),
            true,
        );
        let control = enc
            .resolve("t", &sel(":.other:a"), false, None)
            .await
            .unwrap();
        check(&enc, &control, false);
    }
}

#[tokio::test]
async fn normalized_files_keep_their_verified_identity() {
    for (ty,source,normalized,input) in [
        (SchemaType::Json,PII,serde_json::to_string_pretty(&serde_json::from_str::<Value>(PII).unwrap()).unwrap(),json!({})),
        (SchemaType::Avro,r#"{"type":"record","name":"app.X","fields":[{"name":"n","type":"long"}]}"#,
            r#"{"type":"record","name":"X","namespace":"app","fields":[{"name":"n","type":"long"}]}"#.into(),json!({"n":1})),
        (SchemaType::Protobuf,r#"syntax="proto3"; message X{string city=1;}"#,
            "syntax = \"proto3\";\nmessage X { string city = 1; }".into(),json!({"city":"Berlin"})),
    ] {
        let numeric = json!({"schemaType":ty.registry_name(),"schema":normalized,"guid":G});
        let version = json!({"schemaType":ty.registry_name(),"schema":normalized,"subject":"t-value","id":7,"version":1});
        let m = serve(vec![route("POST","/subjects/t-value/versions",200,r#"{"id":7}"#),
            route("POST","/subjects/t-value",200,&version.to_string()),
            route("GET","/schemas/ids/7",200,&numeric.to_string()),
            route("GET",&format!("/schemas/guids/{G}"),200,&numeric.to_string())]).await;
        let enc = encoder(&reg(&m.url),IdPlacement::Header);
        let registered = enc.resolve("t",&sel("id:7"),false,None).await.unwrap();
        let expected = enc.encode(&registered,&input).unwrap();
        for register in [false,true] {
            let file = NewSchema::new(ty,source);
            let result = enc.from_file("t",&file,None,register,false,None).await.unwrap();
            assert_eq!(result.info.guid.as_deref(),Some(G));
            assert_eq!(enc.encode(&result,&input).unwrap(),expected);
        }
    }
}

#[tokio::test]
async fn inferred_guids_must_identify_the_actual_unprotected_writer() {
    for (ty, source, other) in [
        (
            SchemaType::Avro,
            r#""int""#,
            json!({"schemaType":"JSON","schema":"{}"}),
        ),
        (
            SchemaType::Avro,
            r#"{"type":"bytes","logicalType":"decimal","precision":5,"scale":1}"#,
            json!({"schema":r#"{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}"#}),
        ),
        (
            SchemaType::Json,
            PII,
            json!({"schemaType":"JSON","schema":"{}"}),
        ),
        (
            SchemaType::Json,
            PII,
            json!({"schemaType":"JSON","schema":PII,"references":[{"name":"x","subject":"other","version":1}]}),
        ),
        (
            SchemaType::Protobuf,
            r#"syntax="proto3"; message X {string id = 1;}"#,
            json!({"schemaType":"PROTOBUF","schema":r#"syntax="proto3"; message X {string id = 2;}"#}),
        ),
    ] {
        let mut numeric = other;
        numeric["guid"] = json!(G);
        let subject = json!({"schemaType":ty.registry_name(),"schema":source,"subject":"t-value","id":7,"version":1});
        let m = serve(vec![
            route(
                "GET",
                "/subjects/t-value/versions/latest",
                200,
                &subject.to_string(),
            ),
            route("POST", "/subjects/t-value", 200, &subject.to_string()),
            route("POST", "/subjects/t-value/versions", 200, r#"{"id":7}"#),
            route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &numeric.to_string(),
            ),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Header);
        let file = NewSchema::new(ty, source);
        for result in [
            enc.resolve("t", &SchemaSelector::Auto, false, None).await,
            enc.from_file("t", &file, None, false, false, None).await,
            enc.from_file("t", &file, None, true, false, None).await,
        ] {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("conflicting writer schemas"),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn registration_alone_can_contradict_matching_reads_but_never_exposes_contract_data() {
    let read = json!({"schemaType":"JSON","schema":PII,"guid":G,"metadata":{"properties":{"note":"private-123"}},"ruleSet":rules()});
    for (field, value, reason) in [
        ("schemaType", json!("AVRO"), "protected schemas"),
        ("schema", json!("{}"), "protected schemas"),
        (
            "references",
            json!([{"name":"dep","subject":"s","version":1}]),
            "protected schemas",
        ),
        ("metadata", json!({}), "protection metadata"),
        (
            "ruleSet",
            json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}),
            "encryption rules",
        ),
    ] {
        let mut registered = read.clone();
        registered["version"] = json!(1);
        registered["id"] = json!(7);
        registered[field] = value;
        let m = serve(vec![
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &registered.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &read.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &read.to_string(),
            ),
        ])
        .await;
        let client = reg(&m.url);
        let file = NewSchema::new(SchemaType::Json, PII);
        let summary = client
            .register(&Subject::new("t-value"), &file, false)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(summary).unwrap(),
            json!({"id":7,"guid":G,"version":1})
        );
        let enc = encoder(&client, IdPlacement::Header);
        let error = enc
            .from_file("t", &file, None, true, false, None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains(&format!("conflicting {reason}")),
            "{field}: {error}"
        );
        assert!(!error.to_string().contains("private-123"));
    }
}
