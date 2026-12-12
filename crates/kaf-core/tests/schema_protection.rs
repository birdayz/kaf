//! Known encryption rules apply even if preparing the writer schema or
//! decoding the record fails (RFC 0005). No actual encryption is performed.
use std::sync::Arc;

use kaf_core::codec::{
    AvroJson, DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, IdPlacement,
    RegistryClient, RegistryConfig, SchemaSelector, SchemaType, registry::NewSchema, wire,
};
use kaf_core::record::{Bytes, Header, decode::ValueDecoder};
use kaf_core::record_codec::SchemaDecoder;
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const ID: &[u8] = &[0, 0, 0, 0, 7];
const HEADER: &str = wire::VALUE_SCHEMA_ID_HEADER;
const PII: &str = r#"{"type":"object","properties":{"ssn":{"type":"string","confluent:tags":["PII"],"minLength":16}}}"#;
const PROTO: &str = r#"syntax="proto3"; import "confluent/meta.proto";
    message User { string ssn = 1 [(confluent.field_meta).tags = "PII"]; }"#;
const AVRO: &str = r#"{"type":"record","name":"User","fields":[{"name":"ssn","type":"string","confluent:tags":["PII"]}]}"#;

fn tagged(format: &str, schema: &str) -> Value {
    json!({"schemaType":format,"schema":schema,"ruleSet":{"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]}})
}

fn client(url: &str) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(url)).unwrap())
}

fn decoder(url: &str, mode: DecodeAs) -> SchemaDecoder {
    SchemaDecoder(Arc::new(
        Decoder::new(
            Some(client(url)),
            DecoderOptions {
                value: mode,
                validate: true,
                avro_json: AvroJson::Avro,
                ..Default::default()
            },
        )
        .unwrap(),
    ))
}

async fn check_failure(url: &str, format: DecodeAs, header: &[u8], payload: &[u8], reason: &str) {
    let headers = [Header::new(HEADER, Some(Bytes::copy_from_slice(header)))];
    let mut auto = None;
    for mode in [DecodeAs::Auto, format] {
        let dec = decoder(url, mode);
        dec.prepare("t", &headers, payload, false).await;
        let d = dec.decode("t", &headers, payload, false).unwrap();
        assert_eq!(d.json.get(), r#""<encrypted>""#);
        let info = d.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.id, Some(7));
        assert_eq!(info.avro_json, format == DecodeAs::Avro);
        let check = |diag: &str| {
            assert!(diag.contains(reason), "{diag}");
            assert!(!diag.contains("QUJD"), "{diag}");
            if !reason.contains("42") {
                assert!(!diag.contains("42"), "{diag}");
            }
        };
        check(&dec.0.take_warnings().join(" "));
        if mode == DecodeAs::Auto {
            auto = Some(info);
        } else {
            assert_eq!(Some(info), auto);
            let err = dec
                .0
                .decode_prepared("t", &[(HEADER, Some(header))], payload, false)
                .unwrap_err();
            check(&err.to_string());
            assert!(!format!("{err:?}").contains("QUJD"));
        }
    }
}

#[tokio::test]
async fn only_public_protobuf_indexes_are_disclosed() {
    let proto = tagged("PROTOBUF", PROTO);
    let public = [0, 0, 0, 0, 7, 2, 84];
    let message = [0, 0, 0, 0, 7, 0];
    for (body, mode, header, payload, reason) in [
        (
            proto.clone(),
            DecodeAs::Protobuf,
            ID,
            &[2, 84][..],
            "protected payload",
        ),
        (
            proto.clone(),
            DecodeAs::Protobuf,
            &public,
            b"QUJD",
            "message index [42]",
        ),
        (
            proto,
            DecodeAs::Protobuf,
            &message,
            b"\x0a\x7fQUJD",
            "protected payload",
        ),
        (
            tagged("AVRO", AVRO),
            DecodeAs::Avro,
            ID,
            b"\x7eQUJD",
            "protected payload",
        ),
        (
            tagged("JSON", PII),
            DecodeAs::JsonSchema,
            ID,
            br#"{"ssn":"QUJD""#,
            "protected payload",
        ),
    ] {
        let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
        check_failure(&m.url, mode, header, payload, reason).await;
    }
}

#[tokio::test]
async fn json_reference_tags_mask_valid_fields_and_invalid_records() {
    let mut root = tagged(
        "JSON",
        r#"{"type":"object","properties":{"home":{"$ref":"address.json"}}}"#,
    );
    root["references"] = json!([{"name":"address.json","subject":"address","version":1}]);
    let address =
        json!({"schemaType":"JSON", "schema":PII, "subject":"address", "id":8,"version":1});
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &root.to_string()),
        route(
            "GET",
            "/subjects/address/versions/1",
            200,
            &address.to_string(),
        ),
    ])
    .await;
    check_failure(
        &m.url,
        DecodeAs::JsonSchema,
        ID,
        br#"{"home":{"ssn":"QUJD"}}"#,
        "protected payload",
    )
    .await;
    let dec = decoder(&m.url, DecodeAs::JsonSchema);
    let payload = br#"{"home":{"ssn":"QUJDQUJDQUJDQUJD","city":"Berlin"}}"#;
    let d = dec
        .0
        .decode("t", &[(HEADER, Some(ID))], payload, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        d.value,
        json!({"home":{"ssn":"<encrypted>","city":"Berlin"}})
    );
    assert_eq!(d.schema.unwrap().encrypted, ["home.ssn"]);
}

#[tokio::test]
async fn enabled_rules_survive_preparation_errors_and_incomplete_masks() {
    let mut missing = tagged("PROTOBUF", PROTO);
    missing["ruleSet"] = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]});
    missing["references"] = json!([{"name":"bad.proto","subject":"bad","version":1}]);
    for body in [missing, tagged("PROTOBUF", "invalid syntax")] {
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &body.to_string()),
            route(
                "GET",
                "/subjects/bad/versions/1",
                403,
                r#"{"error_code":403,"message":"denied"}"#,
            ),
        ])
        .await;
        check_failure(
            &m.url,
            DecodeAs::Protobuf,
            &[0, 0, 0, 0, 7, 128],
            b"QUJD",
            "cannot prepare protected writer schema",
        )
        .await;
    }
    for text in [
        r#"{"type":"object"}"#,
        r##"{"type":"object","properties":{"ssn":{"type":"string","confluent:tags":["PII"]},"other":{"$ref":"#"}}}"##,
    ] {
        let body = tagged("JSON", text);
        let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        let d = dec
            .0
            .decode(
                "t",
                &[(HEADER, Some(ID))],
                br#"{"ssn":"QUJD","other":{"ssn":"QUJD"}}"#,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.value, "<encrypted>");
        assert_eq!(d.schema.unwrap().encrypted, ["$"]);
        let warnings = dec.0.take_warnings().join(" ");
        assert!(
            warnings.contains("whole payload") && !warnings.contains("QUJD"),
            "{warnings}"
        );
    }
}

#[tokio::test]
async fn protected_preparation_coalesces_racing_lookups() {
    for text in [PII, "invalid JSON Schema"] {
        let body = tagged("JSON", text);
        let mut id = route("GET", "/schemas/ids/7", 200, &body.to_string());
        // If a second lookup were issued it could finish later with a denial.
        id.responses.push_back((
            403,
            r#"{"error_code":403,"message":"denied"}"#.into(),
            vec![],
        ));
        let mut versions = route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"t-value","version":3}]"#,
        );
        versions.responses.push_back((
            403,
            r#"{"error_code":403,"message":"denied"}"#.into(),
            vec![],
        ));
        let m = serve(vec![id, versions]).await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        let headers = [(HEADER, Some(ID))];
        let input = br#"{"ssn":"QUJD"}"#;
        let read = || dec.0.decode("t", &headers, input, false);
        let (one, two) = tokio::join!(read(), read());
        for result in [one, two, read().await] {
            let d = result.unwrap().unwrap();
            assert_eq!(d.value, "<encrypted>");
            let schema = d.schema.unwrap();
            assert_eq!(schema.encrypted, ["$"]);
            assert_eq!(schema.subject.as_deref(), Some("t-value"));
            assert_eq!(schema.version, Some(3));
        }
        let requests = m.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with("GET /schemas/ids/7/versions "))
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with("GET /schemas/ids/7 "))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn json_reference_pointers_use_the_referenced_document_and_keep_siblings() {
    let tag = json!({"type":"string","confluent:tags":["PII"]});
    let doc = json!({"$defs":{"Address":{"type":"object","properties":{"ssn":{"$ref":"#/$defs/Secret"}}},"Secret":tag,
        "home addr":{"properties":{"ssn":tag}}, "home%20addr":{"type":"object"}}});
    let address = json!({"schemaType":"JSON", "schema":doc.to_string(), "subject":"address", "id":8,"version":1});
    for (home, selective) in [
        (json!({"$ref":"address.json#/$defs/Address"}), true),
        (json!({"$ref":"address.json#/$defs/home%20addr"}), false),
        (
            json!({"$id":"nested.json","$defs":{"Secret":tag},"properties":{"ssn":{"$ref":"#/$defs/Secret"}}}),
            false,
        ),
    ] {
        let writer = json!({"type":"object","$defs":{"Secret":{"type":"string"}},
            "properties":{"sibling":tag,"home":home,"city":{"type":"string"}}});
        let mut root = tagged("JSON", &writer.to_string());
        root["references"] = json!([{"name":"address.json","subject":"address","version":1}]);
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &root.to_string()),
            route(
                "GET",
                "/subjects/address/versions/1",
                200,
                &address.to_string(),
            ),
        ])
        .await;
        let dec = decoder(&m.url, DecodeAs::JsonSchema);
        let input = br#"{"sibling":"QUJD","home":{"ssn":"QUJD"},"city":"Berlin"}"#;
        let d = dec
            .0
            .decode("t", &[(HEADER, Some(ID))], input, false)
            .await
            .unwrap()
            .unwrap();
        if selective {
            assert_eq!(
                d.value,
                json!({"sibling":"<encrypted>","home":{"ssn":"<encrypted>"},"city":"Berlin"})
            );
            let mut paths = d.schema.unwrap().encrypted;
            paths.sort();
            assert_eq!(paths, ["home.ssn", "sibling"]);
        } else {
            assert_eq!(d.value, "<encrypted>");
            assert_eq!(d.schema.unwrap().encrypted, ["$"]);
        }
    }
}

#[tokio::test]
async fn registered_json_masks_follow_retrieval_uris_and_all_composed_fields() {
    let tag = json!({"type":"string","confluent:tags":["PII"]});
    let address = json!({"properties":{"ssn":{"$ref":"secret.json"}}});
    let absolute = "https://example.com/address.json";
    for (name, dependencies, selective) in [
        (
            "dir/address.json",
            vec![
                ("dir/address.json", address.clone()),
                ("dir/secret.json", tag.clone()),
            ],
            true,
        ),
        (
            "dir/address.json",
            vec![
                ("dir/address.json", address),
                ("dir/secret.json", tag.clone()),
                ("secret.json", json!({"type":"string"})),
            ],
            false,
        ),
        (
            absolute,
            vec![
                (absolute, json!({"properties":{"ssn":tag}})),
                ("address.json", json!({"properties":{"public":tag}})),
            ],
            false,
        ),
        (
            "address.json#/$defs/embedded/$defs/node",
            vec![(
                "address.json",
                json!({"$defs":{
            "embedded":{"$id":"nested", "$defs":{"node":{"properties":{"ssn":{"$ref":"#/$defs/value"}}},"value":tag}},
            "value":{"type":"string"}}}),
            )],
            false,
        ),
    ] {
        let writer = json!({"properties":{"sibling":tag,"home":{"$ref":name,
            "properties":{"card":tag},"allOf":[{"properties":{"phone":tag}}]}}});
        let mut root = tagged("JSON", &writer.to_string());
        let mut refs = vec![];
        let mut routes = vec![];
        for (i, (name, doc)) in dependencies.iter().enumerate() {
            let subject = format!("doc{i}");
            refs.push(json!({"name":name,"subject":subject,"version":1}));
            let body = json!({"subject":subject,"schemaType":"JSON","version":1,"id":8+i,"schema":doc.to_string()});
            routes.push(route(
                "GET",
                &format!("/subjects/{subject}/versions/1"),
                200,
                &body.to_string(),
            ));
        }
        root["references"] = Value::Array(refs);
        routes.push(route("GET", "/schemas/ids/7", 200, &root.to_string()));
        let m = serve(routes).await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        let input = br#"{"sibling":"QUJD","home":{"ssn":"QUJD","card":"QUJD","phone":"QUJD","public":"Berlin"}}"#;
        let d = dec
            .0
            .decode("t", &[(HEADER, Some(ID))], input, false)
            .await
            .unwrap()
            .unwrap();
        let mut paths = d.schema.unwrap().encrypted;
        if selective {
            paths.sort();
            assert_eq!(paths, ["home.card", "home.phone", "home.ssn", "sibling"]);
            assert_eq!(
                d.value,
                json!({"sibling":"<encrypted>","home":{"ssn":"<encrypted>","card":"<encrypted>","phone":"<encrypted>","public":"Berlin"}})
            );
        } else {
            assert_eq!(paths, ["$"], "{name}");
            assert_eq!(d.value, "<encrypted>");
        }
    }
}

#[tokio::test]
async fn mixed_rules_never_narrow_whole_side_protection() {
    for broad in ["ENCRYPT", "ENCRYPT_PAYLOAD"] {
        for disabled in [false, true] {
            let mut rules = [
                json!({"type":"ENCRYPT","tags":["PII"]}),
                json!({"type":broad,"disabled":disabled}),
            ];
            for _ in 0..2 {
                rules.reverse();
                let root =
                    json!({"schemaType":"JSON","schema":PII,"ruleSet":{"domainRules":rules}});
                let m = serve(vec![route("GET", "/schemas/ids/7", 200, &root.to_string())]).await;
                let dec = decoder(&m.url, DecodeAs::JsonSchema);
                let d = dec
                    .0
                    .decode(
                        "t",
                        &[(HEADER, Some(ID))],
                        br#"{"ssn":"QUJDQUJDQUJDQUJD","city":"Berlin"}"#,
                        false,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                if disabled {
                    assert_eq!(d.schema.unwrap().encrypted, ["ssn"]);
                    assert_eq!(d.value, json!({"ssn":"<encrypted>","city":"Berlin"}));
                } else {
                    assert_eq!(d.schema.unwrap().encrypted, ["$"]);
                    assert_eq!(d.value, "<encrypted>");
                }
            }
        }
    }
}

#[tokio::test]
async fn guid_references_use_configured_context_or_mask_on_identity_conflict() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let doc = json!({"properties":{"home":{"$ref":"address.json"},
        "sibling":{"confluent:tags":["PII"]},"city":{"type":"string"}}});
    let mut root = tagged("JSON", &doc.to_string());
    root["references"] = json!([{"name":"address.json","subject":"address","version":1}]);
    root["guid"] = json!(guid);
    let local =
        json!({"schemaType":"JSON", "schema":PII, "subject":":.other:address","id":8,"version":1});
    let default =
        json!({"schemaType":"JSON", "schema":"{}", "subject":"address","id":8,"version":1});
    let conflict =
        json!({"schemaType":"JSON","schema":"{}","guid":"02020202-0202-0202-0202-020202020202"});
    for id in [None, Some(7)] {
        root["id"] = json!(id);
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &root.to_string(),
            ),
            route(
                "GET",
                "/contexts/.other/schemas/ids/7",
                200,
                &conflict.to_string(),
            ),
            route(
                "GET",
                "/subjects/:.other:address/versions/1",
                200,
                &local.to_string(),
            ),
            route(
                "GET",
                "/subjects/address/versions/1",
                200,
                &default.to_string(),
            ),
        ])
        .await;
        let mut cfg = RegistryConfig::new(&m.url);
        cfg.context = ".other".into();
        let dec = Decoder::new(
            Some(Arc::new(RegistryClient::new(cfg).unwrap())),
            DecoderOptions::default(),
        )
        .unwrap();
        let input = br#"{"sibling":"QUJD","home":{"ssn":"QUJD"},"city":"Berlin"}"#;
        let d = dec
            .decode("t", &[(HEADER, Some([1_u8; 17]))], input, false)
            .await
            .unwrap()
            .unwrap();
        if id.is_none() {
            assert_eq!(
                d.value,
                json!({"sibling":"<encrypted>","home":{"ssn":"<encrypted>"},"city":"Berlin"})
            );
            assert_eq!(d.schema.unwrap().context.as_deref(), Some(".other"));
        } else {
            assert_eq!(d.value, "<encrypted>");
            let schema = d.schema.unwrap();
            assert_eq!(schema.encrypted, ["$"]);
            assert_eq!(schema.id, None);
            assert!(
                dec.take_warnings()
                    .join(" ")
                    .contains("registry context and schema identity")
            );
        }
        assert!(
            !m.recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.starts_with("GET /subjects/address/"))
        );
    }
}

#[tokio::test]
async fn encrypted_field_paths_stay_in_metadata_not_unescaped_diagnostics() {
    let name = "private\n\r\x1b[31m";
    let doc = json!({"properties":{(name):{"confluent:tags":["PII"]}}});
    let body = tagged("JSON", &doc.to_string());
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let dec = decoder(&m.url, DecodeAs::JsonSchema);
    let payload = json!({(name):"QUJD"}).to_string();
    let d = dec
        .0
        .decode("t", &[(HEADER, Some(ID))], payload.as_bytes(), false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.schema.unwrap().encrypted, [name]);
    let warnings = dec.0.take_warnings().join(" ");
    assert!(
        warnings.contains("private") && !warnings.chars().any(char::is_control),
        "{warnings:?}"
    );
    let enc = kaf_core::record_codec::RecordEncoder::new(None, "t", Default::default())
        .await
        .unwrap();
    let mut r = kaf_core::record::ProduceRecord {
        value: Some(Bytes::from_static(b"{}")),
        ..Default::default()
    };
    let info = kaf_core::record::decode::SchemaInfo {
        encrypted: vec![format!("map[{name}].ssn")],
        ..Default::default()
    };
    let err = enc
        .encode("t", &mut r, None, Some(&info))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("cannot decrypt")
            && !err.contains("private")
            && !err.chars().any(char::is_control),
        "{err:?}"
    );
}

fn validator(url: &str) -> Encoder {
    Encoder::new(
        client(url),
        EncoderOptions {
            validate: true,
            ..Default::default()
        },
    )
}

fn assert_validation(enc: &Encoder, schema: &kaf_core::codec::EncodeSchema, protected: bool) {
    let err = enc
        .encode(schema, &json!({"ssn":"QUJD"}))
        .unwrap_err()
        .to_string();
    assert_eq!(err.contains("protected input"), protected, "{err}");
    assert_eq!(err.contains("QUJD"), !protected, "{err}");
}

#[tokio::test]
async fn only_enabled_encryption_rules_trigger_protection() {
    for (rule, protected) in [
        (
            json!({"type":"ENCRYPT","disabled":true,"tags":["PII"]}),
            false,
        ),
        (json!({"type":"ENCRYPT_PAYLOAD","disabled":true}), false),
        (json!({"type":"CEL","tags":["PII"]}), false),
        (json!({"type":"ENCRYPT"}), true),
    ] {
        let body = json!({"schemaType":"JSON","schema":PII,"ruleSet":{"domainRules":[rule]}});
        let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
        let dec = decoder(&m.url, DecodeAs::JsonSchema);
        let input = json!({"ssn":"QUJDQUJDQUJDQUJD"});
        let d = dec
            .0
            .decode(
                "t",
                &[(HEADER, Some(ID))],
                input.to_string().as_bytes(),
                false,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            d.value,
            if protected {
                json!("<encrypted>")
            } else {
                input
            }
        );
        assert_eq!(d.schema.unwrap().encrypted.is_empty(), !protected);
        let enc = validator(&m.url);
        let schema = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        assert_validation(&enc, &schema, protected);
    }
}

#[tokio::test]
async fn file_rule_or_denied_post_registration_lookup_protects_input() {
    for (status, local) in [(403, false), (200, true), (200, false)] {
        let body = json!({"schemaType":"JSON","schema":PII,"id":7,"subject":"t-value","version":1})
            .to_string();
        let response = if status == 403 {
            r#"{"error_code":403,"message":"denied"}"#
        } else {
            &body
        };
        let m = serve(vec![
            route("GET", "/schemas/ids/7", status, response),
            route("POST", "/subjects/t-value/versions", 200, r#"{"id":7}"#),
            route("POST", "/subjects/t-value", 200, &body),
        ])
        .await;
        let enc = validator(&m.url);
        let mut file = NewSchema::new(SchemaType::Json, PII);
        if local {
            file.rule_set = Some(tagged("JSON", PII)["ruleSet"].clone());
        }
        for register in [true, false] {
            let schema = enc
                .from_file("t", &file, None, register, false, None)
                .await
                .unwrap();
            assert_validation(&enc, &schema, local || (register && status == 403));
        }
    }
}

#[tokio::test]
async fn guid_identity_and_encode_framing_errors_are_not_input_errors() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
    let mut body = tagged("JSON", PII);
    for wrong in ["02020202-0202-0202-0202-020202020202", "not-a-guid"] {
        body["guid"] = json!(wrong);
        let m = serve(vec![route(
            "GET",
            &format!("/schemas/guids/{guid}"),
            200,
            &body.to_string(),
        )])
        .await;
        let enc = Encoder::new(
            client(&m.url),
            EncoderOptions {
                placement: IdPlacement::Header,
                ..Default::default()
            },
        );
        let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid or mismatched schema GUID"),
            "{err}"
        );
        let dec = decoder(&m.url, DecodeAs::Auto);
        let d = dec
            .0
            .decode(
                "t",
                &[(HEADER, Some([1u8; 17]))],
                br#"{"ssn":"QUJDQUJDQUJDQUJD","city":"Berlin"}"#,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.value, "<encrypted>");
        assert_eq!(d.schema.unwrap().encrypted, ["$"]);
    }
    body["guid"] = json!(guid);
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    for (placement, expected) in [
        (IdPlacement::Prefix, "schema has no ID"),
        (IdPlacement::Header, "schema has no valid GUID"),
    ] {
        let enc = Encoder::new(
            client(&m.url),
            EncoderOptions {
                placement,
                ..Default::default()
            },
        );
        let mut schema = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        schema.info.id = None;
        schema.info.guid = Some("not-a-guid".into());
        let err = enc
            .encode(&schema, &json!({"ssn":"QUJDQUJDQUJDQUJD"}))
            .unwrap_err();
        assert!(
            matches!(err,kaf_core::codec::CodecError::Usage(ref msg) if msg == expected),
            "{err}"
        );
    }
}

#[tokio::test]
async fn verified_guid_preserves_rules_and_tags_from_both_endpoints() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
    let schema = json!({"title":"User","properties":{"ssn":{"$ref":"id.json"},"card":{"confluent:tags":["PII"]}}});
    let base = json!({"guid":guid,"id":7,"schemaType":"JSON","schema":schema.to_string(),
        "references":[{"name":"id.json","subject":"id","version":1}]});
    let dep = json!({"subject":"id","id":8,"version":1,"schemaType":"JSON","schema":r#"{"type":"string"}"#});
    let mut tagged = base.clone();
    tagged["metadata"] = json!({"tags":{"User.ssn":["PII"]}});
    let mut ruled = base.clone();
    ruled["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]});
    for conflict in [None, Some("protection metadata"), Some("encryption rules")] {
        let (mut a, mut b) = (tagged.clone(), ruled.clone());
        match conflict {
            Some("protection metadata") => b["metadata"] = json!({}),
            Some(_) => a["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}),
            None => {}
        }
        for (src, dst) in [(&a, &b), (&b, &a)] {
            let m = serve(vec![
                route(
                    "GET",
                    &format!("/schemas/guids/{guid}"),
                    200,
                    &src.to_string(),
                ),
                route("GET", "/schemas/ids/7", 200, &dst.to_string()),
                route("GET", "/subjects/id/versions/1", 200, &dep.to_string()),
            ])
            .await;
            let enc = Encoder::new(
                client(&m.url),
                EncoderOptions {
                    placement: IdPlacement::Header,
                    ..Default::default()
                },
            );
            let resolved = enc.resolve("t", &selector, false, None).await;
            let dec = decoder(&m.url, DecodeAs::Auto);
            let d = dec
                .0
                .decode(
                    "t",
                    &[(HEADER, Some([1u8; 17]))],
                    br#"{"ssn":"QUJD","card":"QUJD","city":"Berlin"}"#,
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            let meta = d.schema.unwrap();
            if let Some(reason) = conflict {
                let err = resolved.unwrap_err();
                assert!(
                    err.to_string().contains(&format!("conflicting {reason}")),
                    "{err}"
                );
                assert_eq!(d.value, "<encrypted>");
                assert_eq!(meta.encrypted, ["$"]);
                assert_eq!(meta.id, None);
                assert!(
                    dec.0
                        .take_warnings()
                        .join(" ")
                        .contains("registry context and schema identity")
                );
            } else {
                resolved.unwrap();
                assert_eq!(
                    d.value,
                    json!({"ssn":"<encrypted>","card":"<encrypted>","city":"Berlin"})
                );
                let mut paths = meta.encrypted;
                paths.sort();
                assert_eq!(paths, ["card", "ssn"]);
                assert_eq!(meta.id, Some(7));
            }
        }
    }
}

#[tokio::test]
async fn guid_to_id_keeps_protection_from_either_lookup() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let mut protected = tagged("JSON", PII);
    protected["guid"] = json!(guid);
    protected["id"] = json!(7);
    let public = json!({"schemaType":"JSON","schema":PII,"guid":guid,"id":7});
    for (source, dest) in [(&protected, &public), (&public, &protected)] {
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &source.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &dest.to_string()),
        ])
        .await;
        let enc = validator(&m.url);
        let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
        let schema = enc.resolve("t", &selector, false, None).await.unwrap();
        assert_validation(&enc, &schema, true);
    }
    protected["guid"] = json!("not-a-guid");
    let m = serve(vec![route(
        "GET",
        "/schemas/ids/7",
        200,
        &protected.to_string(),
    )])
    .await;
    for placement in [IdPlacement::Header, IdPlacement::PrefixGuid] {
        let enc = Encoder::new(
            client(&m.url),
            EncoderOptions {
                placement,
                ..Default::default()
            },
        );
        let err = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("invalid schema GUID") && !err.contains("protected input"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn protected_input_diagnostics_cover_guid_lookup_registration_and_physical_input() {
    let guid = "01010101-0101-0101-0101-010101010101";
    for (ty, text, value) in [
        (SchemaType::Json, PII, json!({"ssn":"QUJD"})),
        (SchemaType::Avro, AVRO, json!({"ssn":{"invalid":"QUJD"}})),
        (
            SchemaType::Protobuf,
            PROTO,
            json!({"ssn":{"invalid":"QUJD"}}),
        ),
    ] {
        let mut body = tagged(ty.registry_name(), text);
        body["id"] = json!(7);
        body["guid"] = json!(guid);
        body["subject"] = json!("t-value");
        body["version"] = json!(1);
        let body = body.to_string();
        let m = serve(vec![
            route("GET", &format!("/schemas/guids/{guid}"), 200, &body),
            route("GET", "/schemas/ids/7", 200, &body),
            route("POST", "/subjects/t-value", 200, &body),
            route("POST", "/subjects/t-value/versions", 200, &body),
        ])
        .await;
        let enc = Encoder::new(
            client(&m.url),
            EncoderOptions {
                placement: IdPlacement::Header,
                validate: true,
                ..Default::default()
            },
        );
        let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
        let file = NewSchema::new(ty, text);
        for schema in [
            enc.resolve("t", &selector, false, None).await.unwrap(),
            enc.from_file("t", &file, None, false, false, None)
                .await
                .unwrap(),
            enc.from_file("t", &file, None, true, false, None)
                .await
                .unwrap(),
        ] {
            for err in [
                enc.encode(&schema, &value).unwrap_err(),
                enc.encode_json(&schema, b"QUJD", AvroJson::Plain)
                    .unwrap_err(),
            ] {
                let diag = err.to_string();
                assert!(
                    diag.contains("protected input") && !diag.contains("QUJD"),
                    "{diag}"
                );
            }
        }
    }
}
