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
    decoder_with(client(url), mode)
}

fn decoder_with(registry: Arc<RegistryClient>, mode: DecodeAs) -> SchemaDecoder {
    SchemaDecoder(Arc::new(
        Decoder::new(
            Some(registry),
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
        assert_eq!(info.guid, None);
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
async fn field_encryption_masks_payload_and_diagnostics_on_failure() {
    let body = tagged("JSON", PII);
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    for (header, reason) in [
        (ID, "protected payload"),
        (&[0, 0, 0, 0, 7, 0][..], "unexpected bytes after"),
    ] {
        check_failure(
            &m.url,
            DecodeAs::JsonSchema,
            header,
            br#"{"ssn":"QUJD"}"#,
            reason,
        )
        .await;
    }
}

#[tokio::test]
async fn dynamic_protobuf_any_values_do_not_escape_static_masks() {
    let text = r#"syntax="proto3"; import "confluent/meta.proto"; import "google/protobuf/any.proto";
        message Envelope { google.protobuf.Any item = 1; repeated google.protobuf.Any many = 2;
            map<string, google.protobuf.Any> by_name = 3; string city = 4; }
        message User { string ssn = 1 [(confluent.field_meta).tags = "PII"]; }"#;
    let body = tagged("PROTOBUF", text);
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let enc = validator(&m.url);
    let schema = enc
        .resolve("t", &SchemaSelector::Id(7), false, Some("Envelope"))
        .await
        .unwrap();
    let item = json!({"@type":"type.googleapis.com/User","ssn":"QUJD"});
    let wire = enc
        .encode(
            &schema,
            &json!({"item":item,"many":[item],"byName":{"x":item},"city":"Berlin"}),
        )
        .unwrap();
    let dec = decoder(&m.url, DecodeAs::Protobuf);
    let result = dec
        .0
        .decode("t", &[] as &[(&str, Option<&[u8]>)], &wire.bytes, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.value,
        json!({"item":"<encrypted>","many":["<encrypted>"],"byName":{"x":"<encrypted>"},"city":"Berlin"})
    );
    let mut paths = result.schema.unwrap().encrypted;
    paths.sort();
    assert_eq!(paths, ["byName[x]", "item", "many[0]"]);

    // Unknown, malformed and recursively packed Any payloads must not be
    // unpacked at all, even if a public sibling can be shown.
    let opaque = dec
        .0
        .decode(
            "t",
            &[(HEADER, Some([0, 0, 0, 0, 7, 0]))],
            b"\x0a\x04\x0a\x02/x\x12\x04\x0a\x02/x\x1a\x09\x0a\x01k\x12\x04\x0a\x02/x\x22\x06Berlin",
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opaque.value["city"], "Berlin");
    assert_eq!(opaque.value["item"], "<encrypted>");
    assert_eq!(opaque.value["byName"]["k"], "<encrypted>");
    assert_eq!(opaque.value["many"][0], "<encrypted>");
    let mut paths = opaque.schema.unwrap().encrypted;
    paths.sort();
    assert_eq!(paths, ["byName[k]", "item", "many[0]"]);

    // [0,0] names Envelope.ByNameEntry in the descriptor pool, not a
    // selectable writer. Its value would otherwise bypass Envelope's mask.
    let entry = b"\x0a\x01x\x12\x0f\x0a\x05/User\x12\x06\x0a\x04QUJD";
    check_failure(
        &m.url,
        DecodeAs::Protobuf,
        &[0, 0, 0, 0, 7, 4, 0, 0],
        entry,
        "synthetic map entry",
    )
    .await;
}

#[tokio::test]
async fn protected_extensions_and_unresolved_protobuf_tags_mask_the_whole_side() {
    let extensions = r#"syntax="proto2"; import "confluent/meta.proto"; import "google/protobuf/any.proto";
        message Envelope { optional google.protobuf.Any item = 1; repeated Envelope nested = 2; extensions 100 to max; }
        extend Envelope { optional string ssn = 100 [(confluent.field_meta).tags="PII"];
            optional google.protobuf.Any packed = 101; }
        message User { optional string ssn = 1 [(confluent.field_meta).tags="PII"]; }"#;
    let unrelated = r#"syntax="proto3"; import "google/protobuf/any.proto";
        message User { string ssn = 1; } message Other { google.protobuf.Any item = 1; }"#;
    for (doc, input) in [
        (extensions, &b"\xa2\x06\x04QUJD"[..]),
        (extensions, &b"\x12\x07\xa2\x06\x04QUJD"[..]),
        (
            extensions,
            &b"\xaa\x06\x0f\x0a\x05/User\x12\x06\x0a\x04QUJD"[..],
        ),
        (unrelated, &b"\x0a\x04QUJD"[..]),
    ] {
        let m = serve(vec![route(
            "GET",
            "/schemas/ids/7",
            200,
            &tagged("PROTOBUF", doc).to_string(),
        )])
        .await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        let d = dec
            .0
            .decode("t", &[(HEADER, Some([0, 0, 0, 0, 7, 0]))], input, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.value, "<encrypted>");
        assert_eq!(d.schema.unwrap().encrypted, ["$"]);
        let warnings = dec.0.take_warnings().join(" ");
        assert!(!warnings.contains("cannot prepare"), "{warnings}");
        assert_eq!(
            warnings.contains("protected payload failed"),
            doc == extensions,
            "{warnings}"
        );
    }
}

#[tokio::test]
async fn json_metadata_paths_follow_references_compositions_and_arrays() {
    let writer = json!({"title":"User","properties":{"ssn":{},"card":{"confluent:tags":["PII"]},
        "home":{"$ref":"address.json"},"visits":{"items":{"allOf":[{"$ref":"address.json"}]}}}});
    let addr = json!({"schemaType":"JSON","id":8,"subject":"address","version":1,"schema":r#"{"properties":{"ssn":{},"city":{}}}"#});
    for tags in [
        json!(["PUBLIC"]),
        json!([7]),
        json!("PII"),
        json!(["PII", 7]),
    ] {
        let malformed = tags != json!(["PUBLIC"]);
        let mut writer = writer.clone();
        writer["properties"]["extra"] = json!({"confluent:tags":tags});
        let mut root = tagged("JSON", &writer.to_string());
        root["references"] = json!([{"name":"address.json","subject":"address","version":1}]);
        root["metadata"] =
            json!({"tags":{"$.ssn":["PII"],"$.home.ssn":["PII"],"$.visits.ssn":["PII"]}});
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &root.to_string()),
            route(
                "GET",
                "/subjects/address/versions/1",
                200,
                &addr.to_string(),
            ),
        ])
        .await;
        let dec = decoder(&m.url, DecodeAs::JsonSchema);
        let input = br#"{"ssn":"QUJD","card":"QUJD","home":{"ssn":"QUJD","city":"Berlin"},"visits":[{"ssn":"QUJD"}],"extra":"public"}"#;
        let result = dec
            .0
            .decode("t", &[(HEADER, Some(ID))], input, false)
            .await
            .unwrap()
            .unwrap();
        let mut paths = result.schema.unwrap().encrypted;
        if malformed {
            assert_eq!(result.value, "<encrypted>");
            assert_eq!(paths, ["$"]);
        } else {
            assert_eq!(
                result.value,
                json!({"ssn":"<encrypted>","card":"<encrypted>","home":{"ssn":"<encrypted>","city":"Berlin"},"visits":[{"ssn":"<encrypted>"}],"extra":"public"})
            );
            paths.sort();
            assert_eq!(paths, ["card", "home.ssn", "ssn", "visits[0].ssn"]);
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
    for (text, denied) in [(PII, false), (PII, true), ("invalid JSON Schema", false)] {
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
        if denied {
            versions.responses.swap(0, 1);
        }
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
            assert_eq!(schema.subject.as_deref(), (!denied).then_some("t-value"));
            assert_eq!(schema.version, (!denied).then_some(3));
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
async fn json_reference_aliases_are_bindings_not_extra_fetches() {
    let private = json!({"subject":"private","id":8,"version":1,"schemaType":"JSON","schema":r#"{"type":"string","confluent:tags":["PII"]}"#});
    let public = json!({"subject":"public","id":9,"version":1,"schemaType":"JSON","schema":r#"{"type":"string"}"#});
    for (name, second, omit_type, ambiguous) in [
        ("dir/secret.json", "other.json", false, false),
        ("dir/secret.json", "secret.json", false, true),
        ("dir/secret.json", "secret.json", true, true),
        ("dir/secret.json", "other.json", true, true),
        (
            "HTTPS://example.org/secret.json",
            "secret.json",
            false,
            true,
        ),
        ("dir/./secret.json", "secret.json", false, true),
        ("./v1:private/secret.json", "secret.json", false, true),
    ] {
        let mut private = private.clone();
        if omit_type {
            private.as_object_mut().unwrap().remove("schemaType");
        }
        let doc =
            json!({"properties":{"a":{"$ref":"alias.json"},"b":{"$ref":name},"c":{"$ref":second}}});
        let mut writer = tagged("JSON", &doc.to_string());
        writer["references"] = json!([{"name":"alias.json","subject":"private","version":1},
            {"name":"alias.json","subject":"private","version":1},
            {"name":name,"subject":"private","version":1},{"name":second,"subject":"public","version":1}]);
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
            route(
                "GET",
                "/subjects/private/versions/1",
                200,
                &private.to_string(),
            ),
            route(
                "GET",
                "/subjects/public/versions/1",
                200,
                &public.to_string(),
            ),
        ])
        .await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        let result = dec
            .0
            .decode(
                "t",
                &[(HEADER, Some(ID))],
                br#"{"a":"QUJD","b":"QUJD","c":"Berlin"}"#,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        if ambiguous {
            assert_eq!(result.value, "<encrypted>", "{name}");
            assert_eq!(result.schema.unwrap().encrypted, ["$"]);
        } else {
            assert_eq!(
                result.value,
                json!({"a":"<encrypted>","b":"<encrypted>","c":"Berlin"})
            );
        }
        assert_eq!(
            m.recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.contains("/subjects/private/versions/1"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn excessive_reference_graphs_fail_before_expanding_aliases() {
    for (count, fetches) in [(1025, 0), (16, 1)] {
        let mut writer = tagged("JSON", PII);
        writer["references"] = Value::Array(
            (0..count)
                .map(|i| json!({"name":format!("dep-{i}"),"subject":"dep","version":1}))
                .collect(),
        );
        let dep = json!({"subject":"dep","id":8,"version":1,"schemaType":"JSON",
            "schema":json!({"description":"x".repeat(512*1024)}).to_string()});
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
            route("GET", "/subjects/dep/versions/1", 200, &dep.to_string()),
        ])
        .await;
        let enc = validator(&m.url);
        let err = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("expanded bytes"), "{err}");
        assert_eq!(m.recorded.requests.lock().unwrap().len(), fetches + 1);
        check_failure(
            &m.url,
            DecodeAs::JsonSchema,
            ID,
            br#"{"ssn":"QUJD"}"#,
            "cannot prepare protected writer",
        )
        .await;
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
    for (id, status) in [(None, 200), (Some(7), 200), (Some(7), 403)] {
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
                status,
                &if status == 403 {
                    r#"{"error_code":403,"message":"denied"}"#.to_string()
                } else {
                    conflict.to_string()
                },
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
        let reg = Arc::new(RegistryClient::new(cfg).unwrap());
        let dec = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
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
            let enc = Encoder::new(
                reg,
                EncoderOptions {
                    placement: IdPlacement::Header,
                    ..Default::default()
                },
            );
            let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
            let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
            if status == 403 {
                assert!(err.to_string().contains("403"), "{err}");
            }
            assert!(
                !m.recorded
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|r| r.starts_with("GET /subjects/"))
            );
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
    let dep = json!({"subject":"id","id":8,"version":1,"schemaType":"JSON","schema":r#"{"type":"string"}"#});
    for reference in [true, false] {
        let mut schema = json!({"title":"User","properties":{"ssn":{"type":"string"},"card":{"confluent:tags":["PII"]},"city":{"type":"string"}}});
        let mut base = json!({"guid":guid,"id":7,"schemaType":"JSON"});
        if reference {
            schema["properties"]["ssn"] = json!({"$ref":"id.json"});
            base["references"] = json!([{"name":"id.json","subject":"id","version":1}]);
        }
        base["schema"] = json!(schema.to_string());
        for conflict in [
            None,
            Some("protection metadata"),
            Some("encryption rules"),
            Some("protected schemas"),
            Some("reference version"),
            Some("format"),
        ] {
            let (mut a, mut b) = (base.clone(), base.clone());
            a["metadata"] = json!({"tags":{"User.ssn":["PII"]}});
            b["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]});
            match conflict {
                Some("protection metadata") => b["metadata"] = json!({}),
                Some("encryption rules") => {
                    a["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]})
                }
                Some("reference version") => {
                    b["references"] = json!([{"name":"id.json","subject":"id","version":2}]);
                }
                Some("format") => b["schemaType"] = json!("AVRO"),
                Some(_) => {
                    let mut extra = schema.clone();
                    extra["properties"]["city"]["confluent:tags"] = json!(["PII"]);
                    b["schema"] = json!(extra.to_string());
                }
                None => {}
            }
            for (src, dst) in [(&a, &b), (&b, &a)] {
                let mut version = dst.clone();
                version["subject"] = json!("s");
                version["version"] = json!(1);
                let m = serve(vec![
                    route(
                        "GET",
                        &format!("/schemas/guids/{guid}"),
                        200,
                        &src.to_string(),
                    ),
                    route("GET", "/schemas/ids/7", 200, &dst.to_string()),
                    route("GET", "/subjects/id/versions/1", 200, &dep.to_string()),
                    route(
                        "GET",
                        "/subjects/s/versions/latest",
                        200,
                        &version.to_string(),
                    ),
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
                for sel in [
                    &selector,
                    &SchemaSelector::Id(7),
                    &SchemaSelector::parse("s", None).unwrap(),
                ] {
                    let resolved = enc.resolve("t", sel, false, None).await;
                    if let Some(reason) = conflict {
                        let reason = match reason {
                            "reference version" | "format" => "protected schemas or references",
                            reason => reason,
                        };
                        let err = resolved.unwrap_err();
                        assert!(
                            err.to_string().contains(&format!("conflicting {reason}")),
                            "{err}"
                        );
                    } else {
                        let bad = enc
                            .encode(&resolved.unwrap(), &json!({"city":{"secret":"QUJD"}}))
                            .unwrap_err();
                        assert!(
                            bad.to_string().contains("protected input")
                                && !bad.to_string().contains("QUJD"),
                            "{bad}"
                        );
                    }
                }
                let guid_header = &[1u8; 17][..];
                for order in [[ID, guid_header, ID], [guid_header, ID, guid_header]] {
                    let dec = decoder(&m.url, DecodeAs::Auto);
                    for header in order {
                        let d = dec
                            .0
                            .decode(
                                "t",
                                &[(HEADER, Some(header))],
                                br#"{"ssn":"QUJD","card":"QUJD","city":"Berlin"}"#,
                                false,
                            )
                            .await
                            .unwrap()
                            .unwrap();
                        let meta = d.schema.unwrap();
                        if conflict.is_some() {
                            assert_eq!(d.value, "<encrypted>");
                            assert_eq!(meta.encrypted, ["$"]);
                            assert_eq!(meta.id, (header == ID).then_some(7));
                            assert_eq!(
                                meta.guid.as_deref(),
                                (header == guid_header).then_some(guid)
                            );
                        } else {
                            assert_eq!(
                                d.value,
                                json!({"ssn":"<encrypted>","card":"<encrypted>","city":"Berlin"})
                            );
                            let mut paths = meta.encrypted;
                            paths.sort();
                            assert_eq!(paths, ["card", "ssn"]);
                            assert_eq!(meta.id, Some(7));
                            assert_eq!(meta.guid.as_deref(), Some(guid));
                        }
                    }
                    if conflict.is_some() {
                        assert!(
                            dec.0
                                .take_warnings()
                                .join(" ")
                                .contains("registry context and schema identity")
                        );
                    }
                }
            }
        }
    }
}

const G: &str = "01010101-0101-0101-0101-010101010101";
const GUID_HEADER: &[u8] = &[1; 17];

#[tokio::test]
async fn json_null_and_canonical_protobuf_wrappers_require_payload_masks() {
    let wrapper = r#"syntax="proto3"; import "google/protobuf/wrappers.proto";
        message Envelope { google.protobuf.StringValue ssn = 1; }"#;
    let inline = r#"syntax="proto3"; package google.protobuf; import "confluent/meta.proto";
        message StringValue { string value = 1 [(confluent.field_meta).tags = "PII"]; }"#;
    let nested = format!("{inline} message Envelope {{ StringValue ssn = 1; string name = 2; }}");
    for (mode, ty, doc, path, input, header) in [
        (
            DecodeAs::Protobuf,
            "PROTOBUF",
            nested.as_str(),
            "",
            &b"\x0a\x08\x0a\x06secret\x12\x03Ada"[..],
            &[0, 0, 0, 0, 7, 2, 2][..],
        ),
        (
            DecodeAs::Protobuf,
            "PROTOBUF",
            inline,
            "",
            &b"\x0a\x06secret"[..],
            &[0, 0, 0, 0, 7, 0][..],
        ),
        (DecodeAs::JsonSchema, "JSON", PII, "$", &b"null"[..], ID),
        (
            DecodeAs::Protobuf,
            "PROTOBUF",
            wrapper,
            "google.protobuf.StringValue.value",
            &b"\x0a\x08\x0a\x06secret"[..],
            &[0, 0, 0, 0, 7, 0][..],
        ),
    ] {
        let mut writer = tagged(ty, doc);
        if !path.is_empty() {
            writer["metadata"] = json!({"tags":{(path):["PII"]}});
        }
        let m = serve(vec![route(
            "GET",
            "/schemas/ids/7",
            200,
            &writer.to_string(),
        )])
        .await;
        let dec = decoder(&m.url, mode);
        let d = dec
            .0
            .decode("t", &[(HEADER, Some(header))], input, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.value, "<encrypted>");
        assert_eq!(d.schema.unwrap().encrypted, ["$"]);
    }
}

#[tokio::test]
async fn first_record_masks_both_sides_when_either_identifies_the_protected_writer() {
    use kaf_core::record::{
        Record, TimestampType,
        format::{DecodedRecord, to_jsonl},
    };
    let global = json!({"schemaType":"JSON","schema":"{}","guid":G});
    let mut numeric = global.clone();
    numeric["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
    let m = serve(vec![
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        ),
        route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
    ])
    .await;
    // A fresh decoder per direction: neither side can rely on an earlier record.
    for (key, value) in [(GUID_HEADER, ID), (ID, GUID_HEADER)] {
        let record = Record {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            timestamp: 0,
            timestamp_type: TimestampType::Create,
            key: Some(Bytes::from_static(br#"{"ssn":"private"}"#)),
            value: Some(Bytes::from_static(br#"{"city":"private"}"#)),
            headers: vec![
                Header::new(wire::KEY_SCHEMA_ID_HEADER, Some(Bytes::from_static(key))),
                Header::new(HEADER, Some(Bytes::from_static(value))),
            ],
        };
        let decoded = DecodedRecord::decode(record, &decoder(&m.url, DecodeAs::Auto)).await;
        let line = to_jsonl(&decoded, false);
        assert!(!line.contains("private"), "{line}");
        let row: Value = serde_json::from_str(&line).unwrap();
        for side in ["key", "value"] {
            assert_eq!(row[side], "<encrypted>");
            assert_eq!(row[format!("{side}_schema")]["encrypted"], json!(["$"]));
        }
    }
}

#[tokio::test]
async fn import_protects_guid_first_and_numeric_frames_when_rules_are_dropped() {
    let backup = tempfile::tempdir().unwrap();
    let dir = backup.path().join("s");
    std::fs::create_dir(&dir).unwrap();
    let file = json!({"subject":"s","version":1,"id":42,"schema_type":"json","schema":PII,
        "rule_set":{"domainRules":[{"name":"enc","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD","kind":"TRANSFORM"}]}});
    std::fs::write(dir.join("v1.json"), file.to_string()).unwrap();
    let writer = json!({"schemaType":"JSON","schema":PII,"guid":G});
    #[derive(PartialEq)]
    enum Outcome {
        Existing,
        Registered,
        Removed,
    }
    use Outcome::{Existing, Registered, Removed};
    for (outcome, inspection) in [
        (Existing, "none"),
        (Registered, "none"),
        (Existing, "before"),
        (Registered, "before"),
        (Removed, "before"),
        (Existing, "after"),
        (Registered, "after"),
        (Removed, "after"),
    ] {
        let existing = outcome == Existing;
        // In the split replies only a direct numeric read supplies the GUID.
        // The global GET never includes an ID, and import never sees a rule
        // outside the submitted file, even when version recovery fails.
        let mut version =
            json!({"subject":"s","version":1,"id":7,"schemaType":"JSON","schema":PII});
        if inspection == "none" {
            version["guid"] = json!(G);
        }
        let registered = if inspection == "none" {
            version.clone()
        } else {
            json!({"id":7})
        };
        let mut lookup = if existing {
            route("POST", "/subjects/s", 200, &version.to_string())
        } else {
            route(
                "POST",
                "/subjects/s",
                404,
                r#"{"error_code":40401,"message":"Subject not found"}"#,
            )
        };
        // After an ID-only success, a denied lookup leaves the version
        // unknown. A second 40401 proves the subject disappeared. Neither
        // permits exposing the original data through the registered ID.
        if outcome == Registered && inspection != "none" {
            lookup.responses.push_back((
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            ));
        }
        let m = serve(vec![
            lookup,
            route("POST", "/subjects/s/versions", 200, &registered.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &writer.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
        ])
        .await;
        let registry = client(&m.url);
        let dec = decoder_with(registry.clone(), DecodeAs::Auto);
        if inspection == "before" {
            registry.schema_by_id(".", 7).await.unwrap();
        } else if inspection == "after" {
            let warm = dec
                .0
                .decode(
                    "t",
                    &[(HEADER, Some(GUID_HEADER))],
                    br#"{"ssn":"private-123456789"}"#,
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(warm.value["ssn"], "private-123456789");
        }
        let imported =
            kaf_core::schema_transfer::import(&registry, None, backup.path(), false).await;
        if outcome == Removed {
            let err = imported.unwrap_err();
            assert!(
                err.to_string()
                    .contains("cannot verify registered writer for s"),
                "{err}"
            );
            assert!(err.to_string().contains("conflicting writers"), "{err}");
        } else {
            let rows = imported.unwrap();
            assert_eq!(
                rows[0].status,
                if existing { "exists" } else { "registered" }
            );
            assert_eq!(rows[0].id, Some(7));
            assert_eq!(
                rows[0].version,
                (existing || inspection == "none").then_some(1)
            );
        }
        let recover = !existing && inspection != "none";
        assert_eq!(
            m.recorded.count("POST", "/subjects/s"),
            1 + usize::from(recover)
        );
        if inspection == "after" {
            registry.schema_by_id(".", 7).await.unwrap();
        }
        for header in [GUID_HEADER, ID] {
            let d = dec
                .0
                .decode(
                    "t",
                    &[(HEADER, Some(header))],
                    br#"{"ssn":"private-123456789"}"#,
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(d.value, "<encrypted>");
            let info = d.schema.unwrap();
            assert_eq!(info.encrypted, ["$"]);
            assert_eq!(info.id, (header == ID).then_some(7));
        }
        let requests = m.recorded.requests.lock().unwrap();
        assert!(
            requests
                .iter()
                .any(|r| r.starts_with("POST /subjects/s ") && r.contains("ENCRYPT_PAYLOAD"))
        );
        assert_eq!(
            requests
                .iter()
                .any(|r| r.starts_with("POST /subjects/s/versions ")),
            !existing
        );
    }
}

#[tokio::test]
async fn a_denied_primary_lookup_cannot_downgrade_a_later_verified_alias() {
    let denied = (
        403,
        r#"{"error_code":403,"message":"denied"}"#.to_owned(),
        vec![],
    );
    let mut writer = tagged("JSON", PII);
    writer["guid"] = json!(G);
    writer["id"] = json!(7);
    for first in [ID, GUID_HEADER] {
        let mut numeric = route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            404,
            r#"{"error_code":40403,"message":"missing"}"#,
        );
        let mut global = route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &writer.to_string(),
        );
        let other = if first == ID {
            numeric.responses.push_front(denied.clone());
            GUID_HEADER
        } else {
            global.responses.push_front(denied.clone());
            ID
        };
        let m = serve(vec![
            numeric,
            global,
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
            route(
                "GET",
                "/schemas/ids/7/versions",
                200,
                r#"[{"subject":"t-value","version":3}]"#,
            ),
        ])
        .await;
        let mut config = RegistryConfig::new(&m.url);
        config.context = ".billing".into();
        let dec = Decoder::new(
            Some(Arc::new(RegistryClient::new(config).unwrap())),
            DecoderOptions::default(),
        )
        .unwrap();
        let read = |header: &'static [u8]| {
            let dec = &dec;
            async move {
                dec.decode("t", &[(HEADER, Some(header))], br#"{"ssn":"QUJD"}"#, false)
                    .await
                    .unwrap()
            }
        };
        assert!(read(first).await.is_none());
        assert_eq!(read(other).await.unwrap().value["ssn"], "<encrypted>");
        let masked = read(first).await.unwrap();
        assert_eq!(masked.value, "<encrypted>");
        let info = masked.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        if first == ID {
            assert_eq!(info.context.as_deref(), Some("."));
            assert_eq!(info.id, Some(7));
            assert_eq!(info.subject.as_deref(), Some("t-value"));
            assert_eq!(info.version, Some(3));
        } else {
            assert_eq!(info.id, None);
            assert_eq!(info.subject, None);
        }
    }
}

#[tokio::test]
async fn denied_id_is_masked_after_a_different_guid_uncovers_its_rule() {
    // The global writer's 7 belongs to another context. Verifying it teaches
    // us that the *local* 7 is protected, without making it an alias of G.
    let global = json!({"id":7,"guid":G,"schemaType":"JSON","schema":"{}"});
    let local = json!({"guid":"02020202-0202-0202-0202-020202020202",
        "schemaType":"JSON","schema":PII,"ruleSet":{"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}});
    for (mode, fallback) in [
        (DecodeAs::Auto, false),
        (DecodeAs::JsonSchema, false),
        (DecodeAs::Auto, true),
    ] {
        let mut numeric = route("GET", "/schemas/ids/7", 200, &local.to_string());
        let mut billing = route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            404,
            r#"{"error_code":40403,"message":"missing"}"#,
        );
        let first = if fallback { &mut billing } else { &mut numeric };
        first.responses.push_front((
            403,
            r#"{"error_code":403,"message":"denied"}"#.into(),
            vec![],
        ));
        let m = serve(vec![
            numeric,
            billing,
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
        ])
        .await;
        let mut config = RegistryConfig::new(&m.url);
        if fallback {
            config.context = ".billing".into();
        }
        let reg = Arc::new(RegistryClient::new(config).unwrap());
        let dec = decoder_with(reg.clone(), mode);
        let id = [Header::new(HEADER, Some(Bytes::from_static(ID)))];
        let guid = [Header::new(HEADER, Some(Bytes::from_static(GUID_HEADER)))];
        let private = br#"{"ssn":"private-123"}"#;
        dec.prepare("t", &id, private, false).await;
        assert!(dec.decode("t", &id, private, false).is_none());
        if fallback {
            // A 403 in .billing alone does not permit falling back to the
            // default context. Only the next lookup's 404 establishes that.
            reg.schema_by_id(".", 7).await.unwrap();
            assert!(dec.decode("t", &id, private, false).is_none());
        }
        let public = br#"{"city":"Berlin"}"#;
        dec.prepare("t", &guid, public, false).await;
        let d = dec.decode("t", &guid, public, false).unwrap();
        assert_eq!(d.json.get(), r#"{"city":"Berlin"}"#);
        let info = d.schema.unwrap();
        assert_eq!(info.guid.as_deref(), Some(G));
        assert_eq!((info.id, info.subject, info.version), (None, None, None));

        dec.prepare("t", &id, private, false).await;
        let d = dec.decode("t", &id, private, false).unwrap();
        assert_eq!(d.json.get(), r#""<encrypted>""#);
        let info = d.schema.unwrap();
        assert_eq!(info.format, "json");
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.context.as_deref(), Some("."));
        assert_eq!(info.id, Some(7));
        assert_eq!((info.guid, info.subject, info.version), (None, None, None));
        assert!(!dec.0.take_warnings().join(" ").contains("private-123"));
    }
}

#[tokio::test]
async fn rejected_registry_ids_cannot_discard_reported_protection() {
    let mut invalid = tagged("JSON", PII);
    invalid["id"] = json!(8);
    invalid["guid"] = json!(G);
    let m = serve(vec![route(
        "GET",
        "/schemas/ids/7",
        200,
        &invalid.to_string(),
    )])
    .await;
    check_failure(
        &m.url,
        DecodeAs::JsonSchema,
        ID,
        br#"{"ssn":"QUJD"}"#,
        "cannot verify protected writer schema",
    )
    .await;

    // Only the rejected global response reports encryption. Both the numeric
    // writer that led to it and a direct GUID frame must now be protected.
    invalid["id"] = json!(0);
    let local = json!({"schemaType":"JSON","schema":PII,"guid":G});
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &local.to_string()),
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &invalid.to_string(),
        ),
    ])
    .await;
    check_failure(
        &m.url,
        DecodeAs::JsonSchema,
        ID,
        br#"{"ssn":"QUJD"}"#,
        "cannot verify protected writer schema",
    )
    .await;
    let dec = decoder(&m.url, DecodeAs::Auto);
    let d = dec
        .0
        .decode(
            "t",
            &[(HEADER, Some(GUID_HEADER))],
            br#"{"ssn":"QUJD"}"#,
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.value, "<encrypted>");
    let info = d.schema.unwrap();
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!(info.guid.as_deref(), Some(G));
    assert_eq!((info.id, info.subject, info.version), (None, None, None));
}

#[tokio::test]
async fn confirmed_alias_masks_a_previous_failure_even_when_metadata_disagrees() {
    let mut global = tagged("JSON", PII);
    global["id"] = json!(7);
    global["metadata"] = json!({"tags":{"$.ssn":["PII"]}});
    let mut numeric = route(
        "GET",
        "/contexts/.billing/schemas/ids/7",
        403,
        r#"{"error_code":403,"message":"denied"}"#,
    );
    numeric.responses.push_back((
        404,
        r#"{"error_code":40403,"message":"missing"}"#.into(),
        vec![],
    ));
    let local = json!({"schemaType":"JSON","schema":PII,"guid":G,"metadata":{}});
    let m = serve(vec![
        numeric,
        route("GET", "/schemas/ids/7", 200, &local.to_string()),
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        ),
    ])
    .await;
    let mut config = RegistryConfig::new(&m.url);
    config.context = ".billing".into();
    let dec = Decoder::new(
        Some(Arc::new(RegistryClient::new(config).unwrap())),
        DecoderOptions::default(),
    )
    .unwrap();
    for (i, header) in [ID, GUID_HEADER, ID, GUID_HEADER].into_iter().enumerate() {
        let result = dec
            .decode(
                "t",
                &[(HEADER, Some(header))],
                br#"{"ssn":"clearly-private-123"}"#,
                false,
            )
            .await
            .unwrap();
        if i == 0 {
            assert!(result.is_none());
            continue;
        }
        let record = result.unwrap();
        assert_eq!(record.value, "<encrypted>");
        let info = record.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.context.as_deref(), Some("."));
        assert_eq!(info.id, (header == ID).then_some(7));
        assert_eq!(info.guid.as_deref(), (header == GUID_HEADER).then_some(G));
        assert_eq!((info.subject, info.version), (None, None));
    }
    let requests = m.recorded.requests.lock().unwrap();
    assert!(!requests.iter().any(|r| r.contains("/versions")));
}

#[tokio::test]
async fn divergent_selective_masks_upgrade_both_cached_aliases() {
    let doc = json!({"properties":{"card":{"confluent:tags":["PII"]},"ssn":{},"home":{"$ref":"address.json"}}});
    let mut root = tagged("JSON", &doc.to_string());
    root["references"] = json!([{"name":"address.json","subject":"address","version":1}]);
    root["guid"] = json!(G);
    let local =
        json!({"schemaType":"JSON","schema":PII,"subject":":.other:address","id":8,"version":1});
    for (different_context, qualified) in [(false, false), (true, false), (true, true)] {
        if qualified {
            root["references"][0]["subject"] = json!(":.other:address");
        }
        let mut numeric = root.clone();
        if !different_context {
            numeric["metadata"] = json!({"tags":{"$.ssn":["PII"]}});
        }
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &root.to_string(),
            ),
            route(
                "GET",
                "/contexts/.other/schemas/ids/7",
                404,
                r#"{"error_code":40403,"message":"missing"}"#,
            ),
            route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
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
                r#"{"schemaType":"JSON","schema":"{}","subject":"address","id":8,"version":1}"#,
            ),
        ])
        .await;
        for (one, two) in [(GUID_HEADER, ID), (ID, GUID_HEADER)] {
            let mut cfg = RegistryConfig::new(&m.url);
            if different_context {
                cfg.context = ".other".into();
            }
            let dec = Decoder::new(
                Some(Arc::new(RegistryClient::new(cfg).unwrap())),
                DecoderOptions::default(),
            )
            .unwrap();
            for (i, header) in [one, two, one, two].into_iter().enumerate() {
                let d = dec
                    .decode(
                        "t",
                        &[(HEADER, Some(header))],
                        br#"{"ssn":"A","card":"B","home":{"ssn":"C"}}"#,
                        false,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                if qualified {
                    assert_eq!(
                        d.value,
                        json!({"ssn":"A","card":"<encrypted>","home":{"ssn":"<encrypted>"}})
                    );
                } else if i == 0 {
                    assert_eq!(d.value["card"], "<encrypted>");
                    if one == GUID_HEADER && different_context {
                        assert_eq!(d.value["home"]["ssn"], "<encrypted>");
                    }
                    if one == GUID_HEADER && !different_context {
                        assert_eq!(d.value["ssn"], "A");
                    }
                } else {
                    assert_eq!(d.value, "<encrypted>");
                    assert_eq!(d.schema.unwrap().encrypted, ["$"]);
                }
            }
        }
    }
}

#[tokio::test]
async fn missing_id_and_transient_denials_cannot_downgrade_cached_aliases() {
    let input = br#"{"ssn":"QUJDQUJDQUJDQUJD","city":"Berlin"}"#;
    for (first, denied) in [
        (ID, false),
        (GUID_HEADER, false),
        (ID, true),
        (GUID_HEADER, true),
    ] {
        let mut numeric = json!({"schemaType":"JSON","schema":PII,"guid":G});
        let mut global = numeric.clone();
        let other = if first == ID { GUID_HEADER } else { ID };
        let protected = if denied { other } else { ID };
        let rules = tagged("JSON", PII)["ruleSet"].clone();
        if protected == ID {
            numeric["ruleSet"] = rules;
        } else {
            global["ruleSet"] = rules;
        }
        if denied {
            global["id"] = json!(7);
        }
        let mut a = route("GET", "/schemas/ids/7", 200, &numeric.to_string());
        let mut b = route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        );
        if denied {
            let endpoint = if first == ID { &mut b } else { &mut a };
            endpoint.responses.push_front((
                403,
                r#"{"error_code":403,"message":"denied"}"#.into(),
                vec![],
            ));
        }
        let m = serve(vec![a, b]).await;
        let dec = decoder(&m.url, DecodeAs::Auto);
        for (i, header) in [first, other, first, other].into_iter().enumerate() {
            let d = dec
                .0
                .decode("t", &[(HEADER, Some(header))], input, false)
                .await
                .unwrap()
                .unwrap();
            let info = d.schema.unwrap();
            if header == GUID_HEADER && !denied {
                assert_eq!(info.id, None);
            }
            if i == 0 && first != protected {
                assert_eq!(d.value["ssn"], "QUJDQUJDQUJDQUJD");
            } else {
                assert!(!d.value.to_string().contains("QUJD"), "{i}: {}", d.value);
                assert!(!info.encrypted.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn file_subject_and_registration_use_all_supplied_protection_evidence() {
    let file = NewSchema::new(SchemaType::Json, PII);
    for only in [
        "registration",
        "numeric",
        "global",
        "registration-guid",
        "version",
        "version-guid",
    ] {
        let mut numeric = json!({"schemaType":"JSON","schema":PII});
        let mut global = numeric.clone();
        let mut version =
            json!({"schemaType":"JSON","schema":PII,"subject":"t-value","id":7,"version":1});
        let mut registration = version.clone();
        let rules = tagged("JSON", PII)["ruleSet"].clone();
        match only {
            "numeric" => numeric["ruleSet"] = rules,
            "version" | "version-guid" => {
                numeric["guid"] = json!(G);
                version["ruleSet"] = rules;
                if only == "version-guid" {
                    version["guid"] = json!(G);
                }
            }
            "registration" => {
                registration["ruleSet"] = rules;
                numeric["guid"] = json!(G);
            }
            _ => {
                global["ruleSet"] = rules;
                if only == "registration-guid" {
                    registration["guid"] = json!(G);
                    version["guid"] = json!(G);
                } else {
                    numeric["guid"] = json!(G);
                }
            }
        }
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
            route(
                "GET",
                "/subjects/t-value/versions/latest",
                200,
                &version.to_string(),
            ),
            route("POST", "/subjects/t-value", 200, &version.to_string()),
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &registration.to_string(),
            ),
        ])
        .await;
        for register in [true, false] {
            let enc = validator(&m.url);
            let s = enc
                .from_file("t", &file, None, register, false, None)
                .await
                .unwrap();
            assert_validation(
                &enc,
                &s,
                if register {
                    !only.starts_with("version")
                } else {
                    only != "registration"
                },
            );
            if only != "numeric" {
                assert_eq!(s.info.guid.as_deref(), Some(G));
            }
        }
        for selector in [
            SchemaSelector::Auto,
            SchemaSelector::parse("t-value", None).unwrap(),
        ] {
            let enc = validator(&m.url);
            let s = enc.resolve("t", &selector, false, None).await.unwrap();
            assert_validation(&enc, &s, only != "registration");
        }
        // A cached key must also honor a subsequently discovered value rule.
        if only == "registration" {
            let enc = validator(&m.url);
            let key = enc
                .resolve("t", &SchemaSelector::Id(7), true, None)
                .await
                .unwrap();
            assert_validation(&enc, &key, false);
            enc.from_file("t", &file, None, true, false, None)
                .await
                .unwrap();
            assert_validation(&enc, &key, true);
        }
    }
}

#[tokio::test]
async fn protection_from_the_last_response_still_rejects_earlier_conflicts() {
    let primary = json!({"schema":PII,"schemaType":"JSON","subject":"t-value","id":7,"guid":G,"version":1,"metadata":{"tags":{"$.ssn":["PII"]}}});
    let mut global = primary.clone();
    global["ruleSet"] = tagged("JSON", PII)["ruleSet"].clone();
    for (field, value, reason) in [
        ("metadata", json!({}), "protection metadata"),
        ("schema", json!("{}"), "protected schemas"),
        (
            "references",
            json!([{"name":"other","subject":"s","version":2}]),
            "protected schemas",
        ),
    ] {
        let mut local = primary.clone();
        local[field] = value;
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
            route(
                "GET",
                "/subjects/t-value/versions/latest",
                200,
                &primary.to_string(),
            ),
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &primary.to_string(),
            ),
        ])
        .await;
        let enc = validator(&m.url);
        let sel = SchemaSelector::parse("t-value", None).unwrap();
        for result in [
            enc.resolve("t", &sel, false, None).await,
            enc.from_file(
                "t",
                &NewSchema::new(SchemaType::Json, PII),
                None,
                true,
                false,
                None,
            )
            .await,
        ] {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains(&format!("conflicting {reason}")),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn guid_identity_is_parsed_across_registration_subject_id_and_global() {
    let file = NewSchema::new(SchemaType::Json, PII);
    for variant in ["compact", "different-local", "different-global", "id-only"] {
        let other = "02020202-0202-0202-0202-020202020202";
        let mut local = tagged("JSON", PII);
        local["guid"] = json!(G);
        let mut global = local.clone();
        let mut primary = local.clone();
        primary["subject"] = json!("t-value");
        primary["version"] = json!(1);
        primary["id"] = json!(7);
        match variant {
            "compact" => local["guid"] = json!(G.replace('-', "")),
            "different-local" => primary["guid"] = json!(other),
            "different-global" => global["guid"] = json!(other),
            _ => {
                primary.as_object_mut().unwrap().remove("guid");
            }
        }
        let registration = if variant == "id-only" {
            json!({"id":7})
        } else {
            primary.clone()
        };
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
            route(
                "GET",
                "/subjects/t-value/versions/latest",
                200,
                &primary.to_string(),
            ),
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &registration.to_string(),
            ),
        ])
        .await;
        for placement in [IdPlacement::Header, IdPlacement::PrefixGuid] {
            let enc = Encoder::new(
                client(&m.url),
                EncoderOptions {
                    placement,
                    ..Default::default()
                },
            );
            for result in [
                enc.resolve("t", &SchemaSelector::Auto, false, None).await,
                enc.from_file("t", &file, None, true, false, None).await,
            ] {
                if variant.starts_with("different") {
                    let error = result.unwrap_err();
                    assert!(
                        error.to_string().contains("mismatched schema GUIDs"),
                        "{error}"
                    );
                } else {
                    let s = result.unwrap();
                    assert_eq!(s.info.guid.as_deref(), Some(G));
                    let out = enc.encode(&s, &json!({})).unwrap();
                    if placement == IdPlacement::Header {
                        assert_eq!(out.header.unwrap().1, GUID_HEADER);
                    } else {
                        assert!(out.bytes.starts_with(GUID_HEADER));
                    }
                }
            }
        }
        if variant == "different-global" {
            let err = validator(&m.url)
                .resolve("t", &SchemaSelector::Id(7), false, None)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("mismatched schema GUIDs"), "{err}");
            check_failure(
                &m.url,
                DecodeAs::JsonSchema,
                ID,
                br#"{"ssn":"QUJD"}"#,
                "cannot verify protected writer schema",
            )
            .await;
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
    check_failure(
        &m.url,
        DecodeAs::JsonSchema,
        ID,
        br#"{"ssn":"QUJDQUJDQUJDQUJD"}"#,
        "cannot verify protected writer schema",
    )
    .await;
    for placement in [
        IdPlacement::Header,
        IdPlacement::PrefixGuid,
        IdPlacement::Prefix,
        IdPlacement::HeaderId,
    ] {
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
