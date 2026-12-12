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
