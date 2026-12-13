//! Deliberately inconsistent 200 responses. These are faults, not the
//! Confluent provider contract. A failed identity check must precede caching.
use std::sync::Arc;

use kaf_codec::registry::NewSchema;
use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, EncoderOptions, RegistryClient, RegistryConfig,
    RegistryError, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

const GUID: &str = "01010101-0101-0101-0101-010101010101";
fn registry(url: &str) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(url)).unwrap())
}

#[tokio::test]
async fn selectors_reject_the_wrong_context_version_or_id_without_caching() {
    let good = json!({"subject":":.shop:orders","id":7,"version":2,"schema":"\"string\""});
    for (field, value) in [
        ("subject", json!("orders")),
        ("subject", json!(":.other:orders")),
        ("version", json!(1)),
        ("version", json!(0)),
        ("id", json!(-1)),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        let mut pinned = route(
            "GET",
            "/subjects/:.shop:orders/versions/2",
            200,
            &good.to_string(),
        );
        pinned.responses.push_front((200, bad.to_string(), vec![]));
        let m = serve(vec![
            pinned,
            route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"string\""}"#),
        ])
        .await;
        let client = registry(&m.url);
        let enc = Encoder::new(client.clone(), EncoderOptions::default());
        let pin = SchemaSelector::parse(":.shop:orders@2", None).unwrap();
        let err = enc.resolve("orders", &pin, false, None).await.unwrap_err();
        assert!(
            matches!(err.registry(), Some(RegistryError::InvalidResponse { .. })),
            "{err}"
        );
        assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
        let subject = Subject::in_context("orders", ".shop");
        if bad["version"] == 1 {
            assert!(
                client
                    .version(&subject, Version::Number(1), false)
                    .await
                    .unwrap_err()
                    .is_not_found()
            );
        }
        let ok = enc.resolve("orders", &pin, false, None).await.unwrap();
        assert_eq!(ok.info.version, Some(2));
        assert_eq!(ok.info.id, Some(7));
    }
}

#[tokio::test]
async fn public_numeric_inspection_rejects_bad_guids_but_keeps_reported_protection() {
    for protected in [true, false] {
        let good = json!({"schemaType":"JSON", "schema":"{}", "guid":GUID});
        let mut bad = good.clone();
        bad["guid"] = json!("bad-guid");
        if protected {
            bad["ruleSet"] = json!({"encodingRules":[{
                "name":"enc","kind":"TRANSFORM","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD"
            }]});
        }
        let mut numeric = route("GET", "/schemas/ids/7", 200, &good.to_string());
        numeric.responses.push_front((200, bad.to_string(), vec![]));
        let server = serve(vec![
            numeric,
            route(
                "GET",
                &format!("/schemas/guids/{GUID}"),
                200,
                &good.to_string(),
            ),
        ])
        .await;
        let client = registry(&server.url);
        // Browsers and schema get use this API directly, without a selector.
        let err = client.schema_by_id(".", 7).await.unwrap_err();
        assert!(
            matches!(err, RegistryError::InvalidResponse { ref message, .. }
            if message.contains("invalid schema GUID")),
            "{err}"
        );
        let retry = client.schema_by_id(".", 7).await.unwrap();
        assert_eq!(retry.guid.as_deref(), Some(GUID));
        assert!(Arc::ptr_eq(
            &retry,
            &client.schema_by_id(".", 7).await.unwrap()
        ));
        let dec = Decoder::new(
            Some(client),
            DecoderOptions {
                value: kaf_codec::DecodeAs::JsonSchema,
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let headers = [("__value_schema_id", Some([0_u8, 0, 0, 0, 7]))];
        let decoded = dec
            .decode("t", &headers, br#"{"city":"Berlin"}"#, false)
            .await
            .unwrap()
            .unwrap();
        let info = decoded.schema.unwrap();
        assert_eq!(info.id, Some(7));
        if protected {
            assert_eq!(decoded.value, ENCRYPTED);
            assert_eq!(info.encrypted, ["$"]);
            assert_eq!(info.guid, None);
        } else {
            assert_eq!(decoded.value, json!({"city":"Berlin"}));
            assert!(info.encrypted.is_empty());
            assert_eq!(info.guid.as_deref(), Some(GUID));
        }
        let calls = server.recorded.requests.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|r| r.starts_with("GET /schemas/ids/7 "))
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn a_wrong_dependency_cannot_substitute_a_weaker_mask() {
    let parent = json!({
        "schemaType":"JSON", "schema":r#"{"type":"object","properties":{"home":{"$ref":"address.json"}}}"#,
        "references":[{"name":"address.json","subject":"address","version":2}],
        "ruleSet":{"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]}
    });
    for (subject, version) in [("address", 1), (":.other:address", 2)] {
        let wrong = json!({"schemaType":"JSON", "subject":subject,"version":version,"id":1,
            "schema":r#"{"type":"object","properties":{"ssn":{"type":"string"},"city":{"type":"string","confluent:tags":["PII"]}}}"#});
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &parent.to_string()),
            route(
                "GET",
                "/subjects/address/versions/2",
                200,
                &wrong.to_string(),
            ),
        ])
        .await;
        let dec = Decoder::new(Some(registry(&m.url)), DecoderOptions::default()).unwrap();
        let frame = [("__value_schema_id", Some([0_u8, 0, 0, 0, 7]))];
        let decoded = dec
            .decode(
                "t",
                &frame,
                br#"{"home":{"ssn":"private-123","city":"Berlin"}}"#,
                false,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decoded.value, ENCRYPTED);
        assert!(
            m.recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.starts_with("GET /subjects/address/versions/2 "))
        );
    }
}

#[tokio::test]
async fn a_matching_guid_cannot_certify_a_contradictory_local_id() {
    let writer = |id| json!({"id":id,"guid":GUID,"schema":"\"string\""}).to_string();
    for id in [0, -1, 8] {
        let m = serve(vec![
            route("GET", &format!("/schemas/guids/{GUID}"), 200, &writer(7)),
            route("GET", "/schemas/ids/7", 200, &writer(id)),
            route(
                "GET",
                "/subjects/orders/versions/latest",
                200,
                r#"{"subject":"orders","id":7,"version":1,"schema":"\"string\""}"#,
            ),
            route("POST", "/subjects/orders/versions", 200, r#"{"id":7}"#),
        ])
        .await;
        let enc = Encoder::new(registry(&m.url), EncoderOptions::default());
        for selector in [format!("guid:{GUID}"), "id:7".into(), "orders".into()] {
            let err = enc
                .resolve("t", &selector.parse().unwrap(), false, None)
                .await
                .unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { .. })),
                "{err}"
            );
        }
        let err = enc
            .from_file(
                "t",
                &NewSchema::new(SchemaType::Avro, r#""string""#),
                Some(Subject::new("orders")),
                true,
                false,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err.registry(), Some(RegistryError::InvalidResponse { .. })),
            "{err}"
        );
        let requests = m.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with("GET /schemas/ids/7 "))
                .count(),
            4
        );
    }
}

#[tokio::test]
async fn file_lookup_only_recommends_registration_on_a_confirmed_miss() {
    for (code, missing) in [(40401, true), (40403, true), (40402, false), (404, false)] {
        let body = json!({"error_code":code, "message":"not found"}).to_string();
        let mock = serve(vec![route("POST", "/subjects/orders", 404, &body)]).await;
        let enc = Encoder::new(registry(&mock.url), EncoderOptions::default());
        let err = enc
            .from_file(
                "t",
                &NewSchema::new(SchemaType::Avro, r#""string""#),
                Some(Subject::new("orders")),
                false,
                false,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.to_string().contains("--register"), missing, "{err}");
        if !missing {
            assert_eq!(err.registry().unwrap().error_code(), Some(code));
        }
        let calls = mock.recorded.requests.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].starts_with("POST /subjects/orders "));
    }
}

#[tokio::test]
async fn invalid_registrations_and_nonpositive_guid_ids_are_not_writers() {
    let schema = NewSchema::new(SchemaType::Avro, r#""string""#);
    for bad in [
        json!({"id":0}),
        json!({"id":-1}),
        json!({"subject":"other","id":1}),
    ] {
        let m = serve(vec![route(
            "POST",
            "/subjects/orders/versions",
            200,
            &bad.to_string(),
        )])
        .await;
        assert!(matches!(
            registry(&m.url)
                .register(&Subject::new("orders"), &schema, false)
                .await,
            Err(RegistryError::InvalidResponse { .. })
        ));
    }
    for id in [0, -1] {
        let body = json!({"id":id,"guid":GUID,"schema":"\"string\""}).to_string();
        let m = serve(vec![route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &body,
        )])
        .await;
        let enc = Encoder::new(registry(&m.url), EncoderOptions::default());
        let err = enc
            .resolve("t", &format!("guid:{GUID}").parse().unwrap(), false, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err.registry(), Some(RegistryError::InvalidResponse { .. })),
            "{err}"
        );
        assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
    }
}
