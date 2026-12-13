//! Registry fault injection: rejected or stale replies must not become writers.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, EncoderOptions, IdPlacement, RegistryClient,
    RegistryConfig, RegistryError, SchemaSelector, Subject, Version, wire,
};
use kaf_testkit::registry::{route, serve, serve_with};
use serde_json::json;

#[path = "common/response_gate.rs"]
mod response_gate;
use response_gate::response_gate;

#[tokio::test]
async fn ambiguous_reference_cannot_be_followed_or_cached_by_a_browser() {
    let corrected = json!({
        "subject":"orders", "version":1, "id":7, "schemaType":"JSON",
        "schema": r#"{"$ref":"dep.json"}"#,
        "references":[{"name":"dep.json", "subject":":.:dep", "version":1}]
    });
    let mut bad = corrected.clone();
    bad["references"][0]["subject"] = json!(":.::.other:dep");
    bad["ruleSet"] = json!({"encodingRules":[{
        "name":"enc","kind":"TRANSFORM","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD"
    }]});
    let mut replies = route("GET", "/subjects/orders/versions/1", 200, &bad.to_string());
    replies
        .responses
        .push_back((200, corrected.to_string(), vec![]));
    let server = serve(vec![
        replies,
        route(
            "GET",
            "/schemas/ids/7",
            200,
            r#"{"schemaType":"JSON","schema":"{}"}"#,
        ),
    ])
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let owner = Subject::new("orders");
    let err = reg
        .version(&owner, Version::Number(1), false)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        RegistryError::InvalidResponse { ref message, .. }
            if message.contains("invalid subject in schema reference")
    ));
    // Only the rejected document reported the rule. A separate numeric
    // lookup must keep that protection without following the bad reference.
    let decoder = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    let frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([0u8, 0, 0, 0, 7]))];
    let decoded = decoder
        .decode("t", &frame, br#"{"x":"private"}"#, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decoded.value, ENCRYPTED);
    let info = decoded.schema.unwrap();
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!((info.id, info.subject, info.version), (Some(7), None, None));

    let retry = reg
        .version(&owner, Version::Number(1), false)
        .await
        .unwrap();
    assert_eq!(retry.references[0].subject, ":.:dep");
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].starts_with("GET /schemas/ids/7 "));
    assert!(requests[2].starts_with("GET /subjects/orders/versions/1 "));
}

#[tokio::test]
async fn only_verified_guid_replies_can_be_cached() {
    let guid = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
    let selector = SchemaSelector::parse(&format!("guid:{guid}"), None).unwrap();
    for (bad, corrected) in [
        (
            "02020202-0202-0202-0202-020202020202",
            Some(guid.replace('-', "")),
        ),
        ("bad-guid", None),
    ] {
        let mut good = json!({"schema":"\"string\""});
        if let Some(returned) = corrected {
            good["guid"] = json!(returned);
        }
        let mut lookup = route(
            "GET",
            &format!("/schemas/guids/{guid}"),
            200,
            &good.to_string(),
        );
        lookup.responses.push_front((
            200,
            json!({"schema":"\"int\"", "guid":bad}).to_string(),
            vec![],
        ));
        let mock = serve(vec![lookup]).await;
        let client = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
        let enc = Encoder::new(
            client.clone(),
            EncoderOptions {
                placement: IdPlacement::Header,
                ..Default::default()
            },
        );
        let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
        assert!(matches!(
            err.registry(),
            Some(RegistryError::InvalidResponse { .. })
        ));
        let schema = enc.resolve("t", &selector, false, None).await.unwrap();
        assert_eq!(schema.info.guid.as_deref(), Some(guid));
        assert_eq!(enc.encode(&schema, &json!("ok")).unwrap().bytes, b"\x04ok");
        let cached = client.schema_by_guid(guid.parse().unwrap()).await.unwrap();
        assert_eq!(cached.schema, r#""string""#);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn malformed_local_guids_keep_protection_but_not_the_rejected_writer() {
    let guid = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
    for first in ["id:7", "s@2", "s"] {
        let local = json!({"id":7,"guid":guid,"schema":"\"string\""});
        let mut version = local.clone();
        version["subject"] = json!("s");
        version["version"] = json!(2);
        let mut bad = if first == "id:7" {
            local.clone()
        } else {
            version.clone()
        };
        bad["guid"] = json!("bad-guid");
        bad["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        let mut id = route("GET", "/schemas/ids/7", 200, &local.to_string());
        let mut pinned = route("GET", "/subjects/s/versions/2", 200, &version.to_string());
        let invalid = (200, bad.to_string(), vec![]);
        match first {
            "id:7" => id.responses.push_front(invalid),
            "s@2" => pinned.responses.push_front(invalid),
            // Even a latest read could populate the numbered cache.
            _ => {}
        }
        let mock = serve(vec![
            id,
            pinned,
            route("GET", "/subjects/s/versions/latest", 200, &bad.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &local.to_string(),
            ),
        ])
        .await;
        let client = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
        let encoder = || Encoder::new(client.clone(), EncoderOptions::default());
        let err = encoder()
            .resolve("t", &first.parse().unwrap(), false, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("invalid schema GUID"), "{err}");
        let retry = if first == "id:7" { "id:7" } else { "s@2" };
        let selector = SchemaSelector::parse(retry, None).unwrap();
        let enc = encoder();
        for _ in 0..2 {
            let schema = enc.resolve("t", &selector, false, None).await.unwrap();
            assert_eq!(schema.info.guid.as_deref(), Some(guid));
            assert_eq!(schema.info.id, Some(7));
            let err = enc.encode(&schema, &json!({"private":123})).unwrap_err();
            assert!(err.to_string().contains("protected input"), "{err}");
        }
        let path = if first == "id:7" {
            "GET /schemas/ids/7 "
        } else {
            "GET /subjects/s/versions/"
        };
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|r| r.starts_with(path)).count(),
            2,
            "{first}"
        );
    }
}

#[tokio::test]
async fn rejected_numeric_writer_cannot_protect_an_unrelated_public_guid() {
    let guid = "01010101-0101-0101-0101-010101010101";
    let public = json!({"guid":guid,"schemaType":"JSON","schema":"{}"});
    let mut wrong = public.clone();
    wrong["id"] = json!(8);
    wrong["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
    let mock = serve(vec![
        route(
            "GET",
            &format!("/schemas/guids/{guid}"),
            200,
            &public.to_string(),
        ),
        route("GET", "/schemas/ids/7", 200, &wrong.to_string()),
    ])
    .await;
    let client = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
    let decoder = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
    let guid_frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([1u8; 17]))];
    let id_frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([0u8, 0, 0, 0, 7]))];
    let payload = br#"{"city":"Berlin"}"#;
    let before = decoder
        .decode("t", &guid_frame, payload, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.value, json!({"city":"Berlin"}));
    let info = before.schema.as_ref().unwrap();
    assert_eq!(info.guid.as_deref(), Some(guid));
    assert_eq!(
        (info.id, info.subject.as_ref(), info.version),
        (None, None, None)
    );
    assert!(info.encrypted.is_empty());

    let err = client.schema_by_id(".", 7).await.unwrap_err();
    assert!(matches!(err, RegistryError::InvalidResponse { .. }));
    let masked = decoder
        .decode("t", &id_frame, payload, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(masked.value, ENCRYPTED);
    let info = masked.schema.unwrap();
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!((info.id, info.guid), (Some(7), None));
    let after = decoder
        .decode_prepared("t", &guid_frame, payload, false)
        .unwrap()
        .unwrap();
    assert_eq!(after, before);
}

#[tokio::test]
async fn conflicting_versions_never_supply_cached_writers_but_keep_their_protection() {
    let good = json!({"subject":"dep", "version":1, "id":7, "schemaType":"JSON", "schema":"{}",
        "guid":"6e505ab6-b6f3-6e9d-c1ad-4114614a3806"});
    let dep = Subject::new("dep");
    let pin = Version::Number(1);
    for (field, value) in [
        ("id", json!(8)),
        ("guid", json!("02020202-0202-0202-0202-020202020202")),
        ("schemaType", json!("AVRO")),
        ("schema", json!(r#"{"type":"object"}"#)),
        (
            "references",
            json!([{"name":"x","subject":"another","version":1}]),
        ),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        bad["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        for (first, second) in [
            (pin, Version::Latest),
            (Version::Latest, pin),
            (Version::Latest, Version::Latest),
        ] {
            let mut latest = route(
                "GET",
                "/subjects/dep/versions/latest",
                200,
                &good.to_string(),
            );
            let mut numbered = route("GET", "/subjects/dep/versions/1", 200, &good.to_string());
            let disputed = (200, bad.to_string(), vec![]);
            if second == pin {
                numbered.responses.push_front(disputed);
            } else if first == pin {
                latest.responses.push_front(disputed);
            } else {
                latest.responses.push_back(disputed);
            }
            let server = serve(vec![
                latest,
                numbered,
                route(
                    "GET",
                    "/schemas/ids/7",
                    200,
                    r#"{"schemaType":"JSON","schema":"{}"}"#,
                ),
            ])
            .await;
            let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
            reg.version(&dep, first, false).await.unwrap();
            let error = reg.version(&dep, second, false).await.unwrap_err();
            assert!(
                matches!(error, RegistryError::InvalidResponse { .. }),
                "{field}: {error}"
            );
            // Reject both disputed documents. A clean numbered reply can be cached again.
            let retry = reg.version(&dep, pin, false).await.unwrap();
            assert_eq!(retry.id, 7);
            assert_eq!(retry.schema, "{}");
            assert!(!retry.deleted && retry.rule_set.is_none());
            assert!(Arc::ptr_eq(
                &retry,
                &reg.version(&dep, pin, false).await.unwrap()
            ));
            assert_eq!(server.recorded.requests.lock().unwrap().len(), 3);
            if field == "schema" {
                // Only the rejected document reported the encryption rule.
                let decoder = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
                let frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([0u8, 0, 0, 0, 7]))];
                let decoded = decoder
                    .decode("t", &frame, br#"{"x":"private"}"#, false)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(decoded.value, ENCRYPTED);
            }
        }
    }
}

#[tokio::test]
async fn guidless_replies_cannot_hide_a_disputed_latest_guid() {
    let a = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
    let b = "02020202-0202-0202-0202-020202020202";
    let reply = |guid: Option<&str>| {
        let mut v = json!({"subject":"dep","version":1,"id":7,"schemaType":"JSON","schema":"{}"});
        if let Some(guid) = guid {
            v["guid"] = json!(guid);
        }
        v.to_string()
    };
    let dep = Subject::new("dep");
    let pin = Version::Number(1);
    let latest = Version::Latest;
    for reads in [
        [(pin, None), (latest, Some(a))],
        [(latest, Some(a)), (pin, None)],
        [(latest, Some(a)), (latest, None)],
    ] {
        let mut numbered = route("GET", "/subjects/dep/versions/1", 200, &reply(Some(a)));
        let mut newest = route("GET", "/subjects/dep/versions/latest", 200, &reply(Some(b)));
        for (version, guid) in reads.into_iter().rev() {
            let endpoint = if version == pin {
                &mut numbered
            } else {
                &mut newest
            };
            endpoint.responses.push_front((200, reply(guid), vec![]));
        }
        let server = serve(vec![numbered, newest]).await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        for (version, guid) in reads {
            let v = reg.version(&dep, version, false).await.unwrap();
            assert_eq!(v.guid.as_deref(), guid);
        }
        // Never synthesize a GUID for the numbered reply from a latest read.
        if reads.iter().any(|(version, _)| *version == pin) {
            assert_eq!(reg.version(&dep, pin, false).await.unwrap().guid, None);
        }
        let encoder = Encoder::new(
            reg.clone(),
            EncoderOptions {
                placement: IdPlacement::Header,
                ..Default::default()
            },
        );
        let selector = SchemaSelector::parse("dep", None).unwrap();
        let err = encoder
            .resolve("t", &selector, false, None)
            .await
            .unwrap_err();
        assert!(matches!(
            err.registry(),
            Some(RegistryError::InvalidResponse { .. })
        ));
        assert!(
            err.to_string().contains("conflicting writers"),
            "{reads:?}: {err}"
        );

        // The conflict evicted even the GUID-less numbered reply.
        let retry = reg.version(&dep, pin, false).await.unwrap();
        assert_eq!(retry.guid.as_deref(), Some(a));
        assert!(Arc::ptr_eq(
            &retry,
            &reg.version(&dep, pin, false).await.unwrap()
        ));
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 4);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inferred_guids_must_agree_with_the_pins_own_cache_generation() {
    use kaf_codec::registry::{NewSchema, SchemaType};

    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    for latest in ["before", "during", "after", "across deletion"] {
        let pause = matches!(latest, "during" | "across deletion");
        let (gate, hold) = response_gate();
        let replaced = AtomicBool::new(false);
        let server = serve_with(move |method, target, _, _| {
            let reply = match (method, target) {
                ("GET", "/subjects/dep/versions/1")
                | ("POST", "/subjects/dep" | "/subjects/dep/versions") => json!({
                    "subject":"dep", "version":1, "id":7, "schemaType":"JSON", "schema":"{}"
                }),
                ("GET", "/subjects/dep/versions/latest") => {
                    let guid = if replaced.load(Ordering::SeqCst) { B } else { A };
                    json!({"subject":"dep", "version":1, "id":7, "guid":guid, "schemaType":"JSON", "schema":"{}"})
                }
                ("DELETE", "/subjects/dep") => {
                    replaced.store(true, Ordering::SeqCst);
                    json!([1])
                }
                ("GET", "/schemas/ids/7") => json!({"guid":B,"schemaType":"JSON","schema":"{}"}),
                ("GET", "/schemas/guids/02020202-0202-0202-0202-020202020202") => {
                    if pause {
                        hold();
                    }
                    json!({"guid":B,"id":7,"schemaType":"JSON","schema":"{}"})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        let dep = Subject::new("dep");
        let pin = Version::Number(1);
        assert_eq!(reg.version(&dep, pin, false).await.unwrap().guid, None);
        if matches!(latest, "before" | "across deletion") {
            reg.version(&dep, Version::Latest, false).await.unwrap();
        }
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                placement: IdPlacement::Header,
                ..Default::default()
            },
        );
        let selector = SchemaSelector::parse("dep@1", None).unwrap();
        let (result, ()) = tokio::join!(enc.resolve("t", &selector, false, None), async {
            if pause {
                gate.started().await;
                if latest == "across deletion" {
                    reg.delete_subject(&dep, false).await.unwrap();
                }
                reg.version(&dep, Version::Latest, false).await.unwrap();
                gate.release();
            }
        });
        if latest == "after" {
            // Inference must in turn constrain a later version response.
            let writer = result.unwrap();
            assert_eq!(writer.info.guid.as_deref(), Some(B));
            assert_eq!(reg.version(&dep, pin, false).await.unwrap().guid, None);
            let err = reg.version(&dep, Version::Latest, false).await.unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
            continue;
        }
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("conflicting writers"),
            "{latest}: {err}"
        );
        if latest == "across deletion" {
            // Evidence in a detached generation cannot veto a new binding.
            let writer = enc.resolve("t", &selector, false, None).await.unwrap();
            assert_eq!(writer.info.guid.as_deref(), Some(B));
        } else {
            // Neither file entry point may bypass the very same version pin.
            let file = NewSchema::new(SchemaType::Json, "{}");
            for register in [false, true] {
                let err = enc
                    .from_file("t", &file, Some(dep.clone()), register, false, None)
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
            }
        }
        assert_eq!(reg.version(&dep, pin, false).await.unwrap().guid, None);
    }
}

#[tokio::test]
async fn versioned_file_replies_pin_the_complete_writer_even_without_a_guid() {
    use kaf_codec::registry::{NewSchema, SchemaType};

    for (first, second) in [
        ("pin", "lookup"),
        ("pin", "register"),
        ("lookup", "pin"),
        ("register", "pin"),
        ("lookup", "register"),
        ("register", "lookup"),
    ] {
        for change in ["id", "schema", "schema with guid"] {
            let served = AtomicBool::new(false);
            let server = serve_with(move |method, path, _, _| {
                let mut reply = match (method, path) {
                    ("GET", "/subjects/t-value/versions/1")
                    | ("POST", "/subjects/t-value" | "/subjects/t-value/versions") => {
                        let later = served.swap(true, Ordering::SeqCst);
                        let id = if later && change == "id" { 8 } else { 7 };
                        let text = if later && change != "id" {
                            r#""string""#
                        } else {
                            r#""int""#
                        };
                        if path.ends_with("/versions") {
                            // Some servers return a version without echoing the submitted text.
                            json!({"id":id,"version":1})
                        } else {
                            json!({"subject":"t-value","id":id,"version":1,"schema":text})
                        }
                    }
                    ("GET", "/schemas/ids/7" | "/schemas/ids/8") if change == "id" => {
                        json!({"schema":r#""int""#})
                    }
                    ("GET", _) => {
                        return (
                            403,
                            r#"{"error_code":40301,"message":"denied"}"#.into(),
                            vec![],
                        );
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                if change == "schema with guid" {
                    reply["guid"] = json!("01010101-0101-0101-0101-010101010101");
                }
                (200, reply.to_string(), vec![])
            })
            .await;
            let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
            let enc = Encoder::new(reg, EncoderOptions::default());
            for (method, key) in [(first, true), (second, false)] {
                let result = if method == "pin" {
                    let selector = SchemaSelector::parse("t-value@1", None).unwrap();
                    enc.resolve("t", &selector, key, None).await
                } else {
                    let text = if key || change == "id" {
                        r#""int""#
                    } else {
                        r#""string""#
                    };
                    let file = NewSchema::new(SchemaType::Avro, text);
                    enc.from_file(
                        "t",
                        &file,
                        Some(Subject::new("t-value")),
                        method == "register",
                        key,
                        None,
                    )
                    .await
                };
                if key {
                    let writer = result.unwrap();
                    assert_eq!(
                        enc.encode(&writer, &json!(42)).unwrap().bytes,
                        [0, 0, 0, 0, 7, 84]
                    );
                } else {
                    let err = result.unwrap_err();
                    assert!(
                        err.to_string().contains("conflicting writers"),
                        "{first} -> {second} {change}: {err}"
                    );
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_without_version_must_recheck_the_numeric_alias() {
    use kaf_codec::registry::{NewSchema, SchemaType};

    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    let (numeric, hold_numeric) = response_gate();
    let (global, hold_global) = response_gate();
    let server = serve_with(move |method, path, _, _| {
        let reply = match (method, path) {
            ("POST", "/subjects/t-value/versions") => json!({"id":7,"guid":A}),
            ("GET", "/schemas/ids/7") => {
                if hold_numeric() {
                    json!({"schema":r#""int""#,"guid":B})
                } else {
                    json!({"schema":r#""int""#})
                }
            }
            ("GET", _) if path == format!("/schemas/guids/{A}") => {
                hold_global();
                json!({"schema":r#""int""#,"guid":A})
            }
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let reader = reg.clone();
    let pending = tokio::spawn(async move { reader.schema_by_id(".", 7).await });
    numeric.started().await;
    let enc = Encoder::new(
        reg,
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    );
    let file = NewSchema::new(SchemaType::Avro, r#""int""#);
    let (writer, ()) = tokio::join!(enc.from_file("t", &file, None, true, false, None), async {
        global.started().await;
        numeric.release();
        assert_eq!(pending.await.unwrap().unwrap().guid.as_deref(), Some(B));
        global.release();
    });
    let err = writer.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
}

#[tokio::test]
async fn failed_verification_cannot_veto_a_corrected_numeric_or_version_read() {
    use kaf_codec::registry::{NewSchema, SchemaType};

    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    for first in ["version", "registration", "inferred"] {
        let int = json!({"schema":r#""int""#,"guid":B});
        let string = json!({"schema":r#""string""#,"guid":A});
        let mut pin = json!({"subject":"t-value","version":1,"id":7,"schema":r#""int""#});
        let mut latest = pin.clone();
        latest["guid"] = json!(B);
        let mut local = route("GET", "/schemas/ids/7", 200, &int.to_string());
        if first == "inferred" {
            local
                .responses
                .push_front((200, string.to_string(), vec![]));
        } else {
            pin["guid"] = json!(A);
            local.responses.push_front((
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            ));
        }
        let server = serve(vec![
            local,
            route("GET", "/subjects/t-value/versions/1", 200, &pin.to_string()),
            route(
                "GET",
                "/subjects/t-value/versions/latest",
                200,
                &latest.to_string(),
            ),
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &json!({"id":7,"guid":A}).to_string(),
            ),
            route(
                "GET",
                &format!("/schemas/guids/{A}"),
                200,
                &string.to_string(),
            ),
            route("GET", &format!("/schemas/guids/{B}"), 200, &int.to_string()),
        ])
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                placement: IdPlacement::Header,
                ..Default::default()
            },
        );
        let err = if first == "registration" {
            let file = NewSchema::new(SchemaType::Avro, r#""int""#);
            enc.from_file("t", &file, None, true, false, None).await
        } else {
            let pin = SchemaSelector::parse("t-value@1", None).unwrap();
            enc.resolve("t", &pin, false, None).await
        }
        .unwrap_err();
        assert!(
            err.to_string().contains("conflicting writer schemas"),
            "{first}: {err}"
        );
        if first == "inferred" {
            // No deletion: an unsuccessful inference must not fill the pin's GUID.
            let corrected = reg
                .version(&Subject::new("t-value"), Version::Latest, false)
                .await
                .unwrap();
            assert_eq!(corrected.guid.as_deref(), Some(B));
        }
        let mut selectors = vec![SchemaSelector::Id(7)];
        if first == "inferred" {
            selectors.push(SchemaSelector::parse("t-value@1", None).unwrap());
        }
        for selector in selectors {
            let writer = enc.resolve("t", &selector, false, None).await.unwrap();
            assert_eq!(writer.info.guid.as_deref(), Some(B));
            let bytes = enc.encode(&writer, &json!(42)).unwrap();
            assert_eq!(bytes.header.unwrap().1[1..], [2; 16]);
            assert_eq!(bytes.bytes, [84]);
        }
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with("GET /schemas/ids/7 "))
                .count(),
            2,
            "{first}: the rejected writer must not survive the first lookup"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dispute_during_dependency_compilation_prevents_encoder_publication() {
    let (numeric, hold_numeric) = response_gate();
    let (dependency, hold_dependency) = response_gate();
    let server = serve_with(move |method, path, _, _| {
        let reply = match (method, path) {
            ("GET", "/schemas/ids/7") => {
                if hold_numeric() {
                    json!({"schemaType":"JSON", "schema":"{}"})
                } else {
                    json!({"schemaType":"JSON", "schema":r#"{"$ref":"dep.json"}"#,
                        "references":[{"name":"dep.json","subject":"dep","version":1}]})
                }
            }
            ("GET", "/subjects/dep/versions/1") => {
                hold_dependency();
                json!({"subject":"dep", "version":1, "id":8, "schemaType":"JSON", "schema":"{}"})
            }
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let reader = reg.clone();
    let pending = tokio::spawn(async move { reader.schema_by_id(".", 7).await });
    numeric.started().await;
    let enc = Encoder::new(reg, EncoderOptions::default());
    let (result, ()) = tokio::join!(
        enc.resolve("t", &SchemaSelector::Id(7), false, None),
        async {
            dependency.started().await;
            numeric.release();
            let err = pending.await.unwrap().unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
            dependency.release();
        }
    );
    let err = result.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
}

#[tokio::test]
async fn denied_numeric_reads_still_bind_one_writer_across_subjects() {
    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    for (change, recovered) in [
        ("text", false),
        ("guid", false),
        ("text", true),
        ("guid", true),
    ] {
        let mut first = json!({"subject":"a","version":1,"id":7,"schema":r#""int""#});
        let mut other = json!({"subject":"b","version":1,"id":7,"schema":r#""string""#});
        if change == "guid" {
            first["guid"] = json!(A);
            other["guid"] = json!(B);
            other["schema"] = first["schema"].clone();
        }
        let mut numeric = route(
            "GET",
            "/schemas/ids/7",
            403,
            r#"{"error_code":40301,"message":"denied"}"#,
        );
        if recovered {
            numeric
                .responses
                .push_back((200, other.to_string(), vec![]));
            numeric
                .responses
                .push_back((200, first.to_string(), vec![]));
        }
        let mock = serve(vec![
            numeric,
            route("GET", "/subjects/a/versions/1", 200, &first.to_string()),
            route("GET", "/subjects/b/versions/1", 200, &other.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{A}"),
                200,
                &first.to_string(),
            ),
            route(
                "GET",
                &format!("/schemas/guids/{B}"),
                200,
                &other.to_string(),
            ),
        ])
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let a = SchemaSelector::parse("a@1", None).unwrap();
        let b = SchemaSelector::parse("b@1", None).unwrap();
        enc.resolve("t", &a, true, None).await.unwrap();
        if recovered {
            let err = reg.schema_by_id(".", 7).await.unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
            let corrected = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(corrected.schema, r#""int""#);
        } else {
            for _ in 0..2 {
                let err = enc.resolve("t", &b, false, None).await.unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
            }
        }
    }
}

#[tokio::test]
async fn a_failed_effective_file_check_cannot_certify_an_id_only_registration() {
    use kaf_codec::registry::{NewSchema, SchemaType};

    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    let mock = serve(vec![
        route(
            "POST",
            "/subjects/t-value/versions",
            200,
            &json!({"id":7,"guid":A}).to_string(),
        ),
        route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"int\""}"#),
        route(
            "GET",
            "/subjects/b/versions/1",
            200,
            &json!({"subject":"b","id":7,"version":1,"guid":B,"schema":r#""int""#}).to_string(),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{A}"),
            200,
            &json!({"guid":A,"schema":r#""int""#}).to_string(),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{B}"),
            200,
            &json!({"guid":B,"schema":r#""int""#}).to_string(),
        ),
    ])
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
    let enc = Encoder::new(
        reg,
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    );
    let file = NewSchema::new(SchemaType::Avro, r#""string""#);
    let err = enc
        .from_file("t", &file, None, true, false, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("conflicting writer schemas"),
        "{err}"
    );
    let b = SchemaSelector::parse("b@1", None).unwrap();
    let writer = enc.resolve("t", &b, false, None).await.unwrap();
    assert_eq!(writer.info.guid.as_deref(), Some(B));
}

#[tokio::test]
async fn malformed_dependency_guids_cannot_change_a_protobuf_writer() {
    let good = json!({"subject":"dep","version":1,"id":7,"schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; message Leaf { int32 value = 1; }"#});
    let parent = json!({"schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; import "leaf.proto"; message Envelope { Leaf leaf = 1; }"#,
        "references":[{"name":"leaf.proto","subject":"dep","version":1}]});
    for warm in [false, true] {
        let mut bad = good.clone();
        if warm {
            bad["id"] = json!(8);
            bad["schema"] = json!(r#"syntax="proto3"; message Leaf { string value = 1; }"#);
        }
        bad["guid"] = json!("bad-guid");
        bad["ruleSet"] = json!({"encodingRules":[{
            "name":"enc","kind":"TRANSFORM","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD"
        }]});
        let mut pin = route("GET", "/subjects/dep/versions/1", 200, &good.to_string());
        pin.responses.push_front((200, bad.to_string(), vec![]));
        let id = if warm { 8 } else { 7 };
        let numeric = json!({"schemaType":"PROTOBUF", "schema":bad["schema"]});
        let server = serve(vec![
            pin,
            route(
                "GET",
                "/subjects/dep/versions/latest",
                200,
                &good.to_string(),
            ),
            route("GET", "/schemas/ids/9", 200, &parent.to_string()),
            route(
                "GET",
                &format!("/schemas/ids/{id}"),
                200,
                &numeric.to_string(),
            ),
        ])
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        if warm {
            reg.version(&Subject::new("dep"), Version::Latest, false)
                .await
                .unwrap();
        }
        let enc = Encoder::new(reg, EncoderOptions::default());
        let root = SchemaSelector::Id(9);
        let err = enc.resolve("t", &root, false, None).await.unwrap_err();
        assert!(matches!(
            err.registry(),
            Some(RegistryError::InvalidResponse { .. })
        ));
        assert!(err.to_string().contains("invalid schema GUID"), "{err}");
        // Only the rejected dependency reported the rule.
        let leaf = enc
            .resolve("t", &SchemaSelector::Id(id), false, None)
            .await
            .unwrap();
        let err = enc.encode(&leaf, &json!({"value":[]})).unwrap_err();
        assert!(err.to_string().contains("protected input"), "{err}");
        for _ in 0..2 {
            let writer = enc.resolve("t", &root, false, None).await.unwrap();
            let out = enc.encode(&writer, &json!({"leaf":{"value":42}})).unwrap();
            assert_eq!(out.bytes, [0, 0, 0, 0, 9, 0, 10, 2, 8, 42]);
        }
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with("GET /subjects/dep/versions/1 "))
                .count(),
            2
        );
    }
}

#[tokio::test]
async fn purged_version_numbers_can_be_reused_in_a_new_cache_generation() {
    use kaf_codec::registry::{NewSchema, SchemaType};
    let mut old = json!({"subject":"dep","version":1,"id":7,"schema":"\"int\"",
        "guid":"02020202-0202-0202-0202-020202020202"});
    let new = json!({"subject":"dep","version":1,"id":8,"schema":"\"string\"",
        "guid":"6e505ab6-b6f3-6e9d-c1ad-4114614a3806"});
    let mut pinned = route("GET", "/subjects/dep/versions/1", 200, &old.to_string());
    old["deleted"] = json!(true);
    pinned.responses.push_back((200, old.to_string(), vec![]));
    pinned.responses.push_back((200, new.to_string(), vec![]));
    let mut latest = new.clone();
    latest["guid"] = json!("6E505AB6B6F36E9DC1AD4114614A3806");
    let server = serve(vec![
        pinned,
        route(
            "GET",
            "/subjects/dep/versions/latest",
            200,
            &latest.to_string(),
        ),
        route("DELETE", "/subjects/dep", 200, "[1]"),
        route("POST", "/subjects/dep/versions", 200, &new.to_string()),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let dep = Subject::new("dep");
    let pin = Version::Number(1);
    assert_eq!(reg.version(&dep, pin, false).await.unwrap().id, 7);
    reg.delete_subject(&dep, false).await.unwrap();
    assert!(reg.version(&dep, pin, true).await.unwrap().deleted);
    reg.delete_subject(&dep, true).await.unwrap();
    reg.register(
        &dep,
        &NewSchema::new(SchemaType::Avro, r#""string""#),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        reg.version(&dep, Version::Latest, false).await.unwrap().id,
        8
    );
    let active = reg.version(&dep, pin, false).await.unwrap();
    assert_eq!(active.id, 8);
    assert!(!active.deleted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_read_cannot_repopulate_the_cache_after_deletion() {
    for (version, whole_subject) in [(Version::Number(2), false), (Version::Latest, true)] {
        let (gate, hold) = response_gate();
        let gone = if whole_subject { 40401 } else { 40402 };
        let replaced = Arc::new(AtomicBool::new(false));
        let active = replaced.clone();
        let server = serve_with(move |method, target, _, _| {
            let response = match (method, target) {
                ("GET", "/subjects/s/versions/2") if active.load(Ordering::SeqCst) => {
                    json!({"subject":"s","version":2,"id":8,"schema":"\"int\""})
                }
                ("GET", "/subjects/s/versions/2" | "/subjects/s/versions/latest") => {
                    // Hold the first live v2 response until the delete succeeds.
                    if !hold() {
                        return (
                            404,
                            json!({"error_code":gone,"message":"deleted"}).to_string(),
                            vec![],
                        );
                    }
                    json!({"subject":"s","version":2,"id":7,"schema":"\"string\""})
                }
                ("DELETE", "/subjects/s/versions/2") if !whole_subject => json!(2),
                ("DELETE", "/subjects/s") if whole_subject => json!([1, 2]),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, response.to_string(), vec![])
        })
        .await;
        let client = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        let reader = client.clone();
        let get =
            tokio::spawn(async move { reader.version(&Subject::new("s"), version, false).await });
        gate.started().await;
        let subject = Subject::new("s");
        if whole_subject {
            assert_eq!(
                client.delete_subject(&subject, false).await.unwrap(),
                [1, 2]
            );
        } else {
            assert_eq!(
                client
                    .delete_version(&subject, version, false)
                    .await
                    .unwrap(),
                2
            );
        }
        gate.release();
        assert_eq!(get.await.unwrap().unwrap().version, 2);
        let enc = Encoder::new(client.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("s@2", None).unwrap();
        let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
        assert_eq!(err.registry().unwrap().error_code(), Some(gone));

        // Simulate an external purge and re-registration. A stale latest
        // entry could not serve the pin, but would reject this replacement.
        replaced.store(true, Ordering::SeqCst);
        let pin = Version::Number(2);
        let new = client.version(&subject, pin, false).await.unwrap();
        assert_eq!((new.id, new.schema.as_str()), (8, r#""int""#));
        assert!(Arc::ptr_eq(
            &new,
            &client.version(&subject, pin, false).await.unwrap()
        ));
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests[2].starts_with("GET /subjects/s/versions/2 "));
        assert!(requests[3].starts_with("GET /subjects/s/versions/2 "));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reference_walk_cannot_mix_writers_across_cache_generations() {
    use kaf_codec::registry::Reference;

    let (gate, hold) = response_gate();
    let server = serve_with(move |method, target, _, _| {
        let reply = match (method, target) {
            ("GET", "/subjects/dep/versions/latest") => json!({
                "subject":"dep", "version":1, "id":7, "schemaType":"JSON",
                "schema":r#"{"type":"integer"}"#
            }),
            ("GET", "/subjects/gate/versions/1") => {
                hold();
                json!({"subject":"gate","version":1,"id":8,"schemaType":"JSON","schema":"{}"})
            }
            ("DELETE", "/subjects/dep") => json!([1]),
            ("GET", "/subjects/dep/versions/1") => json!({
                "subject":"dep", "version":1, "id":9, "schemaType":"JSON",
                "schema":r#"{"type":"string"}"#
            }),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let client = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let reader = client.clone();
    let walk = tokio::spawn(async move {
        let mut refs = [
            ("current.json", "dep", -1),
            ("gate.json", "gate", 1),
            ("pin.json", "dep", 1),
        ]
        .map(|(name, subject, version)| Reference {
            name: name.into(),
            subject: subject.into(),
            version,
        });
        reader.resolve_file_references(&mut refs, ".").await
    });
    gate.started().await;
    let dep = Subject::new("dep");
    assert_eq!(client.delete_subject(&dep, false).await.unwrap(), [1]);
    gate.release();
    let err = walk.await.unwrap().unwrap_err().source;
    assert!(matches!(err, RegistryError::InvalidResponse { .. }));
    assert!(err.to_string().contains("conflicting writers"), "{err}");

    // Only the walk saw a contradiction. The new generation has a valid pin.
    let new = client
        .version(&dep, Version::Number(1), false)
        .await
        .unwrap();
    assert_eq!(new.id, 9);
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.lines().next().unwrap())
            .collect::<Vec<_>>(),
        [
            "GET /subjects/dep/versions/latest HTTP/1.1",
            "GET /subjects/gate/versions/1 HTTP/1.1",
            "DELETE /subjects/dep HTTP/1.1",
            "GET /subjects/dep/versions/1 HTTP/1.1",
        ]
    );
}
