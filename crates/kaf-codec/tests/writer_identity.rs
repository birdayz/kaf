//! Writer identity and protection across lookups. Synthetic conflicts complement
//! the live registration test: a failed selector can still protect a cached row.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference, RegistryClient, RegistryConfig, SchemaType};
use kaf_codec::{
    CodecError, DecodeAs, Decoder, DecoderOptions, EncodeSchema, Encoder, EncoderOptions,
    IdPlacement, SchemaSelector, Subject, wire,
};
use kaf_testkit::registry::{Mock, Route, route, serve, serve_with};
use serde_json::{Value, json};

use kaf_testkit::registry::response_gate;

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
async fn cached_encoders_recheck_the_resolving_clients_numeric_identity_and_protection() {
    let version = json!({"subject":"s","version":1,"id":7,"schemaType":"JSON","schema":PII});
    let mut numeric = route(
        "GET",
        "/schemas/ids/7",
        403,
        r#"{"error_code":40301,"message":"denied"}"#,
    );
    numeric.responses.push_back((
        200,
        json!({"schemaType":"JSON","schema":"{}","ruleSet":rules()}).to_string(),
        vec![],
    ));
    let server = serve(vec![
        route("GET", "/subjects/s/versions/1", 200, &version.to_string()),
        numeric,
    ])
    .await;
    let client = reg(&server.url);
    let cached = encoder(&client, IdPlacement::Prefix)
        .resolve("t", &sel("s@1"), false, None)
        .await
        .unwrap();
    // The encoder doing the replay doesn't have the original registry cache.
    let replay = encoder(&reg(&server.url), IdPlacement::Header);
    check(&replay, &cached, false);
    assert_eq!(
        replay.encode(&cached, &json!({})).unwrap().bytes,
        b"\0\0\0\0\x07{}"
    );
    let err = client.schema_by_id(".", 7).await.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    drop(client);
    check(&replay, &cached, true);
    let stale = replay.encode(&cached, &json!({})).unwrap_err();
    assert!(
        matches!(stale.registry(), Some(kaf_codec::RegistryError::InvalidResponse { url, message })
        if url.ends_with("/schemas/ids/7") && message.contains("conflicting writers")),
        "{stale}"
    );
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
        header
            .encode(&a, &json!({"ssn":"0123456789abcdef"}))
            .unwrap();
        check(&enc, &id_only, false);
        check(&header, &guid_only, false);
        // A direct inspection may first report protection for ID 8 with the
        // same GUID, or for ID 7 without a GUID. Neither needs another encode.
        client
            .version(&Subject::new("b"), kaf_codec::Version::Latest, false)
            .await
            .unwrap();
        check(&enc, &id_only, true);
        check(&header, &guid_only, true);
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
async fn agreed_guid_survives_conflicting_protection_metadata() {
    let global = json!({"schemaType":"JSON","schema":PII});
    let subject = json!({"id":7,"subject":"s","version":1,"guid":G,"schemaType":"JSON","schema":PII,
        "ruleSet":rules(), "metadata":{"tags":{"$.ssn":["PII"]}}});
    let local = json!({"guid":G,"schemaType":"JSON","schema":PII,"metadata":{}});
    let m = serve(vec![
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        ),
        route(
            "GET",
            "/subjects/s/versions/latest",
            200,
            &subject.to_string(),
        ),
        route("GET", "/schemas/ids/7", 200, &local.to_string()),
    ])
    .await;
    let enc = encoder(&reg(&m.url), IdPlacement::Header);
    let cached = enc
        .resolve("t", &sel(&format!("guid:{G}")), true, None)
        .await
        .unwrap();
    assert_eq!(cached.info.id, None);
    check(&enc, &cached, false);
    let err = enc.resolve("t", &sel("s"), false, None).await.unwrap_err();
    assert!(
        err.to_string().contains("conflicting protection metadata"),
        "{err}"
    );
    check(&enc, &cached, true);
}

#[tokio::test]
async fn a_rejected_conflicting_link_protects_both_guid_only_selectors() {
    let global = json!({"schemaType":"JSON","schema":PII});
    let guids = [G, "02020202-0202-0202-0202-020202020202"];
    let mut routes = vec![route("GET", "/schemas/ids/7", 200, &global.to_string())];
    for (name, guid) in ["a", "b"].into_iter().zip(guids) {
        let link =
            json!({"subject":name,"version":1,"id":7,"guid":guid,"schemaType":"JSON","schema":PII});
        routes.push(route(
            "GET",
            &format!("/schemas/guids/{guid}"),
            200,
            &global.to_string(),
        ));
        routes.push(route(
            "GET",
            &format!("/subjects/{name}/versions/latest"),
            200,
            &link.to_string(),
        ));
    }
    let rule = json!({"subject":"c","version":1,"id":7,"schemaType":"JSON","schema":PII,"ruleSet":rules()});
    routes.push(route(
        "GET",
        "/subjects/c/versions/latest",
        200,
        &rule.to_string(),
    ));
    let m = serve(routes).await;
    let client = reg(&m.url);
    let header = encoder(&client, IdPlacement::Header);
    let enc = encoder(&client, IdPlacement::Prefix);
    let mut cached = Vec::new();
    for guid in guids {
        let s = header
            .resolve("t", &sel(&format!("guid:{guid}")), true, None)
            .await
            .unwrap();
        assert_eq!(s.info.id, None);
        check(&header, &s, false);
        cached.push(s);
    }
    let linked = header.resolve("t", &sel("a"), false, None).await.unwrap();
    assert_eq!(linked.info.guid.as_deref(), Some(guids[0]));
    header.encode(&linked, &json!({})).unwrap();
    for s in &cached {
        check(&header, s, false);
    }
    // The numeric response omitted its GUID. It cannot authorize a second
    // alias that contradicts the one already verified for this ID.
    let err = header
        .resolve("t", &sel("b"), false, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    for s in &cached {
        check(&header, s, true);
    }
    enc.resolve("t", &sel("c"), false, None).await.unwrap();
    for s in &cached {
        check(&header, s, true);
    }
}

#[tokio::test]
async fn failed_guid_or_numeric_verification_preserves_newly_read_rules() {
    for guid_lookup in [true, false] {
        let clean = json!({"id":7,"subject":"a","version":1,"schemaType":"JSON","schema":PII});
        let bad =
            json!({"id":7,"subject":"b","version":1,"guid":"bad","schemaType":"JSON","schema":PII});
        let mut protected = json!({"schemaType":"JSON","schema":PII,"ruleSet":rules()});
        let path = format!("/schemas/guids/{G}");
        let mut denied = route(
            "GET",
            if guid_lookup { &path } else { "/schemas/ids/7" },
            403,
            r#"{"error_code":403,"message":"denied"}"#,
        );
        if guid_lookup {
            protected["id"] = json!(8);
        }
        denied
            .responses
            .push_back((200, protected.to_string(), vec![]));
        let local = json!({"schemaType":"JSON","schema":PII,"guid":G});
        let wrong =
            json!({"schemaType":"JSON","schema":PII,"guid":"02020202-0202-0202-0202-020202020202"});
        let m = serve(vec![
            denied,
            route(
                "GET",
                "/subjects/a/versions/latest",
                200,
                &clean.to_string(),
            ),
            route("GET", "/subjects/b/versions/latest", 200, &bad.to_string()),
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route("GET", "/schemas/ids/8", 200, &wrong.to_string()),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Prefix);
        let first = if guid_lookup { sel("id:7") } else { sel("a") };
        let (second, reason) = if guid_lookup {
            (sel(&format!("guid:{G}")), "does not verify GUID")
        } else {
            (sel("b"), "invalid schema GUID")
        };
        let cached = enc.resolve("t", &first, true, None).await.unwrap();
        check(&enc, &cached, false);
        let err = enc.resolve("t", &second, false, None).await.unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        check(&enc, &cached, true);
    }
}

#[tokio::test]
async fn failed_registration_and_lookup_remember_the_files_rule_before_verification() {
    let response = json!({"id":7,"subject":"t-value","version":1,"schemaType":"JSON","schema":PII,"guid":"bad"});
    let local = json!({"schemaType":"JSON","schema":PII});
    let mut file = NewSchema::new(SchemaType::Json, PII);
    file.rule_set = Some(rules());
    for register in [false, true] {
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                r#"{"id":7,"guid":"bad"}"#,
            ),
            route("POST", "/subjects/t-value", 200, &response.to_string()),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Prefix);
        let cached = enc.resolve("t", &sel("id:7"), true, None).await.unwrap();
        check(&enc, &cached, false);
        let err = enc
            .from_file("t", &file, None, register, false, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("invalid schema GUID"), "{err}");
        check(&enc, &cached, true);
    }
}

#[tokio::test]
async fn rejected_lookup_references_retain_submitted_rules_only_for_valid_identities() {
    let writer = json!({"schemaType":"JSON","schema":PII});
    let rule = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD","name":"enc","kind":"TRANSFORM","mode":"WRITEREAD"}]});
    for case in [
        "submitted",
        "returned",
        "public",
        "wrong subject",
        "bad version",
        "bad id",
    ] {
        let mut reply = json!({"subject":"s","id":7,"version":1,"guid":G,"schemaType":"JSON","schema":PII,
            "references":[{"name":"dep.json","subject":":.::.other:dep","version":1}]});
        let mut file = NewSchema::new(SchemaType::Json, PII);
        if case == "returned" {
            reply["ruleSet"] = rule.clone();
        } else if case != "public" {
            file.rule_set = Some(rule.clone());
        }
        match case {
            "wrong subject" => reply["subject"] = json!("other"),
            "bad version" => reply["version"] = json!(0),
            "bad id" => reply["id"] = json!(0),
            _ => {}
        }
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &writer.to_string(),
            ),
            route("POST", "/subjects/s", 200, &reply.to_string()),
            route(
                "GET",
                "/subjects/s/versions/1",
                404,
                r#"{"error_code":40402,"message":"Version not found"}"#,
            ),
        ])
        .await;
        let client = reg(&m.url);
        let enc = encoder(&client, IdPlacement::Prefix);
        let cached = enc.resolve("t", &sel("id:7"), false, None).await.unwrap();
        check(&enc, &cached, false);
        let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        for header in [ID_HEADER, GUID_HEADER] {
            assert_eq!(decode_frame(&dec, header).await.value["ssn"], "example");
        }
        let subject = Subject::new("s");
        let err = client.lookup(&subject, &file, false).await.unwrap_err();
        let protected = matches!(case, "submitted" | "returned");
        let reason = if protected || case == "public" {
            "invalid subject in schema reference"
        } else {
            "unexpected subject, version or schema ID"
        };
        assert!(err.to_string().contains(reason), "{err}");
        check(&enc, &cached, protected);
        for header in [ID_HEADER, GUID_HEADER] {
            if protected {
                assert_cached_mask(&dec, header, true, case);
            } else {
                assert_eq!(decode_frame(&dec, header).await.value["ssn"], "example");
            }
        }
        assert!(
            client
                .version(&subject, kaf_codec::Version::Number(1), false)
                .await
                .unwrap_err()
                .is_not_found()
        );
    }
}

#[tokio::test]
async fn files_must_match_the_writer_even_without_a_guid_or_when_only_the_format_differs() {
    for format_only in [false, true] {
        let text = if format_only {
            r#"{"type":"string"}"#
        } else {
            r#""string""#
        };
        let file = NewSchema::new(
            SchemaType::Avro,
            if format_only { text } else { r#""int""# },
        );
        let mut local = json!({"schema":text});
        if format_only {
            local["schemaType"] = json!("JSON");
            local["guid"] = json!(G);
        }
        let mut version = local.clone();
        version["id"] = json!(7);
        version["version"] = json!(1);
        version["subject"] = json!("t-value");
        let registration = if format_only {
            version.clone()
        } else {
            json!({"id":7})
        };
        let m = serve(vec![
            route(
                "POST",
                "/subjects/t-value/versions",
                200,
                &registration.to_string(),
            ),
            route("POST", "/subjects/t-value", 200, &version.to_string()),
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &local.to_string(),
            ),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Prefix);
        for register in [false, true] {
            let err = enc
                .from_file("t", &file, None, register, false, None)
                .await
                .unwrap_err();
            if !register || format_only {
                assert!(
                    matches!(
                        err.registry(),
                        Some(kaf_codec::RegistryError::WriterConflict(_))
                    ),
                    "{err}"
                );
            } else {
                // An ID-only registration needs the numeric read to see this conflict.
                assert!(
                    err.to_string()
                        .contains("schema file and registry returned conflicting writer schemas"),
                    "{err}"
                );
            }
        }
    }
}

#[tokio::test]
async fn qualified_file_subject_scopes_unqualified_references() {
    let mut file = NewSchema::new(SchemaType::Json, r#"{"$ref":"dep.json"}"#);
    file.references.push(Reference {
        name: "dep.json".into(),
        subject: "dep".into(),
        version: 1,
    });
    let writer = json!({"schemaType":"JSON","schema":file.schema,"references":file.references});
    let dep = |ctx: &str, ty: &str| {
        json!({"subject":format!(":.{ctx}:dep"), "id":2, "version":1,
        "schemaType":"JSON","schema":json!({"type":ty}).to_string()})
        .to_string()
    };
    let m = serve(vec![
        route(
            "GET",
            "/subjects/:.billing:dep/versions/1",
            200,
            &dep("billing", "string"),
        ),
        route(
            "GET",
            "/subjects/:.other:dep/versions/1",
            200,
            &dep("other", "integer"),
        ),
        route(
            "POST",
            "/subjects/:.billing:t-value/versions",
            200,
            r#"{"id":7}"#,
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            200,
            &writer.to_string(),
        ),
    ])
    .await;
    let enc = Encoder::new(
        reg(&m.url),
        EncoderOptions {
            context: Some(".other".into()),
            validate: true,
            ..Default::default()
        },
    );
    let schema = enc
        .from_file(
            "t",
            &file,
            Some(Subject::parse(":.billing:t-value", None)),
            true,
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        enc.encode(&schema, &json!("EUR")).unwrap().bytes,
        b"\x00\x00\x00\x00\x07\"EUR\""
    );
    assert!(enc.encode(&schema, &json!(5)).is_err());
    let requests = m.recorded.requests.lock().unwrap();
    assert!(requests[0].starts_with("GET /subjects/:.billing:dep/versions/1 "));
    assert!(!requests.iter().any(|r| r.contains(".other:")));
}

#[tokio::test]
async fn a_disagreeing_endpoint_still_protects_its_own_requested_identity() {
    let h = "02020202-0202-0202-0202-020202020202";
    for from_guid in [true, false] {
        let public = json!({"subject":"a","version":1,"id":7,"schemaType":"JSON","schema":PII});
        let claimed =
            json!({"subject":"b","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":PII});
        let id8 = json!({"guid":G,"schemaType":"JSON","schema":PII});
        let mut local = json!({"guid":h,"schemaType":"JSON","schema":PII});
        let mut global = claimed.clone();
        if from_guid {
            local["ruleSet"] = rules();
        } else {
            global["ruleSet"] = rules();
        }
        let mut numeric = route("GET", "/schemas/ids/7", 200, &local.to_string());
        let mut guid = route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        );
        let first = if from_guid { &mut numeric } else { &mut guid };
        first.responses.push_front((
            403,
            r#"{"error_code":403,"message":"denied"}"#.to_owned(),
            vec![],
        ));
        let m = serve(vec![
            numeric,
            guid,
            route(
                "GET",
                "/subjects/a/versions/latest",
                200,
                &public.to_string(),
            ),
            route(
                "GET",
                "/subjects/b/versions/latest",
                200,
                &claimed.to_string(),
            ),
            route("GET", "/schemas/ids/8", 200, &id8.to_string()),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Prefix);
        let (one, two, reason) = if from_guid {
            (sel("a"), sel(&format!("guid:{G}")), "does not verify GUID")
        } else {
            (sel("id:8"), sel("b"), "mismatched schema GUIDs")
        };
        let cached = enc.resolve("t", &one, true, None).await.unwrap();
        check(&enc, &cached, false);
        let err = enc.resolve("t", &two, false, None).await.unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        check(&enc, &cached, true);
    }
}

#[tokio::test]
async fn an_agreed_guid_links_the_cached_id_before_metadata_reconciliation() {
    // With a GUID selector and only the global rule, neither the ID endpoint
    // nor the cached subject supplies protection. The link must survive failure.
    for (from_guid, local_rule) in [(true, true), (true, false), (false, false)] {
        let public = json!({"subject":"a","version":1,"id":7,"schemaType":"JSON","schema":PII});
        let mut subject = public.clone();
        subject["subject"] = json!("b");
        subject["guid"] = json!(G);
        subject["metadata"] = json!({"tags":{"$.ssn":["PII"]}});
        let mut local = json!({"guid":G,"schemaType":"JSON","schema":PII,"metadata":{}});
        let mut global = subject.clone();
        if local_rule {
            local["ruleSet"] = rules();
        } else {
            global["ruleSet"] = rules();
        }
        let mut numeric = route("GET", "/schemas/ids/7", 200, &local.to_string());
        numeric.responses.push_front((
            403,
            r#"{"error_code":403,"message":"denied"}"#.to_owned(),
            vec![],
        ));
        let m = serve(vec![
            numeric,
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
            route(
                "GET",
                "/subjects/a/versions/latest",
                200,
                &public.to_string(),
            ),
            route(
                "GET",
                "/subjects/b/versions/latest",
                200,
                &subject.to_string(),
            ),
        ])
        .await;
        let enc = encoder(&reg(&m.url), IdPlacement::Prefix);
        let cached = enc.resolve("t", &sel("a"), true, None).await.unwrap();
        assert_eq!(cached.info.guid, None);
        check(&enc, &cached, false);
        let two = if from_guid {
            sel(&format!("guid:{G}"))
        } else {
            sel("b")
        };
        let err = enc.resolve("t", &two, false, None).await.unwrap_err();
        assert!(
            err.to_string().contains("conflicting protection metadata"),
            "{err}"
        );
        check(&enc, &cached, true);
    }
}

#[tokio::test]
async fn decoder_discovery_protects_the_cached_encoder_only_in_its_context() {
    let local = json!({"schemaType":"JSON","schema":PII,"ruleSet":rules()});
    let mut routes = vec![];
    for ctx in ["billing", "other"] {
        let subject = format!(":.{ctx}:a");
        let writer = json!({"subject":subject,"version":1,"id":7,"schemaType":"JSON","schema":PII});
        routes.push(route(
            "GET",
            &format!("/subjects/{subject}/versions/latest"),
            200,
            &writer.to_string(),
        ));
        let mut numeric = route(
            "GET",
            &format!("/contexts/.{ctx}/schemas/ids/7"),
            200,
            &local.to_string(),
        );
        numeric.responses.push_front((
            403,
            r#"{"error_code":403,"message":"denied"}"#.to_owned(),
            vec![],
        ));
        routes.push(numeric);
    }
    let m = serve(routes).await;
    let mut config = RegistryConfig::new(&m.url);
    config.context = ".billing".into();
    let client = Arc::new(RegistryClient::new(config).unwrap());
    let enc = encoder(&client, IdPlacement::Prefix);
    let billing = enc
        .resolve("t", &sel(":.billing:a"), true, None)
        .await
        .unwrap();
    let other = enc
        .resolve("t", &sel(":.other:a"), true, None)
        .await
        .unwrap();
    check(&enc, &billing, false);
    check(&enc, &other, false);
    let dec = Decoder::new(Some(client), DecoderOptions::default()).unwrap();
    let frame = [("__value_schema_id", Some(&[0_u8, 0, 0, 0, 7][..]))];
    let decoded = dec
        .decode("t", &frame, br#"{"ssn":"private-123"}"#, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decoded.value, "<encrypted>");
    check(&enc, &billing, true);
    check(&enc, &other, false);
}

#[tokio::test]
async fn denied_id_inherits_a_rejected_global_rule_via_a_subject() {
    let subject =
        json!({"subject":"s","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":PII});
    let global = json!({"id":0,"guid":G,"schemaType":"JSON","schema":PII,"ruleSet":rules()});
    let m = serve(vec![
        route(
            "GET",
            "/schemas/ids/7",
            403,
            r#"{"error_code":403,"message":"denied"}"#,
        ),
        route(
            "GET",
            "/subjects/s/versions/latest",
            200,
            &subject.to_string(),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        ),
    ])
    .await;
    let client = reg(&m.url);
    let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
    let frame = [("__value_schema_id", Some([0_u8, 0, 0, 0, 7]))];
    let payload = br#"{"ssn":"private-123"}"#;
    assert!(
        dec.decode("t", &frame, payload, false)
            .await
            .unwrap()
            .is_none()
    );

    let err = encoder(&client, IdPlacement::Prefix)
        .resolve("t", &sel("s"), false, None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err.registry(),
            Some(kaf_codec::RegistryError::InvalidResponse { .. })
        ),
        "{err}"
    );
    // There is no successful numeric response to supply either format or rule.
    let masked = dec
        .decode_prepared("t", &frame, payload, false)
        .unwrap()
        .unwrap();
    assert_eq!(masked.value, "<encrypted>");
    let info = masked.schema.unwrap();
    assert_eq!(info.format, SchemaType::Json);
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!((info.id, info.guid, info.subject), (Some(7), None, None));
}

const ID_HEADER: &[u8] = &[0, 0, 0, 0, 7];
const GUID_HEADER: &[u8] = &[1; 17];
const PAYLOAD: &[u8] = br#"{"city":"Berlin","ssn":"example"}"#;

async fn decode_frame(dec: &Decoder, header: &[u8]) -> kaf_codec::Decoded {
    dec.decode("t", &[("__value_schema_id", Some(header))], PAYLOAD, false)
        .await
        .unwrap()
        .unwrap()
}

const CITY: &str = r#"{"type":"object","properties":{"city":{"type":"string","confluent:tags":["PII"]},"ssn":{"type":"string"}}}"#;
const SSN: &str = r#"{"type":"object","properties":{"city":{"type":"string"},"ssn":{"type":"string","confluent:tags":["PII"]}}}"#;

fn assert_cached_mask(dec: &Decoder, header: &[u8], whole: bool, case: &str) {
    let decoded = dec
        .decode_prepared("t", &[("__value_schema_id", Some(header))], PAYLOAD, false)
        .unwrap()
        .unwrap();
    let info = decoded.schema.unwrap();
    if whole {
        assert_eq!(decoded.value, "<encrypted>", "{case}");
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.id, (header == ID_HEADER).then_some(7));
        assert_eq!(info.guid.as_deref(), (header == GUID_HEADER).then_some(G));
        assert_eq!((info.subject, info.version), (None, None));
    } else {
        assert_eq!(
            decoded.value,
            json!({"city":"<encrypted>","ssn":"example"}),
            "{case}"
        );
    }
}

#[tokio::test]
async fn cached_selective_mask_upgrades_after_a_conflicting_selector() {
    for conflict in ["rules", "metadata", "schema", "references", "guid", "none"] {
        for with_guid in [false, true] {
            if conflict == "guid" && !with_guid {
                continue;
            }
            let mut writer =
                json!({"schemaType":"JSON","schema":CITY,"ruleSet":rules(),"metadata":{}});
            let mut headers = vec![ID_HEADER];
            if with_guid {
                writer["guid"] = json!(G);
                headers.push(GUID_HEADER);
            }
            let mut subject = writer.clone();
            subject["subject"] = json!("s");
            subject["id"] = json!(7);
            subject["version"] = json!(1);
            let reason = match conflict {
                "rules" => {
                    subject["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
                    "conflicting encryption rules"
                }
                "metadata" => {
                    subject["metadata"] = json!({"tags":{"$.ssn":["PII"]}});
                    "conflicting protection metadata"
                }
                "schema" => {
                    subject["schema"] = json!(SSN);
                    "conflicting protected schemas or references"
                }
                "references" => {
                    subject["references"] = json!([{"name":"x","subject":"d","version":2}]);
                    "conflicting protected schemas or references"
                }
                "guid" => {
                    // The writer, rules and metadata all agree. Only the
                    // verifier sees the advertised GUID contradict the local ID.
                    subject["guid"] = json!("02020202-0202-0202-0202-020202020202");
                    "mismatched schema GUIDs"
                }
                _ => "",
            };
            let m = serve(vec![
                route(
                    "GET",
                    "/subjects/s/versions/latest",
                    200,
                    &subject.to_string(),
                ),
                route("GET", "/schemas/ids/7", 200, &writer.to_string()),
                route(
                    "GET",
                    &format!("/schemas/guids/{G}"),
                    200,
                    &writer.to_string(),
                ),
            ])
            .await;
            let client = reg(&m.url);
            let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
            let selective = json!({"city":"<encrypted>","ssn":"example"});
            for header in &headers {
                assert_eq!(decode_frame(&dec, header).await.value, selective);
            }
            let result = encoder(&client, IdPlacement::Prefix)
                .resolve("t", &sel("s"), false, None)
                .await;
            if conflict == "none" {
                result.unwrap();
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(reason), "{error}");
            }
            for header in headers {
                assert_cached_mask(&dec, header, conflict != "none", conflict);
            }
        }
    }
}

#[tokio::test]
async fn direct_writer_reads_and_submissions_recheck_the_mask_without_an_encoder() {
    let writer = json!({"schemaType":"JSON","schema":CITY,"ruleSet":rules(),"guid":G});
    for (operation, change) in [
        ("version", "inline tags"),
        ("version", "references"),
        ("version", "format"),
        ("version", "late metadata"),
        ("version", "none"),
        ("register", "input tags"),
        ("register", "inline tags"),
        ("register", "references"),
        ("register", "id only"),
        ("lookup", "input tags"),
        ("lookup", "inline tags"),
        ("lookup", "none"),
    ] {
        let mut reply = writer.clone();
        reply["id"] = json!(7);
        reply["version"] = json!(1);
        reply["subject"] = json!("s");
        let mut file = NewSchema::new(SchemaType::Json, CITY);
        file.rule_set = Some(rules());
        match change {
            // A provider can strip or relocate tags during normalization.
            "input tags" => file.schema = SSN.to_owned(),
            "inline tags" => reply["schema"] = json!(SSN),
            "references" => reply["references"] = json!([{"name":"x","subject":"dep","version":1}]),
            "format" => reply["schemaType"] = json!("AVRO"),
            "late metadata" => reply["metadata"] = json!({"tags":{"$.ssn":["PII"]}}),
            "id only" => reply = json!({"id":7}),
            _ => {}
        }
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &writer.to_string()),
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &writer.to_string(),
            ),
            route(
                "GET",
                "/subjects/s/versions/latest",
                200,
                &reply.to_string(),
            ),
            route("POST", "/subjects/s/versions", 200, &reply.to_string()),
            route("POST", "/subjects/s", 200, &reply.to_string()),
        ])
        .await;
        let client = reg(&m.url);
        let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        for header in [ID_HEADER, GUID_HEADER] {
            let initial = decode_frame(&dec, header).await;
            assert_eq!(initial.value, json!({"city":"<encrypted>","ssn":"example"}));
            assert_eq!(initial.schema.unwrap().guid.as_deref(), Some(G));
        }
        let subject = Subject::new("s");
        match operation {
            "version" => {
                client
                    .version(&subject, kaf_codec::Version::Latest, false)
                    .await
                    .unwrap();
            }
            _ => {
                let result = if operation == "register" {
                    client.register(&subject, &file, true).await.map(|_| ())
                } else {
                    client.lookup(&subject, &file, true).await.map(|_| ())
                };
                if matches!(change, "none" | "id only") {
                    result.unwrap();
                } else {
                    assert!(
                        matches!(result, Err(kaf_codec::RegistryError::WriterConflict(_))),
                        "{operation} {change}: {result:?}"
                    );
                }
            }
        }
        for header in [ID_HEADER, GUID_HEADER] {
            assert_cached_mask(&dec, header, !matches!(change, "none" | "id only"), change);
        }
    }
}

#[tokio::test]
async fn selective_masks_preserve_equivalent_named_context_bindings_and_aliases() {
    let schema = json!({"type":"object","properties":{
        "city":{"type":"string","confluent:tags":["PII"]},
        "ssn":{"$ref":"ssn.json"},"state":{"$ref":"state.json"}
    }})
    .to_string();
    let bare = json!([{"name":"ssn.json","subject":"ssn","version":1},
        {"name":"state.json","subject":"state","version":1}]);
    let qualified = json!([{"name":"state.json","subject":":.sales:state","version":1},
        {"name":"ssn.json","subject":":.sales:ssn","version":1}]);
    let repeated = json!([qualified[0], qualified[1], qualified[0]]);
    let writer = |refs: &Value| {
        json!({"schemaType":"JSON","schema":schema,"guid":G,
        "references":refs,"ruleSet":rules()})
    };
    let check = |record: kaf_codec::Decoded| {
        assert_eq!(record.value, json!({"city":"<encrypted>","ssn":"example"}));
        let info = record.schema.unwrap();
        assert_eq!(info.id, Some(7));
        assert_eq!(info.guid.as_deref(), Some(G));
        assert_eq!(info.context.as_deref(), Some(".sales"));
        assert_eq!(info.subject.as_deref(), Some(":.sales:t-value"));
        assert_eq!(info.version, Some(1));
    };
    for (numeric_refs, global_refs) in [(&bare, &repeated), (&repeated, &bare)] {
        for headers in [[ID_HEADER, GUID_HEADER], [GUID_HEADER, ID_HEADER]] {
            let mut global = writer(global_refs);
            global["id"] = json!(7);
            // A raw version read supplies no rules and mixes both spellings.
            let owner = Subject::in_context("t-value", ".sales");
            let mut version = json!({"subject":owner.qualified(),"version":1,"id":7,"guid":G,
                "schemaType":"JSON","schema":schema,"references":[bare[0],qualified[0],qualified[1]]});
            let mut inspect = route(
                "GET",
                "/subjects/:.sales:t-value/versions/latest",
                200,
                &version.to_string(),
            );
            // The same subject name in the default context really is a different target.
            version["version"] = json!(2);
            version["references"][1]["subject"] = json!(":.:state");
            inspect
                .responses
                .push_back((200, version.to_string(), vec![]));
            let dep = |name: &str, id: i32| {
                let subject = format!(":.sales:{name}");
                let body = json!({"subject":subject,"version":1,"id":id,"schemaType":"JSON",
                    "schema":r#"{"type":"string"}"#});
                route(
                    "GET",
                    &format!("/subjects/{subject}/versions/1"),
                    200,
                    &body.to_string(),
                )
            };
            let m = serve(vec![
                route(
                    "GET",
                    "/contexts/.sales/schemas/ids/7",
                    200,
                    &writer(numeric_refs).to_string(),
                ),
                route(
                    "GET",
                    &format!("/schemas/guids/{G}"),
                    200,
                    &global.to_string(),
                ),
                route(
                    "GET",
                    "/contexts/.sales/schemas/ids/7/versions",
                    200,
                    r#"[{"subject":"t-value","version":1}]"#,
                ),
                dep("ssn", 8),
                dep("state", 9),
                inspect,
            ])
            .await;
            let mut config = RegistryConfig::new(&m.url);
            config.context = ".sales".into();
            let client = Arc::new(RegistryClient::new(config).unwrap());
            let decoder = Decoder::new(
                Some(client.clone()),
                DecoderOptions {
                    value: DecodeAs::JsonSchema,
                    validate: true,
                    ..Default::default()
                },
            )
            .unwrap();
            for header in headers {
                check(decode_frame(&decoder, header).await);
            }
            for changed in [false, true] {
                client
                    .version(&owner, kaf_codec::Version::Latest, false)
                    .await
                    .unwrap();
                for header in headers {
                    let record = decoder
                        .decode_prepared(
                            "t",
                            &[(wire::VALUE_SCHEMA_ID_HEADER, Some(header))],
                            PAYLOAD,
                            false,
                        )
                        .unwrap()
                        .unwrap();
                    if changed {
                        assert_eq!(record.value, kaf_codec::ENCRYPTED);
                        let info = record.schema.unwrap();
                        assert_eq!(info.encrypted, ["$"]);
                        assert_eq!(info.id, (header == ID_HEADER).then_some(7));
                        assert_eq!(info.guid.as_deref(), (header == GUID_HEADER).then_some(G));
                        // Inspection contradicts the mask, not the verified numeric
                        // revision. Only the wire ID still identifies these subjects.
                        let wire_id = header == ID_HEADER;
                        assert_eq!(
                            info.subject.as_deref(),
                            wire_id.then_some(":.sales:t-value")
                        );
                        assert_eq!(info.version, wire_id.then_some(1));
                    } else {
                        check(record);
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn a_fallback_id_and_guid_only_mask_compare_each_import_in_its_own_context() {
    let schema =
        json!({"properties":{"city":{"confluent:tags":["PII"]},"ssn":{"$ref":"dep.json"}}});
    let writer = |subject| {
        json!({"schemaType":"JSON","schema":schema.to_string(),"guid":G,
        "ruleSet":rules(),"references":[{"name":"dep.json","subject":subject,"version":1}]})
    };
    for (pin, conflict) in [(":.:dep", false), ("dep", true)] {
        for [first, second] in [[ID_HEADER, GUID_HEADER], [GUID_HEADER, ID_HEADER]] {
            let numeric = writer("dep");
            // No ID on the global endpoint. A relative name there selects
            // .sales:dep, whereas the numeric GET fell back to the default.
            let global = writer(pin);
            let server = serve_with(move |method, path, _, _| {
                let body = match (method, path) {
                    ("GET", "/contexts/.sales/schemas/ids/7") => {
                        return (
                            404,
                            r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
                            vec![],
                        );
                    }
                    ("GET", "/schemas/ids/7") => numeric.clone(),
                    ("GET", path) if path == format!("/schemas/guids/{G}") => global.clone(),
                    ("GET", "/subjects/dep/versions/1") => leaf_version_for("dep", 8),
                    ("GET", "/subjects/:.sales:dep/versions/1") => {
                        leaf_version_for(":.sales:dep", 9)
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, body.to_string(), vec![])
            })
            .await;
            let mut config = RegistryConfig::new(&server.url);
            config.context = ".sales".into();
            let decoder = Decoder::new(
                Some(Arc::new(RegistryClient::new(config).unwrap())),
                DecoderOptions {
                    resolve_subjects: false,
                    ..Default::default()
                },
            )
            .unwrap();
            decode_frame(&decoder, first).await;
            assert_cached_mask(&decoder, first, false, "before alias");
            let info = decode_frame(&decoder, second).await.schema.unwrap();
            if !conflict {
                let local = second == ID_HEADER;
                assert_eq!(
                    info.context.as_deref(),
                    Some(if local { "." } else { ".sales" })
                );
                assert_eq!(info.id, local.then_some(7));
                assert_eq!(info.guid.as_deref(), Some(G));
            }
            for header in [first, second] {
                assert_cached_mask(&decoder, header, conflict, pin);
            }
        }
    }
}

#[tokio::test]
async fn a_guid_mask_requires_the_same_reference_bindings_even_on_ruleless_inspection() {
    let schema =
        json!({"properties":{"city":{"confluent:tags":["PII"]},"ssn":{"$ref":"dep.json"}}});
    let global = json!({"schemaType":"JSON","schema":schema.to_string(),"ruleSet":rules(),"guid":G,
        "references":[{"name":"dep.json","subject":"dep","version":1}]});
    let dep = json!({"schemaType":"JSON","schema":"{}","subject":"dep","version":1,"id":8});
    for change in ["name", "subject", "version", "owner", "none"] {
        let owner = Subject::in_context("s", if change == "owner" { ".other" } else { "." });
        let mut reply = json!({"subject":owner.qualified(),"version":1,"id":7,"guid":G,
            "schemaType":"JSON","schema":schema.to_string(),"references":global["references"]});
        match change {
            "name" => reply["references"][0]["name"] = json!("other.json"),
            "subject" => reply["references"][0]["subject"] = json!("other"),
            "version" => reply["references"][0]["version"] = json!(2),
            _ => {}
        }
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{G}"),
                200,
                &global.to_string(),
            ),
            route("GET", "/subjects/dep/versions/1", 200, &dep.to_string()),
            route(
                "GET",
                &format!("/subjects/{owner}/versions/latest"),
                200,
                &reply.to_string(),
            ),
        ])
        .await;
        let client = reg(&m.url);
        let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        decode_frame(&dec, GUID_HEADER).await;
        assert_cached_mask(&dec, GUID_HEADER, false, "before inspection");
        client
            .version(&owner, kaf_codec::Version::Latest, false)
            .await
            .unwrap();
        assert_cached_mask(&dec, GUID_HEADER, change != "none", change);
    }
}

const LEAF: &str = r#"{"type":"string"}"#;
const LEAF_GUID: &str = "02020202-0202-0202-0202-020202020202";

fn leaf_version_for(subject: &str, id: i32) -> Value {
    json!({"subject":subject,"version":1,"id":id,"schemaType":"JSON","schema":LEAF})
}

fn leaf_version() -> Value {
    leaf_version_for("leaf", 8)
}

async fn serve_dependency(direct: bool, leaf: &Value, routes: Vec<Route>) -> Mock {
    serve(dependency_routes(direct, leaf, routes)).await
}

fn dependency_routes(direct: bool, leaf: &Value, mut routes: Vec<Route>) -> Vec<Route> {
    let leaf_ref = json!({"name":"leaf.json","subject":"leaf","version":1});
    let middle = json!({"subject":"middle","version":1,"id":9,"schemaType":"JSON",
        "schema":r#"{"$ref":"leaf.json"}"#,"references":[leaf_ref]});
    let binding = if direct {
        leaf_ref
    } else {
        json!({"name":"middle.json","subject":"middle","version":1})
    };
    let schema = json!({"type":"object","properties":{
        "city":{"type":"string","confluent:tags":["PII"]},"ssn":{"$ref":binding["name"]}}});
    let root = json!({"schemaType":"JSON","schema":schema.to_string(),"guid":G,
        "references":[binding],"ruleSet":{"domainRules":[{"type":"ENCRYPT","tags":["PII"],
            "name":"enc","kind":"TRANSFORM","mode":"WRITEREAD","params":{"encrypt.kek.name":"k"}}]}});
    routes.extend([
        route("GET", "/schemas/ids/7", 200, &root.to_string()),
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &root.to_string(),
        ),
        route(
            "GET",
            "/subjects/middle/versions/1",
            200,
            &middle.to_string(),
        ),
        route("GET", "/subjects/leaf/versions/1", 200, &leaf.to_string()),
    ]);
    routes
}

fn parent_decoder(client: &Arc<RegistryClient>) -> Decoder {
    Decoder::new(
        Some(client.clone()),
        DecoderOptions {
            value: kaf_codec::DecodeAs::JsonSchema,
            validate: true,
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap()
}

#[tokio::test]
async fn selective_masks_recheck_direct_and_transitive_pinned_documents() {
    // Synthetic contradictory responses: CP itself pins one immutable writer
    // per version. The parent bindings never change, only the observed leaf.
    let leaf = leaf_version();
    let changed = r#"{"type":"string","confluent:tags":["PII"]}"#;
    let leaf_guid = LEAF_GUID;
    for direct in [true, false] {
        for change in [
            "latest",
            "renumbered",
            "numeric",
            "late claim",
            "late metadata",
            "late rule",
            "other version",
            "other context",
            "matching",
        ] {
            let mut latest = leaf.clone();
            match change {
                "latest" => latest["schema"] = json!(changed),
                "renumbered" => latest["id"] = json!(10),
                "late claim" => latest["guid"] = json!(leaf_guid),
                "late metadata" => latest["metadata"] = json!({"tags":{"$":["PII"]}}),
                "late rule" => latest["ruleSet"] = rules(),
                "other version" => {
                    latest["schema"] = json!(changed);
                    latest["version"] = json!(2);
                    latest["id"] = json!(10);
                }
                "other context" => {
                    latest["schema"] = json!(changed);
                    latest["subject"] = json!(":.other:leaf");
                }
                _ => {}
            }
            let subject = Subject::parse(latest["subject"].as_str().unwrap(), None);
            let m = serve_dependency(
                direct,
                &leaf,
                vec![
                    route(
                        "GET",
                        &format!("/subjects/{subject}/versions/latest"),
                        200,
                        &latest.to_string(),
                    ),
                    route(
                        "GET",
                        "/schemas/ids/8",
                        200,
                        &json!({"schemaType":"JSON","schema":changed}).to_string(),
                    ),
                    route(
                        "GET",
                        &format!("/schemas/guids/{leaf_guid}"),
                        200,
                        &json!({"schemaType":"JSON","schema":changed,"guid":leaf_guid}).to_string(),
                    ),
                ],
            )
            .await;
            let client = reg(&m.url);
            let warm = parent_decoder(&client);
            for header in [GUID_HEADER, ID_HEADER] {
                decode_frame(&warm, header).await;
                assert_cached_mask(&warm, header, false, "initially selective");
            }
            if change == "numeric" {
                client.schema_by_id(".", 8).await.unwrap();
            } else {
                if change == "late claim" {
                    // The conflicting global document is unrelated until the
                    // version inspection connects its GUID to the leaf ID.
                    client
                        .schema_by_guid(leaf_guid.parse().unwrap())
                        .await
                        .unwrap();
                    assert_cached_mask(&warm, GUID_HEADER, false, "before claim");
                }
                let result = client
                    .version(&subject, kaf_codec::Version::Latest, false)
                    .await;
                if matches!(change, "latest" | "renumbered") {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("conflicting writers")
                    );
                } else {
                    result.unwrap();
                }
            }
            let whole = !matches!(change, "other version" | "other context" | "matching");
            let fresh = parent_decoder(&client);
            for header in [GUID_HEADER, ID_HEADER] {
                assert_cached_mask(&warm, header, whole, change);
                decode_frame(&fresh, header).await;
                assert_cached_mask(&fresh, header, whole, change);
            }
        }
    }
}

fn assert_owner_conflict(err: kaf_codec::RegistryError) {
    assert!(
        matches!(&err, kaf_codec::RegistryError::WriterConflict(pin) if pin == "schema GUID"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_disputed_pinned_guid_cannot_restore_a_selective_mask() {
    let other = "03030303-0303-0303-0303-030303030303";
    for case in [
        "cached numeric",
        "verified alias",
        "verified alias, same text",
        "same text",
        "matching",
        "omitted",
    ] {
        let mut leaf = leaf_version();
        leaf["guid"] = json!(LEAF_GUID);
        let disputed_text = matches!(case, "cached numeric" | "verified alias");
        let text = if disputed_text {
            r#"{"type":"string","confluent:tags":["PII"]}"#
        } else {
            LEAF
        };
        let global = json!({"schemaType":"JSON","schema":text,"guid":LEAF_GUID});
        let mut numeric = json!({"schemaType":"JSON","schema":LEAF});
        match case {
            "cached numeric" | "same text" => numeric["guid"] = json!(other),
            "matching" => numeric["guid"] = json!(LEAF_GUID),
            _ => {}
        }
        let alias = json!({"subject":"alias","version":1,"id":8,"guid":other,"schemaType":"JSON","schema":LEAF});
        let m = serve_dependency(
            false,
            &leaf,
            vec![
                route(
                    "GET",
                    &format!("/schemas/guids/{LEAF_GUID}"),
                    200,
                    &global.to_string(),
                ),
                route(
                    "GET",
                    &format!("/schemas/guids/{other}"),
                    200,
                    &json!({"schemaType":"JSON","schema":LEAF,"guid":other}).to_string(),
                ),
                route(
                    "GET",
                    "/subjects/alias/versions/latest",
                    200,
                    &alias.to_string(),
                ),
                route("GET", "/schemas/ids/8", 200, &numeric.to_string()),
            ],
        )
        .await;
        let client = reg(&m.url);
        let warm = parent_decoder(&client);
        for header in [GUID_HEADER, ID_HEADER] {
            decode_frame(&warm, header).await;
            assert_cached_mask(&warm, header, false, "initially selective");
        }
        client
            .schema_by_guid(LEAF_GUID.parse().unwrap())
            .await
            .unwrap();
        assert_cached_mask(&warm, GUID_HEADER, disputed_text, "after global lookup");
        if matches!(case, "verified alias" | "verified alias, same text") {
            // No numeric GUID. Even for identical text the two active owners
            // disagree on the import's GUID before either alias is verified.
            let result = client.schema_by_id(".", 8).await;
            if disputed_text {
                assert_owner_conflict(result.unwrap_err());
            } else {
                assert_eq!(result.unwrap().guid, None);
            }
            client
                .version(&Subject::new("alias"), kaf_codec::Version::Latest, false)
                .await
                .unwrap();
            for header in [GUID_HEADER, ID_HEADER] {
                assert_cached_mask(&warm, header, true, "before verification");
            }
            let alias = encoder(&client, IdPlacement::Prefix)
                .resolve("t", &sel("alias"), false, None)
                .await
                .unwrap();
            assert_eq!(alias.info.guid.as_deref(), Some(other));
        } else if matches!(case, "cached numeric" | "same text") {
            assert_owner_conflict(client.schema_by_id(".", 8).await.unwrap_err());
        } else {
            client.schema_by_id(".", 8).await.unwrap();
        }
        let whole = !matches!(case, "matching" | "omitted");
        let fresh = parent_decoder(&client);
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&warm, header, whole, case);
            decode_frame(&fresh, header).await;
            assert_cached_mask(&fresh, header, whole, case);
        }
    }
}

const OTHER_GUID: &str = "03030303-0303-0303-0303-030303030303";
const UNRELATED_GUID: &str = "04040404-0404-0404-0404-040404040404";
const LEAF_GUIDS: [&str; 3] = [LEAF_GUID, OTHER_GUID, UNRELATED_GUID];

fn numeric_leaf(guid: Option<&str>) -> kaf_testkit::registry::Response {
    let mut reply = json!({"schemaType":"JSON","schema":LEAF});
    if let Some(guid) = guid {
        reply["guid"] = json!(guid);
    }
    (200, reply.to_string(), vec![])
}

fn leaf_lookups(server: &Mock) -> usize {
    server
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with("GET /schemas/ids/8 "))
        .count()
}

async fn cached_leaf_after_race(
    client: &RegistryClient,
    server: &Mock,
    evicted: bool,
) -> Arc<kaf_codec::registry::Schema> {
    // The corrected response deliberately agrees with the first one, so
    // its contents alone cannot prove eviction. Count actual GETs too.
    assert_eq!(leaf_lookups(server), 2);
    let retry = client.schema_by_id(".", 8).await.unwrap();
    let expected = if evicted { 3 } else { 2 };
    assert_eq!(leaf_lookups(server), expected);
    assert!(Arc::ptr_eq(
        &retry,
        &client.schema_by_id(".", 8).await.unwrap()
    ));
    assert_eq!(leaf_lookups(server), expected);
    retry
}

async fn warm_parent(client: &Arc<RegistryClient>) -> Decoder {
    let decoder = parent_decoder(client);
    for header in [GUID_HEADER, ID_HEADER] {
        decode_frame(&decoder, header).await;
        assert_cached_mask(&decoder, header, false, "initially selective");
    }
    decoder
}

// None of the global replies carries an ID or a rule. After the retry,
// protection for the losing GUID cannot come from the numeric cache.
async fn check_leaf_frames(decoder: &Decoder, prepare: bool, disputed: bool) {
    let payload = br#""private""#;
    for guid in LEAF_GUIDS {
        let id = wire::SchemaId::Guid(guid.parse().unwrap());
        let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(wire::header_value(id)))];
        if prepare {
            decoder.prepare(&headers, payload, false).await;
        }
        let frame = decoder
            .decode_prepared("t", &headers, payload, false)
            .unwrap()
            .unwrap();
        let info = frame.schema.unwrap();
        assert_eq!(info.guid.as_deref(), Some(guid));
        assert_eq!((info.id, info.subject, info.version), (None, None, None));
        if disputed && guid != UNRELATED_GUID {
            assert_eq!(frame.value, kaf_codec::ENCRYPTED, "{guid}");
            assert_eq!(info.encrypted, ["$"], "{guid}");
        } else {
            assert_eq!(frame.value, "private", "{guid}");
            assert!(info.encrypted.is_empty(), "{guid}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_numeric_misses_cannot_undo_a_disputed_parent_mask() {
    let a = Some(LEAF_GUID);
    let b = Some(OTHER_GUID);
    for (first, late) in [(b, a), (a, b), (a, a), (a, None), (b, None), (None, b)] {
        let mut leaf = leaf_version();
        leaf["guid"] = json!(LEAF_GUID);
        let routes = dependency_routes(false, &leaf, vec![]);
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            if path == "/schemas/ids/8" {
                return numeric_leaf(if hold() { late } else { first });
            }
            if method == "DELETE" && path == "/subjects/leaf/versions/1" {
                return (200, "1".into(), vec![]);
            }
            if let Some(guid) = path.strip_prefix("/schemas/guids/")
                && LEAF_GUIDS.contains(&guid)
            {
                return numeric_leaf(Some(guid));
            }
            let route = routes
                .iter()
                .find(|r| r.method == method && r.path == path)
                .unwrap();
            route.responses[0].clone()
        })
        .await;
        let client = reg(&server.url);
        let warm = warm_parent(&client).await;
        check_leaf_frames(&warm, true, false).await;
        let reader = client.clone();
        let delayed = tokio::spawn(async move { reader.schema_by_id(".", 8).await });
        gate.started().await;
        let initial = client.schema_by_id(".", 8).await;
        if first == b {
            assert_owner_conflict(initial.unwrap_err());
        } else {
            assert_eq!(initial.unwrap().guid.as_deref(), first);
        }
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&warm, header, first == b, "first publication");
        }
        gate.release();
        let result = delayed.await.unwrap();
        let disputed = first.zip(late).is_some_and(|(x, y)| x != y);
        if disputed {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("conflicting writers")
            );
        } else if first.or(late) == b {
            assert_owner_conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap().guid.as_deref(), late);
        }
        let whole = first == b || late == b;
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&warm, header, whole, "late publication");
        }
        let winner = first.or(late);
        if winner == b {
            // The version still disagrees. Only two conflicting ID replies
            // (not a provisional owner's claim) should require a third GET.
            assert_eq!(leaf_lookups(&server), 2);
            for _ in 0..2 {
                assert_owner_conflict(client.schema_by_id(".", 8).await.unwrap_err());
                assert_eq!(leaf_lookups(&server), 2 + usize::from(disputed));
            }
        } else {
            let retry = cached_leaf_after_race(&client, &server, disputed).await;
            assert_eq!(retry.guid.as_deref(), winner);
        }
        let fresh = parent_decoder(&client);
        check_leaf_frames(&warm, false, disputed).await;
        check_leaf_frames(&fresh, true, disputed).await;
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&warm, header, whole, "after retry");
            decode_frame(&fresh, header).await;
            assert_cached_mask(&fresh, header, whole, "fresh after retry");
        }
        if winner == b {
            client
                .delete_version(&Subject::new("leaf"), kaf_codec::Version::Number(1), false)
                .await
                .unwrap();
            let retry = client.schema_by_id(".", 8).await.unwrap();
            assert_eq!(retry.guid.as_deref(), winner);
            assert!(Arc::ptr_eq(
                &retry,
                &client.schema_by_id(".", 8).await.unwrap()
            ));
            assert_eq!(leaf_lookups(&server), 2 + usize::from(disputed));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_numeric_misses_compare_writers_even_when_guids_agree_or_are_absent() {
    for guid in [Some(LEAF_GUID), None] {
        for (field, changed) in [
            ("schemaType", json!("AVRO")),
            ("schema", json!(r#"{"type":"integer"}"#)),
            (
                "references",
                json!([{"name":"other.json","subject":"other","version":2}]),
            ),
        ] {
            let mut good = json!({"schemaType":"JSON", "schema":LEAF});
            if field == "references" {
                good["schema"] = json!(r#"{"$ref":"other.json"}"#);
                good["references"] = json!([{"name":"other.json","subject":"other","version":1}]);
            }
            if let Some(guid) = guid {
                good["guid"] = json!(guid);
            }
            let mut late = good.clone();
            late[field] = changed;
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                assert_eq!((method, path), ("GET", "/schemas/ids/8"));
                let reply = if hold() { &late } else { &good };
                (200, reply.to_string(), vec![])
            })
            .await;
            let client = reg(&server.url);
            let reader = client.clone();
            let delayed = tokio::spawn(async move { reader.schema_by_id(".", 8).await });
            gate.started().await;
            let first = client.schema_by_id(".", 8).await.unwrap();
            assert_eq!(first.guid.as_deref(), guid);
            gate.release();
            let err = delayed.await.unwrap().unwrap_err();
            assert!(
                matches!(err, kaf_codec::RegistryError::InvalidResponse { ref message, .. }
                if message.contains("conflicting writers")),
                "{field}: {err}"
            );
            let retry = cached_leaf_after_race(&client, &server, true).await;
            assert_eq!(retry.schema_type, SchemaType::Json);
            assert_eq!(retry.schema, first.schema);
            assert_eq!(retry.guid.as_deref(), guid);
            assert_eq!(retry.references, first.references);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_publication_and_version_alias_certification_check_each_other() {
    for alias_first in [true, false] {
        let mut leaf = leaf_version();
        leaf["guid"] = json!(LEAF_GUID);
        let routes = dependency_routes(true, &leaf, vec![]);
        let (numeric_gate, hold_numeric) = response_gate();
        let (global_gate, hold_global) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            if path == "/schemas/ids/8" {
                return numeric_leaf(hold_numeric().then_some(OTHER_GUID));
            }
            if path == format!("/schemas/guids/{LEAF_GUID}") {
                hold_global();
                return numeric_leaf(Some(LEAF_GUID));
            }
            let route = routes
                .iter()
                .find(|r| r.method == method && r.path == path)
                .unwrap();
            route.responses[0].clone()
        })
        .await;
        let client = reg(&server.url);
        let warm = warm_parent(&client).await;
        let reader = client.clone();
        let numeric = tokio::spawn(async move { reader.schema_by_id(".", 8).await });
        numeric_gate.started().await;
        // A concurrent ID miss returns no GUID. The encoder must not rely on
        // that omission if a concrete contradictory GUID publishes meanwhile.
        let enc = encoder(&client, IdPlacement::Header);
        let alias =
            tokio::spawn(async move { enc.resolve("t", &sel("leaf@1"), false, None).await });
        global_gate.started().await;
        if alias_first {
            global_gate.release();
            assert_eq!(
                alias.await.unwrap().unwrap().info.guid.as_deref(),
                Some(LEAF_GUID)
            );
            assert_cached_mask(&warm, ID_HEADER, false, "before conflicting GET");
            numeric_gate.release();
            let err = numeric.await.unwrap().unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
        } else {
            numeric_gate.release();
            assert_owner_conflict(numeric.await.unwrap().unwrap_err());
            assert_cached_mask(&warm, ID_HEADER, true, "before stale certification");
            global_gate.release();
            let err = alias.await.unwrap().unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
        }
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&warm, header, true, "after both publications");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evicted_numeric_writer_cannot_certify_a_selector_after_global_lookup() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for (target, refill, corrected) in [
        ("leaf@1", false, OTHER_GUID),
        ("leaf@1", true, LEAF_GUID),
        ("id:8", false, OTHER_GUID),
        ("id:8", true, LEAF_GUID),
    ] {
        let (numeric_gate, hold_numeric) = response_gate();
        let (global_gate, hold_global) = response_gate();
        let attempts = AtomicUsize::new(0);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", "/subjects/leaf/versions/1") => (200, leaf_version().to_string(), vec![]),
            ("GET", "/schemas/ids/8") => {
                let guid = match attempts.fetch_add(1, Ordering::Relaxed) {
                    0 => {
                        hold_numeric();
                        OTHER_GUID
                    }
                    1 => LEAF_GUID,
                    _ => corrected,
                };
                numeric_leaf(Some(guid))
            }
            ("GET", p) if p == format!("/schemas/guids/{LEAF_GUID}") => {
                hold_global();
                numeric_leaf(Some(LEAF_GUID))
            }
            ("GET", p) if p == format!("/schemas/guids/{OTHER_GUID}") => {
                numeric_leaf(Some(OTHER_GUID))
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let client = reg(&server.url);
        let reader = client.clone();
        let numeric = tokio::spawn(async move { reader.schema_by_id(".", 8).await });
        numeric_gate.started().await;
        // The pin omits its GUID. Like the direct ID selector, it must read
        // A from a concurrent numeric GET and verify against global A.
        let enc = encoder(&client, IdPlacement::Header);
        let pending =
            tokio::spawn(async move { enc.resolve("t", &sel(target), false, None).await });
        global_gate.started().await;
        numeric_gate.release();
        let err = numeric.await.unwrap().unwrap_err();
        assert!(err.to_string().contains("conflicting writers"), "{err}");
        assert_eq!(leaf_lookups(&server), 2);
        if refill {
            // Even another successful GET of A must not revive the evicted
            // observation held by the original selector.
            assert_eq!(
                client.schema_by_id(".", 8).await.unwrap().guid.as_deref(),
                Some(corrected)
            );
            assert_eq!(leaf_lookups(&server), 3);
        }
        global_gate.release();
        let err = pending.await.unwrap().unwrap_err();
        assert!(
            matches!(
                err.registry(),
                Some(kaf_codec::RegistryError::InvalidResponse { .. })
            ),
            "{err}"
        );
        assert!(err.to_string().contains("conflicting writers"), "{err}");

        // Only a new resolution using a corrected numeric observation can
        // produce a header. A stale alias would also veto the retry with B.
        let enc = encoder(&client, IdPlacement::Header);
        let writer = enc.resolve("t", &sel(target), false, None).await.unwrap();
        let frame = enc.encode(&writer, &json!("value")).unwrap();
        let id = wire::SchemaId::Guid(corrected.parse().unwrap());
        assert_eq!(
            frame.header,
            Some((wire::VALUE_SCHEMA_ID_HEADER, wire::header_value(id)))
        );
        assert_eq!(leaf_lookups(&server), 3);
    }
}

fn avro_parent() -> Value {
    json!({
        "schema":r#"{"type":"record","name":"R","fields":[{"name":"inner","type":"D"}]}"#,
        "references":[{"name":"D","subject":"dep","version":1}]
    })
}

fn avro_dependency() -> Value {
    json!({"subject":"dep", "version":1, "id":8,
        "schema":r#"{"type":"record","name":"D","fields":[{"name":"number","type":"int"}]}"#})
}

fn strict_avro(client: &Arc<RegistryClient>) -> Decoder {
    Decoder::new(
        Some(client.clone()),
        DecoderOptions {
            value: DecodeAs::Avro,
            ..Default::default()
        },
    )
    .unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DisputeDuring {
    Global,
    Dependency,
    Prepared,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_disputes_invalidate_decoders_during_verification_compilation_and_reuse() {
    use DisputeDuring::{Dependency, Global, Prepared};

    for (during, header) in [
        (Global, ID_HEADER),
        (Dependency, ID_HEADER),
        (Dependency, GUID_HEADER),
        (Prepared, ID_HEADER),
        (Prepared, GUID_HEADER),
    ] {
        for protected in [false, true] {
            let mut parent = avro_parent();
            // Datum 00 is a record containing 0 under R, but an empty string
            // under the competing writer. Both schemas are valid Avro.
            let mut late = json!({"schema":r#""string""#});
            if during == Global || header == GUID_HEADER {
                parent["guid"] = json!(G);
                late["guid"] = json!(G);
            }
            if during == Global {
                // Only the text changes; neither a different GUID nor a
                // different binding can independently reject this writer.
                late = parent.clone();
                late["schema"] = json!(
                    r#"{"type":"record","name":"Other","fields":[{"name":"inner","type":"D"}]}"#
                );
            }
            if protected {
                // The rejected numeric reply alone knows about the rule.
                late["ruleSet"] = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]});
            }
            let (numeric, hold_numeric) = response_gate();
            let (lookup, hold_lookup) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                let reply = match (method, path) {
                    ("GET", "/schemas/ids/7") => {
                        if hold_numeric() {
                            late.clone()
                        } else {
                            parent.clone()
                        }
                    }
                    ("GET", p) if p == format!("/schemas/guids/{G}") => {
                        if during == Global {
                            hold_lookup();
                        }
                        let mut global = parent.clone();
                        global["id"] = json!(7);
                        global
                    }
                    ("GET", "/subjects/dep/versions/1") => {
                        if during == Dependency {
                            hold_lookup();
                        }
                        avro_dependency()
                    }
                    ("GET", "/schemas/ids/7/versions") => {
                        json!([{"subject":"t-value","version":1}])
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, reply.to_string(), vec![])
            })
            .await;
            let client = reg(&server.url);
            let reader = client.clone();
            let pending = tokio::spawn(async move { reader.schema_by_id(".", 7).await });
            numeric.started().await;
            let decoder = strict_avro(&client);
            let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
            let decode = || decoder.decode("t", &headers, &[0], false);
            let conflict = async {
                numeric.release();
                let err = pending.await.unwrap().unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
            };
            let result = if during == Prepared {
                let before = decode().await.unwrap().unwrap();
                assert_eq!(before.value, json!({"inner":{"number":0}}));
                let info = before.schema.unwrap();
                assert_eq!(info.id, Some(7));
                assert_eq!(info.subject.as_deref(), Some("t-value"));
                conflict.await;
                decoder.decode_prepared("t", &headers, &[0], false)
            } else {
                let (result, ()) = tokio::join!(decode(), async {
                    lookup.started().await;
                    conflict.await;
                    lookup.release();
                });
                result
            };
            for outcome in [result, decoder.decode_prepared("t", &headers, &[0], false)] {
                if !protected {
                    let err = outcome.unwrap_err();
                    assert!(
                        matches!(err, CodecError::Decode(ref message) if message.contains("conflicting writers")),
                        "{during:?}: {err}"
                    );
                    continue;
                }
                let masked = match outcome {
                    Err(CodecError::EncryptedFrame { masked, .. }) => *masked,
                    Ok(Some(masked)) if during == Prepared => masked,
                    other => panic!("{during:?}: expected protected failure, got {other:?}"),
                };
                assert_eq!(masked.value, kaf_codec::ENCRYPTED);
                let info = masked.schema.unwrap();
                assert_eq!(info.encrypted, ["$"]);
                assert_eq!(info.id, (header == ID_HEADER).then_some(7));
                assert_eq!(info.guid.as_deref(), (header == GUID_HEADER).then_some(G));
                assert_eq!((info.subject, info.version), (None, None));
            }
            let calls = server.recorded.requests.lock().unwrap();
            let count = |prefix: &str| calls.iter().filter(|line| line.starts_with(prefix)).count();
            assert_eq!(count("GET /schemas/ids/7 "), 2);
            assert_eq!(
                count("GET /subjects/dep/versions/1 "),
                usize::from(during != Global)
            );
            assert_eq!(
                count("GET /schemas/ids/7/versions "),
                usize::from(during == Prepared)
            );
        }
    }
}

const DISPUTE_PATH: &str = "/subjects/dispute/versions/latest";
const DISPUTE: &str = r#"{"subject":"dispute","version":1,"id":7,"schema":"\"string\""}"#;

fn dispute_routes(numeric: Route, global: &Value) -> Vec<Route> {
    vec![
        numeric,
        route(
            "GET",
            &format!("/schemas/guids/{G}"),
            200,
            &global.to_string(),
        ),
        route("GET", DISPUTE_PATH, 200, DISPUTE),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"t-value","version":3}]"#,
        ),
    ]
}

async fn dispute_numeric_writer(client: &Arc<RegistryClient>) {
    let err = encoder(client, IdPlacement::Prefix)
        .resolve("t", &sel("dispute"), false, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("conflicting"), "{err}");
}

#[tokio::test]
async fn disputed_protected_protobuf_drops_public_indexes_and_derived_identity() {
    let writer = json!({
        "id":7, "guid":G, "schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; package p; message A {} message B { string name = 1; }"#,
        "ruleSet":{"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]}
    });
    let numeric = route("GET", "/schemas/ids/7", 200, &writer.to_string());
    let server = serve(dispute_routes(numeric, &writer)).await;
    let client = reg(&server.url);
    let decoder = Decoder::new(
        Some(client.clone()),
        DecoderOptions {
            value: DecodeAs::Protobuf,
            ..Default::default()
        },
    )
    .unwrap();
    // Zig-zag count 1, index 1. The encrypted payload has no indexes of its own.
    let headers = [ID_HEADER, GUID_HEADER]
        .map(|id| [(wire::VALUE_SCHEMA_ID_HEADER, Some([id, &[2, 2]].concat()))]);
    for header in &headers {
        let before = decoder
            .decode("t", header, b"ciphertext", false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.value, kaf_codec::ENCRYPTED);
        let info = before.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.message_type.as_deref(), Some("p.B"));
        assert_eq!(info.id, Some(7));
        assert_eq!(info.guid.as_deref(), Some(G));
        assert_eq!(info.subject.as_deref(), Some("t-value"));
        assert_eq!(info.version, Some(3));
    }
    dispute_numeric_writer(&client).await;
    for (header, numeric) in headers.iter().zip([true, false]) {
        let after = decoder
            .decode_prepared("t", header, b"ciphertext", false)
            .unwrap()
            .unwrap();
        assert_eq!(after.value, kaf_codec::ENCRYPTED);
        let info = after.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!(info.id, numeric.then_some(7));
        assert_eq!(info.guid.as_deref(), (!numeric).then_some(G));
        assert_eq!(
            (info.message_type, info.subject, info.version),
            (None, None, None)
        );
    }
    assert_eq!(subject_lookups(&server), 1);
}

fn subject_lookups(server: &Mock) -> usize {
    server.recorded.count("GET", "/schemas/ids/7/versions")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrected_guid_uses_its_own_numeric_subject_revision() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for (pending, denied) in [(false, false), (false, true), (true, false)] {
        let (gate, hold) = response_gate();
        let first = AtomicBool::new(true);
        let server = serve_with(move |method, path, _, _| {
            let corrected = json!({"id":7, "guid":G, "schema":r#""string""#});
            let body = match (method, path) {
                ("GET", "/schemas/ids/7") if first.swap(false, Ordering::Relaxed) => {
                    json!({"schema":r#""int""#})
                }
                ("GET", "/schemas/ids/7") => corrected,
                ("GET", p) if p == format!("/schemas/guids/{G}") => corrected,
                ("GET", DISPUTE_PATH) => return (200, DISPUTE.into(), vec![]),
                ("GET", "/schemas/ids/7/versions") if hold() => {
                    if denied {
                        return (
                            403,
                            r#"{"error_code":40301,"message":"denied"}"#.into(),
                            vec![],
                        );
                    }
                    json!([{"subject":"old-value", "version":3}])
                }
                ("GET", "/schemas/ids/7/versions") => json!([{"subject":"new-value", "version":9}]),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, body.to_string(), vec![])
        })
        .await;
        let client = reg(&server.url);
        let decoder = Arc::new(strict_avro(&client));
        let old = [(wire::VALUE_SCHEMA_ID_HEADER, Some(ID_HEADER))];
        let fresh = [(wire::VALUE_SCHEMA_ID_HEADER, Some(GUID_HEADER))];
        let reader = decoder.clone();
        let mut original = tokio::spawn(async move { reader.decode("t", &old, &[0], false).await });
        gate.started().await;
        let mut gate = Some(gate);
        if !pending {
            gate.take().unwrap().release();
            let record = (&mut original).await.unwrap().unwrap().unwrap();
            assert_eq!(record.value, 0);
            let info = record.schema.unwrap();
            assert_eq!(info.subject.as_deref(), (!denied).then_some("old-value"));
            assert_eq!(info.version, (!denied).then_some(3));
        }
        dispute_numeric_writer(&client).await;
        // A new revision must not wait on the old OnceCell, even if its
        // response has not yet arrived. A cached denial is revision-local too.
        decoder.prepare(&fresh, &[0], false).await;
        for attempt in 0..2 {
            if attempt == 1 {
                // The old numeric entry is still cached. Re-preparing it must
                // not evict the corrected GUID's owner cell, even briefly.
                decoder.prepare(&old, &[0], false).await;
            }
            let corrected = decoder
                .decode_prepared("t", &fresh, &[0], false)
                .unwrap()
                .unwrap();
            assert_eq!(corrected.value, "");
            let info = corrected.schema.unwrap();
            assert_eq!(info.id, Some(7));
            assert_eq!(info.guid.as_deref(), Some(G));
            assert_eq!(info.subject.as_deref(), Some("new-value"));
            assert_eq!(info.version, Some(9));
            if let Some(gate) = gate.take() {
                gate.release();
                let err = (&mut original).await.unwrap().unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
            }
        }
        assert_eq!(subject_lookups(&server), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_changes_retire_ready_and_pending_subject_lists_not_the_codec() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for (operation, pending, header) in [
        ("register", false, ID_HEADER),
        ("register", true, GUID_HEADER),
        ("version", false, GUID_HEADER),
        ("version", true, ID_HEADER),
        ("subject", false, ID_HEADER),
        ("uncertain", true, GUID_HEADER),
        ("cancelled", false, ID_HEADER),
    ] {
        let register = operation == "register";
        let (gate, hold) = response_gate();
        let (deletion, hold_delete) = response_gate();
        let preferred = AtomicBool::new(!register);
        let server = serve_with(move |method, path, _, body| {
            let response = match (method, path) {
                ("GET", "/schemas/ids/7") => json!({"guid":G,"schema":r#""int""#}),
                ("GET", p) if p == format!("/schemas/guids/{G}") => {
                    json!({"id":7,"guid":G,"schema":r#""int""#})
                }
                ("GET", "/schemas/ids/7/versions") => {
                    let mut owners = vec![json!({"subject":"backup","version":3})];
                    if preferred.load(Ordering::Acquire) {
                        owners.push(json!({"subject":"t-value","version":1}));
                    }
                    if pending {
                        hold(); // Keep the old snapshot while ownership changes.
                    }
                    json!(owners)
                }
                ("POST", "/subjects/t-value/versions") => {
                    assert_eq!(
                        serde_json::from_str::<Value>(body).unwrap(),
                        json!({"schema":r#""int""#})
                    );
                    preferred.store(true, Ordering::Release);
                    json!({"id":7})
                }
                ("DELETE", "/subjects/t-value/versions/1") => {
                    preferred.store(false, Ordering::Release);
                    json!(1)
                }
                ("DELETE", "/subjects/t-value") => {
                    preferred.store(false, Ordering::Release);
                    if operation == "uncertain" {
                        return (503, "{}".into(), vec![]);
                    }
                    if operation == "cancelled" && !hold_delete() {
                        // A refused second request is a barrier for the first
                        // completion, not a second owner change.
                        return (403, r#"{"error_code":40301}"#.into(), vec![]);
                    }
                    json!([1])
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, response.to_string(), vec![])
        })
        .await;
        let client = reg(&server.url);
        let decoder = strict_avro(&client);
        let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
        let prepare = || decoder.prepare(&headers, &[0], false);
        let owner = || {
            let record = decoder
                .decode_prepared("t", &headers, &[0], false)
                .unwrap()
                .unwrap();
            assert_eq!(record.value, 0);
            let info = record.schema.unwrap();
            assert_eq!(info.id, Some(7));
            assert_eq!(info.guid.as_deref(), Some(G));
            (info.subject, info.version)
        };
        let expected = |preferred| {
            if preferred {
                (Some("t-value".to_owned()), Some(1))
            } else {
                (Some("backup".to_owned()), Some(3))
            }
        };
        let update = async {
            if pending {
                gate.started().await;
            } else {
                prepare().await;
                assert_eq!(owner(), expected(!register));
            }
            let subject = Subject::new("t-value");
            match operation {
                "register" => {
                    let file = NewSchema::new(SchemaType::Avro, r#""int""#);
                    client.register(&subject, &file, false).await.unwrap();
                }
                "version" => {
                    client
                        .delete_version(&subject, kaf_codec::Version::Number(1), false)
                        .await
                        .unwrap();
                }
                "subject" => {
                    client.delete_subject(&subject, false).await.unwrap();
                }
                "cancelled" => {
                    // The server already changed the owners. Drop the waiting
                    // request before allowing its response to arrive.
                    tokio::select! {
                        () = deletion.started() => (),
                        result = client.delete_subject(&subject, false) => panic!("{result:?}"),
                    }
                    assert_eq!(owner(), (None, None));
                    // A read while the first DELETE is still in flight cannot
                    // outlive its eventual completion, even if it happens to
                    // see the updated list in this execution.
                    prepare().await;
                    assert_eq!(owner(), expected(false));
                    deletion.release();
                    let err = client.delete_subject(&subject, false).await.unwrap_err();
                    assert_eq!(err.status(), Some(403));
                    assert_eq!(server.recorded.count("DELETE", "/subjects/t-value"), 2);
                }
                "uncertain" => {
                    let err = client.delete_subject(&subject, false).await.unwrap_err();
                    assert_eq!(err.status(), Some(503));
                }
                _ => unreachable!(),
            }
            assert_eq!(owner(), (None, None));
            // No wait for an obsolete request, and no new schema GET.
            prepare().await;
            assert_eq!(owner(), expected(register));
            if pending {
                gate.release();
            }
        };
        tokio::join!(
            async {
                if pending {
                    prepare().await
                }
            },
            update
        );
        prepare().await;
        assert_eq!(owner(), expected(register));
        assert_eq!(
            subject_lookups(&server),
            if operation == "cancelled" { 3 } else { 2 }
        );
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
    }
}

#[tokio::test]
async fn masked_numeric_frames_lose_their_subject_when_the_verifying_read_expires() {
    // Both failures retain a verified numeric read: one from the successful
    // GUID frame, the other from before compilation failed on the ID frame.
    for (denied, dispute_import) in [(true, false), (false, false), (true, true)] {
        let mut writer = if denied {
            let mut root = avro_parent();
            root["id"] = json!(7);
            root["guid"] = json!(G);
            root
        } else {
            json!({"schema":"invalid Avro"})
        };
        writer["ruleSet"] = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        let mut numeric = route("GET", "/schemas/ids/7", 200, &writer.to_string());
        if denied {
            numeric.responses.push_front((
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            ));
        }
        let mut routes = dispute_routes(numeric, &writer);
        if denied {
            let mut dep = avro_dependency();
            routes.push(route(
                "GET",
                "/subjects/dep/versions/1",
                200,
                &dep.to_string(),
            ));
            dep["id"] = json!(9);
            routes.push(route(
                "GET",
                "/subjects/dep/versions/latest",
                200,
                &dep.to_string(),
            ));
        }
        let server = serve(routes).await;
        let client = reg(&server.url);
        let decoder = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(ID_HEADER))];
        decoder.prepare(&headers, &[0], false).await;
        if denied {
            assert!(
                decoder
                    .decode_prepared("t", &headers, &[0], false)
                    .unwrap()
                    .is_none()
            );
            decoder
                .prepare(
                    &[(wire::VALUE_SCHEMA_ID_HEADER, Some(GUID_HEADER))],
                    &[0],
                    false,
                )
                .await;
        }
        let masked = || {
            let record = decoder
                .decode_prepared("t", &headers, &[0], false)
                .unwrap()
                .unwrap();
            assert_eq!(record.value, kaf_codec::ENCRYPTED);
            let info = record.schema.unwrap();
            assert_eq!(info.encrypted, ["$"]);
            assert_eq!((info.id, info.guid), (Some(7), None));
            (info.subject, info.version)
        };
        assert_eq!(masked(), (Some("t-value".into()), Some(3)));
        if dispute_import {
            // No delete or change to the ID: the cached subject list is
            // still current. Only the verifying codec's dependency pin dies.
            let dep = Subject::new("dep");
            let err = client
                .version(&dep, kaf_codec::Version::Latest, false)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("conflicting writers"), "{err}");
            assert_eq!(masked(), (None, None));
            client
                .version(&dep, kaf_codec::Version::Number(1), false)
                .await
                .unwrap();
        } else {
            dispute_numeric_writer(&client).await;
        }
        assert_eq!(masked(), (None, None));
        assert_eq!(subject_lookups(&server), 1);
    }
}

#[tokio::test]
async fn unverified_numeric_error_cannot_read_the_prior_guid_subject() {
    let first = json!({"id":7,"guid":G,"schema":r#""int""#});
    let mut numeric = route("GET", "/schemas/ids/7", 200, &first.to_string());
    // Same GUID, conflicting text. The new ID reply carries a rule but
    // cannot be reconciled with the global writer.
    numeric.responses.push_back((
        200,
        json!({"guid":G,"schema":r#""string""#,
            "ruleSet":{"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]}})
        .to_string(),
        vec![],
    ));
    let server = serve(dispute_routes(numeric, &first)).await;
    let client = reg(&server.url);
    let decoder = strict_avro(&client);
    let before = decoder
        .decode(
            "t",
            &[(wire::VALUE_SCHEMA_ID_HEADER, Some(GUID_HEADER))],
            &[0],
            false,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before.schema.unwrap().subject.as_deref(), Some("t-value"));
    dispute_numeric_writer(&client).await;
    let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(ID_HEADER))];
    let err = decoder
        .decode("t", &headers, &[0], false)
        .await
        .unwrap_err();
    let CodecError::EncryptedFrame { masked, .. } = err else {
        panic!("{err}")
    };
    assert_eq!(masked.value, kaf_codec::ENCRYPTED);
    let info = masked.schema.unwrap();
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!(info.id, Some(7));
    assert_eq!((info.guid, info.subject, info.version), (None, None, None));
    assert_eq!(subject_lookups(&server), 1);
}

#[tokio::test]
async fn a_refilled_dependency_pin_cannot_revive_a_prepared_codec() {
    let dep = avro_dependency();
    let mut changed = dep.clone();
    changed["schema"] =
        json!(r#"{"type":"record","name":"D","fields":[{"name":"text","type":"string"}]}"#);
    let server = serve(vec![
        route("GET", "/schemas/ids/7", 200, &avro_parent().to_string()),
        route("GET", "/subjects/dep/versions/1", 200, &dep.to_string()),
        route(
            "GET",
            "/subjects/dep/versions/latest",
            200,
            &changed.to_string(),
        ),
    ])
    .await;
    let client = reg(&server.url);
    let decoder = strict_avro(&client);
    let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(ID_HEADER))];
    let first = decoder
        .decode("t", &headers, &[0], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.value, json!({"inner":{"number":0}}));
    let subject = Subject::new("dep");
    let err = client
        .version(&subject, kaf_codec::Version::Latest, false)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    client
        .version(&subject, kaf_codec::Version::Number(1), false)
        .await
        .unwrap();
    let err = decoder
        .decode_prepared("t", &headers, &[0], false)
        .unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    let fresh = strict_avro(&client)
        .decode("t", &headers, &[0], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.value, first.value);
    let calls = server.recorded.requests.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|r| r.starts_with("GET /subjects/dep/versions/1 "))
            .count(),
        2
    );
}

#[tokio::test]
async fn imported_contracts_are_checked_on_initial_and_late_reads() {
    for (field, evidence, whole) in [
        ("metadata", json!({"tags":{"$":["PII"]}}), true),
        ("metadata", json!({"tags":{"**":["PII"]}}), true),
        ("metadata", json!({"tags":{"$":"PII"}}), true),
        ("metadata", json!({"tags":{"$":["OTHER"]}}), false),
        ("metadata", json!({"properties":{"owner":"catalog"}}), false),
        ("ruleSet", rules(), true),
        (
            "ruleSet",
            json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]}),
            true,
        ),
        (
            "ruleSet",
            json!({"domainRules":[{"type":"ENCRYPT","tags":["PII"],"disabled":true}]}),
            false,
        ),
        (
            "ruleSet",
            json!({"domainRules":[{"type":"CEL","kind":"CONDITION"}]}),
            false,
        ),
    ] {
        let mut tagged = leaf_version();
        tagged[field] = evidence;
        for direct in [true, false] {
            for initial in [true, false] {
                let leaf = if initial {
                    tagged.clone()
                } else {
                    leaf_version()
                };
                let m = serve_dependency(
                    direct,
                    &leaf,
                    vec![route(
                        "GET",
                        "/subjects/leaf/versions/latest",
                        200,
                        &tagged.to_string(),
                    )],
                )
                .await;
                let client = reg(&m.url);
                let warm = parent_decoder(&client);
                for header in [GUID_HEADER, ID_HEADER] {
                    let first = decode_frame(&warm, header).await;
                    assert_eq!(first.value == "<encrypted>", initial && whole, "{tagged}");
                    assert_cached_mask(&warm, header, initial && whole, field);
                    let warnings = warm.take_warnings();
                    assert_eq!(warnings.len(), 1, "{warnings:?}");
                    let warning = &warnings[0];
                    assert_eq!(
                        warning.contains("whole payload"),
                        initial && whole,
                        "{warning}"
                    );
                    assert_eq!(warning.contains("city"), !(initial && whole), "{warning}");
                }
                if !initial {
                    client
                        .version(&Subject::new("leaf"), kaf_codec::Version::Latest, false)
                        .await
                        .unwrap();
                }
                let fresh = parent_decoder(&client);
                for header in [GUID_HEADER, ID_HEADER] {
                    assert_cached_mask(&warm, header, whole, field);
                    decode_frame(&fresh, header).await;
                    assert_cached_mask(&fresh, header, whole, field);
                }
                assert!(warm.take_warnings().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn registering_a_different_id_for_the_same_pin_invalidates_a_warm_mask() {
    for id in [8, 10] {
        let leaf = leaf_version();
        let reply = json!({"id":id,"subject":"leaf","version":1,"schemaType":"JSON","schema":LEAF});
        let m = serve_dependency(
            false,
            &leaf,
            vec![route(
                "POST",
                "/subjects/leaf/versions",
                200,
                &reply.to_string(),
            )],
        )
        .await;
        let client = reg(&m.url);
        let dec = parent_decoder(&client);
        for header in [GUID_HEADER, ID_HEADER] {
            decode_frame(&dec, header).await;
            assert_cached_mask(&dec, header, false, "before registration");
        }
        let file = NewSchema::new(SchemaType::Json, LEAF);
        let result = client.register(&Subject::new("leaf"), &file, false).await;
        if id == 8 {
            let registered = result.unwrap();
            assert_eq!(
                (registered.id, registered.version, registered.guid),
                (id, Some(1), None)
            );
        } else {
            assert!(matches!(
                result,
                Err(kaf_codec::RegistryError::WriterConflict(_))
            ));
        }
        for header in [GUID_HEADER, ID_HEADER] {
            assert_cached_mask(&dec, header, id != 8, "after registration");
        }
        assert!(
            m.recorded
                .requests
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .starts_with("POST /subjects/leaf/versions ")
        );
    }
}

#[tokio::test]
async fn compiled_avro_and_protobuf_masks_remember_imported_writers() {
    // Both binary fixtures encode { home: { city: "Berlin", ssn: "example" } }.
    for (ty, name, writer, address, changed, payload) in [
        (
            SchemaType::Avro,
            "Address",
            r#"{"type":"record","name":"User","fields":[{"name":"home","type":"Address"}]}"#,
            r#"{"type":"record","name":"Address","fields":[{"name":"city","type":"string","confluent:tags":["PII"]},{"name":"ssn","type":"string"}]}"#,
            r#"{"type":"record","name":"Address","fields":[{"name":"city","type":"string"},{"name":"ssn","type":"string","confluent:tags":["PII"]}]}"#,
            b"\x0cBerlin\x0eexample".as_slice(),
        ),
        (
            SchemaType::Protobuf,
            "address.proto",
            r#"syntax="proto3"; import "address.proto"; message User { Address home = 1; }"#,
            r#"syntax="proto3"; import "confluent/meta.proto"; message Address { string city=1 [(confluent.field_meta).tags="PII"]; string ssn=2; }"#,
            r#"syntax="proto3"; import "confluent/meta.proto"; message Address { string city=1; string ssn=2 [(confluent.field_meta).tags="PII"]; }"#,
            b"\x00\x0a\x11\x0a\x06Berlin\x12\x07example".as_slice(),
        ),
    ] {
        let root = json!({"schemaType":ty.registry_name(),"schema":writer,"ruleSet":rules(),
            "references":[{"subject":"address","name":name,"version":1}]});
        let dep = json!({"schemaType":ty.registry_name(),"schema":address,"subject":"address","version":1,"id":8});
        let m = serve(vec![
            route("GET", "/schemas/ids/7", 200, &root.to_string()),
            route("GET", "/subjects/address/versions/1", 200, &dep.to_string()),
            route(
                "GET",
                "/schemas/ids/8",
                200,
                &json!({"schemaType":ty.registry_name(),"schema":changed}).to_string(),
            ),
        ])
        .await;
        let client = reg(&m.url);
        let dec = Decoder::new(
            Some(client.clone()),
            DecoderOptions {
                value: if ty == SchemaType::Avro {
                    kaf_codec::DecodeAs::Avro
                } else {
                    kaf_codec::DecodeAs::Protobuf
                },
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let bytes = [ID_HEADER, payload].concat();
        let headers: &[(&str, Option<&[u8]>)] = &[];
        let before = dec
            .decode("t", headers, &bytes, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            before.value,
            json!({"home":{"city":"<encrypted>","ssn":"example"}})
        );
        client.schema_by_id(".", 8).await.unwrap();
        let after = dec
            .decode_prepared("t", headers, &bytes, false)
            .unwrap()
            .unwrap();
        assert_eq!(after.value, "<encrypted>");
        assert_eq!(after.schema.unwrap().encrypted, ["$"]);
    }
}

#[tokio::test]
async fn a_version_claim_carries_guid_protection_to_numeric_frames_and_errors() {
    let other = "02020202-0202-0202-0202-020202020202";
    let link = json!({"subject":"s","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":PII});
    let global = json!({"schemaType":"JSON","schema":PII,"guid":G,"ruleSet":{"encodingRules":[{
        "name":"enc","kind":"TRANSFORM","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD"}]}});
    let headers = [
        ("__key_schema_id", Some(GUID_HEADER)),
        ("__value_schema_id", Some(ID_HEADER)),
    ];
    for order in ["fresh", "warm", "late claim"] {
        for contradicted in [false, true] {
            let mut numeric = json!({"schemaType":"JSON","schema":PII});
            if contradicted {
                numeric["guid"] = json!(other);
            }
            let m = serve(vec![
                route("GET", "/subjects/s/versions/latest", 200, &link.to_string()),
                route("DELETE", "/subjects/s/versions/1", 200, "1"),
                route("GET", "/schemas/ids/7", 200, &numeric.to_string()),
                route(
                    "GET",
                    &format!("/schemas/guids/{G}"),
                    200,
                    &global.to_string(),
                ),
                route(
                    "GET",
                    &format!("/schemas/guids/{other}"),
                    200,
                    &numeric.to_string(),
                ),
            ])
            .await;
            let client = reg(&m.url);
            let decoder = || {
                Decoder::new(
                    Some(client.clone()),
                    DecoderOptions {
                        value: DecodeAs::JsonSchema,
                        resolve_subjects: false,
                        ..Default::default()
                    },
                )
                .unwrap()
            };
            let dec = decoder();
            let enc = encoder(&client, IdPlacement::Prefix);
            let cached = if order != "fresh" {
                assert_eq!(decode_frame(&dec, ID_HEADER).await.value["ssn"], "example");
                let writer = enc.resolve("t", &sel("id:7"), false, None).await.unwrap();
                check(&enc, &writer, false);
                Some(writer)
            } else {
                None
            };
            if order == "late claim" {
                dec.prepare(&headers, PAYLOAD, true).await;
                check(&enc, cached.as_ref().unwrap(), false);
            }
            client
                .version(&Subject::new("s"), kaf_codec::Version::Latest, false)
                .await
                .unwrap();
            dec.prepare(&headers, PAYLOAD, true).await;
            dec.prepare(&headers, PAYLOAD, false).await;
            let key = dec
                .decode_prepared("t", &headers, PAYLOAD, true)
                .unwrap()
                .unwrap();
            assert_eq!(key.value, "<encrypted>");
            assert_eq!(key.schema.unwrap().id, None);
            if contradicted {
                // Reject the ambiguous ID while the conflicting owner is live.
                // Its rule belongs to G, not to the unrelated numeric GUID.
                let err = dec
                    .decode_prepared("t", &headers, PAYLOAD, false)
                    .unwrap_err();
                assert!(err.to_string().contains("conflicting writers"), "{err}");
                let err = enc
                    .resolve("t", &sel("id:7"), false, None)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(
                        err.registry(),
                        Some(kaf_codec::RegistryError::WriterConflict(_))
                    ),
                    "{err}"
                );
                if let Some(writer) = &cached {
                    let err = writer.validate_writer().unwrap_err();
                    assert!(
                        matches!(
                            err.registry(),
                            Some(kaf_codec::RegistryError::WriterConflict(_))
                        ),
                        "{err}"
                    );
                    check(&enc, writer, false);
                }
                client
                    .delete_version(&Subject::new("s"), kaf_codec::Version::Number(1), false)
                    .await
                    .unwrap();
                let visible = decoder()
                    .decode("t", &headers, PAYLOAD, false)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(visible.value["ssn"], "example");
                assert_eq!(visible.schema.unwrap().guid.as_deref(), Some(other));
            } else {
                assert_cached_mask(&dec, ID_HEADER, true, order);
            }
            if let Some(writer) = cached {
                check(&enc, &writer, !contradicted);
            }
            let writer = enc.resolve("t", &sel("id:7"), false, None).await.unwrap();
            assert_eq!(writer.info.guid.as_deref(), contradicted.then_some(other));
            check(&enc, &writer, !contradicted);
        }
    }
}

#[tokio::test]
async fn a_guid_only_writer_honors_metadata_without_rules_in_either_order() {
    let global = json!({"schemaType":"JSON","schema":CITY,"ruleSet":rules(),"guid":G});
    let version = json!({"subject":"s","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":CITY,
        "metadata":{"tags":{"$.ssn":["PII"]}}});
    for warm in [false, true] {
        for contradicted in [false, true] {
            let other = json!({"schemaType":"JSON","schema":CITY,"guid":"02020202-0202-0202-0202-020202020202"});
            let m = serve(vec![
                route(
                    "GET",
                    &format!("/schemas/guids/{G}"),
                    200,
                    &global.to_string(),
                ),
                route(
                    "GET",
                    "/subjects/s/versions/latest",
                    200,
                    &version.to_string(),
                ),
                route("GET", "/schemas/ids/7", 200, &other.to_string()),
            ])
            .await;
            let client = reg(&m.url);
            let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
            if warm {
                decode_frame(&dec, GUID_HEADER).await;
                assert_cached_mask(&dec, GUID_HEADER, false, "before version");
            }
            client
                .version(&Subject::new("s"), kaf_codec::Version::Latest, false)
                .await
                .unwrap();
            if contradicted {
                assert_owner_conflict(client.schema_by_id(".", 7).await.unwrap_err());
            }
            let after = decode_frame(&dec, GUID_HEADER).await;
            assert_eq!(after.schema.unwrap().id, None);
            assert_cached_mask(&dec, GUID_HEADER, !contradicted, "metadata-only version");
        }
    }
}

#[tokio::test]
async fn direct_registry_calls_protect_guid_first_and_warm_frames_without_an_encoder() {
    let headers = [GUID_HEADER, ID_HEADER];
    let public = json!({"city":"Berlin","ssn":"example"});
    let global = json!({"schemaType":"JSON","schema":PII,"guid":G});
    let other = json!({"schemaType":"JSON","schema":PII});
    let rule = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
    for call in [
        "register-input",
        "register-response",
        "version",
        "lookup-input",
        "lookup-response",
        "id",
    ] {
        let mut file = NewSchema::new(SchemaType::Json, PII);
        let mut version =
            json!({"subject":"s","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":PII});
        let mut local = global.clone();
        if call.ends_with("input") {
            file.rule_set = Some(rule.clone());
        } else if call == "id" {
            local["ruleSet"] = rule.clone();
        } else {
            version["ruleSet"] = rule.clone();
        }
        for (context, warmed) in [(".", 0), (".", 1), (".", 2), (".other", 2)] {
            if call == "id" && context == "." && warmed == 2 {
                continue; // warming ID 7 here would already learn the rule
            }
            let m = serve(vec![
                route("POST", "/subjects/s/versions", 200, &version.to_string()),
                route("POST", "/subjects/s", 200, &version.to_string()),
                route(
                    "GET",
                    "/subjects/s/versions/latest",
                    200,
                    &version.to_string(),
                ),
                route("GET", "/schemas/ids/7", 200, &local.to_string()),
                route(
                    "GET",
                    "/contexts/.other/schemas/ids/7",
                    200,
                    &other.to_string(),
                ),
                route(
                    "GET",
                    &format!("/schemas/guids/{G}"),
                    200,
                    &global.to_string(),
                ),
            ])
            .await;
            let mut config = RegistryConfig::new(&m.url);
            config.context = context.into();
            let client = Arc::new(RegistryClient::new(config).unwrap());
            let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
            for header in &headers[..warmed] {
                assert_eq!(decode_frame(&dec, header).await.value, public);
            }
            let subject = Subject::new("s");
            match call {
                "id" => {
                    client.schema_by_id(".", 7).await.unwrap();
                }
                "version" => {
                    client
                        .version(&subject, kaf_codec::Version::Latest, false)
                        .await
                        .unwrap();
                }
                "register-input" | "register-response" => {
                    client.register(&subject, &file, false).await.unwrap();
                }
                _ => {
                    client.lookup(&subject, &file, false).await.unwrap();
                }
            }
            for header in headers {
                let decoded = decode_frame(&dec, header).await;
                let info = decoded.schema.unwrap();
                if header == ID_HEADER && context == ".other" {
                    assert_eq!(decoded.value, public);
                    assert!(info.encrypted.is_empty());
                } else {
                    assert_eq!(
                        decoded.value, "<encrypted>",
                        "{call} {context} warmed={warmed}"
                    );
                    assert_eq!(info.encrypted, ["$"]);
                    if header == GUID_HEADER {
                        assert_eq!(info.id, None);
                        assert_eq!(info.guid.as_deref(), Some(G));
                    }
                }
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires Confluent Schema Registry with GUIDs; run in CI"]
async fn confluent_registration_protects_already_decoded_id_and_guid() {
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping cached writer protection test");
        return;
    };
    let guard = kaf_testkit::Cleanup::registry_only(&url);
    let topic = kaf_testkit::unique("schema-it-writer");
    let mut config = RegistryConfig::new(&url);
    config.context = format!(".{topic}");
    let subject = Subject::in_context(format!("{topic}-value"), &config.context);
    guard.subject(subject.qualified());
    let client = Arc::new(RegistryClient::new(config).unwrap());
    let dec = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
    let mut file = NewSchema::new(
        SchemaType::Json,
        json!({
            "title":topic,"type":"object",
            "properties":{"ssn":{"type":"string","confluent:tags":["PII"]}}
        })
        .to_string(),
    );
    let writer = client.register(&subject, &file, false).await.unwrap();
    let guid = uuid::Uuid::parse_str(writer.guid.as_deref().unwrap()).unwrap();
    let headers = [
        [vec![0], writer.id.to_be_bytes().to_vec()].concat(),
        [vec![1], guid.as_bytes().to_vec()].concat(),
    ];
    for protected in [false, true] {
        if protected {
            // Stock CP 8.4.1 accepts but drops ruleSet. The shared client must
            // retain the input rule even when the cached GETs lack it.
            file.rule_set = Some(json!({"domainRules":[{"name":"enc","type":"ENCRYPT",
                "kind":"TRANSFORM","mode":"WRITEREAD","tags":["PII"]}]}));
            let registered = client.register(&subject, &file, false).await.unwrap();
            assert_eq!(registered.id, writer.id);
            assert_eq!(registered.guid, writer.guid);
        }
        for header in &headers {
            let decoded = dec
                .decode(
                    &topic,
                    &[("__value_schema_id", Some(header))],
                    br#"{"ssn":"example"}"#,
                    false,
                )
                .await
                .unwrap()
                .unwrap();
            let info = decoded.schema.unwrap();
            if protected {
                assert_eq!(decoded.value, "<encrypted>");
                assert_eq!(info.encrypted, ["$"]);
                assert_eq!(info.guid, (header[0] == 1).then(|| guid.to_string()));
            } else {
                assert_eq!(decoded.value, json!({"ssn":"example"}));
                assert_eq!(info.guid, writer.guid);
            }
            assert_eq!(info.id, (header[0] == 0).then_some(writer.id));
            assert_eq!(info.context.as_deref(), Some(subject.context.as_str()));
        }
    }
}

// Captured from Redpanda by redpanda::json_schema_with_references_and_validation.
// IDs and subjects are stable here; only the schema URI gains a leading slash.
#[tokio::test]
async fn redpanda_roots_a_file_reference_but_not_its_registry_binding() {
    let source = r#"{"title":"User","type":"object","properties":{"name":{"type":"string"},"home":{"$ref":"address.json"}},"required":["name"]}"#;
    let stored = r#"{"title":"User","type":"object","properties":{"name":{"type":"string"},"home":{"$ref":"/address.json"}},"required":["name"]}"#;
    let city = r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#;
    let mut file = NewSchema::new(SchemaType::Json, source);
    file.references.push(Reference {
        name: "address.json".into(),
        subject: "address".into(),
        version: 1,
    });
    for rename in [false, true] {
        let submitted = json!({"schemaType":"JSON","schema":source,"references":file.references});
        let mut numeric = json!({"schemaType":"JSON","schema":stored,"references":file.references});
        if rename {
            numeric["references"][0]["name"] = json!("/address.json");
        }
        let mock = serve_with(move |method, path, _, body| {
            let mut reply = numeric.clone();
            match (method, path) {
                ("GET", "/subjects/address/versions/1") => reply = json!({"subject":"address","id":6,"version":1,"schemaType":"JSON","schema":city,"deleted":false}),
                ("GET", "/schemas/ids/7") => (),
                ("POST", "/subjects/t-value/versions" | "/subjects/t-value") => {
                    assert_eq!(serde_json::from_str::<Value>(body).unwrap(), submitted);
                    reply["id"] = json!(7);
                    reply["version"] = json!(1);
                    if path == "/subjects/t-value" {
                        reply["subject"] = json!("t-value");
                        reply["deleted"] = json!(false);
                    }
                }
                _ => return (500, String::new(), vec![]),
            }
            (200, reply.to_string(), vec![])
        }).await;
        let client = reg(&mock.url);
        let enc = encoder(&client, IdPlacement::Prefix);
        for register in [false, true] {
            let result = enc.from_file("t", &file, None, register, false, None).await;
            if rename {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("conflicting writer")
                );
                continue;
            }
            let writer = result.unwrap();
            assert_eq!(writer.info.id, Some(7));
            enc.encode(&writer, &json!({"name":"ada","home":{"city":"Berlin"}}))
                .unwrap();
            assert!(
                enc.encode(&writer, &json!({"name":"ada","home":{}}))
                    .is_err()
            );
        }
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
        for guid in [Some(G), None] {
        let mut numeric = json!({"schemaType":ty.registry_name(),"schema":normalized});
        if let Some(g) = guid { numeric["guid"] = json!(g); }
        let version = json!({"schemaType":ty.registry_name(),"schema":normalized,"subject":"t-value","id":7,"version":1});
        let m = serve(vec![route("POST","/subjects/t-value/versions",200,r#"{"id":7}"#),
            route("POST","/subjects/t-value",200,&version.to_string()),
            route("GET","/schemas/ids/7",200,&numeric.to_string()),
            route("GET",&format!("/schemas/guids/{G}"),200,&numeric.to_string())]).await;
        let enc = encoder(&reg(&m.url),if guid.is_some() { IdPlacement::Header } else { IdPlacement::Prefix });
        let registered = enc.resolve("t",&sel("id:7"),false,None).await.unwrap();
        let expected = enc.encode(&registered,&input).unwrap();
        for register in [false,true] {
            let file = NewSchema::new(ty,source);
            let result = enc.from_file("t",&file,None,register,false,None).await.unwrap();
            assert_eq!(result.info.guid.as_deref(),guid);
            assert_eq!(result.info.id,Some(7));
            assert_eq!(enc.encode(&result,&input).unwrap(),expected);
            if guid.is_none(){ assert!(expected.bytes.starts_with(&[0,0,0,0,7])); }
        }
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
            .await;
        let writer_conflict = matches!(field, "schemaType" | "schema" | "references");
        if writer_conflict {
            let err = summary.unwrap_err();
            assert!(
                matches!(err, kaf_codec::RegistryError::WriterConflict(_)),
                "{field}: {err}"
            );
            assert!(!format!("{err:?}").contains("private-123"));
        } else {
            assert_eq!(
                serde_json::to_value(summary.unwrap()).unwrap(),
                json!({"id":7,"guid":G,"version":1})
            );
        }
        let enc = encoder(&client, IdPlacement::Header);
        let error = enc
            .from_file("t", &file, None, true, false, None)
            .await
            .unwrap_err();
        if writer_conflict {
            assert!(
                matches!(
                    error.registry(),
                    Some(kaf_codec::RegistryError::WriterConflict(_))
                ),
                "{field}: {error}"
            );
        } else {
            assert!(
                error.to_string().contains(&format!("conflicting {reason}")),
                "{field}: {error}"
            );
        }
        assert!(!error.to_string().contains("private-123"));
    }
}
