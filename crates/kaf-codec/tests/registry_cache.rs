//! Registry fault injection: rejected or stale replies must not become writers.
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, EncoderOptions, IdPlacement, RegistryClient,
    RegistryConfig, RegistryError, SchemaSelector, Subject, Version, wire,
};
use kaf_testkit::registry::{route, serve, serve_with};
use serde_json::json;
use tokio::sync::Notify;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_read_cannot_repopulate_the_cache_after_deletion() {
    const WAIT: Duration = Duration::from_secs(10);
    for (version, whole_subject) in [(Version::Number(2), false), (Version::Latest, true)] {
        let started = Arc::new(Notify::new());
        let signal = started.clone();
        let (resume, waiter) = mpsc::channel();
        let gate = Mutex::new(Some(waiter));
        let gone = if whole_subject { 40401 } else { 40402 };
        let server = serve_with(move |method, target, _, _| {
            let response = match (method, target) {
                ("GET", "/subjects/s/versions/2" | "/subjects/s/versions/latest") => {
                    let Some(waiter) = gate.lock().unwrap().take() else {
                        return (
                            404,
                            json!({"error_code":gone,"message":"deleted"}).to_string(),
                            vec![],
                        );
                    };
                    // The server already has a live v2 response. Hold back the
                    // bytes until the client's delete has returned successfully.
                    signal.notify_one();
                    tokio::task::block_in_place(|| waiter.recv_timeout(WAIT).unwrap());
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
        tokio::time::timeout(WAIT, started.notified())
            .await
            .unwrap();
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
        resume.send(()).unwrap();
        assert_eq!(get.await.unwrap().unwrap().version, 2);
        let enc = Encoder::new(client, EncoderOptions::default());
        let selector = SchemaSelector::parse("s@2", None).unwrap();
        let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
        assert_eq!(err.registry().unwrap().error_code(), Some(gone));
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[2].starts_with("GET /subjects/s/versions/2 "));
    }
}
