//! An ID-only registration cannot refresh an older writer's evidence just
//! because the registry assigned both writers to the same subject.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_empty_list_retires_only_the_earlier_id_only_writer() {
    const INT: &str = r#""int""#;
    const LONG: &str = r#""long""#;
    for snapshot in [&[][..], &[1][..]] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, body| {
            let reply = match (method, path) {
                ("POST", REGISTER) => match serde_json::from_str::<Value>(body) {
                    Ok(v) if v == json!({"schema":INT}) => json!({"id":7}),
                    Ok(v) if v == json!({"schema":LONG}) => json!({"id":8}),
                    _ => return (422, "{}".into(), vec![]),
                },
                ("GET", "/schemas/ids/7") => json!({"schema":INT}),
                ("GET", "/schemas/ids/8") => json!({"schema":LONG}),
                ("GET", REGISTER) => {
                    hold();
                    json!(snapshot)
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let orders = Subject::new("orders");
        let register = async |text: &str| {
            let file = NewSchema::new(SchemaType::Avro, text);
            enc.from_file("t", &file, Some(orders.clone()), true, false, None)
                .await
                .unwrap()
        };
        let check = |writer: &kaf_codec::EncodeSchema, id: u8| {
            assert_eq!(writer.info.version, None);
            let encoded = enc.encode(writer, &json!(42)).unwrap();
            assert_eq!(encoded.bytes, [0, 0, 0, 0, id, 84]);
            assert_eq!(encoded.header, None);
        };
        let first = register(INT).await;
        let numeric = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let (active, second) = tokio::join!(reg.versions(&orders, false), async {
            gate.started().await;
            let second = register(LONG).await;
            // Publication by itself is not evidence that the first writer is gone.
            check(&first, 7);
            check(&second, 8);
            gate.release();
            second
        });
        assert_eq!(active.unwrap(), snapshot);
        if snapshot.is_empty() {
            let err = enc.encode(&first, &json!(42)).unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, .. })
                if url.ends_with(REGISTER)),
                "{err}"
            );
        } else {
            check(&first, 7);
        }
        check(&second, 8);
        check(&numeric, 7);
        let calls = server.recorded.requests.lock().unwrap();
        let targets: Vec<_> = calls
            .iter()
            .map(|r| r.split_once(" HTTP/").unwrap().0)
            .collect();
        assert_eq!(
            targets,
            [
                "POST /subjects/orders/versions",
                "GET /schemas/ids/7",
                "GET /subjects/orders/versions",
                "POST /subjects/orders/versions",
                "GET /schemas/ids/8"
            ]
        );
    }
}

/// Even an idempotent POST may return a snapshot of a version that has
/// since disappeared, without a previous GET of that version on this client.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_cannot_restore_an_omitted_cold_version() {
    #[derive(Clone, Copy, Debug)]
    enum Evidence {
        List(&'static [i32]),
        NoSubject,
        NoVersion,
    }
    use Evidence::*;
    for (numbered, retry, evidence) in [
        (true, false, List(&[])),
        (true, false, List(&[2])),
        (true, false, List(&[2, 3])),
        (true, false, NoSubject),
        (true, false, NoVersion),
        (false, false, List(&[])),
        (false, false, NoSubject),
        (true, true, NoSubject),
        (true, true, List(&[2])),
        (true, true, List(&[3])),
    ] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path, evidence) {
                ("POST", REGISTER, _) => {
                    if hold() && retry {
                        return (429, "{}".into(), vec![("Retry-After".into(), "0".into())]);
                    }
                    if numbered {
                        let mut receipt = order();
                        receipt["guid"] = json!(A);
                        receipt
                    } else {
                        json!({"id":7})
                    }
                }
                ("GET", REGISTER, List(numbers)) => json!(numbers),
                ("GET", REGISTER, NoSubject) => {
                    return (
                        404,
                        r#"{"error_code":40401,"message":"missing"}"#.into(),
                        vec![],
                    );
                }
                ("GET", NUMBERED, NoVersion) => {
                    return (
                        404,
                        r#"{"error_code":40402,"message":"missing"}"#.into(),
                        vec![],
                    );
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        let (result, ()) = tokio::join!(reg.register(&subject, &schema, false), async {
            gate.started().await;
            match evidence {
                List(numbers) => assert_eq!(reg.versions(&subject, false).await.unwrap(), numbers),
                NoSubject => assert_eq!(
                    reg.versions(&subject, false)
                        .await
                        .unwrap_err()
                        .error_code(),
                    Some(40401)
                ),
                NoVersion => assert_eq!(
                    reg.version(&subject, PIN, false)
                        .await
                        .unwrap_err()
                        .error_code(),
                    Some(40402)
                ),
            }
            gate.release();
        });
        let case = format!("numbered={numbered} retry={retry} {evidence:?}");
        let stopped = retry && matches!(evidence, NoSubject);
        if matches!(evidence, List(numbers) if numbers.contains(&3)) {
            let receipt = result.expect(&case);
            let version = reg
                .registration_version(&subject, &schema, false, &receipt)
                .await;
            assert_eq!(version.expect(&case), Some(3));
        } else {
            let target = if numbered && !stopped {
                "orders@3"
            } else {
                "orders"
            };
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == target),
                "{case}: {result:?}"
            );
        }
        let posts = if retry && !stopped { 2 } else { 1 };
        assert_eq!(server.recorded.count("POST", REGISTER), posts, "{case}");
        assert_eq!(server.recorded.requests.lock().unwrap().len(), posts + 1);
    }
}

/// The old list can still retire warm orders@3. It cannot revoke a newer
/// registration, even if it completes during the POST or its optional lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn id_only_recovery_survives_an_older_list_retiring_a_warm_sibling() {
    const TEXT: &str = r#"{"type":"string"}"#;
    for pause in [Some(REGISTER), None, Some(LOOKUP)] {
        let (list, hold_list) = response_gate();
        let (post, hold_post) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            if method == "POST" && pause == Some(path) {
                hold_post();
            }
            let reply = match (method, path) {
                ("GET", NUMBERED) => order(),
                ("GET", REGISTER) => {
                    hold_list();
                    json!([])
                }
                ("POST", REGISTER) => json!({"id":8}),
                ("POST", LOOKUP) => json!({"subject":"orders", "version":4, "id":8, "schemaType":"JSON", "schema":TEXT}),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        }).await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, TEXT);
        assert_eq!(reg.version(&subject, PIN, false).await.unwrap().id, 7);
        let old = tokio::spawn({
            let reg = reg.clone();
            let subject = subject.clone();
            async move { reg.versions(&subject, false).await }
        });
        list.started().await;
        let finish = async {
            if pause.is_some() {
                post.started().await;
            }
            list.release();
            assert!(old.await.unwrap().unwrap().is_empty());
            if pause.is_some() {
                post.release();
            }
        };
        let register = reg.register(&subject, &schema, false);
        let recover = |receipt| reg.registration_version(&subject, &schema, false, receipt);
        let receipt;
        let result = match pause {
            Some(REGISTER) => {
                receipt = tokio::join!(register, finish).0.unwrap();
                recover(&receipt).await
            }
            Some(_) => {
                receipt = register.await.unwrap();
                tokio::join!(recover(&receipt), finish).0
            }
            None => {
                receipt = register.await.unwrap();
                finish.await;
                recover(&receipt).await
            }
        };
        assert_eq!(result.unwrap(), Some(4), "{pause:?}");
        // The same absence observed *after* registration is conclusive.
        assert!(reg.versions(&subject, false).await.unwrap().is_empty());
        let result = recover(&receipt).await;
        assert!(
            matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == "orders"),
            "{pause:?}: {result:?}"
        );
        assert_eq!(server.recorded.count("POST", LOOKUP), 1);
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 5);
    }
}
