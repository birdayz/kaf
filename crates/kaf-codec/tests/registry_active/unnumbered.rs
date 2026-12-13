//! An ID-only registration cannot refresh an older writer's evidence just
//! because the registry assigned both writers to the same subject.
use super::*;

const ID: &str = "/schemas/ids/7";

/// The lookup can contradict the numeric GET before it agrees with the
/// receipt. It cannot revoke a replacement read after a separate dispute.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_checks_the_disclosed_guid_even_when_the_receipt_rejects_it() {
    #[derive(Debug, PartialEq)]
    enum Race {
        None,
        RefillId,
        CompetingVersion,
        RefillVersion,
    }
    for (guid, race) in [
        (A, Race::None),
        (B, Race::None),
        (B, Race::RefillId),
        (B, Race::CompetingVersion),
        (B, Race::RefillVersion),
    ] {
        let refill = race == Race::RefillId;
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", ID) => json!({"schemaType":"JSON", "schema":"{}", "guid":A}),
                ("GET", NUMBERED) => {
                    let mut other = order();
                    other["id"] = json!(9);
                    other
                }
                ("GET", "/schemas/ids/9") => json!({"schemaType":"JSON", "schema":"{}"}),
                ("GET", REGISTER) => json!([2]),
                ("POST", REGISTER) => json!({"id":7, "guid":A}),
                ("POST", LOOKUP) => {
                    hold();
                    let mut found = order();
                    found["guid"] = json!(guid);
                    found
                }
                ("POST", "/subjects/conflict/versions") => json!({"id":7, "guid":B}),
                ("POST", "/subjects/probe/versions") => json!({"id":7}),
                _ => return (403, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::Id(7);
        let read = || enc.resolve("orders", &selector, false, None);
        let mut held = read().await.unwrap();
        assert_eq!(held.info.guid.as_deref(), Some(A));
        let frame = enc.encode(&held, &json!({})).unwrap();
        let orders = Subject::new("orders");
        let file = NewSchema::new(SchemaType::Json, "{}");
        let receipt = reg.register(&orders, &file, false).await.unwrap();
        let (result, slot) = tokio::join!(
            reg.registration_version(&orders, &file, false, &receipt),
            async {
                gate.started().await;
                if refill {
                    reg.register(&Subject::new("conflict"), &file, false)
                        .await
                        .unwrap_err();
                    held.validate_writer().unwrap_err();
                    held = read().await.unwrap();
                }
                let mut slot = None;
                if matches!(race, Race::CompetingVersion | Race::RefillVersion) {
                    let selector = SchemaSelector::parse("orders@3", None).unwrap();
                    let read = || enc.resolve("orders", &selector, false, None);
                    let mut other = read().await.unwrap();
                    if race == Race::RefillVersion {
                        assert_eq!(reg.versions(&orders, false).await.unwrap(), [2]);
                        other.validate_writer().unwrap_err();
                        other = read().await.unwrap();
                    }
                    other.validate_writer().unwrap();
                    slot = Some(other);
                }
                assert_eq!(enc.encode(&held, &json!({})).unwrap(), frame);
                gate.release();
                slot
            }
        );
        let why = format!("lookup={guid}, race={race:?}");
        if let Some(slot) = slot {
            assert_eq!(
                slot.validate_writer().is_ok(),
                race == Race::RefillVersion,
                "{why}"
            );
            assert_eq!(server.recorded.count("GET", "/schemas/ids/9"), 1);
        }
        if guid == A {
            assert_eq!(result.unwrap(), Some(3));
        } else {
            assert!(result.unwrap_err().is_writer_error(), "{why}");
        }
        let survives = refill || guid == A;
        assert_eq!(held.validate_writer().is_ok(), survives, "{why}");
        // A disagreement is stronger than eviction: an unrelated ID-only
        // response must not reauthorize this ID without a new numeric GET.
        let probe = reg.register(&Subject::new("probe"), &file, false).await;
        if survives {
            assert_eq!(probe.unwrap().id, 7);
        } else {
            assert!(
                matches!(&probe, Err(RegistryError::WriterReference(source))
                if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == "schema ID 7")),
                "{why}: {probe:?}"
            );
        }
        assert_eq!(server.recorded.count("GET", ID), 1 + usize::from(refill));
        let fresh = read().await.unwrap();
        assert_eq!(enc.encode(&fresh, &json!({})).unwrap(), frame);
        assert_eq!(held.validate_writer().is_ok(), survives, "{why}");
        assert_eq!(server.recorded.count("GET", ID), 1 + usize::from(guid != A));
        assert_eq!(server.recorded.count("POST", LOOKUP), 1);
    }
}

/// Removing Price invalidates the plan, not the independent observation of
/// the root writer. The lookup must still retire precisely a conflicting ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_dependency_does_not_hide_the_lookup_writer() {
    const PRICE: &str = "/subjects/price/versions/1";
    const TEXT: &str = r#"{"$ref":"price.json"}"#;
    for recovery in [false, true] {
        for changed in [false, true] {
            let (gate, hold) = response_gate();
            let mut file = NewSchema::new(SchemaType::Json, TEXT);
            file.references.push(Reference {
                name: "price.json".into(),
                subject: "price".into(),
                version: 1,
            });
            let numeric = json!({"schemaType":"JSON", "schema":TEXT, "references":file.references});
            let server = serve_with(move |method, path, _, _| {
                let reply = match (method, path) {
                    ("GET", ID) => numeric.clone(),
                    ("GET", PRICE) => json!({"subject":"price", "id":4, "version":1, "schemaType":"JSON", "schema":"{}"}),
                    ("GET", "/subjects/price/versions") => json!([2]),
                    ("POST", REGISTER) => json!({"id":7}),
                    ("POST", LOOKUP) => {
                        hold();
                        let mut found = order();
                        if !changed {
                            found["schema"] = json!(TEXT);
                            found["references"] = numeric["references"].clone();
                        }
                        found
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, reply.to_string(), vec![])
            })
            .await;
            let reg = client(&server.url);
            let orders = Subject::new("orders");
            let price = Subject::new("price");
            let before = reg.schema_by_id(".", 7).await.unwrap();
            reg.version(&price, Version::Number(1), false)
                .await
                .unwrap();
            let lookup = async {
                if recovery {
                    let receipt = reg.register(&orders, &file, false).await.unwrap();
                    reg.registration_version(&orders, &file, false, &receipt)
                        .await
                } else {
                    reg.lookup(&orders, &file, false)
                        .await
                        .map(|row| Some(row.version))
                }
            };
            let (result, ()) = tokio::join!(lookup, async {
                gate.started().await;
                assert_eq!(reg.versions(&price, false).await.unwrap(), [2]);
                gate.release();
            });
            let why = format!("recovery={recovery}, changed={changed}");
            assert!(
                matches!(&result, Err(RegistryError::WriterReference(source))
                if matches!(source.as_ref(), RegistryError::InvalidResponse { url, .. } if url.ends_with(PRICE))),
                "{why}: {result:?}"
            );
            assert_eq!(server.recorded.count("GET", ID), 1);
            let after = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(Arc::ptr_eq(&before, &after), !changed, "{why}");
            assert_eq!(server.recorded.count("GET", ID), 1 + usize::from(changed));
            assert_eq!(server.recorded.count("GET", PRICE), 1);
            assert_eq!(server.recorded.count("POST", LOOKUP), 1);
        }
    }
}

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
            // The old list retired the warm sibling in every schedule.
            let before = server.recorded.count("GET", NUMBERED);
            reg.version(&subject, PIN, false).await.unwrap();
            assert_eq!(
                server.recorded.count("GET", NUMBERED),
                before + 1,
                "{pause:?}"
            );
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
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 6);
    }
}

/// A numbered receipt published while an older empty list is pending is a new
/// registration: the old list retires the warm slot it saw, not this one. A
/// removal observed after the registration is still conclusive. The same old
/// list does retire the warm sibling when the registration is ID-only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_list_retires_the_warm_slot_but_not_a_newer_numbered_registration() {
    for numbered in [true, false] {
        let (list, hold_list) = response_gate();
        let (post, hold_post) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", NUMBERED) => order(),
                ("GET", REGISTER) => {
                    hold_list();
                    json!([])
                }
                ("POST", REGISTER) => {
                    hold_post();
                    if numbered { order() } else { json!({"id":7}) }
                }
                ("POST", LOOKUP) => order(),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        assert_eq!(reg.version(&subject, PIN, false).await.unwrap().id, 7);
        let old = tokio::spawn({
            let (reg, subject) = (reg.clone(), subject.clone());
            async move { reg.versions(&subject, false).await }
        });
        list.started().await;
        let register = reg.register(&subject, &schema, false);
        let finish = async {
            post.started().await;
            list.release();
            assert!(old.await.unwrap().unwrap().is_empty());
            // The old list retired the warm slot: a cached read must refetch.
            let before = server.recorded.count("GET", NUMBERED);
            reg.version(&subject, PIN, false).await.unwrap();
            let after = server.recorded.count("GET", NUMBERED);
            post.release();
            (before, after)
        };
        let (registered, (before, after)) = tokio::join!(register, finish);
        let receipt = registered.unwrap();
        assert_eq!((before, after), (1, 2), "numbered={numbered}");
        let found = reg
            .registration_version(&subject, &schema, false, &receipt)
            .await;
        assert_eq!(
            found.expect("registration survives"),
            Some(3),
            "numbered={numbered}"
        );
        // Control: the same absence observed after registration is conclusive.
        assert!(reg.versions(&subject, false).await.unwrap().is_empty());
        let late = reg
            .registration_version(&subject, &schema, false, &receipt)
            .await;
        assert!(
            matches!(late, Err(RegistryError::WriterConflict(_))),
            "numbered={numbered}: {late:?}"
        );
    }
}

/// An ID-only registration keeps what it learned while its version was
/// unknown: a version excluded by an active list or a missing-version reply
/// cannot come back through the recovery lookup. When that lookup times out
/// the version is merely unknown, unless the observations (also across the
/// POST and the lookup) exclude every candidate: disjoint lists.
#[tokio::test(start_paused = true)]
async fn an_id_only_registration_keeps_its_excluded_versions_through_recovery() {
    kaf_testkit::registry::with_manual_time(excluded_versions()).await;
}

async fn excluded_versions() {
    use kaf_testkit::registry::{serve_async, stall_reply};
    use tokio::{sync::Notify, time};

    #[derive(Clone, Copy, Debug)]
    enum Seen {
        Lists(&'static [&'static [i32]]),
        MissingThree,
        MissingTwo,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum When {
        /// Observed while the POST is pending; the lookup answers.
        Post,
        /// Observed while the lookup is pending, which times out.
        Lookup,
        /// The first observation during the POST, the rest during the lookup.
        Span,
    }
    use Seen::*;
    use When::*;
    const MISSING: &str = r#"{"error_code":40402,"message":"missing"}"#;
    const TWO: &str = "/subjects/orders/versions/2";
    const DISJOINT: Seen = Lists(&[&[2], &[3]]);
    for (seen, when, survives) in [
        (Lists(&[&[2]]), Post, false),
        (DISJOINT, Post, false),
        (Lists(&[&[3, 4]]), Post, true),
        (Lists(&[&[2, 3], &[3]]), Post, true),
        (MissingThree, Post, false),
        (MissingTwo, Post, true),
        (Lists(&[&[2]]), Lookup, true),
        (DISJOINT, Lookup, false),
        (Lists(&[&[2, 3], &[3]]), Lookup, true),
        (MissingThree, Lookup, true),
        (DISJOINT, Span, false),
        (Lists(&[&[2, 3], &[3]]), Span, true),
    ] {
        let post = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let look = Arc::new(Notify::new());
        let signals = (post.clone(), release.clone(), look.clone());
        let next = std::sync::atomic::AtomicUsize::new(0);
        let server = serve_async(move |method, path, _, _| {
            let mut wait = None;
            let ok = |value: Value| (200, value.to_string(), vec![]);
            let reply = match (method, path) {
                ("POST", REGISTER) => {
                    if when != Lookup {
                        signals.0.notify_one();
                        wait = Some(signals.1.clone());
                    }
                    ok(json!({"id":7}))
                }
                ("POST", LOOKUP) if when == Post => ok(order()),
                ("POST", LOOKUP) => {
                    signals.2.notify_one();
                    stall_reply()
                }
                ("GET", REGISTER) => {
                    let Lists(lists) = seen else {
                        panic!("unexpected list for {seen:?}")
                    };
                    let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    ok(json!(lists[i]))
                }
                ("GET", NUMBERED) | ("GET", TWO) => (404, MISSING.into(), vec![]),
                _ => (400, "{}".into(), vec![]),
            };
            async move {
                if let Some(wait) = wait {
                    wait.notified().await;
                }
                reply
            }
        })
        .await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        // Observation number `n` of `seen`.
        let observe = async |n: usize| match seen {
            Lists(lists) => {
                assert_eq!(reg.versions(&subject, false).await.unwrap(), lists[n]);
            }
            MissingThree => {
                let e = reg.version(&subject, PIN, false).await.unwrap_err();
                assert_eq!(e.error_code(), Some(40402));
            }
            MissingTwo => {
                let e = reg.version(&subject, Version::Number(2), false).await;
                assert_eq!(e.unwrap_err().error_code(), Some(40402));
            }
        };
        let count = match seen {
            Lists(lists) => lists.len(),
            _ => 1,
        };
        let during_post = if when == Lookup {
            0
        } else if when == Post {
            count
        } else {
            1
        };
        let case = format!("{seen:?} {when:?}");
        let registered = if when == Lookup {
            reg.register(&subject, &schema, false).await
        } else {
            let (registered, ()) = tokio::join!(reg.register(&subject, &schema, false), async {
                post.notified().await;
                for n in 0..during_post {
                    observe(n).await;
                }
                release.notify_one();
            });
            registered
        };
        let outcome = match registered {
            Ok(receipt) if when == Post => {
                reg.registration_version(&subject, &schema, false, &receipt)
                    .await
            }
            Ok(receipt) => {
                let budget = time::Duration::from_secs(1);
                let start = time::Instant::now();
                let (found, ()) = tokio::join!(
                    reg.registration_version_within(&subject, &schema, false, &receipt, budget),
                    async {
                        look.notified().await;
                        for n in during_post..count {
                            observe(n).await;
                        }
                        assert_eq!(start.elapsed(), time::Duration::ZERO, "{case}");
                        time::advance(budget + time::Duration::from_millis(1)).await;
                    }
                );
                found
            }
            Err(e) => Err(e),
        };
        if survives {
            let want = if when == Post { Some(3) } else { None };
            assert_eq!(outcome.expect(&case), want, "{case}");
        } else {
            assert!(
                matches!(outcome, Err(RegistryError::WriterConflict(_))),
                "{case}: {outcome:?}"
            );
        }
    }
}

/// A removed sibling revokes an ID-only receipt only if the receipt could
/// still be that version. Removing a cached candidate revokes the receipt even
/// when the surviving version is a valid match for a subsequent lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_excluded_sibling_does_not_revoke_an_id_only_receipt() {
    #[derive(Clone, Copy, Debug)]
    enum Removal {
        List,
        Delete,
    }
    use Removal::*;
    // (first list, removal of 3, version offered by lookup, receipt survives)
    for (first, removal, offered, survives) in [
        (&[2][..], List, 2, true),
        (&[2][..], Delete, 2, true),
        (&[3][..], List, 3, false),
        (&[3][..], Delete, 3, false),
        (&[2, 3][..], List, 2, false),
        (&[2, 3][..], Delete, 2, false),
    ] {
        let (gate, hold) = response_gate();
        let lists = std::sync::atomic::AtomicUsize::new(0);
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("POST", REGISTER) => {
                    hold();
                    json!({"id":7})
                }
                ("POST", LOOKUP) => {
                    let mut doc = order();
                    doc["version"] = json!(offered);
                    doc
                }
                ("GET", NUMBERED) => order(),
                ("GET", REGISTER) => {
                    if lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        json!(first)
                    } else {
                        json!([2])
                    }
                }
                ("DELETE", NUMBERED) => json!(3),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        let (registered, ()) = tokio::join!(reg.register(&subject, &schema, false), async {
            gate.started().await;
            assert_eq!(reg.versions(&subject, false).await.unwrap(), first);
            assert_eq!(reg.version(&subject, PIN, false).await.unwrap().id, 7);
            match removal {
                List => assert_eq!(reg.versions(&subject, false).await.unwrap(), [2]),
                Delete => {
                    reg.delete_version(&subject, PIN, false).await.unwrap();
                }
            }
            gate.release();
        });
        let case = format!("{first:?} {removal:?}");
        // Revoking may already fail the registration itself.
        let found = match registered {
            Ok(receipt) => {
                reg.registration_version(&subject, &schema, false, &receipt)
                    .await
            }
            Err(e) => Err(e),
        };
        if survives {
            assert_eq!(found.expect(&case), Some(2), "{case}");
        } else {
            assert!(
                matches!(found, Err(RegistryError::WriterConflict(_))),
                "{case}: {found:?}"
            );
        }
    }
}

/// A stale import rejects the registration, not the receipt's evidence
/// about the independently verified numbered writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_registration_plan_still_checks_the_numbered_id() {
    const PRICE: &str = "/subjects/price/versions/1";
    for slot_id in [7, 9] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", ID | "/schemas/ids/9") => json!({"schemaType":"JSON", "schema":"{}"}),
                ("GET", NUMBERED) => {
                    let mut row = order();
                    row["id"] = json!(slot_id);
                    row
                }
                ("GET", PRICE) => json!({"subject":"price", "id":4, "version":1, "schemaType":"JSON", "schema":"{}"}),
                ("GET", "/subjects/price/versions") => json!([2]),
                ("POST", REGISTER) => {
                    hold();
                    json!({"id":7, "version":3})
                }
                _ => return (403, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let slot = enc
            .resolve(
                "t",
                &SchemaSelector::parse("orders@3", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let numeric = enc
            .resolve("t", &SchemaSelector::Id(slot_id), false, None)
            .await
            .unwrap();
        let returned = reg.schema_by_id(".", 7).await.unwrap();
        let mut file = NewSchema::new(SchemaType::Json, r#"{"$ref":"price.json"}"#);
        file.references.push(Reference {
            name: "price.json".into(),
            subject: "price".into(),
            version: 1,
        });
        let orders = Subject::new("orders");
        let price = Subject::new("price");
        reg.version(&price, Version::Number(1), false)
            .await
            .unwrap();
        let (result, ()) = tokio::join!(reg.register(&orders, &file, false), async {
            gate.started().await;
            assert_eq!(reg.versions(&price, false).await.unwrap(), [2]);
            slot.validate_writer().unwrap();
            gate.release();
        });
        assert!(
            matches!(&result, Err(RegistryError::WriterReference(source))
            if matches!(source.as_ref(), RegistryError::InvalidResponse { url, .. } if url.ends_with(PRICE))),
            "slot_id={slot_id}: {result:?}"
        );
        assert_eq!(
            slot.validate_writer().is_ok(),
            slot_id == 7,
            "slot_id={slot_id}"
        );
        numeric.validate_writer().unwrap();
        assert!(Arc::ptr_eq(
            &returned,
            &reg.schema_by_id(".", 7).await.unwrap()
        ));
        assert_eq!(server.recorded.count("GET", ID), 1);
        assert_eq!(server.recorded.count("GET", NUMBERED), 1);
        assert_eq!(server.recorded.count("GET", PRICE), 1);
    }
}

/// Recovery sees one ID revision at dispatch and a different revision at
/// completion. That race does not decide the fate of the numbered slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_recovery_id_does_not_hide_the_numbered_id() {
    for (slot_id, refill_slot) in [(7, false), (9, false), (9, true)] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", ID) => json!({"schemaType":"JSON", "schema":"{}", "guid":A}),
                ("GET", "/schemas/ids/9") => json!({"schemaType":"JSON", "schema":"{}"}),
                ("GET", NUMBERED) => {
                    let mut row = order();
                    row["id"] = json!(slot_id);
                    row
                }
                ("GET", REGISTER) => json!([2]),
                ("POST", REGISTER) => json!({"id":7, "guid":A}),
                ("POST", "/subjects/conflict/versions") => json!({"id":7, "guid":B}),
                ("POST", LOOKUP) => {
                    hold();
                    order()
                }
                _ => return (403, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let by_id = async |id| {
            enc.resolve("t", &SchemaSelector::Id(id), false, None)
                .await
                .unwrap()
        };
        let selector = SchemaSelector::parse("orders@3", None).unwrap();
        let by_slot = || async { enc.resolve("t", &selector, false, None).await.unwrap() };
        let original = by_id(7).await;
        let orders = Subject::new("orders");
        let file = NewSchema::new(SchemaType::Json, "{}");
        let receipt = reg.register(&orders, &file, false).await.unwrap();
        let (result, (slot, refill, independent)) = tokio::join!(
            reg.registration_version(&orders, &file, false, &receipt),
            async {
                gate.started().await;
                let other = if slot_id != 7 {
                    Some(by_slot().await)
                } else {
                    None
                };
                reg.register(&Subject::new("conflict"), &file, false)
                    .await
                    .unwrap_err();
                original.validate_writer().unwrap_err();
                let refill = by_id(7).await;
                let slot = if let Some(other) = other {
                    if refill_slot {
                        assert_eq!(reg.versions(&orders, false).await.unwrap(), [2]);
                        other.validate_writer().unwrap_err();
                        by_slot().await
                    } else {
                        other
                    }
                } else {
                    by_slot().await
                };
                slot.validate_writer().unwrap();
                let independent = by_id(slot_id).await;
                gate.release();
                (slot, refill, independent)
            }
        );
        let case = format!("slot_id={slot_id}, refill_slot={refill_slot}");
        assert!(result.unwrap_err().is_writer_error(), "{case}");
        assert_eq!(
            slot.validate_writer().is_ok(),
            slot_id == 7 || refill_slot,
            "{case}"
        );
        refill.validate_writer().unwrap();
        independent.validate_writer().unwrap();
        for id in [7, slot_id] {
            by_id(id).await.validate_writer().unwrap();
        }
        assert_eq!(server.recorded.count("GET", ID), 2);
        assert_eq!(
            server.recorded.count("GET", "/schemas/ids/9"),
            usize::from(slot_id == 9)
        );
        assert_eq!(
            server.recorded.count("GET", NUMBERED),
            1 + usize::from(refill_slot)
        );
        assert_eq!(server.recorded.count("POST", LOOKUP), 1);
    }
}
