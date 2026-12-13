use super::*;

async fn replace_currency(reg: &RegistryClient, calls: &mut Vec<(&str, &str)>) {
    let child = Subject::new("currency");
    let pin = Version::Number(1);
    reg.delete_version(&child, pin, false).await.unwrap();
    // Simulate a stale GET after DELETE. Identical bytes under a fresh pin
    // let the slow walk succeed on its own evidence.
    assert_eq!(reg.version(&child, pin, false).await.unwrap().id, 4);
    calls.extend([("DELETE", CURRENCY), ("GET", CURRENCY)]);
}

// Both lookups need Price to compare its short Avro name. Only the winner
// has seen Currency when the client retires that version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_recoveries_share_the_first_pinned_import_graph() {
    check_concurrent_recovery(PRICE, 200, None).await;
}

// The winner's Price GET consumes a cold watch while the other POST is
// still pending. Its verified graph, not the expired watch, governs the reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_lookup_checks_the_winning_recovery_before_its_cold_watches() {
    for status in [200, 403, 404] {
        check_concurrent_recovery(LOOKUP, status, None).await;
    }
}

// Only the slow plan knows that an earlier string writer used Currency's ID.
// A miss cannot bypass that comparison by skipping verification of the lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_winning_graph_must_agree_with_earlier_rows_on_the_slow_plan() {
    for status in [200, 404] {
        for id in [4, 6] {
            check_concurrent_recovery(LOOKUP, status, Some(id)).await;
        }
    }
}

async fn check_concurrent_recovery(pause: &'static str, status: u16, prior: Option<i32>) {
    const LABELS: &str = "/subjects/labels/versions";
    let label = NewSchema::new(SchemaType::Avro, r#""string""#);
    let label_body = json!({"schema":label.schema});
    let orders = Subject::new("orders");
    let (schema, _) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    for withdraw in [false, true] {
        let (_, found) = order_replies(&avro_order("Price", "price").1);
        let (price, currency) = avro_imports();
        let (gate, hold) = response_gate();
        let mock = serve_with(move |method, path, _, _| match (method, path) {
            ("POST", LABELS) => (200, json!({"id":prior}).to_string(), vec![]),
            ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
            ("POST", LOOKUP) => match (pause == LOOKUP && hold(), status) {
                (true, 403) => (
                    403,
                    r#"{"error_code":40301,"message":"Denied"}"#.into(),
                    vec![],
                ),
                (true, 404) => (
                    404,
                    r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
                    vec![],
                ),
                _ => (200, found.to_string(), vec![]),
            },
            ("GET", PRICE) => {
                if pause == PRICE {
                    hold();
                }
                (200, price.to_string(), vec![])
            }
            ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
            ("DELETE", CURRENCY) => (200, "1".into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&mock.url);
        let mut calls = Vec::new();
        let posted = |path: &str| if path == LABELS { &label_body } else { &body };
        let mut plan = reg.writer_checks();
        let receipt = if let Some(id) = prior {
            let earlier = plan
                .register(&Subject::new("labels"), &label, false)
                .await
                .unwrap();
            assert_eq!((earlier.id, earlier.version), (id, None));
            calls.push(("POST", LABELS));
            plan.register(&orders, &schema, false).await.unwrap()
        } else {
            reg.register(&orders, &schema, false).await.unwrap()
        };
        assert_eq!((receipt.id, receipt.version), (7, None));
        let copy = receipt.clone();
        calls.extend([("POST", REGISTER), ("POST", LOOKUP)]);
        if pause == PRICE {
            calls.push(("GET", PRICE));
        }
        calls.extend([("POST", LOOKUP), ("GET", PRICE), ("GET", CURRENCY)]);
        let slow = async {
            if prior.is_some() {
                plan.registration_version(&orders, &schema, false, &receipt)
                    .await
                    .map(Some)
            } else {
                reg.registration_version(&orders, &schema, false, &receipt)
                    .await
            }
        };
        let (result, ()) = tokio::join!(slow, async {
            gate.started().await;
            let winner = reg
                .registration_version(&orders, &schema, false, &copy)
                .await
                .unwrap();
            assert_eq!(winner, Some(3));
            if withdraw {
                replace_currency(&reg, &mut calls).await;
            }
            assert_bodies(&mock, &calls, posted);
            gate.release();
        });
        let case = format!("held {pause}, status={status}, withdraw={withdraw}, prior={prior:?}");
        if withdraw {
            assert_stale(result.expect_err(&case), CURRENCY);
        } else if prior == Some(4) || status == 404 {
            // Without a collision a stale miss still conflicts with orders@3.
            let expected = if prior == Some(4) {
                "currency@1"
            } else {
                "orders"
            };
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == expected),
                "{case}: {result:?}"
            );
        } else {
            assert_eq!(result.expect(&case), (status == 200).then_some(3), "{case}");
        }
        assert_bodies(&mock, &calls, posted);
    }
}

// Price discloses both siblings before either is fetched. The walk itself
// will only ever see the new Currency pin, so the discovery pin must survive
// until the entire graph has been checked, even on a successful first try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_fences_an_unvisited_sibling_when_price_discloses_it() {
    for lookup_alias in [false, true] {
        for replace in [false, true] {
            check_unvisited_sibling(lookup_alias, replace).await;
        }
    }
}

async fn check_unvisited_sibling(lookup_alias: bool, replace: bool) {
    const AMOUNT: &str = "/subjects/amount/versions/1";
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let alias = avro_order("Price", "price").1;
    let found = order_replies(if lookup_alias { &alias } else { &writer }).1;
    let (_, currency) = avro_imports();
    let amount = json!({"subject":"amount", "id":6, "version":1, "schemaType":"AVRO",
        "schema":json!({"type":"record", "name":"shop.Amount", "fields":[{"name":"units", "type":"long"}]}).to_string()});
    let price = json!({"subject":"price", "id":5, "version":1, "schemaType":"AVRO",
        "references":[{"name":"shop.Amount", "subject":"amount", "version":1},
                      {"name":"shop.Currency", "subject":"currency", "version":1}],
        "schema":json!({"type":"record", "name":"shop.Price", "fields":[
            {"name":"amount", "type":"shop.Amount"}, {"name":"currency", "type":"shop.Currency"}
        ]}).to_string()});
    let (gate, hold) = response_gate();
    let mock = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
        ("POST", LOOKUP) => (200, found.to_string(), vec![]),
        ("GET", ORDER_ID) => (200, alias.to_string(), vec![]),
        ("GET", PRICE) => (200, price.to_string(), vec![]),
        ("GET", AMOUNT) => {
            hold();
            (200, amount.to_string(), vec![])
        }
        ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
        ("DELETE", CURRENCY) => (200, "1".into(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&mock.url);
    let receipt = reg.register(&orders, &schema, false).await.unwrap();
    let mut calls = vec![("POST", REGISTER)];
    if lookup_alias {
        calls.push(("POST", LOOKUP));
    } else {
        reg.schema_by_id(".", 7).await.unwrap();
        calls.push(("GET", ORDER_ID));
    }
    calls.extend([("GET", PRICE), ("GET", AMOUNT)]);
    let pending = reg.registration_version(&orders, &schema, false, &receipt);
    let (result, ()) = tokio::join!(pending, async {
        gate.started().await;
        assert_requests(&mock, &calls, &body);
        if replace {
            replace_currency(&reg, &mut calls).await;
        }
        gate.release();
    });
    let case = format!("lookup alias={lookup_alias}, replace={replace}");
    if replace {
        assert_stale(result.expect_err(&case), CURRENCY);
    } else {
        assert_eq!(result.expect(&case), Some(3), "{case}");
        calls.push(("GET", CURRENCY));
        if !lookup_alias {
            calls.push(("POST", LOOKUP));
        }
    }
    assert_requests(&mock, &calls, &body);
}

// Cancel a lookup that still needs Price only after its peer has finished
// comparing both Avro spellings and published the receipt's import proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_recovery_preserves_only_a_winners_equivalent_numeric_alias() {
    #[derive(Clone, Copy)]
    enum BeforeCancel {
        Unchanged,
        ReplaceCurrency,
        CurrencyGuid,
        Stored(&'static str),
    }
    use BeforeCancel::*;

    const STORED: &str = "/subjects/orders/versions/4";
    const CURRENCY_ID: &str = "/schemas/ids/4";
    let orders = Subject::new("orders");
    let (schema, qualified) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let short = avro_order("Price", "price").1;
    for (field, same_version, before) in [
        ("price", false, Unchanged),
        ("cost", false, Unchanged),
        ("price", false, ReplaceCurrency),
        ("price", true, Unchanged),
        ("cost", true, Unchanged),
        ("price", true, ReplaceCurrency),
        ("price", false, Stored("price")),
        ("price", false, Stored("cost")),
        ("price", true, CurrencyGuid),
        ("price", false, CurrencyGuid),
    ] {
        let (numeric, slow_reply) = if same_version {
            // The late reply targets orders@3 itself, with either an
            // equivalent spelling or a different field.
            (&short, order_replies(&avro_order("shop.Price", field).1).1)
        } else {
            // Isolate numeric expiry without touching the winner's slot.
            let mut reply = order_replies(&avro_order("Price", field).1).1;
            reply["version"] = json!(4);
            (&qualified, reply)
        };
        let numeric_text = numeric.to_string();
        let slow_reply = slow_reply.to_string();
        let winning_reply = order_replies(&short).1.to_string();
        let (price, currency) = avro_imports();
        let currency_id = json!({"schema":currency["schema"], "guid":B});
        let stored = if let Stored(field) = before {
            let mut row = avro_order("shop.Price", field).1;
            row["subject"] = json!("orders");
            row["id"] = json!(7);
            row["version"] = json!(4);
            row.to_string()
        } else {
            String::new()
        };
        let (lookup_gate, hold_lookup) = response_gate();
        let (price_gate, hold_price) = response_gate();
        let mock = serve_with(move |method, path, _, _| match (method, path) {
            ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
            ("POST", LOOKUP) => {
                let reply = if hold_lookup() {
                    &slow_reply
                } else {
                    &winning_reply
                };
                (200, reply.clone(), vec![])
            }
            ("GET", ORDER_ID) => (200, numeric_text.clone(), vec![]),
            ("GET", STORED) if matches!(before, Stored(_)) => (200, stored.clone(), vec![]),
            ("GET", CURRENCY_ID) if matches!(before, CurrencyGuid) => {
                (200, currency_id.to_string(), vec![])
            }
            ("GET", PRICE) => {
                hold_price();
                (200, price.to_string(), vec![])
            }
            ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
            ("DELETE", CURRENCY) => (200, "1".into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&mock.url);
        let receipt = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (7, None));
        let copy = receipt.clone();
        let mut slow = Box::pin(reg.registration_version(&orders, &schema, false, &receipt));
        tokio::select! {
            result = &mut slow => panic!("lookup ended before the ID read: {result:?}"),
            () = lookup_gate.started() => {}
        }
        assert_eq!(
            reg.schema_by_id(".", 7).await.unwrap().schema,
            numeric["schema"]
        );
        lookup_gate.release();
        tokio::select! {
            result = &mut slow => panic!("lookup ended before waiting for Price: {result:?}"),
            () = price_gate.started() => {}
        }
        assert_eq!(
            reg.registration_version(&orders, &schema, false, &copy)
                .await
                .unwrap(),
            Some(3)
        );
        let mut calls = vec![
            ("POST", REGISTER),
            ("POST", LOOKUP),
            ("GET", ORDER_ID),
            ("GET", PRICE),
        ];
        if same_version {
            // The peer resolves the already observed numeric alias before POST.
            calls.extend([("GET", PRICE), ("GET", CURRENCY), ("POST", LOOKUP)]);
        } else {
            calls.extend([("POST", LOOKUP), ("GET", PRICE), ("GET", CURRENCY)]);
        }
        assert_requests(&mock, &calls, &body);
        let number = Version::Number(4);
        match before {
            ReplaceCurrency => replace_currency(&reg, &mut calls).await,
            Stored(field) => {
                let row = reg.version(&orders, number, false).await.unwrap();
                assert_eq!(row.schema, avro_order("shop.Price", field).0.schema);
                assert_eq!((row.id, row.guid.as_deref()), (7, None));
                calls.push(("GET", STORED));
            }
            CurrencyGuid => {
                // The first GUID leaves Currency's leases live but changes
                // the winner's dependency evidence. Isolate that stale watch
                // before cancellation can dispute the orders slot itself.
                let observed = reg.schema_by_id(".", 4).await.unwrap();
                assert_eq!(observed.guid.as_deref(), Some(B));
                calls.push(("GET", CURRENCY_ID));
                assert_stale(
                    reg.registration_version(&orders, &schema, false, &copy)
                        .await
                        .unwrap_err(),
                    CURRENCY,
                );
            }
            Unchanged => {}
        }
        assert_requests(&mock, &calls, &body);
        drop(slow);
        price_gate.release();

        if let Stored(field) = before {
            // The late reply agrees with the winner in both cases. Only a
            // different stored writer should be evicted and read again.
            let row = reg.version(&orders, number, false).await.unwrap();
            assert_eq!(row.schema, avro_order("shop.Price", field).0.schema);
            if field == "cost" {
                calls.push(("GET", STORED));
            }
            assert_requests(&mock, &calls, &body);
            continue;
        }

        if !same_version && matches!(before, CurrencyGuid) {
            // No orders@4 slot exists to expire the winner's lease. Check
            // numeric eviction immediately, before any recovery can recheck it.
            assert_eq!(
                reg.schema_by_id(".", 7).await.unwrap().schema,
                numeric["schema"]
            );
            calls.push(("GET", ORDER_ID));
            assert_requests(&mock, &calls, &body);
            continue;
        }

        let stale_graph = matches!(before, ReplaceCurrency | CurrencyGuid);

        let after = reg
            .registration_version(&orders, &schema, false, &copy)
            .await;
        if same_version && (field == "cost" || stale_graph) {
            assert!(
                matches!(&after, Err(RegistryError::WriterConflict(pin)) if pin == "orders"),
                "field={field}, stale graph={stale_graph}: {after:?}"
            );
        } else if stale_graph {
            assert_stale(after.unwrap_err(), CURRENCY);
        } else if field == "cost" {
            assert_receipt_conflict(after.unwrap_err(), "schema ID 7");
        } else {
            assert_eq!(
                after.unwrap_or_else(|e| panic!("same version={same_version}: {e:?}")),
                Some(3)
            );
            calls.push(("POST", LOOKUP));
        }
        assert_requests(&mock, &calls, &body);
        if field == "cost" || stale_graph {
            calls.push(("GET", ORDER_ID));
        }
        assert_eq!(
            reg.schema_by_id(".", 7).await.unwrap().schema,
            numeric["schema"]
        );
        assert_requests(&mock, &calls, &body);
    }
}
