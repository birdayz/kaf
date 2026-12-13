//! A reply that needs a live typed comparison (an Avro writer spelled
//! differently, with an import not fetched yet) must not leave its numeric or
//! owner writer usable when the comparison is abandoned or lost a race, and must
//! not harm an ID that was independently refilled meanwhile.
use super::*;
use kaf_testkit::registry::Response;

const ID: &str = "/schemas/ids/7";
const PRICE: &str = "/subjects/price/versions/1";
const FRESH: &str = "/subjects/fresh/versions";
const OTHER: &str = "/subjects/other/versions";
const ORDERS: &str = "/subjects/orders";
const ORDERS_NEW: &str = "/subjects/orders/versions";

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

// Order with an imported Price and one more field of type `field`.
fn order(field: &str) -> String {
    json!({"type":"record", "name":"Order", "namespace":"shop", "fields":[
        {"name":"price", "type":"shop.Price"}, {"name":"n", "type":field}]})
    .to_string()
}

fn price_ref() -> Value {
    json!([{"name":"shop.Price", "subject":"price", "version":1}])
}

fn price_doc() -> Value {
    json!({"subject":"price", "version":1, "id":8,
        "schema":r#"{"type":"record","name":"shop.Price","fields":[{"name":"c","type":"string"}]}"#})
}

fn submission(field: &str) -> NewSchema {
    let mut schema = NewSchema::new(SchemaType::Avro, order(field));
    schema.references = serde_json::from_value(price_ref()).unwrap();
    schema
}

fn full(subject: &str, id: i32, text: String) -> Value {
    json!({"subject":subject, "version":1, "id":id, "schema":text, "references":price_ref()})
}

// The same writer as `order("int")`, spelled with the short import name.
fn cached_order() -> String {
    order("int").replace("shop.Price", "Price")
}

/// ID 7 is cached as Order{n:int} without fetching Price. The registry then
/// answers a registration under a fresh subject with ID 7 and `reply`, whose
/// comparison with the cache waits for the Price GET (held).
async fn pending_comparison(
    reply: String,
    hold: impl Fn() -> bool + Send + Sync + 'static,
) -> (kaf_testkit::registry::Mock, Arc<RegistryClient>) {
    let cached = json!({"schema":cached_order(), "references":price_ref()});
    let echo = full("fresh", 7, reply);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", ID) => ok(cached.clone()),
        ("GET", PRICE) => {
            hold();
            ok(price_doc())
        }
        ("GET", "/schemas/ids/9") => ok(json!({"schema":r#""long""#})),
        ("POST", FRESH | "/subjects/fresh") => ok(echo.clone()),
        _ => (
            404,
            r#"{"error_code":40401,"message":"none"}"#.into(),
            vec![],
        ),
    })
    .await;
    let reg = client(&server.url);
    assert_eq!(
        reg.schema_by_id(".", 7).await.unwrap().schema,
        cached_order()
    );
    // An unrelated ID, warm too: abandoning the comparison must not touch it.
    reg.schema_by_id(".", 9).await.unwrap();
    (server, reg)
}

/// Dropping a lookup or registration while it compares the reply with the
/// cached ID leaves nothing unresolved: that ID is read again, and only that
/// one. A comparison that finished keeps an equal writer and expires a changed
/// one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_live_comparison_expires_the_numeric_writer_it_could_not_check() {
    for lookup in [false, true] {
        for (reply_field, cancel) in [
            ("string", true),
            // Equal after typed comparison, but not yet known to be: still expired.
            ("int", true),
            // Controls: a completed comparison.
            ("int", false),
            ("string", false),
        ] {
            let why = format!("lookup={lookup} n:{reply_field} cancel={cancel}");
            let (gate, hold) = response_gate();
            let (server, reg) = pending_comparison(order(reply_field), hold).await;
            let subject = Subject::new("fresh");
            let schema = submission(reply_field);
            let run = async {
                if lookup {
                    reg.lookup(&subject, &schema, false).await.map(|f| f.id)
                } else {
                    reg.register(&subject, &schema, false).await.map(|r| r.id)
                }
            };
            if cancel {
                let mut run = Box::pin(run);
                tokio::select! {
                    done = &mut run => panic!("{why}: finished early: {done:?}"),
                    () = gate.started() => {}
                }
                drop(run);
                gate.release();
            } else {
                let (result, ()) = tokio::join!(run, async {
                    gate.started().await;
                    gate.release();
                });
                assert_eq!(result.is_ok(), reply_field == "int", "{why}: {result:?}");
            }
            // Nothing stale answers for ID 7 afterwards: an expired entry is
            // fetched again, a verified one is served from memory.
            reg.schema_by_id(".", 7).await.unwrap();
            reg.schema_by_id(".", 9).await.unwrap();
            let expired = cancel || reply_field != "int";
            assert_eq!(
                server.recorded.count("GET", ID),
                if expired { 2 } else { 1 },
                "{why}"
            );
            assert_eq!(server.recorded.count("GET", "/schemas/ids/9"), 1, "{why}");
        }
    }
}

/// The same for the numbered document: abandoning a registration that could
/// not compare the reply with a cached `orders@1` evicts that unchanged slot,
/// but neither a slot refilled meanwhile nor an unrelated one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_live_comparison_evicts_only_the_unchanged_numbered_slot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const FIRST: &str = "/subjects/orders/versions/1";
    const OTHER_1: &str = "/subjects/other/versions/1";
    for refilled in [false, true] {
        let why = format!("refilled={refilled}");
        let (gate, hold) = response_gate();
        let reads = AtomicUsize::new(0);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            // The first read is the old Order{n:int}; later ones a new writer.
            ("GET", FIRST) if reads.fetch_add(1, Ordering::SeqCst) == 0 => {
                ok(full("orders", 7, cached_order()))
            }
            ("GET", FIRST) => {
                ok(json!({"subject":"orders", "version":1, "id":9, "schema":r#""boolean""#}))
            }
            ("GET", OTHER_1) => {
                ok(json!({"subject":"other", "version":1, "id":11, "schema":r#""long""#}))
            }
            ("GET", "/subjects/orders/versions") => ok(json!([2])),
            ("GET", ID) => ok(json!({"schema":cached_order(), "references":price_ref()})),
            ("GET", PRICE) => {
                hold();
                ok(price_doc())
            }
            ("POST", ORDERS_NEW) => ok(full("orders", 7, order("string"))),
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        })
        .await;
        let reg = client(&server.url);
        let (orders, other) = (Subject::new("orders"), Subject::new("other"));
        let first = Version::Number(1);
        assert_eq!(reg.version(&orders, first, false).await.unwrap().id, 7);
        reg.version(&other, first, false).await.unwrap();
        let schema = submission("string");
        let mut registration = Box::pin(reg.register(&orders, &schema, false));
        tokio::select! {
            done = &mut registration => panic!("{why}: finished early: {done:?}"),
            () = gate.started() => {}
        }
        if refilled {
            // An observed removal retires the slot; the next read refills it.
            assert_eq!(reg.versions(&orders, false).await.unwrap(), [2]);
            assert_eq!(reg.version(&orders, first, false).await.unwrap().id, 9);
        }
        drop(registration);
        gate.release();
        // Unchanged: read again after the abandonment. Refilled: served from
        // memory, the refill is not evicted.
        assert_eq!(
            reg.version(&orders, first, false).await.unwrap().id,
            9,
            "{why}"
        );
        assert_eq!(server.recorded.count("GET", FIRST), 2, "{why}");
        reg.version(&other, first, false).await.unwrap();
        assert_eq!(server.recorded.count("GET", OTHER_1), 1, "{why}");
    }
}

/// While a lookup or registration resolves the import of a normalized reply,
/// an encoder reads the same cold ID. If that numeric writer contradicts the
/// reply, the operation fails and the held writer and the cached ID are
/// retired; a numeric writer that agrees with the reply survives even when the
/// caller's own submission was the odd one out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_learned_while_a_reply_is_verified_is_checked_before_publication() {
    // (the ID's own writer, the caller's field type, operation succeeds,
    // the numeric writer stays valid)
    let cases = [
        (order("int"), "int", true, true),
        (r#""string""#.to_string(), "int", false, false),
        (order("int"), "string", false, true),
    ];
    for register in [false, true] {
        for (numeric, field, accepted, survives) in &cases {
            let why = format!("register={register} numeric={numeric} caller n:{field}");
            let file = {
                let mut schema = submission(field);
                schema.schema = order(field).replace("shop.Price", "Price");
                schema
            };
            let (gate, hold) = response_gate();
            let doc = json!({"schema":numeric.clone(), "references":price_ref()});
            let reply = full("orders", 7, order("int"));
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", ID) => ok(doc.clone()),
                ("GET", PRICE) => {
                    hold();
                    ok(price_doc())
                }
                ("POST", ORDERS | ORDERS_NEW) => ok(reply.clone()),
                _ => (
                    404,
                    r#"{"error_code":40401,"message":"none"}"#.into(),
                    vec![],
                ),
            })
            .await;
            let reg = client(&server.url);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let subject = Subject::new("orders");
            let verified = async {
                if register {
                    reg.register(&subject, &file, false).await.map(|r| r.id)
                } else {
                    reg.lookup(&subject, &file, false).await.map(|r| r.id)
                }
            };
            let (result, held) = tokio::join!(verified, async {
                gate.started().await;
                let held = enc
                    .resolve("orders", &SchemaSelector::Id(7), false, None)
                    .await;
                gate.release();
                held
            });
            let held = held.unwrap_or_else(|e| panic!("{why}: {e:?}"));
            let row = if numeric.starts_with('"') {
                json!("text")
            } else {
                json!({"price":{"c":"x"}, "n":5})
            };
            if *accepted {
                assert_eq!(
                    result.unwrap_or_else(|e| panic!("{why}: {e:?}")),
                    7,
                    "{why}"
                );
            } else {
                let err = result.expect_err(&why);
                assert!(
                    matches!(err, RegistryError::WriterConflict(_)),
                    "{why}: {err:?}"
                );
            }
            // A contradiction retires the held writer; the next read of the
            // ID goes to the registry. Otherwise both stay as they were.
            assert_eq!(enc.encode(&held, &row).is_ok(), *survives, "{why}");
            reg.schema_by_id(".", 7).await.unwrap();
            let reads = server.recorded.count("GET", ID);
            assert_eq!(reads, if *survives { 1 } else { 2 }, "{why}");
        }
    }
}

/// A comparison paused at a child read loses to a dispute of the same ID by
/// another registration; an ID refilled meanwhile is not touched when the stale
/// comparison finally fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_comparison_cannot_evict_an_id_refilled_after_a_dispute() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (gate, hold) = response_gate();
    let reads = AtomicUsize::new(0);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        // The first read is the old writer; the refill is a new one.
        ("GET", ID) if reads.fetch_add(1, Ordering::SeqCst) == 0 => {
            ok(json!({"schema":cached_order(), "references":price_ref()}))
        }
        ("GET", ID) => ok(json!({"schema":r#""boolean""#})),
        ("GET", PRICE) => {
            hold();
            ok(price_doc())
        }
        ("POST", FRESH) => ok(full("fresh", 7, order("string"))),
        ("POST", OTHER) => ok(
            json!({"subject":"other", "version":1, "id":7, "schema":r#""long""#, "references":[]}),
        ),
        _ => (
            404,
            r#"{"error_code":40401,"message":"none"}"#.into(),
            vec![],
        ),
    })
    .await;
    let reg = client(&server.url);
    assert_eq!(
        reg.schema_by_id(".", 7).await.unwrap().schema,
        cached_order()
    );
    let (fresh, changed) = (Subject::new("fresh"), submission("string"));
    let (stale, ()) = tokio::join!(reg.register(&fresh, &changed, false), async {
        gate.started().await;
        // Another selector disputes ID 7 and the next read refills it.
        let dispute = reg
            .register(
                &Subject::new("other"),
                &NewSchema::new(SchemaType::Avro, r#""long""#),
                false,
            )
            .await;
        assert!(dispute.is_err(), "{dispute:?}");
        assert_eq!(
            reg.schema_by_id(".", 7).await.unwrap().schema,
            r#""boolean""#
        );
        gate.release();
    });
    assert!(
        stale.as_ref().is_err_and(RegistryError::is_writer_error),
        "{stale:?}"
    );
    // The refilled writer survived the late failure: served from memory.
    assert_eq!(
        reg.schema_by_id(".", 7).await.unwrap().schema,
        r#""boolean""#
    );
    assert_eq!(server.recorded.count("GET", ID), 2);
}
