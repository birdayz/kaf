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
        ("POST", FRESH) => ok(echo.clone()),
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
    (server, reg)
}

/// Dropping a registration while it compares the reply with the cached ID
/// leaves nothing unresolved: the cached ID is read again. A comparison that
/// finished keeps an equal writer and expires a changed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_live_comparison_expires_the_numeric_writer_it_could_not_check() {
    for (reply_field, cancel) in [
        ("string", true),
        // Equal after typed comparison, but not yet known to be: still expired.
        ("int", true),
        // Controls: a completed comparison.
        ("int", false),
        ("string", false),
    ] {
        let why = format!("n:{reply_field} cancel={cancel}");
        let (gate, hold) = response_gate();
        let (server, reg) = pending_comparison(order(reply_field), hold).await;
        let subject = Subject::new("fresh");
        let schema = submission(reply_field);
        if cancel {
            let mut registration = Box::pin(reg.register(&subject, &schema, false));
            tokio::select! {
                done = &mut registration => panic!("{why}: finished early: {done:?}"),
                () = gate.started() => {}
            }
            drop(registration);
            gate.release();
        } else {
            let (result, ()) = tokio::join!(reg.register(&subject, &schema, false), async {
                gate.started().await;
                gate.release();
            });
            assert_eq!(result.is_ok(), reply_field == "int", "{why}: {result:?}");
        }
        // Nothing stale answers for ID 7 afterwards: an expired entry is
        // fetched again, a verified one is served from memory.
        reg.schema_by_id(".", 7).await.unwrap();
        let reads = server.recorded.count("GET", ID);
        let expired = cancel || reply_field != "int";
        assert_eq!(reads, if expired { 2 } else { 1 }, "{why}");
    }
}

/// While a lookup or registration resolves the import of a normalized reply,
/// another call reads the same cold ID. The reply is accepted only if the
/// numeric writer it meanwhile met is the same writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_learned_while_a_reply_is_verified_is_checked_before_publication() {
    let file = {
        let mut schema = submission("int");
        schema.schema = order("int").replace("shop.Price", "Price");
        schema
    };
    for register in [false, true] {
        for (numeric, accepted) in [(order("int"), true), (r#""string""#.to_string(), false)] {
            let why = format!("register={register} numeric={numeric}");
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
            let subject = Subject::new("orders");
            let verified = async {
                if register {
                    reg.register(&subject, &file, false).await.map(|r| r.id)
                } else {
                    reg.lookup(&subject, &file, false).await.map(|r| r.id)
                }
            };
            let (result, other) = tokio::join!(verified, async {
                gate.started().await;
                let read = reg.schema_by_id(".", 7).await;
                gate.release();
                read
            });
            other.unwrap_or_else(|e| panic!("{why}: {e:?}"));
            if accepted {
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
