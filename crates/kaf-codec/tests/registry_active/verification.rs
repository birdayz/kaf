//! A reply that needs a live typed comparison (an Avro writer spelled
//! differently, with an import not fetched yet) must not leave its numeric or
//! owner writer usable when the comparison is abandoned or lost a race, and must
//! not harm an ID that was independently refilled meanwhile.
use super::*;
use kaf_testkit::registry::{Mock, Response, ResponseGate};

const ID: &str = "/schemas/ids/7";
const PRICE: &str = "/subjects/price/versions/1";
const FRESH: &str = "/subjects/fresh/versions";
const OTHER: &str = "/subjects/other/versions";
const ORDERS: &str = "/subjects/orders";
const ORDERS_NEW: &str = "/subjects/orders/versions";
const FIRST: &str = "/subjects/orders/versions/1";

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
) -> (Mock, Arc<RegistryClient>) {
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

/// A lookup or registration that cannot compare its numbered reply with a
/// cached document must evict only that slot on cancellation. Recovery of an
/// ID-only registration makes the same lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_live_comparison_evicts_only_the_unchanged_numbered_slot() {
    for op in ["lookup", "recovery", "register"] {
        check_numbered_comparison(op).await;
    }
}

async fn check_numbered_comparison(op: &'static str) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const SECOND: &str = "/subjects/orders/versions/2";
    const OTHER_1: &str = "/subjects/other/versions/1";
    // Both a changed writer and an equivalent alias are unresolved
    // until Price arrives. A matching reply needs no such guard even
    // if comparing it with the caller's spelling also waits for Price.
    for (field, reply, action) in [
        ("string", order("string"), "cancel"),
        ("string", order("string"), "refill"),
        ("string", order("string"), "finish"),
        ("int", order("int"), "cancel"),
        ("int", order("int"), "refill"),
        ("int", order("int"), "late post"),
        ("int", order("int"), "finish"),
        ("int", cached_order(), "cancel"),
    ] {
        let changed = reply != cached_order();
        // A late POST sees the replacement before it can even arm the guard.
        let late = action == "late post";
        let refill = action == "refill" || late;
        let same_refill = refill && field == "int";
        let why = format!("{op} {action} n:{field} changed={changed}");
        let (gate, hold) = response_gate();
        let reads = AtomicUsize::new(0);
        let echo = full("orders", 7, reply);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            // Even a refill with the same ID and document is a new slot.
            ("GET", FIRST) if reads.fetch_add(1, Ordering::SeqCst) == 0 || same_refill => {
                ok(full("orders", 7, cached_order()))
            }
            ("GET", FIRST) => {
                ok(json!({"subject":"orders", "version":1, "id":9, "schema":r#""boolean""#}))
            }
            ("GET", SECOND) => {
                ok(json!({"subject":"orders", "version":2, "id":10, "schema":r#""string""#}))
            }
            ("GET", OTHER_1) => {
                ok(json!({"subject":"other", "version":1, "id":11, "schema":r#""long""#}))
            }
            ("GET", ORDERS_NEW) => ok(json!([2])),
            ("GET", ID) => ok(json!({"schema":cached_order(), "references":price_ref()})),
            ("GET", PRICE) => {
                if !late {
                    hold();
                }
                ok(price_doc())
            }
            ("POST", ORDERS_NEW) if op == "recovery" => ok(json!({"id":7})),
            ("POST", ORDERS_NEW | ORDERS) => {
                if late {
                    hold();
                }
                ok(echo.clone())
            }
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
        let second = Version::Number(2);
        assert_eq!(reg.version(&orders, first, false).await.unwrap().id, 7);
        reg.version(&orders, second, false).await.unwrap();
        reg.version(&other, first, false).await.unwrap();
        let schema = submission(field);
        let mut run = Box::pin(async {
            if op == "lookup" {
                return Ok(Some(reg.lookup(&orders, &schema, false).await?.version));
            }
            let receipt = reg.register(&orders, &schema, false).await?;
            if op == "register" {
                return Ok(receipt.version);
            }
            assert_eq!(receipt.version, None);
            reg.registration_version(&orders, &schema, false, &receipt)
                .await
        });
        tokio::select! {
            done = &mut run => panic!("{why}: finished early: {done:?}"),
            () = gate.started() => {}
        }
        let posts = |path| server.recorded.count("POST", path);
        assert_eq!(posts(ORDERS), usize::from(op != "register"), "{why}");
        assert_eq!(posts(ORDERS_NEW), usize::from(op != "lookup"), "{why}");
        let fresh = changed && action != "finish";
        let expected = if fresh && !same_refill { 9 } else { 7 };
        if refill {
            // An observed removal retires the slot; the next read refills it.
            assert_eq!(reg.versions(&orders, false).await.unwrap(), [2]);
            assert_eq!(
                reg.version(&orders, first, false).await.unwrap().id,
                expected,
                "{why}"
            );
            assert_eq!(server.recorded.count("GET", FIRST), 2, "{why}");
        }
        if action == "finish" || late {
            gate.release();
            let result = run.await;
            if field == "int" && !late {
                assert_eq!(result.unwrap(), Some(1), "{why}");
            } else {
                assert!(
                    matches!(result, Err(RegistryError::WriterConflict(_))),
                    "{why}: {result:?}"
                );
            }
        } else {
            drop(run);
            gate.release();
        }
        // A completed comparison preserves the GET, even if it rejects a
        // conflicting POST. An abandoned comparison must read the slot anew,
        // unless the new writer has already refilled it.
        assert_eq!(
            reg.version(&orders, first, false).await.unwrap().id,
            expected,
            "{why}"
        );
        assert_eq!(
            server.recorded.count("GET", FIRST),
            if fresh { 2 } else { 1 },
            "{why}"
        );
        reg.version(&orders, second, false).await.unwrap();
        reg.version(&other, first, false).await.unwrap();
        assert_eq!(server.recorded.count("GET", SECOND), 1, "{why}");
        assert_eq!(server.recorded.count("GET", OTHER_1), 1, "{why}");
        assert_eq!(
            server.recorded.count("GET", PRICE),
            usize::from(!late),
            "{why}"
        );
        assert_eq!(server.recorded.count("GET", ID), 0, "{why}");
    }
}

// Hold the POST's first import read, leaving subsequent Price GETs free for
// the encoder. The POST always returns orders@1, ID 7, with n:int.
async fn racing_registry(
    numbered: Value,
    numeric: &str,
    guid: Option<&str>,
) -> (Mock, Encoder, ResponseGate) {
    let (gate, hold) = response_gate();
    let mut reply = full("orders", 7, order("int"));
    let mut doc = json!({"schema":numeric, "references":price_ref()});
    let id_path = format!("/schemas/ids/{}", numbered["id"]);
    if guid.is_some() || numbered["guid"].is_string() {
        reply["guid"] = json!(A);
    }
    let global = guid.map(|guid| {
        doc["guid"] = json!(guid);
        format!("/schemas/guids/{guid}")
    });
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", p) if p == id_path || Some(p) == global.as_deref() => ok(doc.clone()),
        ("GET", FIRST) => ok(numbered.clone()),
        ("GET", "/schemas/ids/10") => ok(json!({
            "schema": r#"{"type":"record","name":"Batch","fields":[{"name":"order","type":"shop.Order"}]}"#,
            "references": [{"name":"shop.Order","subject":"orders","version":1}]
        })),
        ("POST", FRESH) => ok(json!({"id":7})),
        ("GET", ORDERS_NEW) => ok(json!([2])),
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
    let enc = Encoder::new(client(&server.url), EncoderOptions::default());
    (server, enc, gate)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finish {
    Accept,
    Reject,
    GuidConflict,
    Cancel,
}

async fn while_verifying<T>(
    reg: &RegistryClient,
    gate: ResponseGate,
    register: bool,
    field: Option<&str>,
    finish: Finish,
    competing_read: impl Future<Output = T>,
) -> T {
    let subject = Subject::new("orders");
    let file = if let Some(field) = field {
        let mut schema = submission(field);
        schema.schema = order(field).replace("shop.Price", "Price");
        schema
    } else {
        // No references: rejection precedes compilation. Price is needed to
        // compare the actual reply with the earlier numbered GET instead.
        reg.version(&subject, Version::Number(1), false)
            .await
            .unwrap();
        NewSchema::new(SchemaType::Avro, r#""long""#)
    };
    let mut post = Box::pin(async {
        if register {
            reg.register(&subject, &file, false).await.map(|r| r.id)
        } else {
            reg.lookup(&subject, &file, false).await.map(|r| r.id)
        }
    });
    tokio::select! {
        done = &mut post => panic!("register={register}: finished before Price: {done:?}"),
        () = gate.started() => {}
    }
    let held = competing_read.await;
    if finish == Finish::Cancel {
        drop(post);
        gate.release();
    } else {
        gate.release();
        match (finish, post.await) {
            (Finish::Accept, Ok(7)) | (Finish::Reject, Err(RegistryError::WriterConflict(_))) => {}
            // A GUID conflict can fail the watch before submission comparison.
            (Finish::GuidConflict, Err(RegistryError::WriterReference(source)))
                if matches!(source.as_ref(), RegistryError::WriterConflict(_)) => {}
            (_, result) => panic!("register={register} {finish:?}: {result:?}"),
        }
    }
    held
}

/// While a lookup or registration resolves the import of a normalized reply,
/// an encoder reads the same cold ID. If that numeric writer contradicts the
/// reply, the operation fails and the held writer and the cached ID are
/// retired; a numeric writer that agrees with the reply survives even when the
/// caller's own submission was the odd one out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_learned_while_a_reply_is_verified_is_checked_before_publication() {
    use Finish::{Accept, Reject};
    for (numeric, field, finish, survives) in [
        (order("int"), Some("int"), Accept, true),
        (r#""string""#.to_string(), Some("int"), Reject, false),
        (order("int"), Some("string"), Reject, true),
        (cached_order(), Some("string"), Reject, true),
        // Both comparisons fail. Even agreement between the caller and
        // the ID cannot excuse a contradiction between registry writers.
        (r#""string""#.to_string(), Some("string"), Reject, false),
        (order("string"), Some("string"), Reject, false),
        (order("int"), None, Reject, true),
        (order("string"), None, Reject, false),
    ] {
        check_late_id(&numeric, field, None, finish, survives).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_verification_still_checks_the_newly_learned_id() {
    // Block either while checking the caller or while reconciling an earlier
    // version spelling after the caller was already rejected.
    for field in [Some("int"), None] {
        check_late_id(&order("int"), field, None, Finish::Cancel, true).await;
        check_late_id(&order("string"), field, None, Finish::Cancel, false).await;
    }
}

/// Both registry documents are identical apart from the GUID. The caller's
/// n:string fails regardless, so the error alone cannot prove a dispute.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_submission_cannot_hide_a_late_guid_conflict() {
    for (guid, finish) in [
        (A, Finish::Reject),
        (B, Finish::GuidConflict),
        (A, Finish::Cancel),
        (B, Finish::Cancel),
    ] {
        check_late_id(&order("int"), Some("string"), Some(guid), finish, guid == A).await;
    }
}

fn row_for(text: &str) -> Value {
    if text.starts_with('"') {
        json!("text")
    } else if text == order("string") {
        json!({"price":{"c":"x"}, "n":"five"})
    } else {
        json!({"price":{"c":"x"}, "n":5})
    }
}

async fn check_late_id(
    numeric: &str,
    field: Option<&str>,
    guid: Option<&str>,
    finish: Finish,
    survives: bool,
) {
    let row = row_for(numeric);
    for register in [false, true] {
        let why =
            format!("register={register} numeric={numeric} caller n:{field:?} {guid:?} {finish:?}");
        let (server, enc, gate) =
            racing_registry(full("orders", 7, cached_order()), numeric, guid).await;
        let reg = enc.registry();
        let selector = SchemaSelector::Id(7);
        let read = || enc.resolve("orders", &selector, false, None);
        let held = while_verifying(reg, gate, register, field, finish, async {
            let held = read().await.unwrap_or_else(|e| panic!("{why}: {e:?}"));
            assert_eq!(held.info.guid.as_deref(), guid, "{why}");
            enc.encode(&held, &row).unwrap();
            held
        })
        .await;
        assert_eq!(enc.encode(&held, &row).is_ok(), survives, "{why}");
        if !survives {
            let error = held.validate_writer().unwrap_err();
            assert!(
                matches!(error.registry(), Some(RegistryError::InvalidResponse { url, message })
                    if url.ends_with(ID) && message.contains("conflicting writers")),
                "{why}: {error:?}"
            );
            // A completed writer comparison proves a dispute, not just an
            // eviction. For the GUID race, reread the ID before any new claim.
            if finish == Finish::Reject {
                let retry = reg
                    .lookup(&Subject::new("orders"), &submission("int"), false)
                    .await;
                assert!(
                    matches!(&retry, Err(RegistryError::WriterReference(source))
                        if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == "schema ID 7")),
                    "{why}: {retry:?}"
                );
            }
        }
        let reads = || server.recorded.count("GET", ID);
        // The probe on a different subject claims no GUID or numbered slot.
        // Eviction alone would allow it to return ID 7 before any fresh GET.
        let subject = Subject::new("fresh");
        let submitted = submission("int");
        if guid.is_some() {
            let result = reg.register(&subject, &submitted, false).await;
            if survives {
                assert_eq!(result.unwrap().id, 7, "{why}");
            } else {
                assert!(
                    matches!(&result, Err(RegistryError::WriterReference(source))
                    if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == "schema ID 7")),
                    "{why}: {result:?}"
                );
            }
            assert_eq!(server.recorded.count("POST", FRESH), 1, "{why}");
        }
        assert_eq!(reads(), 1, "{why}");
        let expected = if survives { 1 } else { 2 };
        reg.schema_by_id(".", 7).await.unwrap();
        assert_eq!(reads(), expected, "{why}");
        if guid.is_some() && !survives {
            assert_eq!(
                reg.register(&subject, &submitted, false).await.unwrap().id,
                7,
                "{why}"
            );
            assert_eq!(server.recorded.count("POST", FRESH), 2, "{why}");
        }
        let fresh = read().await.unwrap();
        assert_eq!(fresh.info.guid.as_deref(), guid, "{why}");
        enc.encode(&fresh, &row).unwrap();
        assert_eq!(held.validate_writer().is_ok(), survives, "{why}");
        assert_eq!(reads(), expected, "{why}");
        if let Some(guid) = guid {
            assert_eq!(
                server
                    .recorded
                    .count("GET", &format!("/schemas/guids/{guid}")),
                1,
                "{why}"
            );
        }
        // One held child GET and one from the racing encoder.
        assert_eq!(server.recorded.count("GET", PRICE), 2, "{why}");
    }
}

/// Only the numbered GET discloses a second GUID: the parent loads its
/// dependency directly by subject/version, with no child ID or GUID GET.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_numbered_guid_can_disprove_the_post_on_its_own() {
    for register in [false, true] {
        for finish in [Finish::Reject, Finish::Cancel] {
            for guid in [A, B] {
                let why = format!("register={register} {finish:?} guid={guid}");
                let text = order("int");
                let mut numbered = full("orders", 7, text.clone());
                numbered["guid"] = json!(guid);
                let (server, enc, gate) = racing_registry(numbered, &text, None).await;
                let selector = SchemaSelector::Id(10);
                let read = || enc.resolve("batch", &selector, false, None);
                let row = json!({"order": row_for(&text)});
                let held = while_verifying(
                    enc.registry(),
                    gate,
                    register,
                    Some("string"),
                    finish,
                    async {
                        let held = read().await.unwrap();
                        enc.encode(&held, &row).unwrap();
                        held
                    },
                )
                .await;
                assert_eq!(enc.encode(&held, &row).is_ok(), guid == A, "{why}");
                let fresh = read().await.unwrap();
                enc.encode(&fresh, &row).unwrap();
                assert_eq!(held.validate_writer().is_ok(), guid == A, "{why}");
                let gets = |path: &str| server.recorded.count("GET", path);
                assert_eq!(gets(ID), 0, "{why}");
                assert_eq!(gets(&format!("/schemas/guids/{A}")), 0, "{why}");
                assert_eq!(gets(&format!("/schemas/guids/{B}")), 0, "{why}");
                assert_eq!(gets(FIRST), 1, "{why}");
                assert_eq!(gets(PRICE), 2, "{why}");
            }
        }
    }
}

/// A different ID for orders@1 disputes the version, not that ID's own
/// writer. A removal and refill creates a new slot even at the same ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_verification_rechecks_only_the_current_numbered_slot() {
    for register in [false, true] {
        for finish in [Finish::Reject, Finish::Cancel] {
            for (id, field, refill) in [
                (7, "int", false),
                (9, "int", false), // Only the ID changed.
                (9, "string", false),
                (9, "string", true),
            ] {
                check_late_version(register, finish, id, field, refill).await;
            }
        }
    }
}

async fn check_late_version(register: bool, finish: Finish, id: i32, field: &str, refill: bool) {
    let why = format!("register={register} {finish:?} id={id} n:{field} refill={refill}");
    let text = order(field);
    let row = row_for(&text);
    let (server, enc, gate) = racing_registry(full("orders", id, text.clone()), &text, None).await;
    let reg = enc.registry();
    let selector = SchemaSelector::parse("orders@1", None).unwrap();
    let read = || enc.resolve("orders", &selector, false, None);
    let (held, numeric) = while_verifying(reg, gate, register, Some("string"), finish, async {
        let mut held = read().await.unwrap();
        let numeric = enc
            .resolve("orders", &SchemaSelector::Id(id), false, None)
            .await
            .unwrap();
        if refill {
            assert_eq!(
                reg.versions(&Subject::new("orders"), false).await.unwrap(),
                [2]
            );
            held.validate_writer().unwrap_err();
            held = read().await.unwrap();
        }
        enc.encode(&held, &row).unwrap();
        enc.encode(&numeric, &row).unwrap();
        (held, numeric)
    })
    .await;
    let survives = id == 7 || refill;
    assert_eq!(enc.encode(&held, &row).is_ok(), survives, "{why}");
    enc.encode(&numeric, &row).unwrap();
    // A conflicting POST retires the held selector, not the verified GET.
    let fresh = read().await.unwrap();
    assert_eq!(fresh.info.id, Some(id), "{why}");
    enc.encode(&fresh, &row).unwrap();
    assert_eq!(held.validate_writer().is_ok(), survives, "{why}");
    let gets = |path| server.recorded.count("GET", path);
    assert_eq!(gets(FIRST), 1 + usize::from(refill), "{why}");
    assert_eq!(gets(ID), usize::from(id == 7), "{why}");
    assert_eq!(gets("/schemas/ids/9"), usize::from(id == 9), "{why}");
    assert_eq!(gets(PRICE), 2, "{why}");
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

/// A lookup for a receipt cannot establish a version for the wrong ID, but
/// a valid numbered row is evidence for its own ID and slot, not the receipt.
#[tokio::test]
async fn recovery_reconciles_the_returned_id_without_replacing_the_receipt() {
    const ID_9: &str = "/schemas/ids/9";
    const ID_11: &str = "/schemas/ids/11";
    const MALFORMED: &str = "not-a-uuid";
    for (subject, version, guid, slot_id, disputed, slot_disputed) in [
        ("orders", 1, A, 9, false, false), // Both observations agree.
        ("orders", 1, A, 11, false, true), // Only the numbered slot conflicts.
        ("orders", 1, B, 11, true, true),
        ("other", 1, B, 11, false, false),
        ("orders", 0, B, 11, false, false),
        ("orders", 1, MALFORMED, 11, false, false),
    ] {
        let why =
            format!("returned {subject}@{version}, guid={guid}, orders@1 initially ID {slot_id}");
        let numeric_9 = json!({"schema":r#""int""#, "guid":A});
        let numeric_11 = json!({"schema":r#""string""#});
        let mut numbered = if slot_id == 9 {
            numeric_9.clone()
        } else {
            numeric_11.clone()
        };
        numbered["subject"] = json!("orders");
        numbered["version"] = json!(1);
        numbered["id"] = json!(slot_id);
        let global = format!("/schemas/guids/{A}");
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", ID) => ok(json!({"schema":r#""long""#})),
            ("GET", p) if p == ID_9 || p == global => ok(numeric_9.clone()),
            ("GET", ID_11) => ok(numeric_11.clone()),
            ("GET", FIRST) => ok(numbered.clone()),
            ("POST", ORDERS_NEW | FRESH) => ok(json!({"id":7})),
            ("POST", ORDERS) => ok(json!({
                "subject":subject, "version":version, "id":9, "schema":r#""int""#, "guid":guid
            })),
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let read = async |id| {
            enc.resolve("orders", &SchemaSelector::Id(id), false, None)
                .await
                .unwrap()
        };
        let old = read(7).await;
        let returned = read(9).await;
        let row = json!(5);
        enc.encode(&old, &row).unwrap();
        enc.encode(&returned, &row).unwrap();
        let independent = read(11).await;
        let prior_row = json!("prior writer");
        enc.encode(&independent, &prior_row).unwrap();
        let slot_value = if slot_id == 9 { &row } else { &prior_row };
        let selector = SchemaSelector::parse("orders@1", None).unwrap();
        let read_slot = || enc.resolve("orders", &selector, false, None);
        let held_slot = read_slot().await.unwrap();
        assert_eq!(held_slot.info.id, Some(slot_id), "{why}");
        enc.encode(&held_slot, slot_value).unwrap();
        let orders = Subject::new("orders");
        let file = NewSchema::new(SchemaType::Avro, r#""long""#);
        let registered = reg.register(&orders, &file, false).await.unwrap();
        assert_eq!((registered.id, registered.version), (7, None), "{why}");
        held_slot.validate_writer().unwrap();
        let result = reg
            .writer_checks()
            .registration_version(&orders, &file, false, &registered)
            .await;
        assert!(result.is_err(), "{why}: {result:?}");
        let attempts = if guid == MALFORMED {
            assert!(
                matches!(&result, Err(RegistryError::InvalidResponse { message, .. })
                if message.contains("different schema ID")),
                "{why}: {result:?}"
            );
            // An invalid GUID on another ID cannot turn an unavailable
            // optional version into a failure of the original registration.
            assert_eq!(
                reg.registration_version(&orders, &file, false, &registered)
                    .await
                    .unwrap(),
                None,
                "{why}"
            );
            2
        } else {
            1
        };
        assert_eq!(server.recorded.count("POST", ORDERS), attempts, "{why}");
        enc.encode(&old, &row).unwrap();
        enc.encode(&independent, &prior_row).unwrap();
        assert_eq!(
            enc.encode(&held_slot, slot_value).is_err(),
            slot_disputed,
            "{why}"
        );
        assert_eq!(enc.encode(&returned, &row).is_err(), disputed, "{why}");
        assert_eq!(
            reg.register(&Subject::new("fresh"), &file, false)
                .await
                .unwrap()
                .id,
            7,
            "{why}"
        );
        enc.encode(&read(7).await, &row).unwrap();
        assert_eq!(server.recorded.count("GET", ID), 1, "{why}");
        assert_eq!(server.recorded.count("GET", ID_9), 1, "{why}");
        enc.encode(&read(9).await, &row).unwrap();
        assert_eq!(
            server.recorded.count("GET", ID_9),
            1 + usize::from(disputed),
            "{why}"
        );
        assert_eq!(returned.validate_writer().is_err(), disputed, "{why}");
        let fresh_slot = read_slot().await.unwrap();
        assert_eq!(fresh_slot.info.id, Some(slot_id), "{why}");
        enc.encode(&fresh_slot, slot_value).unwrap();
        assert_eq!(held_slot.validate_writer().is_err(), slot_disputed, "{why}");
        assert_eq!(server.recorded.count("GET", FIRST), 1, "{why}");
        assert_eq!(server.recorded.count("GET", ID_11), 1, "{why}");
    }
}

/// The unnumbered registration itself is the only evidence for GUID A:
/// the file encoder can certify it even when the numeric read is denied.
#[tokio::test]
async fn lookup_disputes_a_verified_guid_even_without_a_cached_id_document() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for guid in [A, B] {
        let readable = Arc::new(AtomicBool::new(false));
        let permit_get = readable.clone();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", ID) if permit_get.load(Ordering::Acquire) => {
                ok(json!({"schema":r#""int""#, "guid":A}))
            }
            ("POST", ORDERS_NEW) => ok(json!({"id":7, "guid":A})),
            ("POST", FRESH) => ok(json!({"id":7})),
            ("POST", "/subjects/other") => ok(json!({
                "subject":"other", "version":1, "id":7, "schema":r#""int""#, "guid":guid
            })),
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let file = NewSchema::new(SchemaType::Avro, r#""int""#);
        let held = enc
            .from_file(
                "orders",
                &file,
                Some(Subject::new("orders")),
                true,
                false,
                None,
            )
            .await
            .unwrap();
        assert_eq!(held.info.guid.as_deref(), Some(A));
        assert_eq!(held.info.version, None);
        enc.encode(&held, &json!(5)).unwrap();
        let reads = || server.recorded.count("GET", ID);
        assert_eq!(reads(), 1);
        let lookup = reg.lookup(&Subject::new("other"), &file, false).await;
        let fresh = Subject::new("fresh");
        let probe = reg.register(&fresh, &file, false).await;
        if guid == A {
            assert_eq!(lookup.unwrap().id, 7);
            assert_eq!(probe.unwrap().id, 7);
            held.validate_writer().unwrap();
        } else {
            assert!(
                lookup.as_ref().is_err_and(RegistryError::is_writer_error),
                "{lookup:?}"
            );
            held.validate_writer().unwrap_err();
            assert!(
                matches!(&probe, Err(RegistryError::WriterReference(source))
                if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == "schema ID 7")),
                "{probe:?}"
            );
        }
        assert_eq!(reads(), 1, "guid={guid}");
        readable.store(true, Ordering::Release);
        assert_eq!(
            reg.schema_by_id(".", 7).await.unwrap().guid.as_deref(),
            Some(A)
        );
        assert_eq!(reg.register(&fresh, &file, false).await.unwrap().id, 7);
        assert_eq!(reads(), 2, "guid={guid}");
    }
}

/// The returned ID has its own revision and, if its spelling needs imports,
/// cannot defer that comparison on the original receipt.
#[tokio::test]
async fn recovery_fences_a_different_id_independently() {
    const ID_9: &str = "/schemas/ids/9";
    for (cold, changed) in [(false, true), (false, false), (true, true), (true, false)] {
        let file = if cold {
            submission("long")
        } else {
            NewSchema::new(SchemaType::Avro, r#""long""#)
        };
        let other = if cold {
            submission("int")
        } else {
            NewSchema::new(SchemaType::Avro, r#""int""#)
        };
        let numeric =
            |file: &NewSchema| json!({"schema":file.schema, "references":file.references});
        let id_7 = numeric(&file);
        let id_9 = numeric(&other);
        let mut wrong = id_9.clone();
        wrong["subject"] = json!("orders");
        wrong["version"] = json!(1);
        wrong["id"] = json!(9);
        if changed && cold {
            wrong["schema"] = json!(cached_order());
        } else if changed {
            wrong["schemaType"] = json!("JSON");
            wrong["schema"] = json!("{}");
        }
        let mut correct = id_7.clone();
        correct["subject"] = json!("orders");
        correct["version"] = json!(1);
        correct["id"] = json!(7);
        let mut lookup = route("POST", ORDERS, 200, &wrong.to_string());
        lookup.responses.push_back(ok(correct));
        let witness = if cold {
            r#"{"id":9}"#
        } else {
            r#"{"id":9,"schemaType":"JSON","schema":"{}"}"#
        };
        let server = serve(vec![
            route("GET", ID, 200, &id_7.to_string()),
            route("GET", ID_9, 200, &id_9.to_string()),
            route("GET", PRICE, 200, &price_doc().to_string()),
            route("POST", ORDERS_NEW, 200, r#"{"id":7}"#),
            route("POST", OTHER, 200, witness),
            lookup,
        ])
        .await;
        let reg = client(&server.url);
        let why = format!("cold={cold}, changed={changed}");
        let before_7 = reg.schema_by_id(".", 7).await.unwrap();
        let original_9 = reg.schema_by_id(".", 9).await.unwrap();
        let witness = reg.register(&Subject::new("other"), &other, false).await;
        if cold {
            // Give ID 9 a numeric lease too, without fetching either import.
            assert_eq!(witness.unwrap().id, 9);
        } else {
            // Only ID 9 advances its revision, not the receipt's ID 7.
            assert!(witness.unwrap_err().is_writer_error());
        }
        let before_9 = reg.schema_by_id(".", 9).await.unwrap();
        assert_eq!(Arc::ptr_eq(&original_9, &before_9), cold, "{why}");

        let orders = Subject::new("orders");
        let receipt = reg.register(&orders, &file, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (7, None), "{why}");
        let err = reg
            .writer_checks()
            .registration_version(&orders, &file, false, &receipt)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("different schema ID") || (!cold && err.is_writer_error()),
            "{why}: {err}"
        );
        assert_eq!(server.recorded.count("GET", PRICE), 0, "{why}");
        assert_eq!(server.recorded.count("POST", ORDERS), 1, "{why}");
        let after_9 = reg.schema_by_id(".", 9).await.unwrap();
        assert_eq!(Arc::ptr_eq(&before_9, &after_9), !changed, "{why}");
        assert_eq!(
            server.recorded.count("GET", ID_9),
            1 + usize::from(!cold) + usize::from(changed),
            "{why}"
        );
        if cold {
            let version = reg
                .writer_checks()
                .registration_version(&orders, &file, false, &receipt)
                .await
                .expect(&why);
            assert_eq!(version, 1, "{why}");
            assert_eq!(server.recorded.count("POST", ORDERS), 2, "{why}");
        }
        assert!(
            Arc::ptr_eq(&before_7, &reg.schema_by_id(".", 7).await.unwrap()),
            "{why}"
        );
        assert_eq!(server.recorded.count("GET", ID), 1, "{why}");
    }
}
