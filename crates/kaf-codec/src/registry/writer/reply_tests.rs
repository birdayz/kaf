//! Force the head change *after* the first reply check, not just during HTTP.
use super::*;
use kaf_testkit::registry::{response_gate, serve_with};
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_replies_recheck_the_owner_after_guid_alias_normalization() {
    use Version::{Latest, Number};
    const GUID: &str = "01010101-0101-0101-0101-010101010101";
    const ALIAS: &str = r#"{"type":"record","name":"shop.Price","fields":[]}"#;
    const LEAF: &str = r#"{"type":"record","namespace":"shop","name":"Price","fields":[]}"#;
    let mut schema = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"shop.Price"}]}"#,
    );
    schema.references.push(Reference {
        name: "shop.Price".into(),
        subject: "price".into(),
        version: 1,
    });
    let owner = Subject::new("orders");
    let dep = Subject::new("price");
    for (requested, miss) in [
        (Some(Latest), None),
        (Some(Latest), Some(40401)),
        (Some(Number(1)), None),
        (Some(Number(1)), Some(40401)),
        (None, Some(40401)),
        (None, Some(40403)),
    ] {
        for changed in [true, false] {
            let target = requested.map_or_else(
                || "/subjects/orders".to_owned(),
                |v| format!("/compatibility/subjects/orders/versions/{v}?verbose=true"),
            );
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                let value = match (method, path) {
                    ("POST", "/subjects/:.src:alias") => json!({"subject":":.src:alias","version":1,"id":7,"guid":GUID,"schema":ALIAS}),
                    ("GET", "/subjects/orders/versions") => json!([1]),
                    ("GET", "/subjects/price/versions/1") => json!({"subject":"price","version":1,"id":8,"schema":LEAF}),
                    ("GET", "/subjects/price/versions/latest") => json!({"subject":"price","version":1,"id":8,"schema":LEAF,"guid":GUID}),
                    ("POST", p) if p == target => {
                        hold();
                        if let Some(code) = miss {
                            return (404, json!({"error_code":code,"message":"Not found"}).to_string(), vec![]);
                        }
                        json!({"is_compatible":true})
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, value.to_string(), vec![])
            }).await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let mut plan = reg.writer_checks();
            plan.lookup(
                &Subject::in_context("alias", "src"),
                &NewSchema::new(SchemaType::Avro, ALIAS),
                false,
            )
            .await
            .unwrap();
            reg.version(&dep, Number(1), false).await.unwrap();
            reg.versions(&owner, false).await.unwrap();
            if changed {
                plan.after_enrichment = Some(|binding| {
                    // Equivalent to a peer learning the new active head while
                    // this response reconciles the two differently spelled writers.
                    let mut versions = lock(&binding.request.versions);
                    assert!(matches!(versions.head, ActiveHead::Exact(1)));
                    versions.observe_latest(Some(2));
                });
            }
            let (result, ()) = tokio::join!(
                async {
                    match requested {
                        Some(v) => plan
                            .check_compatibility(&owner, v, &schema, false)
                            .await
                            .map(|c| c.is_compatible),
                        None => plan.lookup(&owner, &schema, false).await.map(|_| true),
                    }
                },
                async {
                    gate.started().await;
                    reg.version(&dep, Latest, false).await.unwrap();
                    gate.release();
                }
            );
            assert_eq!(
                plan.pins[&(dep.clone(), 1)].normalized.as_deref(),
                Some(ALIAS)
            );
            let case = format!("{requested:?}, {miss:?}, changed={changed}");
            // A new head alone doesn't contradict an explicit version's
            // success, but does contradict a missing subject on any endpoint.
            if changed && (requested != Some(Number(1)) || miss.is_some()) {
                assert!(
                    matches!(result, Err(RegistryError::WriterConflict(_))),
                    "{case}: {result:?}"
                );
            } else if let Some(code) = miss {
                assert_eq!(result.unwrap_err().error_code(), Some(code), "{case}");
            } else {
                assert!(result.unwrap(), "{case}");
            }
            let binding = reg.version_binding(&owner).unwrap();
            let expected = match (changed, miss) {
                (true, _) => ActiveHead::Exact(2),
                (false, Some(40401)) => ActiveHead::Empty,
                _ => ActiveHead::Exact(1),
            };
            assert!(lock(&binding.request.versions).head == expected, "{case}");
            let requests = server.recorded.requests.lock().unwrap();
            assert_eq!(requests.len(), 5);
            let (_, body) = requests[3].split_once("\r\n\r\n").unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(body).unwrap(),
                json!({
                    "schema": schema.schema,
                    "references": [{"name":"shop.Price", "subject":"price", "version":1}]
                })
            );
        }
    }
}

const SHORT: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"price","type":"Price"}]}"#;
const LONG: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"price","type":"shop.Price"}]}"#;

fn handoff_schema() -> NewSchema {
    let mut schema = NewSchema::new(SchemaType::Avro, LONG);
    schema.references.push(Reference {
        name: "shop.Price".into(),
        subject: "price".into(),
        version: 1,
    });
    schema
}

/// The HTTP observer judged the reply against one generation of ID 7. If
/// another registration disputes it and a read refills it before the live
/// verification starts, that stale comparison fails without evicting the refill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refill_between_the_observer_and_verification_is_not_evicted() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let refs = handoff_schema().references;
    for (initial, refill) in [
        (Some(SHORT), false),
        (Some(SHORT), true),
        (Some(LONG), false),
        (Some(LONG), true),
        (None, false),
        (None, true),
    ] {
        let ids = AtomicUsize::new(0);
        let refs = refs.clone();
        let server = serve_with(move |method, path, _, _| {
            let value = match (method, path) {
                ("GET", "/schemas/ids/7")
                    if ids.fetch_add(1, Ordering::SeqCst) == 0 && initial.is_some() =>
                {
                    json!({"schema":initial,"references":refs})
                }
                ("GET", "/schemas/ids/7") => json!({"schema":r#""boolean""#}),
                ("GET", "/subjects/price/versions/1") => json!({"subject":"price","version":1,"id":8,
                    "schema":r#"{"type":"record","name":"shop.Price","fields":[{"name":"c","type":"string"}]}"#}),
                ("POST", "/subjects/fresh/versions") => {
                    json!({"subject":"fresh","version":1,"id":7,"schema":LONG,"references":refs})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, value.to_string(), vec![])
        })
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        if let Some(initial) = initial {
            assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, initial);
        }
        let mut plan = reg.writer_checks();
        if refill {
            plan.after_register = Some(|reg| {
                Box::pin(async move {
                    lock(&reg.protected_inputs).invalidate_numeric(&(".".into(), 7));
                    assert_eq!(
                        reg.schema_by_id(".", 7).await.unwrap().schema,
                        r#""boolean""#
                    );
                })
            });
        }
        let schema = handoff_schema();
        let result = plan.register(&Subject::new("fresh"), &schema, false).await;
        if refill {
            assert!(
                matches!(result, Err(RegistryError::WriterConflict(_))),
                "{result:?}"
            );
            // Served from memory: the refill was not evicted.
            assert_eq!(
                reg.schema_by_id(".", 7).await.unwrap().schema,
                r#""boolean""#
            );
            assert_eq!(
                server.recorded.count("GET", "/schemas/ids/7"),
                1 + usize::from(initial.is_some())
            );
        } else {
            assert_eq!(result.unwrap().id, 7);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_registration_checks_the_numbered_claim_separately_from_the_id() {
    use crate::{Encoder, EncoderOptions, SchemaSelector};
    use std::sync::atomic::AtomicBool;

    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    const C: &str = "03030303-0303-0303-0303-030303030303";
    const NUMBERED: &str = "/subjects/fresh/versions/1";
    const ID: &str = "/schemas/ids/7";
    // Cancel with an agreeing ID at handoff, or with a renewed claim
    // on either side of the observer-to-verifier handoff.
    for (renew, handoff) in [(false, true), (true, true), (true, false)] {
        let open_id = Arc::new(AtomicBool::new(!renew));
        let visible = open_id.clone();
        let (gate, hold) = response_gate();
        let refs = handoff_schema().references;
        let server = serve_with(move |method, path, _, _| {
            let value = match (method, path) {
                ("GET", ID) if visible.load(Ordering::Acquire) => {
                    let mut doc = json!({"schema":LONG, "references":refs});
                    if renew {
                        doc["guid"] = json!(C);
                    }
                    doc
                }
                ("GET", NUMBERED) => json!({
                    "subject":"fresh", "version":1, "id":7, "schema":SHORT, "references":refs, "guid":A,
                }),
                ("GET", "/subjects/fresh/versions/latest") => json!({
                    "subject":"fresh", "version":1, "id":7, "schema":SHORT, "references":refs, "guid":B,
                }),
                ("POST", "/subjects/fresh/versions") => json!({
                    "id":7, "version":1, "schema":LONG, "references":refs,
                }),
                ("GET", "/pause") => {
                    hold();
                    json!({})
                }
                ("GET", "/subjects/price/versions/1") => {
                    if !handoff {
                        hold();
                    }
                    json!({"subject":"price", "version":1, "id":8,
                        "schema":r#"{"type":"record","name":"shop.Price","fields":[]}"#})
                }
                ("GET", "/schemas/guids/01010101-0101-0101-0101-010101010101") => {
                    json!({"schema":r#""string""#, "guid":A})
                }
                _ => return (403, "{}".into(), vec![]),
            };
            (200, value.to_string(), vec![])
        })
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
        let subject = Subject::new("fresh");
        let original = reg
            .version(&subject, Version::Number(1), false)
            .await
            .unwrap();
        let numeric = if renew {
            None
        } else {
            Some(reg.schema_by_id(".", 7).await.unwrap())
        };
        let mut plan = reg.writer_checks();
        if handoff {
            plan.after_register = Some(|reg| {
                Box::pin(async move {
                    let _: Value = reg.get(&["pause"], &[]).await.unwrap();
                })
            });
        }
        let schema = handoff_schema();
        let mut run = Box::pin(plan.register(&subject, &schema, false));
        tokio::select! {
            result = &mut run => panic!("expected a held registration: {result:?}"),
            () = gate.started() => (),
        }
        if renew {
            let binding = reg.version_binding(&subject).unwrap();
            let (slot, claim) = lock(&binding.request.versions).entries[&1].tokens(false);
            let revision = reg.numeric_read(".", 7).unwrap().revision;
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let err = enc
                .resolve(
                    "t",
                    &SchemaSelector::parse("fresh@1", None).unwrap(),
                    false,
                    None,
                )
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains("conflicting writer schemas"),
                "{err}"
            );
            let latest = reg.version(&subject, Version::Latest, false).await.unwrap();
            assert_eq!(latest.guid.as_deref(), Some(B));
            let (current_slot, current_claim) =
                lock(&binding.request.versions).entries[&1].tokens(false);
            assert!(slot.ptr_eq(&current_slot));
            assert!(!claim.ptr_eq(&current_claim));
            assert_eq!(reg.numeric_read(".", 7).unwrap().revision, revision);
        }
        drop(run);
        gate.release();

        let after = reg
            .version(&subject, Version::Number(1), false)
            .await
            .unwrap();
        if let Some(numeric) = numeric {
            // Only the unresolved slot expires, not the already agreeing ID.
            assert!(!Arc::ptr_eq(&original, &after));
            assert!(Arc::ptr_eq(
                &numeric,
                &reg.schema_by_id(".", 7).await.unwrap()
            ));
            assert_eq!(server.recorded.count("GET", ID), 1);
        } else {
            assert_eq!(after.guid, None);
            assert_eq!(server.recorded.count("GET", NUMBERED), 1);
            open_id.store(true, Ordering::Release);
            let result = reg.schema_by_id(".", 7).await;
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(name)) if name == "schema GUID"),
                "{handoff}: {result:?}"
            );
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WinnerCheck {
    Slot,
    Numeric,
}

type WinnerHook = Box<dyn FnOnce(WinnerCheck)>;
thread_local! {
    static AFTER_WINNER_CHECK: std::cell::Cell<Option<WinnerHook>> = const { std::cell::Cell::new(None) };
}

pub(super) fn after_winner_check(check: WinnerCheck) {
    if let Some(after) = AFTER_WINNER_CHECK.take() {
        after(check);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DuringComparison {
    Refresh,
    DeleteDependency,
    DisputeDependencyId,
    DiscloseDependencyId { agrees: bool },
    DiscloseDependencyGuid,
    EnrichDependencyGuid,
    DiscloseVersionGuid,
    RetryVersion { agrees: bool },
    DiscloseGlobal { agrees: bool, certify: bool },
    DisputeTargetGuid,
    ReplaceTarget,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_preserves_a_compatible_refresh_during_winner_check() {
    winner_check_race(WinnerCheck::Slot, DuringComparison::Refresh).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_rechecks_the_winning_slot_lease_after_comparison() {
    winner_check_race(WinnerCheck::Slot, DuringComparison::DeleteDependency).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_rechecks_the_winning_numeric_lease_after_comparison() {
    winner_check_race(WinnerCheck::Numeric, DuringComparison::DeleteDependency).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_first_dependency_guid_at_slot_relock() {
    dependency_guid_races(WinnerCheck::Slot).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_first_dependency_guid_at_id_relock() {
    dependency_guid_races(WinnerCheck::Numeric).await;
}

async fn dependency_guid_races(checkpoint: WinnerCheck) {
    for during in [
        DuringComparison::DiscloseDependencyGuid,
        DuringComparison::EnrichDependencyGuid,
        DuringComparison::DiscloseVersionGuid,
    ] {
        winner_check_race(checkpoint, during).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_first_dependency_document_at_slot_relock() {
    dependency_document_races(WinnerCheck::Slot).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_first_dependency_document_at_id_relock() {
    dependency_document_races(WinnerCheck::Numeric).await;
}

async fn dependency_document_races(checkpoint: WinnerCheck) {
    for agrees in [false, true] {
        winner_check_race(
            checkpoint,
            DuringComparison::DiscloseDependencyId { agrees },
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_dependency_id_only_retirement_at_relock() {
    for checkpoint in [WinnerCheck::Slot, WinnerCheck::Numeric] {
        winner_check_race(checkpoint, DuringComparison::DisputeDependencyId).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_keeps_replacements_of_the_compared_target() {
    for checkpoint in [WinnerCheck::Slot, WinnerCheck::Numeric] {
        winner_check_race(checkpoint, DuringComparison::ReplaceTarget).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_the_first_global_reply_for_a_known_dependency_guid() {
    global_disclosure_races(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_independent_global_certification() {
    global_disclosure_races(true).await;
}

async fn global_disclosure_races(certify: bool) {
    for checkpoint in [WinnerCheck::Slot, WinnerCheck::Numeric] {
        for agrees in [false, true] {
            winner_check_race(
                checkpoint,
                DuringComparison::DiscloseGlobal { agrees, certify },
            )
            .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_checks_evidence_after_a_successful_retry() {
    for checkpoint in [WinnerCheck::Slot, WinnerCheck::Numeric] {
        for agrees in [false, true] {
            winner_check_race(checkpoint, DuringComparison::RetryVersion { agrees }).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_lookup_disputes_a_late_conflicting_target_guid() {
    winner_check_race(WinnerCheck::Numeric, DuringComparison::DisputeTargetGuid).await;
}

async fn winner_check_race(checkpoint: WinnerCheck, during: DuringComparison) {
    use crate::{Encoder, EncoderOptions, SchemaSelector};
    use DuringComparison::*;
    use std::sync::atomic::AtomicBool;

    const NUMBERED: &str = "/subjects/orders/versions/3";
    const PRICE: &str = "/subjects/price/versions/1";
    const PRICE_LATEST: &str = "/subjects/price/versions/latest";
    const ID: &str = "/schemas/ids/7";
    const PRICE_ID: &str = "/schemas/ids/8";
    const CERTIFIER: &str = "/schemas/ids/9";
    const PRICE_WRITER: &str =
        r#"{"type":"record","name":"shop.Price","fields":[{"name":"c","type":"string"}]}"#;
    const CHANGED_PRICE: &str =
        r#"{"type":"record","name":"shop.Price","fields":[{"name":"c","type":"long"}]}"#;
    const A: &str = "01010101-0101-0101-0101-010101010101";
    const B: &str = "02020202-0202-0202-0202-020202020202";
    // At most one comparison needs proof: keep the other identity exact
    // (slot case), or target an unpublished version (numeric case).
    let (version, numeric_text) = match checkpoint {
        WinnerCheck::Slot => (3, LONG),
        WinnerCheck::Numeric => (4, SHORT),
    };
    let replaces_slot = during == ReplaceTarget && checkpoint == WinnerCheck::Slot;
    let replaces_id = during == ReplaceTarget && checkpoint == WinnerCheck::Numeric;
    let old_guid = replaces_slot.then_some(A);
    let retries = matches!(during, RetryVersion { .. });
    let version_guid =
        matches!(during, DiscloseVersionGuid | RetryVersion { agrees: false }).then_some(B);
    let certifies_global = matches!(during, DiscloseGlobal { certify: true, .. });
    let global_text = if matches!(during, DiscloseGlobal { agrees: true, .. }) {
        PRICE_WRITER
    } else {
        CHANGED_PRICE
    };
    let schema = handoff_schema();
    let references = schema.references.clone();
    let first_id = AtomicBool::new(true);
    let (guid_gate, hold_guid) = response_gate();
    let server = serve_with(move |method, path, _, _| {
        let value = match (method, path) {
            ("POST", "/subjects/orders/versions" | "/subjects/other/versions") => json!({"id":7}),
            ("POST", "/subjects/orders") => json!({"subject":"orders", "version":3, "id":7,
                "schema":SHORT, "references":references, "guid":old_guid}),
            ("GET", NUMBERED) => json!({"subject":"orders", "version":3, "id":7,
                "schema":format!("{SHORT}\n"), "references":references, "guid":old_guid}),
            ("GET", "/subjects/orders/versions/latest") if replaces_slot => json!({
                "subject":"orders", "version":3, "id":7, "schema":SHORT,
                "references":references, "guid":B}),
            ("GET", ID) if replaces_id && !first_id.swap(false, Ordering::Relaxed) => {
                json!({"schema":r#""boolean""#})
            }
            ("GET", ID) => json!({"schema":numeric_text, "references":references,
                "guid":(during == DisputeTargetGuid && hold_guid()).then_some(B)}),
            ("GET", PRICE | PRICE_LATEST) => json!({
                "subject":"price", "version":1, "id":8, "schema":PRICE_WRITER,
                "guid":if path == PRICE_LATEST { version_guid }
                    else { matches!(during, DiscloseGlobal { .. }).then_some(B) }}),
            ("GET", CERTIFIER) if certifies_global => json!({"schema":global_text, "guid":B}),
            ("GET", path) if path == format!("/schemas/guids/{B}") => {
                if certifies_global {
                    return (
                        403,
                        r#"{"error_code":40301,"message":"denied"}"#.into(),
                        vec![],
                    );
                }
                json!({"schema":global_text, "guid":B})
            }
            ("GET", PRICE_ID) => {
                let guid = (during == DiscloseDependencyGuid
                    || (during == EnrichDependencyGuid && hold_guid()))
                .then_some(B);
                let text = if during == (DiscloseDependencyId { agrees: false }) {
                    CHANGED_PRICE
                } else {
                    PRICE_WRITER
                };
                json!({"schema":text, "guid":guid})
            }
            ("DELETE", PRICE) => json!(1),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, value.to_string(), vec![])
    })
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let orders = Subject::new("orders");
    let receipt = reg.register(&orders, &schema, false).await.unwrap();
    assert_eq!(receipt.version, None);
    // Start the GUID-bearing read with a cold cache, but let a second,
    // GUID-less read publish first. Only the GUID may change at relock.
    let delayed = match during {
        EnrichDependencyGuid => Some(8),
        DisputeTargetGuid => Some(7),
        _ => None,
    };
    let delayed = if let Some(id) = delayed {
        let reg = reg.clone();
        let pending = tokio::spawn(async move { reg.schema_by_id(DEFAULT_CONTEXT, id).await });
        guid_gate.started().await;
        Some(pending)
    } else {
        None
    };
    let numeric = reg.schema_by_id(DEFAULT_CONTEXT, 7).await.unwrap();
    let warmed_price = if matches!(
        during,
        DisputeDependencyId | EnrichDependencyGuid | DiscloseVersionGuid
    ) {
        let price = reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap();
        assert_eq!(price.schema, PRICE_WRITER);
        assert_eq!(price.guid, None);
        Some(price)
    } else {
        None
    };
    let (binding, proof) = reg.registration_pins(&orders, &receipt).unwrap();
    let progress = proof.progress.get_or_init(Default::default);
    let mut slow = reg.writer_checks();
    slow.recovery = Some(progress.clone());
    // Arm the guard for the slow lookup before its peer publishes. Dropping
    // it runs the same cleanup as cancelling during verification.
    let id_read = reg.numeric_read(DEFAULT_CONTEXT, 7).unwrap();
    let mut pin = Pin::new(7, SchemaType::Avro, LONG, &schema.references);
    let lookup_guid = if during == DisputeTargetGuid {
        Some(A)
    } else {
        old_guid
    };
    pin.guid(lookup_guid, "orders").unwrap();
    let pending = LiveComparison::arm(
        &slow,
        &binding,
        Some(version),
        &pin,
        WriterEvidence {
            kind: Some(SchemaType::Avro),
            text: Some(LONG),
            references: Some(&schema.references),
        },
        ReplyFence::Lookup(Some(id_read.revision)),
        "orders",
    )
    .unwrap();
    assert!(pending.observed.is_none());
    let recover = || reg.registration_version(&orders, &schema, false, &receipt);
    assert_eq!(recover().await.unwrap(), Some(3));
    let cached = if during == Refresh {
        None
    } else {
        Some(
            reg.version(&orders, Version::Number(3), false)
                .await
                .unwrap(),
        )
    };
    let tokens = lock(&binding.request.versions).entries[&3].tokens(false);
    let winner = lock(progress).winner.clone().unwrap();
    let (gate, hold) = response_gate();
    let (retry_gate, hold_retry) = response_gate();
    let peer = {
        let reg = reg.clone();
        let orders = orders.clone();
        tokio::spawn(async move {
            gate.started().await;
            let (gate, warmed_price) = if retries {
                let price = reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap();
                assert_eq!(price.schema, PRICE_WRITER);
                assert_eq!(price.guid, None);
                winner.check(&reg).unwrap();
                gate.release();
                retry_gate.started().await;
                (retry_gate, Some(price))
            } else {
                (gate, warmed_price)
            };
            let binding = reg.version_binding(&orders).unwrap();
            let mut slot = None;
            let mut id = None;
            match during {
                Refresh => {
                    let doc = reg
                        .version(&orders, Version::Number(3), false)
                        .await
                        .unwrap();
                    assert_eq!(doc.schema, format!("{SHORT}\n"));
                    slot = Some(doc);
                }
                DeleteDependency => {
                    let price = Subject::new("price");
                    let version = Version::Number(1);
                    reg.delete_version(&price, version, false).await.unwrap();
                    assert_eq!(reg.version(&price, version, false).await.unwrap().id, 8);
                }
                DisputeDependencyId => {
                    let read = reg.numeric_read(DEFAULT_CONTEXT, 8).unwrap();
                    reg.reject_writer(&read, true, None);
                    assert_eq!(
                        reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap().schema,
                        PRICE_WRITER
                    );
                    assert!(
                        winner
                            .pins
                            .root
                            .iter()
                            .chain(&winner.pins.dependencies)
                            .all(|p| p.check().is_ok())
                    );
                    assert!(
                        winner
                            .pins
                            .numeric
                            .iter()
                            .any(|p| p.id == 8 && p.lease.strong_count() == 0)
                    );
                }
                DiscloseDependencyId { agrees } => {
                    let doc = reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap();
                    assert_eq!(
                        doc.schema,
                        if agrees { PRICE_WRITER } else { CHANGED_PRICE }
                    );
                    assert_eq!(doc.guid, None);
                    winner.pins.check().unwrap();
                    let result = winner.check(&reg);
                    if agrees {
                        result.unwrap();
                    } else {
                        assert!(
                            matches!(&result, Err(RegistryError::WriterReference(source))
                            if matches!(&**source, RegistryError::WriterConflict(name)
                                if name == "schema ID 8")),
                            "{result:?}"
                        );
                    }
                }
                DiscloseDependencyGuid
                | EnrichDependencyGuid
                | DiscloseVersionGuid
                | RetryVersion { .. } => {
                    let price = Subject::new("price");
                    if matches!(during, DiscloseVersionGuid | RetryVersion { .. }) {
                        let doc = reg.version(&price, Version::Latest, false).await.unwrap();
                        assert_eq!(doc.guid.as_deref(), version_guid);
                        let numeric = reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap();
                        assert!(Arc::ptr_eq(warmed_price.as_ref().unwrap(), &numeric));
                    } else {
                        let numeric = if let Some(delayed) = delayed {
                            guid_gate.release();
                            delayed.await.unwrap().unwrap()
                        } else {
                            reg.schema_by_id(DEFAULT_CONTEXT, 8).await.unwrap()
                        };
                        assert_eq!(numeric.guid.as_deref(), Some(B));
                        assert_eq!(numeric.schema, PRICE_WRITER);
                        assert_eq!(
                            reg.version(&price, Version::Number(1), false)
                                .await
                                .unwrap()
                                .guid,
                            None
                        );
                    }
                    winner.pins.check().unwrap();
                    let checked = winner.check(&reg);
                    if during == (RetryVersion { agrees: true }) {
                        checked.unwrap();
                    } else {
                        let err = checked.unwrap_err();
                        assert!(
                            matches!(&err, RegistryError::WriterReference(source)
                            if matches!(&**source, RegistryError::InvalidResponse { url, message }
                                if url.ends_with(PRICE) && message == VERSION_CONFLICT)),
                            "{err:?}"
                        );
                    }
                }
                DiscloseGlobal { agrees, certify } => {
                    // The numbered writer already named B. No ID or version
                    // request enriches the dependency during this comparison.
                    winner.check(&reg).unwrap();
                    let guid = Uuid::parse_str(B).unwrap();
                    if certify {
                        let authority = lock(&reg.protected_inputs).watch_global(guid);
                        assert!(authority.response.get().is_none());
                        assert!(reg.verified_guid_owner(guid).is_none());
                        let encoder = Encoder::new(reg.clone(), EncoderOptions::default());
                        let bound = encoder
                            .resolve("t", &SchemaSelector::Id(9), false, None)
                            .await
                            .unwrap();
                        assert_eq!(bound.info.id, Some(9));
                        assert_eq!(bound.info.guid.as_deref(), Some(B));
                        assert!(authority.response.get().is_none());
                        assert_eq!(
                            reg.verified_guid_owner(guid).as_deref(),
                            Some(DEFAULT_CONTEXT)
                        );
                    } else {
                        assert_eq!(reg.schema_by_guid(guid).await.unwrap().schema, global_text);
                    }
                    winner.pins.check().unwrap();
                    let result = winner.check(&reg);
                    if agrees {
                        result.unwrap();
                    } else {
                        assert!(
                            matches!(&result, Err(RegistryError::WriterReference(source))
                            if matches!(&**source, RegistryError::WriterConflict(name)
                                if name == "schema GUID")),
                            "{result:?}"
                        );
                    }
                }
                DisputeTargetGuid => {
                    guid_gate.release();
                    let enriched = delayed.unwrap().await.unwrap().unwrap();
                    assert_eq!(enriched.guid.as_deref(), Some(B));
                    assert_eq!(enriched.schema, numeric_text);
                    winner.pins.check().unwrap();
                }
                ReplaceTarget if replaces_slot => {
                    let old = VersionProof {
                        root: Some(binding.numbered_pin(3, tokens.clone())),
                        ..Default::default()
                    };
                    reg.reject_writer(&id_read, false, Some(&old));
                    let renewed = reg.version(&orders, Version::Latest, false).await.unwrap();
                    assert_eq!(renewed.guid.as_deref(), Some(B));
                    slot = Some(
                        reg.version(&orders, Version::Number(3), false)
                            .await
                            .unwrap(),
                    );
                    winner.pins.check().unwrap();
                }
                ReplaceTarget => {
                    reg.reject_writer(&id_read, true, None);
                    let refill = reg.schema_by_id(DEFAULT_CONTEXT, 7).await.unwrap();
                    assert_eq!(refill.schema, r#""boolean""#);
                    id = Some(refill);
                }
            }
            let (current_slot, current_claim) =
                lock(&binding.request.versions).entries[&3].tokens(false);
            assert!(tokens.0.ptr_eq(&current_slot));
            assert_eq!(tokens.1.ptr_eq(&current_claim), !replaces_slot);
            assert_eq!(
                reg.numeric_read(DEFAULT_CONTEXT, 7).unwrap().revision,
                id_read.revision + u64::from(replaces_id)
            );
            gate.release();
            (slot, id, current_slot, current_claim)
        })
    };
    AFTER_WINNER_CHECK.set(Some(Box::new(move |actual| {
        assert_eq!(actual, checkpoint);
        if retries {
            // Install the second checkpoint before releasing the first.
            AFTER_WINNER_CHECK.set(Some(Box::new(move |actual| {
                assert_eq!(actual, checkpoint);
                assert!(hold_retry());
            })));
        }
        assert!(hold());
    })));
    drop(pending);
    assert!(
        AFTER_WINNER_CHECK.take().is_none(),
        "never reached {checkpoint:?}"
    );
    let (updated_slot, updated_id, slot, claim) = peer.await.unwrap();
    let case = format!("{checkpoint:?}: {during:?}");
    let proof_retired = !matches!(
        during,
        Refresh
            | DiscloseDependencyId { agrees: true }
            | RetryVersion { agrees: true }
            | DiscloseGlobal { agrees: true, .. }
            | ReplaceTarget
    );
    if !proof_retired && during != ReplaceTarget {
        assert_eq!(recover().await.expect(&case), Some(3));
    }
    let price_reads = match during {
        DeleteDependency | Refresh | ReplaceTarget | DiscloseGlobal { .. } | DisputeTargetGuid => 0,
        DisputeDependencyId | EnrichDependencyGuid => 2,
        _ => 1,
    };
    assert_eq!(
        server.recorded.count("GET", PRICE_ID),
        price_reads,
        "{case}"
    );
    if matches!(during, DiscloseGlobal { .. }) {
        assert_eq!(
            server.recorded.count("GET", &format!("/schemas/guids/{B}")),
            1,
            "{case}"
        );
        assert_eq!(
            server.recorded.count("GET", CERTIFIER),
            usize::from(certifies_global),
            "{case}"
        );
    }
    let slot_retired = proof_retired && checkpoint == WinnerCheck::Slot;
    let id_retired = proof_retired && checkpoint == WinnerCheck::Numeric;
    assert_eq!(claim.strong_count() == 0, slot_retired, "{case}");
    assert_eq!(slot.strong_count() == 0, slot_retired, "{case}");
    if replaces_slot {
        let renewed = binding.observed(3).unwrap().unwrap().0;
        assert_eq!(renewed.guid, Uuid::parse_str(B).ok());
    }
    let after = reg
        .version(&orders, Version::Number(3), false)
        .await
        .unwrap();
    assert_eq!(
        Arc::ptr_eq(&updated_slot.or(cached).unwrap(), &after),
        !slot_retired,
        "{case}"
    );
    assert_eq!(
        server.recorded.count("GET", NUMBERED),
        1 + usize::from(slot_retired),
        "{case}"
    );
    if during == DisputeTargetGuid {
        // Expiry also evicts the cache. Only a dispute prevents reporting
        // the ID from another POST before an authoritative GET.
        let other = Subject::new("other");
        let err = reg.register(&other, &schema, false).await.unwrap_err();
        assert!(
            matches!(&err, RegistryError::WriterReference(source)
            if matches!(&**source, RegistryError::WriterConflict(name)
                if name == "schema ID 7")),
            "{err:?}"
        );
        assert_eq!(server.recorded.count("POST", "/subjects/other/versions"), 1);
        assert_eq!(server.recorded.count("GET", ID), 2);
    }
    let after = reg.schema_by_id(DEFAULT_CONTEXT, 7).await.unwrap();
    assert_eq!(
        Arc::ptr_eq(&updated_id.unwrap_or(numeric), &after),
        !id_retired,
        "{case}"
    );
    assert_eq!(
        server.recorded.count("GET", ID),
        1 + usize::from(id_retired || replaces_id) + usize::from(during == DisputeTargetGuid),
        "{case}"
    );
}
