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
