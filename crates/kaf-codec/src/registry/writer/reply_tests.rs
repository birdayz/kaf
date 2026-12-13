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

/// The HTTP observer judged the reply against one generation of ID 7. If
/// another registration disputes it and a read refills it before the live
/// verification starts, that stale comparison fails without evicting the refill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refill_between_the_observer_and_verification_is_not_evicted() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const SHORT: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"price","type":"Price"}]}"#;
    const LONG: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"price","type":"shop.Price"}]}"#;
    let refs = json!([{"name":"shop.Price","subject":"price","version":1}]);
    for refill in [false, true] {
        let ids = AtomicUsize::new(0);
        let refs = refs.clone();
        let server = serve_with(move |method, path, _, _| {
            let value = match (method, path) {
                ("GET", "/schemas/ids/7") if ids.fetch_add(1, Ordering::SeqCst) == 0 => {
                    json!({"schema":SHORT,"references":refs})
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
        assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, SHORT);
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
        let mut schema = NewSchema::new(SchemaType::Avro, LONG);
        schema.references =
            serde_json::from_value(json!([{"name":"shop.Price","subject":"price","version":1}]))
                .unwrap();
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
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
        } else {
            assert_eq!(result.unwrap().id, 7);
        }
    }
}
