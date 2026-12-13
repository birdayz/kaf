//! Deferred writer verification must retain the children used to compare
//! both spellings, not only those used for the final encoder compilation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Encoder, EncoderOptions, RegistryClient, RegistryConfig, RegistryError, SchemaSelector,
    SchemaType, Subject, Version,
};
use kaf_testkit::registry::serve_with;
use serde_json::json;

#[path = "common/response_gate.rs"]
mod response_gate;

const REGISTER: &str = "/subjects/orders/versions";
const NUMBERED: &str = "/subjects/orders/versions/1";
const PRICE: &str = "/subjects/price/versions/1";
const LATEST: &str = "/subjects/price/versions/latest";
const ID: &str = "/schemas/ids/7";
const FILE: &str =
    r#"{"type":"record","name":"shop.Order","fields":[{"name":"price","type":"shop.Price"}]}"#;
const NORMALIZED: &str = r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"price","type":"Price"}]}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_avro_normalization_retains_the_original_dependency_until_publication() {
    for replace in [false, true] {
        let mut order = NewSchema::new(SchemaType::Avro, FILE);
        order.references.push(Reference {
            name: "shop.Price".into(),
            subject: "price".into(),
            version: 1,
        });
        let refs = order.references.clone();
        let (gate, hold) = response_gate::response_gate();
        let first = AtomicBool::new(true);
        let mock = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("POST", REGISTER) => json!({"id":7,"version":1}),
                ("GET", NUMBERED) => json!({"subject":"orders","id":7,"version":1,
                    "schema":NORMALIZED,"references":refs}),
                ("GET", ID) => {
                    hold();
                    json!({"schema":NORMALIZED,"references":refs})
                }
                ("GET", PRICE | LATEST) => {
                    let changed = !first.swap(false, Ordering::SeqCst) && replace;
                    let field = if changed { "string" } else { "int" };
                    let price = json!({"type":"record","name":"shop.Price",
                        "fields":[{"name":"amount","type":field}]});
                    json!({"subject":"price","version":1,"id":if changed { 9 } else { 8 },
                        "schema":price.to_string()})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap());
        reg.register(&Subject::new("orders"), &order, false)
            .await
            .unwrap();
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("orders@1", None).unwrap();
        let (pending, ()) = tokio::join!(enc.resolve("orders", &selector, false, None), async {
            gate.started().await;
            // No child was requested by the registration. The first child
            // belongs exclusively to the normalized GET comparison.
            let paths: Vec<_> = mock
                .recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r.split_whitespace().nth(1).unwrap().to_owned())
                .collect();
            assert_eq!(paths, [REGISTER, NUMBERED, PRICE, ID]);
            let price = Subject::new("price");
            let latest = reg.version(&price, Version::Latest, false).await;
            if replace {
                let err = latest.unwrap_err();
                assert!(
                    matches!(err, RegistryError::InvalidResponse { ref message, .. }
                    if message.contains("conflicting writers")),
                    "{err}"
                );
                // The new pin is valid on its own and both spellings still
                // compile with it. It cannot certify the earlier comparison.
                let fresh = reg
                    .version(&price, Version::Number(1), false)
                    .await
                    .unwrap();
                assert_eq!(fresh.id, 9);
            } else {
                assert_eq!(latest.unwrap().id, 8);
            }
            gate.release();
        });
        if replace {
            let err = pending.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, message })
                if url.ends_with(PRICE) && message.contains("conflicting writers")),
                "{err}"
            );
        } else {
            let encoded = enc
                .encode(&pending.unwrap(), &json!({"price":{"amount":3}}))
                .unwrap();
            assert_eq!(encoded.bytes, [0, 0, 0, 0, 7, 6]);
        }
    }
}
