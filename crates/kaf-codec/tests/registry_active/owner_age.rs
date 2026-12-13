//! A reply from an older request or generation can only affect what it could
//! have observed: it must not discard a newer registration's owner lookups, nor
//! replace a recreated subject's live GUID owner.
use super::*;
use kaf_testkit::registry::Response;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

const FRAME: [u8; 6] = [0, 0, 0, 0, 55, 2];

fn owner(decoder: &Decoder) -> Option<String> {
    decoder
        .decode_prepared::<&str, &[u8]>("marker", &[], &FRAME, false)
        .unwrap()
        .unwrap()
        .schema
        .unwrap()
        .subject
}

async fn finished<T>(task: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("detached work did not finish")
        .unwrap()
}

/// A POST that reports its version as deleted is a stale absence once a newer
/// registration has been accepted (the same version, only an ID, or a sibling
/// version): it retires nothing, including the owner lists refilled since
/// (cached or still being read). Without a newer registration it applies and
/// retires them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_deleted_post_keeps_newer_owner_lookups() {
    let same = json!({"id":7,"version":3,"schemaType":"JSON","schema":"{}"});
    let id_only = json!({"id":8});
    let sibling = json!({"id":8,"version":4,"schemaType":"JSON","schema":"{}"});
    // (newer registration's reply, owner list still being read, owner kept)
    let mut cases = vec![(None, false, false)];
    for newer in [same, id_only, sibling] {
        for pending in [false, true] {
            cases.push((Some(newer.clone()), pending, true));
        }
    }
    for (newer, pending, kept) in cases {
        let (g1, hold1) = response_gate();
        let (g2, hold2) = response_gate();
        let arm = Arc::new(AtomicBool::new(false));
        let posts = Arc::new(AtomicUsize::new(0));
        let (armed, count) = (arm.clone(), posts.clone());
        let second = newer.clone().unwrap_or(Value::Null);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", "/schemas/ids/55") => ok(json!({"schema":"\"int\""})),
            ("GET", "/schemas/ids/55/versions") => {
                if armed.load(Ordering::SeqCst) {
                    hold2();
                }
                ok(json!([{"subject":"orders","version":3}]))
            }
            ("POST", REGISTER) => {
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    hold1();
                    ok(json!({"id":7,"version":3,"deleted":true,"schemaType":"JSON","schema":"{}"}))
                } else {
                    ok(second.clone())
                }
            }
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let schema = NewSchema::new(SchemaType::Json, "{}");
        let stale = {
            let (reg, schema) = (reg.clone(), schema.clone());
            tokio::spawn(async move { reg.register(&Subject::new("orders"), &schema, false).await })
        };
        g1.started().await;
        if newer.is_some() {
            reg.register(&Subject::new("orders"), &schema, false)
                .await
                .unwrap();
        }
        let decoder = Arc::new(Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap());
        let refill = if pending {
            arm.store(true, Ordering::SeqCst);
            let decoder = decoder.clone();
            let task = tokio::spawn(async move {
                decoder.prepare::<&str, &[u8]>(&[], &FRAME, false).await;
            });
            g2.started().await;
            Some(task)
        } else {
            decoder.prepare::<&str, &[u8]>(&[], &FRAME, false).await;
            assert_eq!(owner(&decoder).as_deref(), Some("orders"));
            None
        };
        g1.release();
        let _ = finished(stale).await;
        if let Some(task) = refill {
            g2.release();
            finished(task).await;
        }
        assert_eq!(
            owner(&decoder).is_some(),
            kept,
            "newer={newer:?} pending={pending}"
        );
    }
}

/// A registration receipt that outlives its subject's generation (the subject
/// was deleted and then refilled with the same version, ID, writer and GUID)
/// cannot replace the refilled slot's GUID owner: a numeric read that later
/// contradicts the live GUID still conflicts instead of being accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_receipt_keeps_the_recreated_subjects_guid_owner() {
    // (GUID the numeric read reports after the receipt, accepted)
    for (later, accepted) in [(A, true), (B, false)] {
        let (gate, hold) = response_gate();
        let flipped = Arc::new(AtomicBool::new(false));
        let late = flipped.clone();
        let server = serve_with(move |method, path, _, _| {
            let mut writer = order();
            writer["guid"] = json!(A);
            match (method, path) {
                ("GET", NUMBERED) => ok(writer),
                ("GET", "/schemas/ids/7") => {
                    let mut reply = json!({"schemaType":"JSON","schema":"{}"});
                    if late.load(Ordering::SeqCst) {
                        reply["guid"] = json!(later);
                    }
                    ok(reply)
                }
                ("GET", "/schemas/ids/55") => ok(json!({"schema":"\"int\""})),
                ("GET", "/schemas/ids/55/versions") => {
                    ok(json!([{"subject":"marker-value","version":1}]))
                }
                ("POST", REGISTER) => {
                    hold();
                    ok(writer)
                }
                ("DELETE", "/subjects/orders") => ok(json!([3])),
                _ => (403, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        // The held registration is cancelled; its attempt continues detached.
        let submitted = NewSchema::new(SchemaType::Json, "{}");
        let subject = Subject::new("orders");
        tokio::select! {
            result = reg.register(&subject, &submitted, false) => {
                panic!("expected a held POST: {result:?}")
            }
            () = gate.started() => (),
        }
        reg.delete_subject(&subject, false).await.unwrap();
        // The refill under the recreated subject links ID 7 to GUID A.
        reg.version(&subject, PIN, false).await.unwrap();
        // A signal that the detached attempt completed: its final revision bump
        // retires this unrelated cached owner.
        let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
        decoder.prepare::<&str, &[u8]>(&[], &FRAME, false).await;
        assert!(owner(&decoder).is_some());
        gate.release();
        tokio::time::timeout(Duration::from_secs(5), async {
            while owner(&decoder).is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached registration did not finish");
        flipped.store(true, Ordering::SeqCst);
        let by_id = enc
            .resolve("orders", &SchemaSelector::Id(7), false, None)
            .await;
        assert_eq!(
            by_id.is_ok(),
            accepted,
            "numeric guid {later}: {:?}",
            by_id.err()
        );
    }
}
