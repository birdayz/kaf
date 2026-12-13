//! A numeric (ID-only) codec and an import's numeric fingerprint: the child's
//! writer read by ID must agree with the pinned document, and GUIDs learned
//! from subject versions (a registration or lookup reply, or a version GET)
//! reach a codec that only knows its ID. Fresh and held, both orders, with a
//! retired version as the control. Every control uses valid writers.
use super::*;
use kaf_codec::{Encoder, EncoderOptions};

/// An ID-only encoder (no GUID on the wire) and decoder for owner ID 5.
fn id_codecs(reg: &Arc<RegistryClient>) -> (Encoder, Decoder) {
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let dec = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            value: DecodeAs::Avro,
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    (enc, dec)
}

async fn encode_by_id(enc: &Encoder, id: i32) -> Result<Vec<u8>, CodecError> {
    let selector = SchemaSelector::parse(&format!("id:{id}"), None).unwrap();
    let schema = enc.resolve("t", &selector, false, None).await?;
    Ok(enc.encode(&schema, &record())?.bytes)
}

async fn decode_by_id(dec: &Decoder, id: i32) -> Result<Value, CodecError> {
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    let mut frame = vec![0u8];
    frame.extend(id.to_be_bytes());
    frame.push(2);
    let decoded = dec.decode("t", &none, &frame, false).await?;
    Ok(decoded.map(|d| d.value).unwrap_or(Value::Null))
}

/// Reading the child's ID can disagree with its pinned version document; the
/// read itself may be refused, but the parent must not stay usable.
async fn read_child(reg: &RegistryClient) {
    let _ = reg.schema_by_id(".", DEP_ID).await;
}

/// An unprotected parent that imports the child by version: a different
/// writer behind the child's ID (no GUID anywhere) is a conflict, in both
/// orders; the same document is no conflict.
#[tokio::test]
async fn the_child_numeric_writer_must_match_the_import() {
    for held_first in [true, false] {
        for (numeric_text, conflict) in [(DEP_OTHER, true), (DEP, false)] {
            let d = dep(None);
            let o = owner(5, None, None);
            let server = serve_world(o, &d, "dep").await;
            let reg = client(&server);
            let enc = encoder(&reg, &o);
            *d.numeric_text.lock().unwrap() = numeric_text;
            let subject = SchemaSelector::parse("s", None).unwrap();
            let mut held = None;
            if held_first {
                held = Some(vec![
                    from_file(&enc, false, false, "dep").await.unwrap(),
                    enc.resolve("t", &subject, false, None).await.unwrap(),
                ]);
                for h in held.iter().flatten() {
                    assert!(enc.encode(h, &record()).is_ok());
                }
                read_child(&reg).await;
            } else {
                read_child(&reg).await;
            }
            let fresh = [
                from_file(&enc, false, false, "dep").await,
                enc.resolve("t", &subject, false, None).await,
            ];
            let outcomes: Vec<Result<Vec<u8>, CodecError>> = if let Some(held) = &held {
                held.iter()
                    .map(|h| enc.encode(h, &record()).map(|e| e.bytes))
                    .collect()
            } else {
                fresh
                    .iter()
                    .map(|r| match r {
                        Ok(s) => enc.encode(s, &record()).map(|e| e.bytes),
                        Err(e) => Err(CodecError::Usage(e.to_string())),
                    })
                    .collect()
            };
            for r in outcomes {
                match (r, conflict) {
                    (Err(e), true) => assert_conflict(&e),
                    (Ok(_), false) => {}
                    (other, _) => panic!(
                        "held_first={held_first} conflict={conflict}: {:?}",
                        other.err()
                    ),
                }
            }
        }
    }
}

/// A root learned by a registration or lookup reply (its import not read yet)
/// is known to an ID-only codec made afterwards, whose numeric document omits
/// the GUID. A registration reply without text, and a lookup that spells the
/// writer differently from the numeric document already read, both count.
#[tokio::test]
async fn an_id_codec_sees_the_root_guid_of_an_earlier_lookup() {
    for (register, respelled) in [(true, false), (false, false), (false, true)] {
        for (dep_guid, collides) in [(GUID_A, true), (GUID_C, false)] {
            for decoder in [false, true] {
                let d = dep(Some(dep_guid));
                let o = owner(7, Some(GUID_A), None);
                let server = serve_world(o, &d, "dep").await;
                let reg = client(&server);
                let subject = Subject::new("s");
                if respelled {
                    *d.owner_text.lock().unwrap() = ROOT_SPACED;
                    // The numeric spelling is compared first, without a GUID.
                    reg.schema_by_id(".", 7).await.unwrap();
                }
                let guid = if register {
                    let r = reg.register(&subject, &file("dep"), false).await.unwrap();
                    r.guid
                } else {
                    reg.lookup(&subject, &file("dep"), false)
                        .await
                        .unwrap()
                        .guid
                };
                assert_eq!(guid.as_deref(), Some(GUID_A));
                let (enc, dec) = id_codecs(&reg);
                let result = if decoder {
                    decode_by_id(&dec, 7).await.map(|_| ())
                } else {
                    encode_by_id(&enc, 7).await.map(|_| ())
                };
                let what = format!(
                    "register={register} respelled={respelled} decoder={decoder} dep={dep_guid}"
                );
                match (result, collides) {
                    (Err(e), true) => assert_conflict(&e),
                    (Ok(()), false) => {}
                    (other, _) => panic!("{what}: {other:?}"),
                }
            }
        }
    }
}

const ROOT_SPACED: &str =
    r#"{ "type" : "record", "name" : "R", "fields" : [ { "name" : "d", "type" : "D" } ] }"#;

/// Two active subjects report the same ID and writer: B first (valid), then a
/// second GUID. Two different GUIDs for one ID contradict each other, so the
/// held ID-only codec fails whether the second is the import's A or an
/// unrelated C; the same B agrees, and so does A once its version is retired.
#[tokio::test]
async fn a_later_conflicting_owner_guid_reaches_a_held_id_codec() {
    for (second, retire, fails) in [
        (GUID_A, false, true),
        (GUID_C, false, true),
        (GUID_B, false, false),
        (GUID_A, true, false),
        (GUID_C, true, false),
    ] {
        let late = guid(None);
        let d = dep(Some(GUID_A));
        let o = owner(5, None, None);
        let server = serve_world_late(o, &d, "dep", late.clone()).await;
        let reg = client(&server);
        let (enc, dec) = id_codecs(&reg);
        let schema = enc
            .resolve(
                "t",
                &SchemaSelector::parse("id:5", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let first = enc.encode(&schema, &record()).unwrap().bytes;
        assert!(decode_by_id(&dec, 5).await.is_ok());
        *late.lock().unwrap() = Some(GUID_B);
        reg.version(&Subject::new("s"), Version::Latest, false)
            .await
            .unwrap();
        assert_eq!(enc.encode(&schema, &record()).unwrap().bytes, first);
        *d.other.guid.lock().unwrap() = Some(second);
        reg.version(&Subject::new("t"), Version::Latest, false)
            .await
            .unwrap();
        if retire {
            assert_conflict(&enc.encode(&schema, &record()).unwrap_err());
            assert_conflict(&encode_by_id(&enc, 5).await.unwrap_err());
            reg.delete_version(&Subject::new("t"), Version::Number(1), false)
                .await
                .unwrap();
            *d.other.guid.lock().unwrap() = None;
        }
        let held = enc.encode(&schema, &record());
        let read = decode_by_id(&dec, 5).await;
        if fails {
            assert_conflict(&held.unwrap_err());
            assert_conflict(&read.unwrap_err());
        } else {
            assert_eq!(
                held.unwrap().bytes,
                first,
                "second={second} retire={retire}"
            );
            assert!(read.is_ok());
        }
        // Fresh codecs after a retired conflict start clean.
        if retire {
            assert_eq!(encode_by_id(&enc, 5).await.unwrap(), first);
            let (_, fresh) = id_codecs(&reg);
            assert_eq!(decode_by_id(&fresh, 5).await.unwrap(), record_value());
        }
    }
}

/// The numeric document of owner `id` as a fresh client reads it: proves the
/// fixture's ID endpoint carries no GUID, so any GUID a codec has came from
/// the subject reads.
async fn assert_numeric_guidless(server: &Mock, id: i32) {
    let fresh = client(server);
    let schema = fresh.schema_by_id(".", id).await.unwrap();
    assert_eq!(schema.guid, None, "the ID endpoint must omit the GUID");
}

/// A version read earlier seeds a new ID-only codec: colliding live, not
/// colliding, retired, or a different writer under the same ID (not this root).
/// The numeric document never carries a GUID here; only the version read does.
#[tokio::test]
async fn an_earlier_version_read_seeds_a_new_id_codec() {
    for (subject, guid_a, text, retire, collides) in [
        ("s", GUID_A, ROOT, false, true),
        ("s", GUID_B, ROOT, false, false),
        ("s", GUID_A, ROOT, true, false),
        ("t", GUID_A, DEP_OTHER, false, false),
    ] {
        let d = dep(Some(GUID_A));
        let o = owner(5, None, None);
        let server = serve_world(o, &d, "dep").await;
        let reg = client(&server);
        assert_numeric_guidless(&server, 5).await;
        if subject == "s" {
            *d.version_only.lock().unwrap() = Some(guid_a);
        } else {
            *d.other.guid.lock().unwrap() = Some(guid_a);
            *d.other.text.lock().unwrap() = text;
        }
        reg.version(&Subject::new(subject), Version::Latest, false)
            .await
            .unwrap();
        if retire {
            reg.delete_version(&Subject::new(subject), Version::Number(1), false)
                .await
                .unwrap();
            *d.version_only.lock().unwrap() = None;
        }
        assert_numeric_guidless(&server, 5).await;
        let (enc, dec) = id_codecs(&reg);
        let encoded = encode_by_id(&enc, 5).await;
        let decoded = decode_by_id(&dec, 5).await;
        match (encoded, decoded, collides) {
            (Err(e), Err(f), true) => {
                assert_conflict(&e);
                assert_conflict(&f);
            }
            (Ok(_), Ok(v), false) => assert_eq!(v, record_value()),
            (e, f, _) => panic!(
                "{subject} {guid_a} retire={retire}: {:?} / {:?}",
                e.err(),
                f.err()
            ),
        }
    }
}

// ---- a leaf writer (no imports) --------------------------------------------

const LEAF_ID: i32 = 7;

type Hold = Arc<dyn Fn() -> bool + Send + Sync>;

/// Avro `int` as ID 7 whose numeric document has GUID A. Subject `u` (same
/// ID and writer) shows `u_guid` once set. `armed` makes the next read of
/// `u@latest` wait in `hold`.
async fn serve_leaf(u_guid: &Guid, armed: &Arc<std::sync::atomic::AtomicBool>, hold: Hold) -> Mock {
    use std::sync::atomic::Ordering;
    let (u_guid, armed) = (u_guid.clone(), armed.clone());
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        match (method, path) {
            ("GET", "/schemas/ids/7") => ok(json!({"schema":"\"int\"","guid":GUID_A})),
            ("GET", "/subjects/u/versions/latest" | "/subjects/u/versions/1")
                if read(&u_guid).is_some() =>
            {
                if path.ends_with("latest") && armed.swap(false, Ordering::SeqCst) {
                    hold();
                }
                ok(with_guid(
                    json!({"subject":"u","version":1,"id":LEAF_ID,"schema":"\"int\""}),
                    read(&u_guid),
                ))
            }
            ("DELETE", "/subjects/u/versions/1") => (200, "1".into(), vec![]),
            ("DELETE", "/subjects/u") => (200, "[1]".into(), vec![]),
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        }
    })
    .await
}

async fn leaf_encode(enc: &Encoder) -> Result<Vec<u8>, CodecError> {
    let selector = SchemaSelector::parse(&format!("id:{LEAF_ID}"), None).unwrap();
    let schema = enc.resolve("t", &selector, false, None).await?;
    Ok(enc.encode(&schema, &json!(5))?.bytes)
}

async fn leaf_decode(dec: &Decoder) -> Result<Value, CodecError> {
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    let mut frame = vec![0u8];
    frame.extend(LEAF_ID.to_be_bytes());
    frame.push(10);
    let decoded = dec.decode("t", &none, &frame, false).await?;
    Ok(decoded.map(|d| d.value).unwrap_or(Value::Null))
}

fn no_hold() -> Hold {
    Arc::new(|| false)
}

/// A leaf ID codec (no imports) holds the GUID of its numeric document. A
/// second active subject with the same ID and writer must show the same GUID;
/// a different one contradicts it, for held and fresh codecs alike, until that
/// version is retired.
#[tokio::test]
async fn a_second_owner_of_a_leaf_id_must_agree_on_its_guid() {
    for (second, fails) in [(GUID_B, true), (GUID_A, false)] {
        let u = guid(None);
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server = serve_leaf(&u, &armed, no_hold()).await;
        let reg = client(&server);
        let (held_enc, held_dec) = id_codecs(&reg);
        let first = leaf_encode(&held_enc).await.unwrap();
        assert_eq!(leaf_decode(&held_dec).await.unwrap(), json!(5));
        *u.lock().unwrap() = Some(second);
        reg.version(&Subject::new("u"), Version::Latest, false)
            .await
            .unwrap();
        let (fresh_enc, fresh_dec) = id_codecs(&reg);
        for (name, enc, dec) in [
            ("held", &held_enc, &held_dec),
            ("fresh", &fresh_enc, &fresh_dec),
        ] {
            let (e, d) = (leaf_encode(enc).await, leaf_decode(dec).await);
            if fails {
                assert_conflict(&e.unwrap_err());
                assert_conflict(&d.unwrap_err());
            } else {
                assert_eq!(e.unwrap(), first, "{name}");
                assert_eq!(d.unwrap(), json!(5), "{name}");
            }
        }
        if fails {
            reg.delete_version(&Subject::new("u"), Version::Number(1), false)
                .await
                .unwrap();
            *u.lock().unwrap() = None;
            let (enc, dec) = id_codecs(&reg);
            assert_eq!(leaf_encode(&enc).await.unwrap(), first, "after retirement");
            assert_eq!(leaf_decode(&dec).await.unwrap(), json!(5));
        }
    }
}

/// The same for an import: another active subject with the dependency's own
/// ID and writer, outside the parent's graph, shows a GUID that collides with
/// the parent's.
#[tokio::test]
async fn another_owner_of_an_imported_id_cannot_collide_with_the_parent() {
    for (x_guid, collides) in [(GUID_B, true), (GUID_C, false)] {
        let d = dep(None);
        let o = owner(5, Some(GUID_B), None);
        let server = serve_world(o, &d, "dep").await;
        let reg = client(&server);
        let enc = encoder(&reg, &o);
        let selector = SchemaSelector::parse("s", None).unwrap();
        let held = enc.resolve("t", &selector, false, None).await.unwrap();
        let first = enc.encode(&held, &record()).unwrap().bytes;
        *d.x_guid.lock().unwrap() = Some(x_guid);
        reg.version(&Subject::new("x"), Version::Latest, false)
            .await
            .unwrap();
        let fresh = enc.resolve("t", &selector, false, None).await;
        let again = enc.encode(&held, &record());
        if collides {
            assert_conflict(&again.unwrap_err());
            assert_conflict(&fresh.unwrap_err());
        } else {
            assert_eq!(again.unwrap().bytes, first);
            assert_eq!(enc.encode(&fresh.unwrap(), &record()).unwrap().bytes, first);
        }
    }
}

/// Deleting a whole subject detaches its version store while another request
/// still holds it; a fresh codec must already ignore the detached owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_subject_is_ignored_while_another_request_still_holds_it() {
    use kaf_testkit::registry::response_gate;
    use std::sync::atomic::{AtomicBool, Ordering};

    let (gate, hold) = response_gate();
    let u = guid(Some(GUID_B));
    let armed = Arc::new(AtomicBool::new(false));
    let hold: Hold = Arc::new(hold);
    let server = serve_leaf(&u, &armed, hold).await;
    let reg = client(&server);
    // A live version with a GUID that contradicts the numeric document.
    reg.version(&Subject::new("u"), Version::Number(1), false)
        .await
        .unwrap();
    let (enc, dec) = id_codecs(&reg);
    assert_conflict(&leaf_encode(&enc).await.unwrap_err());
    // Another request for the same subject waits in the registry.
    armed.store(true, Ordering::SeqCst);
    let other = reg.clone();
    let waiting = tokio::spawn(async move {
        other
            .version(&Subject::new("u"), Version::Latest, false)
            .await
    });
    gate.started().await;
    reg.delete_subject(&Subject::new("u"), false).await.unwrap();
    *u.lock().unwrap() = None;
    let (enc, dec2) = id_codecs(&reg);
    assert!(leaf_encode(&enc).await.is_ok(), "fresh encoder");
    assert_eq!(leaf_decode(&dec2).await.unwrap(), json!(5), "fresh decoder");
    let _ = dec;
    gate.release();
    let _ = waiting.await.unwrap();
}
