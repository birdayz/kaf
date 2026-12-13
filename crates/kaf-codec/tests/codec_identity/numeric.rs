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

/// A root learned by a lookup reply (its import not read yet) is known to an
/// ID-only codec made afterwards, whose numeric document omits the GUID.
#[tokio::test]
async fn an_id_codec_sees_the_root_guid_of_an_earlier_lookup() {
    for (dep_guid, collides) in [(GUID_A, true), (GUID_C, false)] {
        for decoder in [false, true] {
            let d = dep(Some(dep_guid));
            let o = owner(7, Some(GUID_A), None);
            let server = serve_world(o, &d, "dep").await;
            let reg = client(&server);
            let found = reg
                .lookup(&Subject::new("s"), &file("dep"), false)
                .await
                .unwrap();
            assert_eq!(found.guid.as_deref(), Some(GUID_A));
            let (enc, dec) = id_codecs(&reg);
            let result = if decoder {
                decode_by_id(&dec, 7).await.map(|_| ())
            } else {
                encode_by_id(&enc, 7).await.map(|_| ())
            };
            match (result, collides) {
                (Err(e), true) => assert_conflict(&e),
                (Ok(()), false) => {}
                (other, _) => panic!("decoder={decoder} dep={dep_guid}: {other:?}"),
            }
        }
    }
}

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

/// A version read earlier seeds a new ID-only codec: colliding live, not
/// colliding, retired, or a different writer under the same ID (not this root).
#[tokio::test]
async fn an_earlier_version_read_seeds_a_new_id_codec() {
    for (subject, guid_a, text, retire, collides) in [
        ("s", GUID_A, ROOT, false, true),
        ("s", GUID_B, ROOT, false, false),
        ("s", GUID_A, ROOT, true, false),
        ("t", GUID_A, DEP_OTHER, false, false),
    ] {
        let late = guid(None);
        let d = dep(Some(GUID_A));
        let o = owner(5, None, None);
        let server = serve_world_late(o, &d, "dep", late.clone()).await;
        let reg = client(&server);
        if subject == "s" {
            *late.lock().unwrap() = Some(guid_a);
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
            *late.lock().unwrap() = None;
        }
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
