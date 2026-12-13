//! A numeric (ID-only) codec and an import's numeric fingerprint: the child's
//! writer read by ID must agree with the pinned document, and GUIDs learned
//! from subject versions (a registration or lookup reply, or a version GET)
//! reach a codec that only knows its ID. Fresh and held, both orders, with a
//! retired version as the control. Every control uses valid writers.
use super::*;
use kaf_codec::{Encoder, EncoderOptions, RegistryError};
use kaf_testkit::registry::response_gate;
use std::sync::atomic::{AtomicBool, Ordering};

/// An ID-only encoder (no GUID on the wire) and decoder.
fn id_codecs(reg: &Arc<RegistryClient>) -> (Encoder, Decoder) {
    id_codecs_as(reg, DecodeAs::Avro)
}

fn id_codecs_as(reg: &Arc<RegistryClient>, value: DecodeAs) -> (Encoder, Decoder) {
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let dec = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            value,
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    (enc, dec)
}

/// Keep both prepared proofs through each transition. Resolving again on the
/// same encoder would create a new proof and miss a stale owner binding.
pub(super) struct HeldId {
    enc: Encoder,
    writer: EncodeSchema,
    dec: Decoder,
    value: Value,
    frame: Vec<u8>,
}

const NO_HEADERS: &[(&str, Option<&[u8]>)] = &[];

impl HeldId {
    async fn prepare(reg: &Arc<RegistryClient>, id: i32, value: Value) -> Self {
        Self::prepare_as(reg, id, value, DecodeAs::Avro).await
    }

    pub(super) async fn prepare_as(
        reg: &Arc<RegistryClient>,
        id: i32,
        value: Value,
        mode: DecodeAs,
    ) -> Self {
        let (enc, dec) = id_codecs_as(reg, mode);
        let writer = enc
            .resolve("t", &SchemaSelector::Id(id), false, None)
            .await
            .unwrap();
        let frame = enc.encode(&writer, &value).unwrap().bytes;
        let decoded = dec.decode("t", NO_HEADERS, &frame, false).await.unwrap();
        assert_eq!(decoded.unwrap().value, value);
        Self {
            enc,
            writer,
            dec,
            value,
            frame,
        }
    }

    pub(super) async fn check(&self, conflict: bool) {
        let held = self.enc.encode(&self.writer, &self.value);
        let read = self
            .dec
            .decode_prepared("t", NO_HEADERS, &self.frame, false);
        let (enc, dec) = id_codecs_as(self.enc.registry(), self.dec.options().value);
        let selector = SchemaSelector::Id(self.writer.info.id.unwrap());
        let fresh = enc
            .resolve("t", &selector, false, None)
            .await
            .and_then(|writer| enc.encode(&writer, &self.value));
        let decoded = dec.decode("t", NO_HEADERS, &self.frame, false).await;
        for (encoded, decoded) in [(held, read), (fresh, decoded)] {
            if conflict {
                for err in [encoded.unwrap_err(), decoded.unwrap_err()] {
                    assert_conflict(&err);
                    assert!(err.to_string().contains("schema GUID"), "{err}");
                }
            } else {
                assert_eq!(encoded.unwrap().bytes, self.frame);
                assert_eq!(decoded.unwrap().unwrap().value, self.value);
            }
        }
    }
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

/// Avro `int` as ID 7. Its numeric document has the GUID `numeric`. Each
/// owner subject (same ID and writer) shows its GUID once set; `post_id`
/// makes a lookup POST answer with another ID. ID 2 is Avro `string` with
/// GUID A. By default all global GUID endpoints are denied. `hold` gates
/// an explicit global A response or an `armed` read of `latest`.
struct Leaf {
    numeric: Guid,
    global_a: Option<Value>,
    deny_id: Arc<AtomicBool>,
    owners: Vec<(&'static str, Guid)>,
    protected: Option<&'static str>,
    // Same subject, version and writer, without GUID or contract metadata.
    partial: Arc<AtomicBool>,
    post_id: Arc<Mutex<i32>>,
    armed: Arc<AtomicBool>,
    hold: Hold,
}

fn leaf(numeric: Option<&'static str>, owners: &[&'static str]) -> Leaf {
    Leaf {
        numeric: guid(numeric),
        global_a: None,
        deny_id: Arc::default(),
        owners: owners.iter().map(|n| (*n, guid(None))).collect(),
        protected: None,
        partial: Arc::default(),
        post_id: Arc::new(Mutex::new(LEAF_ID)),
        armed: Arc::default(),
        hold: no_hold(),
    }
}

impl Leaf {
    fn owner(&self, name: &str) -> &Guid {
        &self.owners.iter().find(|(n, _)| *n == name).unwrap().1
    }

    async fn partial_get(&self, reg: &RegistryClient, subject: &Subject, version: Version) {
        self.partial.store(true, Ordering::SeqCst);
        let reply = reg.version(subject, version, false).await.unwrap();
        assert!(reply.guid.is_none() && reply.rule_set.is_none());
    }

    async fn serve(&self) -> Mock {
        let (numeric, owners) = (self.numeric.clone(), self.owners.clone());
        let global_a = self.global_a.clone();
        let deny_id = self.deny_id.clone();
        let (protected, post_id) = (self.protected, self.post_id.clone());
        let partial = self.partial.clone();
        let (armed, hold) = (self.armed.clone(), self.hold.clone());
        serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            let subject = path
                .strip_prefix("/subjects/")
                .map(|rest| rest.split('/').next().unwrap_or_default());
            let owner = subject.and_then(|s| owners.iter().find(|(n, _)| *n == s));
            let doc = |name: &str, id: i32, guid: Option<&str>| {
                let mut doc = json!({"subject":name,"version":1,"id":id,"schema":"\"int\""});
                if partial.load(Ordering::SeqCst) {
                    return doc;
                }
                if protected == Some(name) {
                    doc["ruleSet"] = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD",
                        "name":"enc","kind":"TRANSFORM","mode":"WRITEREAD"}]});
                }
                with_guid(doc, guid)
            };
            match (method, path, owner) {
                ("GET", "/schemas/ids/7", _) if !deny_id.load(Ordering::SeqCst) => {
                    ok(with_guid(json!({"schema":"\"int\""}), read(&numeric)))
                }
                ("GET", "/schemas/ids/2", _) => ok(json!({"schema":"\"string\"","guid":GUID_A})),
                ("GET", p, _) if p.starts_with("/schemas/guids/") || p == "/schemas/ids/7" => {
                    if let Some(reply) = &global_a
                        && p.ends_with(GUID_A)
                    {
                        hold();
                        return ok(reply.clone());
                    }
                    (
                        403,
                        r#"{"error_code":40301,"message":"denied"}"#.into(),
                        vec![],
                    )
                }
                ("GET", p, Some((name, g)))
                    if read(g).is_some() && (p.ends_with("/latest") || p.ends_with("/1")) =>
                {
                    if p.ends_with("latest") && armed.swap(false, Ordering::SeqCst) {
                        hold();
                    }
                    ok(doc(name, LEAF_ID, read(g)))
                }
                ("POST", p, Some((name, g))) if p == format!("/subjects/{name}") => {
                    ok(doc(name, *post_id.lock().unwrap(), read(g)))
                }
                ("POST", p, Some((name, _))) if p == format!("/subjects/{name}/versions") => {
                    ok(json!({"id":LEAF_ID,"version":1}))
                }
                ("DELETE", p, Some(_)) if p.ends_with("/versions/1") => (200, "1".into(), vec![]),
                ("DELETE", _, Some(_)) => (200, "[1]".into(), vec![]),
                _ => (
                    404,
                    r#"{"error_code":40401,"message":"none"}"#.into(),
                    vec![],
                ),
            }
        })
        .await
    }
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
        let world = leaf(Some(GUID_A), &["u"]);
        let u = world.owner("u").clone();
        let server = world.serve().await;
        let reg = client(&server);
        let held = HeldId::prepare(&reg, LEAF_ID, json!(5)).await;
        *u.lock().unwrap() = Some(second);
        reg.version(&Subject::new("u"), Version::Latest, false)
            .await
            .unwrap();
        held.check(fails).await;
        if fails {
            reg.delete_version(&Subject::new("u"), Version::Number(1), false)
                .await
                .unwrap();
            *u.lock().unwrap() = None;
            held.check(false).await;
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
    let (gate, hold) = response_gate();
    let mut world = leaf(Some(GUID_A), &["u"]);
    world.hold = Arc::new(hold);
    let (u, armed) = (world.owner("u").clone(), world.armed.clone());
    *u.lock().unwrap() = Some(GUID_B);
    let server = world.serve().await;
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

/// Provisional owners (no authoritative GUID anywhere) only count while live.
/// Two contradicting owners of a leaf ID: retiring either, in either order,
/// leaves the other alone and restores agreement for held and fresh codecs.
#[tokio::test]
async fn retiring_a_provisional_owner_restores_the_codecs() {
    for retire_first in ["u", "v"] {
        let world = leaf(None, &["u", "v"]);
        let server = world.serve().await;
        let reg = client(&server);
        let held = HeldId::prepare(&reg, LEAF_ID, json!(5)).await;
        *world.owner("u").lock().unwrap() = Some(GUID_B);
        reg.version(&Subject::new("u"), Version::Latest, false)
            .await
            .unwrap();
        held.check(false).await;
        *world.owner("v").lock().unwrap() = Some(GUID_C);
        reg.version(&Subject::new("v"), Version::Latest, false)
            .await
            .unwrap();
        held.check(true).await;
        reg.delete_version(&Subject::new(retire_first), Version::Number(1), false)
            .await
            .unwrap();
        *world.owner(retire_first).lock().unwrap() = None;
        held.check(false).await;
    }
}

/// Neither ID 5 nor dep@1 has a GUID. Only the unrelated subjects t and x
/// associate the two different writers with these GUIDs.
#[tokio::test]
async fn provisional_guids_for_parent_and_import_must_not_collide() {
    for (child, retire) in [(GUID_A, "t"), (GUID_A, "x"), (GUID_B, "x")] {
        let d = dep(None);
        let server = serve_world(owner(5, None, None), &d, "dep").await;
        let reg = client(&server);
        let held = HeldId::prepare(&reg, 5, record()).await;
        *d.other.guid.lock().unwrap() = Some(GUID_A);
        reg.version(&Subject::new("t"), Version::Latest, false)
            .await
            .unwrap();
        held.check(false).await;
        *d.x_guid.lock().unwrap() = Some(child);
        reg.version(&Subject::new("x"), Version::Latest, false)
            .await
            .unwrap();
        held.check(child == GUID_A).await;
        reg.delete_version(&Subject::new(retire), Version::Number(1), false)
            .await
            .unwrap();
        let removed = if retire == "t" {
            &d.other.guid
        } else {
            &d.x_guid
        };
        *removed.lock().unwrap() = None;
        held.check(false).await;
    }
}

/// The only source of an import's GUID is another subject; once that version
/// is retired, a held parent that failed because of it works again.
#[tokio::test]
async fn retiring_the_only_source_of_an_imports_guid_restores_the_parent() {
    let d = dep(None);
    let o = owner(5, Some(GUID_B), None);
    let server = serve_world(o, &d, "dep").await;
    let reg = client(&server);
    let enc = encoder(&reg, &o);
    let selector = SchemaSelector::parse("s", None).unwrap();
    let held = enc.resolve("t", &selector, false, None).await.unwrap();
    let first = enc.encode(&held, &record()).unwrap().bytes;
    *d.x_guid.lock().unwrap() = Some(GUID_B);
    reg.version(&Subject::new("x"), Version::Latest, false)
        .await
        .unwrap();
    assert_conflict(&enc.encode(&held, &record()).unwrap_err());
    reg.delete_version(&Subject::new("x"), Version::Number(1), false)
        .await
        .unwrap();
    *d.x_guid.lock().unwrap() = None;
    assert_eq!(enc.encode(&held, &record()).unwrap().bytes, first, "held");
    let fresh = enc.resolve("t", &selector, false, None).await.unwrap();
    assert_eq!(enc.encode(&fresh, &record()).unwrap().bytes, first, "fresh");
}

/// The ID endpoint for the import is denied. Disproving x@1 via the global
/// document withdraws its claim without expiring the parent's numeric proof.
#[tokio::test]
async fn a_held_import_forgets_a_withdrawn_owner() {
    use kaf_testkit::registry::{route, serve};

    let get = |path: &str, doc: Value| route("GET", path, 200, &doc.to_string());
    let global = format!("/schemas/guids/{GUID_A}");
    let server = serve(vec![
        get(
            "/schemas/ids/5",
            json!({"schema":ROOT,"references":[{"name":"D","subject":"dep","version":1}]}),
        ),
        get(
            "/subjects/dep/versions/1",
            json!({"subject":"dep","version":1,"id":DEP_ID,"schema":DEP}),
        ),
        get(
            "/subjects/x/versions/1",
            json!({"subject":"x","version":1,"id":DEP_ID,"schema":DEP,"guid":GUID_A}),
        ),
        route(
            "GET",
            "/schemas/ids/3",
            403,
            r#"{"error_code":40301,"message":"denied"}"#,
        ),
        get(&global, json!({"schema":DEP_OTHER,"guid":GUID_A})),
    ])
    .await;
    let reg = client(&server);
    reg.version(&Subject::new("x"), Version::Number(1), false)
        .await
        .unwrap();
    let held = HeldId::prepare(&reg, 5, record()).await;
    reg.schema_by_guid(GUID_A.parse().unwrap()).await.unwrap();
    held.check(true).await;
    let selector = SchemaSelector::parse("x@1", None).unwrap();
    let err = held
        .enc
        .resolve("t", &selector, false, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("conflicting writer schemas"),
        "{err}"
    );
    assert_eq!(server.recorded.count("GET", "/subjects/x/versions/1"), 1);
    assert_eq!(server.recorded.count("GET", "/schemas/ids/3"), 1);
    held.check(false).await;
}

/// A rejected lookup naming ID 8 retires POST-only evidence, but not a
/// numbered GET. That claim lasts until deletion or explicit disproof.
#[tokio::test]
async fn a_rejected_lookup_keeps_the_cached_owner_guid() {
    for (cached, rejected, disprove) in [
        (true, false, false),
        (true, true, false),
        (true, true, true),
        (false, false, false),
        (false, true, false),
    ] {
        let world = leaf(Some(GUID_B), &["s"]);
        *world.owner("s").lock().unwrap() = Some(GUID_A);
        let server = world.serve().await;
        let reg = client(&server);
        let s = Subject::new("s");
        let schema = NewSchema::new(SchemaType::Avro, "\"int\"");
        if cached {
            reg.version(&s, Version::Number(1), false).await.unwrap();
        } else {
            let post = reg.lookup(&s, &schema, false).await.unwrap();
            assert_eq!(post.id, LEAF_ID);
            assert_eq!(post.guid.as_deref(), Some(GUID_A));
        }
        if rejected {
            *world.post_id.lock().unwrap() = 8;
        }
        let looked = reg.lookup(&s, &schema, false).await;
        if rejected {
            assert!(
                matches!(&looked, Err(RegistryError::WriterConflict(slot)) if slot == "s@1"),
                "{looked:?}"
            );
        } else {
            assert_eq!(looked.unwrap().id, LEAF_ID);
        }
        if cached || !rejected {
            let (enc, dec) = id_codecs(&reg);
            assert_conflict(&leaf_encode(&enc).await.unwrap_err());
            assert_conflict(&leaf_decode(&dec).await.unwrap_err());
            if disprove {
                let selector = SchemaSelector::parse("s@1", None).unwrap();
                let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
                assert!(err.to_string().contains("mismatched schema GUIDs"), "{err}");
            } else {
                if rejected {
                    // A partial GET must not erase the still-live numbered claim.
                    world.partial_get(&reg, &s, Version::Latest).await;
                    assert_conflict(&leaf_encode(&enc).await.unwrap_err());
                    assert_conflict(&leaf_decode(&dec).await.unwrap_err());
                }
                reg.delete_version(&s, Version::Number(1), false)
                    .await
                    .unwrap();
                *world.owner("s").lock().unwrap() = None;
            }
        }
        let (enc, dec) = id_codecs(&reg);
        leaf_encode(&enc).await.unwrap();
        assert_eq!(leaf_decode(&dec).await.unwrap(), json!(5));
        assert_eq!(
            server.recorded.count("GET", "/subjects/s/versions/1"),
            usize::from(cached)
        );
        if disprove {
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
        }
        if rejected && !cached {
            // No GET backed this POST-only claim. The first GET must not revive it.
            let held = HeldId::prepare(&reg, LEAF_ID, json!(5)).await;
            world.partial_get(&reg, &s, Version::Latest).await;
            held.check(false).await;
        }
    }
}

/// Both inspection and codecs must see the remaining version claim. Only
/// its retirement can release the ID, not another read of the same ID.
async fn retire_veto(reg: &Arc<RegistryClient>, subject: &Subject) {
    let err = reg.schema_by_id(".", LEAF_ID).await.unwrap_err();
    assert!(
        matches!(&err, RegistryError::WriterConflict(s) if s == "schema GUID"),
        "{err}"
    );
    let (enc, dec) = id_codecs(reg);
    assert_conflict(&leaf_encode(&enc).await.unwrap_err());
    assert_conflict(&leaf_decode(&dec).await.unwrap_err());
    reg.delete_version(subject, Version::Number(1), false)
        .await
        .unwrap();
}

/// The global GET may still discover protection for A, but the local
/// mismatch is already conclusive. A failed global read alone, though,
/// cannot disprove the version's claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_guid_disproof_precedes_the_global_reply() {
    for (numeric, cancel) in [
        (Some(GUID_B), false),
        (Some(GUID_B), true),
        (Some(GUID_A), false),
        (None, false),
    ] {
        let mismatch = numeric == Some(GUID_B);
        let (gate, hold) = response_gate();
        let mut world = leaf(numeric, &["v"]);
        *world.owner("v").lock().unwrap() = Some(GUID_A);
        world.global_a = Some(json!({"schema":"\"int\"","guid":GUID_C}));
        world.hold = Arc::new(hold);
        world.protected = mismatch.then_some("v");
        let server = world.serve().await;
        let reg = client(&server);
        let (enc, dec) = id_codecs(&reg);
        let selector = SchemaSelector::parse("v@1", None).unwrap();
        let global = format!("/schemas/guids/{GUID_A}");
        let mut pending = Box::pin(enc.resolve("t", &selector, false, None));
        tokio::select! {
            () = gate.started() => {}
            result = &mut pending => panic!("missing global protection check: {result:?}"),
        }
        if mismatch {
            // B is already usable, but protection reported by v survives.
            let read = reg.schema_by_id(".", LEAF_ID).await.unwrap();
            assert_eq!(read.guid.as_deref(), Some(GUID_B));
            assert_eq!(leaf_decode(&dec).await.unwrap(), json!("<encrypted>"));
        }
        if cancel {
            drop(pending);
            gate.release();
        } else {
            gate.release();
            let err = pending.await.unwrap_err();
            assert!(err.to_string().contains("mismatched schema GUIDs"), "{err}");
            if !mismatch {
                assert!(
                    matches!(err.registry(), Some(RegistryError::InvalidResponse { url, .. })
                    if url.ends_with(&global)),
                    "{err}"
                );
            }
        }

        *world.numeric.lock().unwrap() = Some(GUID_B);
        let v = Subject::new("v");
        world.partial_get(&reg, &v, Version::Latest).await;
        if !mismatch {
            retire_veto(&reg, &v).await;
        }
        let read = reg.schema_by_id(".", LEAF_ID).await.unwrap();
        assert_eq!(read.guid.as_deref(), Some(GUID_B));
        leaf_encode(&enc).await.unwrap();
        let expected = if mismatch {
            json!("<encrypted>")
        } else {
            json!(5)
        };
        assert_eq!(leaf_decode(&dec).await.unwrap(), expected);
        assert_eq!(server.recorded.count("GET", &global), 1);
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
    }
}

/// Both selectors saw v@1 claiming A for an int. Neither saw the numeric
/// document, so its revision cannot fence the slower selector's withdrawal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_selector_cannot_withdraw_a_renewed_guid_on_the_same_slot() {
    for numeric in [GUID_B, GUID_C] {
        let (gate, hold) = response_gate();
        let mut world = leaf(Some(numeric), &["v"]);
        world.deny_id.store(true, Ordering::SeqCst);
        *world.owner("v").lock().unwrap() = Some(GUID_A);
        world.global_a = Some(json!({"schema":"\"string\"","guid":GUID_A}));
        world.hold = Arc::new(hold);
        let server = world.serve().await;
        let reg = client(&server);
        let (enc, _) = id_codecs(&reg);
        let selector = SchemaSelector::parse("v@1", None).unwrap();
        let v = Subject::new("v");
        let (late, first) = tokio::join!(enc.resolve("t", &selector, false, None), async {
            gate.started().await;
            let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
            // Only the first withdrawal makes room for B. No deletion or
            // numeric refill separates it from the late failure.
            *world.owner("v").lock().unwrap() = Some(GUID_B);
            reg.version(&v, Version::Latest, false).await.unwrap();
            gate.release();
            err
        });
        for err in [first, late.unwrap_err()] {
            assert!(
                err.to_string().contains("conflicting writer schemas"),
                "{err}"
            );
        }
        assert_eq!(server.recorded.count("GET", "/subjects/v/versions/1"), 1);
        assert_eq!(
            server
                .recorded
                .count("GET", &format!("/schemas/guids/{GUID_A}")),
            2
        );
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
        world.deny_id.store(false, Ordering::SeqCst);
        if numeric != GUID_B {
            retire_veto(&reg, &v).await;
        }
        let read = reg.schema_by_id(".", LEAF_ID).await.unwrap();
        assert_eq!(read.guid.as_deref(), Some(numeric));
        leaf_encode(&enc).await.unwrap();
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 3);
    }
}

/// Only a new claim can revive an owner's veto. A GUID-less GET or POST
/// for the same version does not implicitly repeat the disproved GUID.
#[tokio::test]
async fn a_guidless_refresh_does_not_restore_a_withdrawn_claim() {
    enum Refresh {
        Get(Version),
        Lookup,
        Register,
    }
    use Refresh::*;

    for numeric in [None, Some(GUID_B)] {
        // Prime via latest only for the numbered refresh so that the
        // numbered response cannot come from cache.
        for (initial, refresh) in [
            ("v@1", Get(Version::Latest)),
            ("v", Get(Version::Number(1))),
            ("v@1", Lookup),
            ("v@1", Register),
        ] {
            let world = leaf(numeric, &["v"]);
            *world.owner("v").lock().unwrap() = Some(GUID_A);
            let server = world.serve().await;
            let reg = client(&server);
            let (enc, _) = id_codecs(&reg);
            if numeric.is_none() {
                // ID 2 certifies A as a string, not v's int.
                enc.resolve("t", &SchemaSelector::Id(2), false, None)
                    .await
                    .unwrap();
            }
            let selector = SchemaSelector::parse(initial, None).unwrap();
            let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
            let reason = if numeric.is_some() {
                "mismatched schema GUIDs"
            } else {
                "conflicting writers for the same schema GUID"
            };
            assert!(err.to_string().contains(reason), "{err}");
            let held = HeldId::prepare(&reg, LEAF_ID, json!(5)).await;
            let before = reg.schema_by_id(".", LEAF_ID).await.unwrap();

            let subject = Subject::new("v");
            let schema = NewSchema::new(SchemaType::Avro, "\"int\"");
            match refresh {
                Get(version) => world.partial_get(&reg, &subject, version).await,
                Lookup => {
                    world.partial.store(true, Ordering::SeqCst);
                    let reply = reg.lookup(&subject, &schema, false).await.unwrap();
                    assert_eq!((reply.version, reply.guid), (1, None));
                }
                Register => {
                    let reply = reg.register(&subject, &schema, false).await.unwrap();
                    assert_eq!((reply.version, reply.guid), (Some(1), None));
                }
            }
            held.check(false).await;
            let after = reg.schema_by_id(".", LEAF_ID).await.unwrap();
            assert!(Arc::ptr_eq(&before, &after));
            let numbered = SchemaSelector::parse("v@1", None).unwrap();
            let writer = enc.resolve("t", &numbered, false, None).await.unwrap();
            assert_eq!(writer.info.guid.as_deref(), numeric);
            assert_eq!(enc.encode(&writer, &json!(5)).unwrap().bytes, held.frame);
            assert_eq!(server.recorded.count("GET", "/subjects/v/versions/1"), 1);

            // A corrected local GUID works. An explicit new claim for A
            // still conflicts with ID 2's global authority until retirement.
            *world.owner("v").lock().unwrap() = numeric.or(Some(GUID_A));
            world.partial.store(false, Ordering::SeqCst);
            reg.version(&subject, Version::Latest, false).await.unwrap();
            if numeric.is_none() {
                held.check(true).await;
                reg.delete_version(&subject, Version::Number(1), false)
                    .await
                    .unwrap();
            }
            held.check(false).await;
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
        }
    }
}

/// Rejecting v keeps its peer u's veto and any protection reported only by v.
/// A GUID-less ID lets v reach the global comparison even with a peer present.
#[tokio::test]
async fn a_disproved_claim_is_withdrawn_alone() {
    for (peer, numeric, protected) in [
        (false, None, false),
        (true, Some(GUID_C), false),
        (true, None, false),
        (true, None, true),
    ] {
        let owners: &[&'static str] = if peer { &["v", "u"] } else { &["v"] };
        let mut world = leaf(numeric, owners);
        world.protected = protected.then_some("v");
        // Owner v claims A for the int; ID 2 certifies A as a string.
        *world.owner("v").lock().unwrap() = Some(GUID_A);
        if peer {
            *world.owner("u").lock().unwrap() = Some(GUID_B);
        }
        let server = world.serve().await;
        let reg = client(&server);
        let (enc, _) = id_codecs(&reg);
        enc.resolve("t", &SchemaSelector::Id(2), false, None)
            .await
            .unwrap();
        if peer {
            reg.version(&Subject::new("u"), Version::Latest, false)
                .await
                .unwrap();
        }
        let rejected = enc
            .resolve("t", &SchemaSelector::parse("v", None).unwrap(), false, None)
            .await
            .unwrap_err();
        if numeric.is_some() {
            assert!(
                rejected.to_string().contains("mismatched schema GUIDs"),
                "{rejected}"
            );
        } else {
            assert!(
                matches!(rejected.registry(), Some(RegistryError::InvalidResponse { url, message })
                    if url.ends_with(&format!("/schemas/guids/{GUID_A}"))
                    && message.contains("conflicting writers for the same schema GUID")),
                "{rejected}"
            );
        }
        if peer {
            // u still claims B while the refilled numeric document says C.
            *world.numeric.lock().unwrap() = Some(GUID_C);
            let (fresh, dec) = id_codecs(&reg);
            assert_conflict(&leaf_encode(&fresh).await.unwrap_err());
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
            if protected {
                let err = leaf_decode(&dec).await.unwrap_err();
                assert!(
                    matches!(&err, CodecError::EncryptedFrame { message, masked }
                        if message.contains("cannot verify protected writer schema")
                        && masked.value == "<encrypted>"),
                    "{err}"
                );
            } else {
                assert_conflict(&leaf_decode(&dec).await.unwrap_err());
            }
            reg.delete_version(&Subject::new("u"), Version::Number(1), false)
                .await
                .unwrap();
            *world.owner("u").lock().unwrap() = None;
        }
        let (fresh, dec) = id_codecs(&reg);
        let writer = fresh
            .resolve("t", &SchemaSelector::Id(LEAF_ID), false, None)
            .await
            .unwrap();
        assert_eq!(writer.info.guid.as_deref(), peer.then_some(GUID_C));
        fresh.encode(&writer, &json!(5)).unwrap();
        let error = fresh
            .encode(&writer, &json!("private-123"))
            .unwrap_err()
            .to_string();
        assert_eq!(error.contains("protected input"), protected, "{error}");
        assert_eq!(error.contains("private-123"), !protected, "{error}");
        let expected = if protected {
            json!("<encrypted>")
        } else {
            json!(5)
        };
        assert_eq!(leaf_decode(&dec).await.unwrap(), expected);
        if protected {
            // v was the only source of both the disproved GUID and the rule.
            // A refresh omitting both must keep the rule, not the veto.
            world
                .partial_get(&reg, &Subject::new("v"), Version::Latest)
                .await;
            fresh.encode(&writer, &json!(5)).unwrap();
            let (_, fresh_dec) = id_codecs(&reg);
            assert_eq!(leaf_decode(&fresh_dec).await.unwrap(), expected);
        }
    }
}
