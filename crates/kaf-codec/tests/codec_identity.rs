//! A codec's root writer may not alias a dependency's schema ID or GUID,
//! however the identity arrives (registration or lookup reply, numeric read,
//! version document, a GUID learned later), even when the global GUID
//! endpoint is denied. Distinct identities, legitimate enrichment and IDs of
//! another context are accepted. Every control uses valid writers.
use std::sync::{Arc, Mutex};

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    CodecError, DecodeAs, Decoder, DecoderOptions, EncodeSchema, Encoder, EncoderOptions,
    IdPlacement, RegistryClient, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

#[path = "common/registry.rs"]
#[allow(dead_code)]
mod registry;
use registry::client;

#[path = "codec_identity/closure.rs"]
mod closure;

#[path = "codec_identity/global.rs"]
mod global;

#[path = "codec_identity/numeric.rs"]
mod numeric;

/// The same dependency as a different writer.
const DEP_OTHER: &str = r#"{"type":"record","name":"D","fields":[{"name":"x","type":"string"}]}"#;
const DEP: &str = r#"{"type":"record","name":"D","fields":[{"name":"x","type":"int"}]}"#;
const ROOT: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":"D"}]}"#;
const GUID_A: &str = "01010101-0101-0101-0101-010101010101";
const GUID_B: &str = "02020202-0202-0202-0202-020202020202";
const GUID_C: &str = "03030303-0303-0303-0303-030303030303";
/// The dependency's schema ID.
const DEP_ID: i32 = 3;

type Guid = Arc<Mutex<Option<&'static str>>>;

fn guid(v: Option<&'static str>) -> Guid {
    Arc::new(Mutex::new(v))
}

fn read(g: &Guid) -> Option<&'static str> {
    *g.lock().unwrap()
}

fn with_guid(mut v: Value, guid: Option<&str>) -> Value {
    if let Some(g) = guid {
        v["guid"] = g.into();
    }
    v
}

fn record() -> Value {
    json!({"d": {"x": 1}})
}

/// The dependency dep@1. Its numbered document carries `guid`; the numeric
/// read of its ID carries `numeric` and the writer `numeric_text`. All can
/// be learned later. `other` is a second owner subject `t` of the same ID.
#[derive(Clone)]
struct Dep {
    guid: Guid,
    numeric: Guid,
    numeric_text: Arc<Mutex<&'static str>>,
    other: Other,
    /// A GUID shown by owner `s`'s subject reads only; its numeric read never has it.
    version_only: Guid,
    /// The spelling of `s`'s subject reads (its numeric read stays ROOT).
    owner_text: Arc<Mutex<&'static str>>,
    /// A subject `x` of the dependency's own ID and writer, absent until it has a GUID.
    x_guid: Guid,
}

/// Owner subject `t`: absent until it has a GUID.
#[derive(Clone)]
struct Other {
    guid: Guid,
    text: Arc<Mutex<&'static str>>,
}

fn dep(guid_now: Option<&'static str>) -> Dep {
    Dep {
        guid: guid(guid_now),
        numeric: guid(None),
        numeric_text: Arc::new(Mutex::new(DEP)),
        version_only: guid(None),
        owner_text: Arc::new(Mutex::new(ROOT)),
        x_guid: guid(None),
        other: Other {
            guid: guid(None),
            text: Arc::new(Mutex::new(ROOT)),
        },
    }
}

/// The owner subject `s` and what the registry says about its identity.
#[derive(Clone, Copy)]
struct Owner {
    id: i32,
    /// In the registration, lookup and version replies.
    reply_guid: Option<&'static str>,
    /// On GET /schemas/ids/{id}.
    numeric_guid: Option<&'static str>,
    /// The global GUID endpoint answers for the reply GUID (else it is denied).
    global: bool,
}

fn owner(id: i32, reply_guid: Option<&'static str>, numeric_guid: Option<&'static str>) -> Owner {
    Owner {
        id,
        reply_guid,
        numeric_guid,
        global: false,
    }
}

/// `dep_subject` is how the owner's reference names the dependency (qualified
/// for another context).
async fn serve_world(owner: Owner, dep: &Dep, dep_subject: &'static str) -> Mock {
    serve_world_late(owner, dep, dep_subject, guid(None)).await
}

/// Like [`serve_world`]; `late` is a GUID the owner gains later, shown by its
/// subject reads and its numeric read once set.
async fn serve_world_late(owner: Owner, dep: &Dep, dep_subject: &'static str, late: Guid) -> Mock {
    let dep = dep.clone();
    let refs = json!([{"name":"D","subject":dep_subject,"version":1}]);
    let dep_path = format!("/subjects/{dep_subject}/versions/1");
    let latest = format!("/subjects/{dep_subject}/versions/latest");
    let owner_ids = format!("/schemas/ids/{}", owner.id);
    let dep_ids = format!("/schemas/ids/{DEP_ID}");
    let owner_guid = owner.reply_guid.or(owner.numeric_guid);
    let owner_guids = owner_guid.map(|g| format!("/schemas/guids/{g}"));
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        let owner_doc = |guid: Option<&'static str>| {
            with_guid(
                json!({"subject":"s","version":1,"id":owner.id,"schema":*dep.owner_text.lock().unwrap(),"references":refs}),
                guid.or(read(&late)).or(read(&dep.version_only)),
            )
        };
        match (method, path) {
            ("GET", p) if p == dep_path || p == latest => ok(with_guid(
                json!({"subject":dep_subject,"version":1,"id":DEP_ID,"schema":DEP}),
                read(&dep.guid),
            )),
            ("POST", "/subjects/s/versions") => ok(with_guid(
                json!({"id":owner.id,"version":1}),
                owner.reply_guid,
            )),
            ("POST", "/subjects/s")
            | ("GET", "/subjects/s/versions/latest" | "/subjects/s/versions/1") => {
                ok(owner_doc(owner.reply_guid))
            }
            ("GET", p) if p == owner_ids => ok(with_guid(
                json!({"schema":ROOT,"references":refs}),
                owner.numeric_guid.or(read(&late)),
            )),
            ("GET", p) if p == dep_ids => ok(with_guid(
                json!({"schema":*dep.numeric_text.lock().unwrap()}),
                read(&dep.numeric),
            )),
            ("GET", "/subjects/t/versions/latest" | "/subjects/t/versions/1")
                if read(&dep.other.guid).is_some() =>
            {
                ok(with_guid(
                    json!({"subject":"t","version":1,"id":owner.id,"schema":*dep.other.text.lock().unwrap(),"references":refs}),
                    read(&dep.other.guid),
                ))
            }
            ("GET", "/subjects/x/versions/latest" | "/subjects/x/versions/1")
                if read(&dep.x_guid).is_some() =>
            {
                ok(with_guid(
                    json!({"subject":"x","version":1,"id":DEP_ID,"schema":DEP}),
                    read(&dep.x_guid),
                ))
            }
            ("DELETE", "/subjects/s/versions/1" | "/subjects/t/versions/1" | "/subjects/x/versions/1") => {
                (200, "1".into(), vec![])
            }
            ("DELETE", "/subjects/s") => (200, "[1]".into(), vec![]),
            ("GET", p) if owner.global && Some(p) == owner_guids.as_deref() => ok(with_guid(
                // Like Confluent's GUID lookup: the writer, without an ID.
                json!({"schema":ROOT,"references":refs}),
                owner_guid,
            )),
            ("GET", p) if p.starts_with("/schemas/guids/") => (
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            ),
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        }
    })
    .await
}

fn file(dep_subject: &str) -> NewSchema {
    let mut schema = NewSchema::new(SchemaType::Avro, ROOT);
    schema.references.push(Reference {
        name: "D".into(),
        subject: dep_subject.into(),
        version: 1,
    });
    schema
}

/// Frames the owner's GUID when it has one, else its ID.
fn encoder(reg: &Arc<RegistryClient>, o: &Owner) -> Encoder {
    let placement = if o.reply_guid.or(o.numeric_guid).is_some() {
        IdPlacement::PrefixGuid
    } else {
        IdPlacement::Prefix
    };
    Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement,
            ..Default::default()
        },
    )
}

async fn from_file(
    enc: &Encoder,
    register: bool,
    is_key: bool,
    dep_subject: &str,
) -> Result<EncodeSchema, CodecError> {
    enc.from_file(
        "t",
        &file(dep_subject),
        Some(Subject::new("s")),
        register,
        is_key,
        None,
    )
    .await
}

fn assert_conflict(e: &CodecError) {
    assert!(e.to_string().contains("conflicting writers"), "{e}");
}

fn wire_guid(bytes: &[u8]) -> uuid::Uuid {
    assert_eq!(bytes[0], 1, "GUID prefix");
    uuid::Uuid::from_slice(&bytes[1..17]).unwrap()
}

/// The owner's GUID or ID equals the dependency's, however it arrives.
fn collisions() -> Vec<Owner> {
    vec![
        owner(5, None, Some(GUID_A)),
        owner(5, Some(GUID_A), None),
        owner(5, Some(GUID_A), Some(GUID_A)),
        owner(DEP_ID, None, None),
    ]
}

/// Valid writers with identities of their own.
fn controls() -> Vec<Owner> {
    vec![
        owner(5, None, Some(GUID_B)),
        owner(5, Some(GUID_B), None),
        owner(5, Some(GUID_B), Some(GUID_B)),
        owner(5, None, None),
    ]
}

#[tokio::test]
async fn a_file_encoder_rejects_a_root_that_aliases_a_dependency() {
    for register in [true, false] {
        for o in collisions() {
            let server = serve_world(o, &dep(Some(GUID_A)), "dep").await;
            let enc = encoder(&client(&server), &o);
            let err = from_file(&enc, register, false, "dep").await.unwrap_err();
            assert_conflict(&err);
        }
        for o in controls() {
            let server = serve_world(o, &dep(Some(GUID_A)), "dep").await;
            let enc = encoder(&client(&server), &o);
            let schema = from_file(&enc, register, false, "dep").await.unwrap();
            let out = enc.encode(&schema, &record()).unwrap();
            if let Some(g) = o.reply_guid.or(o.numeric_guid) {
                assert_eq!(wire_guid(&out.bytes).to_string(), g);
            }
        }
    }
}

/// IDs are local to a context: the same number under a qualified dependency
/// in another context is no alias.
#[tokio::test]
async fn a_dependency_in_another_context_may_reuse_the_owner_id() {
    // With and without GUIDs: the dependency has GUID A, the owner B.
    for (o, d) in [
        (owner(DEP_ID, None, None), dep(None)),
        (owner(DEP_ID, Some(GUID_B), None), dep(Some(GUID_A))),
    ] {
        for register in [true, false] {
            let server = serve_world(o, &d, ":.other:dep").await;
            let enc = encoder(&client(&server), &o);
            let schema = from_file(&enc, register, false, ":.other:dep")
                .await
                .unwrap();
            let out = enc.encode(&schema, &record()).unwrap();
            if let Some(g) = o.reply_guid {
                assert_eq!(wire_guid(&out.bytes).to_string(), g);
            }
        }
    }
}

/// Selectors: by ID, by subject and by GUID (served by the global endpoint).
#[tokio::test]
async fn direct_selectors_reject_a_root_that_aliases_a_dependency() {
    let selector = |o: &Owner, kind: &str| match kind {
        "id" => format!("id:{}", o.id),
        "guid" => format!("guid:{}", o.reply_guid.or(o.numeric_guid).unwrap()),
        _ => "s".into(),
    };
    let cases = [
        (
            Owner {
                global: true,
                ..owner(5, None, Some(GUID_A))
            },
            "id",
            false,
        ),
        (owner(5, Some(GUID_A), None), "subject", false),
        (
            Owner {
                global: true,
                ..owner(5, Some(GUID_A), Some(GUID_A))
            },
            "guid",
            false,
        ),
        (owner(DEP_ID, None, None), "id", false),
        (owner(DEP_ID, None, None), "subject", false),
        (
            Owner {
                global: true,
                ..owner(5, None, Some(GUID_B))
            },
            "id",
            true,
        ),
        (owner(5, Some(GUID_B), None), "subject", true),
        (
            Owner {
                global: true,
                ..owner(5, Some(GUID_B), Some(GUID_B))
            },
            "guid",
            true,
        ),
        (owner(5, None, None), "subject", true),
    ];
    for (o, kind, accepted) in cases {
        let server = serve_world(o, &dep(Some(GUID_A)), "dep").await;
        let enc = encoder(&client(&server), &o);
        let selector = SchemaSelector::parse(&selector(&o, kind), None).unwrap();
        let result = enc.resolve("t", &selector, false, None).await;
        match (result, accepted) {
            (Ok(schema), true) => {
                assert!(
                    enc.encode(&schema, &record()).is_ok(),
                    "{kind} {:?}",
                    o.reply_guid
                )
            }
            // The numeric read's GUID is checked against the global authority,
            // which already knows it for the dependency: that refusal names the
            // GUID conflict itself.
            (Err(e), false) if kind == "id" => assert!(
                e.to_string().contains("conflicting writers")
                    || e.to_string().contains("does not verify GUID"),
                "{e}"
            ),
            (Err(e), false) => assert_conflict(&e),
            (other, _) => panic!("{kind} id={} accepted={accepted}: {:?}", o.id, other.err()),
        }
    }
}

/// A decoder never shows records through a root that aliases a dependency.
#[tokio::test]
async fn the_decoder_rejects_a_root_that_aliases_a_dependency() {
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    for (o, accepted) in [
        (owner(5, None, Some(GUID_A)), false),
        (owner(DEP_ID, None, None), false),
        (owner(5, None, Some(GUID_B)), true),
        (owner(5, None, None), true),
    ] {
        let server = serve_world(o, &dep(Some(GUID_A)), "dep").await;
        let decoder = Decoder::new(
            Some(client(&server)),
            DecoderOptions {
                value: DecodeAs::Avro,
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let mut frame = vec![0u8];
        frame.extend(o.id.to_be_bytes());
        frame.push(2);
        let decoded = decoder.decode("t", &none, &frame, false).await;
        if accepted {
            assert_eq!(decoded.unwrap().unwrap().value, record_value());
        } else {
            let err = decoded.unwrap_err();
            assert_conflict(&err);
        }
    }
}

fn record_value() -> Value {
    json!({"d": {"x": 1}})
}

/// A held file encoder meets a dependency GUID learned later (another reader's
/// latest GET) that does not change its ID or text: equal to the owner's GUID
/// it must fail; a different GUID is compatible enrichment and keeps working.
#[tokio::test]
async fn a_held_file_encoder_checks_a_dependency_guid_learned_later() {
    for register in [true, false] {
        for (learned, collides) in [(GUID_B, true), (GUID_A, false)] {
            let d = dep(None);
            let o = owner(5, Some(GUID_B), None);
            let server = serve_world(o, &d, "dep").await;
            let reg = client(&server);
            let enc = encoder(&reg, &o);
            let held = from_file(&enc, register, false, "dep").await.unwrap();
            assert!(enc.encode(&held, &record()).is_ok());
            *d.guid.lock().unwrap() = Some(learned);
            reg.version(&Subject::new("dep"), Version::Latest, false)
                .await
                .unwrap();
            let result = enc.encode(&held, &record());
            assert_eq!(
                result.is_err(),
                collides,
                "register={register} learned={learned}: {result:?}"
            );
            if let Err(e) = result {
                assert_conflict(&e);
            }
        }
    }
}

/// A key file encoder and a value selector share one client. The value is
/// the dependency itself, by subject (dep@1) or by ID; its numeric read supplies
/// a GUID its numbered document omitted. A GUID distinct from the key's keeps
/// the key usable; the key's own GUID fails it. Both selectors' outcomes count.
#[tokio::test]
async fn a_key_and_value_pair_share_one_dependency() {
    for selector in ["dep@1", "id:3"] {
        for (learned, accepted) in [(GUID_A, true), (GUID_B, false)] {
            let d = dep(None);
            let o = owner(5, Some(GUID_B), None);
            let server = serve_world(o, &d, "dep").await;
            let reg = client(&server);
            let enc = encoder(&reg, &o);
            let key = from_file(&enc, false, true, "dep").await.unwrap();
            assert!(enc.encode(&key, &record()).is_ok());
            *d.numeric.lock().unwrap() = Some(learned);
            let parsed = SchemaSelector::parse(selector, None).unwrap();
            let value = enc.resolve("t", &parsed, false, None).await;
            let key_result = enc.encode(&key, &record());
            assert_eq!(
                key_result.is_ok(),
                accepted,
                "{selector} key, learned={learned}"
            );
            if accepted {
                let out = enc.encode(&value.unwrap(), &json!({"x": 1})).unwrap();
                assert_eq!(wire_guid(&out.bytes).to_string(), learned, "{selector}");
            } else {
                assert_conflict(&key_result.unwrap_err());
                if let Err(e) = value {
                    assert_conflict(&e);
                }
            }
        }
    }
}

/// Two live sources for the dependency's GUID must agree: the numeric read
/// (published by resolving the child) and a later latest GET. The owner stays
/// at B throughout, so a key only fails when the sources disagree with each
/// other, not because the child collides with the owner.
#[tokio::test]
async fn a_held_key_needs_the_numeric_and_version_guids_to_agree() {
    for (latest, agrees) in [(GUID_A, true), (GUID_C, false)] {
        let d = dep(None);
        let o = owner(5, Some(GUID_B), None);
        let server = serve_world(o, &d, "dep").await;
        let reg = client(&server);
        let enc = encoder(&reg, &o);
        let key = from_file(&enc, false, true, "dep").await.unwrap();
        *d.numeric.lock().unwrap() = Some(GUID_A);
        let value = enc
            .resolve(
                "t",
                &SchemaSelector::parse("id:3", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let out = enc.encode(&value, &json!({"x": 1})).unwrap();
        assert_eq!(wire_guid(&out.bytes).to_string(), GUID_A);
        assert!(enc.encode(&key, &record()).is_ok());
        *d.guid.lock().unwrap() = Some(latest);
        let seen = reg
            .version(&Subject::new("dep"), Version::Latest, false)
            .await;
        let key_result = enc.encode(&key, &record());
        assert_eq!(key_result.is_ok(), agrees, "latest={latest}: {seen:?}");
        if let Err(e) = key_result {
            assert_conflict(&e);
        }
    }
}

/// The numeric read says B for the dependency while its version document says
/// A. Whichever is learned first, an owner at B cannot be certified, and a
/// consistent control (both A) works.
#[tokio::test]
async fn a_version_guid_cannot_hide_a_contradicting_numeric_guid() {
    // Numeric first, then the owner is resolved.
    for (numeric, accepted) in [(GUID_B, false), (GUID_A, true)] {
        let d = dep(Some(GUID_A));
        *d.numeric.lock().unwrap() = Some(numeric);
        let o = owner(5, Some(GUID_B), None);
        let server = serve_world(o, &d, "dep").await;
        let reg = client(&server);
        reg.schema_by_id(".", DEP_ID).await.unwrap();
        let enc = encoder(&reg, &o);
        for subject_selector in [true, false] {
            let result = if subject_selector {
                let s = SchemaSelector::parse("s", None).unwrap();
                enc.resolve("t", &s, false, None).await
            } else {
                from_file(&enc, false, false, "dep").await
            };
            match (result, accepted) {
                (Ok(schema), true) => {
                    let out = enc.encode(&schema, &record()).unwrap();
                    assert_eq!(wire_guid(&out.bytes).to_string(), GUID_B);
                }
                (Err(e), false) => assert_conflict(&e),
                (other, _) => panic!("numeric={numeric}: {:?}", other.err()),
            }
        }
    }
    // The owner first, then the contradicting numeric read: the held writer fails.
    for (numeric, holds) in [(GUID_B, false), (GUID_A, true)] {
        let d = dep(Some(GUID_A));
        let o = owner(5, Some(GUID_B), None);
        let server = serve_world(o, &d, "dep").await;
        let reg = client(&server);
        let enc = encoder(&reg, &o);
        let held = from_file(&enc, false, false, "dep").await.unwrap();
        assert!(enc.encode(&held, &record()).is_ok());
        *d.numeric.lock().unwrap() = Some(numeric);
        // A contradicting numeric read may be refused outright; either way the
        // held writer must not survive it.
        let read = reg.schema_by_id(".", DEP_ID).await;
        if holds {
            read.unwrap();
        }
        let result = enc.encode(&held, &record());
        assert_eq!(result.is_ok(), holds, "numeric={numeric}: {result:?}");
        if let Err(e) = result {
            assert_conflict(&e);
        }
    }
}

/// A held owner that had no GUID learns one (a later latest GET): equal to its
/// child's GUID the writer and the reader stop; distinct, both keep working
/// and the wire bytes do not change.
#[tokio::test]
async fn a_held_owner_that_learns_its_guid_later_is_checked_against_its_child() {
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    for (learned, collides) in [(GUID_A, true), (GUID_B, false)] {
        let late = guid(None);
        let d = dep(Some(GUID_A));
        let o = owner(5, None, None);
        let server = serve_world_late(o, &d, "dep", late.clone()).await;
        let reg = client(&server);
        let enc = encoder(&reg, &o);
        let writer = enc
            .resolve("t", &SchemaSelector::parse("s", None).unwrap(), false, None)
            .await
            .unwrap();
        let before = enc.encode(&writer, &record()).unwrap();
        let decoder = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                value: DecodeAs::Avro,
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let frame = before.bytes.clone();
        assert_eq!(
            decoder
                .decode("t", &none, &frame, false)
                .await
                .unwrap()
                .unwrap()
                .value,
            record_value()
        );
        *late.lock().unwrap() = Some(learned);
        reg.version(&Subject::new("s"), Version::Latest, false)
            .await
            .unwrap();
        let again = enc.encode(&writer, &record());
        let read = decoder.decode("t", &none, &frame, false).await;
        if collides {
            assert_conflict(&again.unwrap_err());
            assert_conflict(&read.unwrap_err());
        } else {
            assert_eq!(again.unwrap().bytes, before.bytes, "wire bytes unchanged");
            assert_eq!(read.unwrap().unwrap().value, record_value());
        }
    }
}
