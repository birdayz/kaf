//! Identity across a whole dependency closure: every writer reachable from a
//! root (a chain, siblings or a diamond) needs an identity of its own, however
//! it is learned (document, numeric read or a GUID arriving later on a held
//! codec). The same writer reached twice is one writer, and local IDs of
//! different contexts are unrelated.
use super::*;

const GUID_C: &str = "03030303-0303-0303-0303-030303030303";
const LEAF: &str = r#"{"type":"record","name":"L","fields":[{"name":"x","type":"int"}]}"#;
const MID: &str = r#"{"type":"record","name":"M","fields":[{"name":"l","type":"L"}]}"#;
const CHAIN: &str = r#"{"type":"record","name":"R","fields":[{"name":"m","type":"M"}]}"#;
const SIDE_A: &str = r#"{"type":"record","name":"A","fields":[{"name":"x","type":"int"}]}"#;
const SIDE_B: &str = r#"{"type":"record","name":"B","fields":[{"name":"y","type":"int"}]}"#;
const SIBLINGS: &str =
    r#"{"type":"record","name":"R","fields":[{"name":"a","type":"A"},{"name":"b","type":"B"}]}"#;
const DIAMOND: &str =
    r#"{"type":"record","name":"R","fields":[{"name":"m","type":"M"},{"name":"l","type":"L"}]}"#;

/// One subject at version 1 and what the registry says about its identity.
#[derive(Clone)]
struct Node {
    subject: &'static str,
    /// Context of the numeric read (None: default context).
    context: Option<&'static str>,
    id: i32,
    /// In the version document; the numeric read carries `numeric`. Both can
    /// be learned later.
    guid: Guid,
    numeric: Guid,
    schema: &'static str,
    /// How the numeric read spells the schema (the version document's text if unset).
    numeric_text: Arc<Mutex<Option<&'static str>>>,
    refs: &'static [(&'static str, &'static str)],
    /// A JSON Schema writer (references by name, so equal text can be bound twice).
    json: bool,
}

fn node(
    subject: &'static str,
    id: i32,
    guid_now: Option<&'static str>,
    schema: &'static str,
    refs: &'static [(&'static str, &'static str)],
) -> Node {
    Node {
        subject,
        context: None,
        id,
        guid: guid(guid_now),
        numeric: guid(None),
        schema,
        numeric_text: Arc::new(Mutex::new(None)),
        refs,
        json: false,
    }
}

fn root(id: i32, guid_now: Option<&'static str>, schema: &'static str) -> Node {
    let refs: &'static [(&str, &str)] = match schema {
        CHAIN => &[("M", "mid")],
        SIBLINGS => &[("A", "a"), ("B", "b")],
        _ => &[("M", "mid"), ("L", "leaf")],
    };
    node("root", id, guid_now, schema, refs)
}

fn mid(id: i32, guid_now: Option<&'static str>) -> Node {
    node("mid", id, guid_now, MID, &[("L", "leaf")])
}

fn leaf(id: i32, guid_now: Option<&'static str>) -> Node {
    node("leaf", id, guid_now, LEAF, &[])
}

async fn serve_nodes(nodes: Vec<Node>) -> Mock {
    let nodes = Mutex::new(nodes);
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        let refs = |n: &Node| {
            json!(
                n.refs
                    .iter()
                    .map(|(name, subject)| json!({"name": name, "subject": subject, "version": 1}))
                    .collect::<Vec<_>>()
            )
        };
        let mut nodes = nodes.lock().unwrap();
        if method == "DELETE"
            && let Some(i) = nodes.iter().position(|n| path == format!("/subjects/{}/versions/1", n.subject))
        {
            nodes.remove(i);
            return ok(json!(1));
        }
        if method == "GET" {
            for n in nodes.iter() {
                let doc = format!("/subjects/{}/versions/", n.subject);
                let ids = match n.context {
                    Some(c) => format!("/contexts/{c}/schemas/ids/{}", n.id),
                    None => format!("/schemas/ids/{}", n.id),
                };
                if path == format!("{doc}1") || path == format!("{doc}latest") {
                    let mut d = json!({"subject":n.subject,"version":1,"id":n.id,"schema":n.schema,"references":refs(n)});
                    if n.json {
                        d["schemaType"] = "JSON".into();
                    }
                    return ok(with_guid(d, read(&n.guid)));
                }
                if path == ids {
                    let text = n.numeric_text.lock().unwrap().unwrap_or(n.schema);
                    let mut d = json!({"schema":text,"references":refs(n)});
                    if n.json {
                        d["schemaType"] = "JSON".into();
                    }
                    return ok(with_guid(d, read(&n.numeric)));
                }
            }
            if path.starts_with("/schemas/guids/") {
                return (
                    403,
                    r#"{"error_code":40301,"message":"denied"}"#.into(),
                    vec![],
                );
            }
        }
        (
            404,
            r#"{"error_code":40401,"message":"none"}"#.into(),
            vec![],
        )
    })
    .await
}

/// Frames the root's GUID when it has one, else its ID.
fn enc(reg: &Arc<RegistryClient>, root: &Node) -> Encoder {
    let placement = if read(&root.guid).is_some() {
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

fn chain_record() -> Value {
    json!({"m": {"l": {"x": 1}}})
}

async fn resolve(e: &Encoder, selector: &str) -> Result<EncodeSchema, CodecError> {
    let s = SchemaSelector::parse(selector, None).unwrap();
    e.resolve("t", &s, false, None).await
}

fn assert_accepted(e: &Encoder, held: &EncodeSchema, record: &Value, what: &str) {
    e.encode(held, record)
        .unwrap_or_else(|err| panic!("{what}: {err}"));
}

/// A later GUID for the leaf (another reader's latest GET, or a numeric read)
/// is compared with every writer of the closure, not just the root: equal to
/// the mid's it conflicts even when the root has another GUID or none.
#[tokio::test]
async fn a_late_leaf_guid_is_checked_against_the_whole_chain() {
    for root_guid in [Some(GUID_B), None] {
        for via in ["latest", "numeric"] {
            for (learned, conflicts) in [
                (GUID_A, true),
                (GUID_B, root_guid.is_some()),
                (GUID_C, false),
            ] {
                let l = leaf(3, None);
                let nodes = vec![root(1, root_guid, CHAIN), mid(2, Some(GUID_A)), l.clone()];
                let nodes = nodes
                    .into_iter()
                    .map(|mut n| {
                        if n.subject == "root" {
                            n.schema = CHAIN;
                            n.refs = &[("M", "mid")];
                        }
                        n
                    })
                    .collect();
                let server = serve_nodes(nodes).await;
                let reg = client(&server);
                let e = enc(&reg, &root(1, root_guid, CHAIN));
                let held = resolve(&e, "root@1").await.unwrap();
                assert_accepted(&e, &held, &chain_record(), "before");
                let case = format!("root={root_guid:?} via={via} learned={learned}");
                if via == "latest" {
                    *l.guid.lock().unwrap() = Some(learned);
                    reg.version(&Subject::new("leaf"), Version::Latest, false)
                        .await
                        .unwrap();
                } else {
                    *l.numeric.lock().unwrap() = Some(learned);
                    resolve(&e, "id:3").await.ok();
                }
                let result = e.encode(&held, &chain_record());
                assert_eq!(result.is_err(), conflicts, "{case}: {result:?}");
                if let Err(err) = result {
                    assert_conflict(&err);
                }
            }
        }
    }
}

/// Two different writers of one closure cannot share a context-local ID, at any
/// depth; the same number in another context is a different writer.
#[tokio::test]
async fn ids_must_be_unique_across_the_closure_within_a_context() {
    // (root, mid, leaf ids, leaf context, conflict)
    let cases = [
        (1, 2, 2, None, true),
        (3, 2, 3, None, true),
        (1, 2, 3, None, false),
        (1, 2, 2, Some(".other"), false),
    ];
    for (r, m, l, ctx, conflict) in cases {
        let mut lf = leaf(l, None);
        let mut md = mid(m, None);
        if let Some(c) = ctx {
            lf.subject = ":.other:leaf";
            lf.context = Some(c);
            md.refs = &[("L", ":.other:leaf")];
        }
        let mut rt = root(r, None, CHAIN);
        rt.refs = &[("M", "mid")];
        let server = serve_nodes(vec![rt.clone(), md, lf]).await;
        let reg = client(&server);
        let e = enc(&reg, &rt);
        let result = resolve(&e, "root@1").await;
        let case = format!("ids {r}/{m}/{l} ctx={ctx:?}");
        match (result, conflict) {
            (Err(err), true) => assert_conflict(&err),
            (Ok(held), false) => assert_accepted(&e, &held, &chain_record(), &case),
            (other, _) => panic!("{case}: {:?}", other.err()),
        }
    }
}

/// Siblings are checked against each other (not only against the root): the
/// same ID or GUID for two writers conflicts, also when a GUID arrives later.
#[tokio::test]
async fn sibling_writers_cannot_share_an_id_or_guid() {
    let record = json!({"a": {"x": 1}, "b": {"y": 1}});
    let side = |subject, id, g, schema| node(subject, id, g, schema, &[]);
    // (a id/guid, b id/guid)
    let cases = [
        ((4, Some(GUID_A)), (4, Some(GUID_C)), true),
        ((4, Some(GUID_A)), (5, Some(GUID_A)), true),
        ((4, Some(GUID_A)), (5, Some(GUID_C)), false),
        ((4, None), (5, None), false),
    ];
    for (a, b, conflict) in cases {
        let nodes = vec![
            root(1, Some(GUID_B), SIBLINGS),
            side("a", a.0, a.1, SIDE_A),
            side("b", b.0, b.1, SIDE_B),
        ];
        let server = serve_nodes(nodes).await;
        let reg = client(&server);
        let e = enc(&reg, &root(1, Some(GUID_B), SIBLINGS));
        let result = resolve(&e, "root@1").await;
        match (result, conflict) {
            (Err(err), true) => assert_conflict(&err),
            (Ok(held), false) => assert_accepted(&e, &held, &record, &format!("{a:?} {b:?}")),
            (other, _) => panic!("{a:?} {b:?}: {:?}", other.err()),
        }
    }
    // A sibling GUID learned later, with and without a root GUID.
    for root_guid in [Some(GUID_B), None] {
        for (learned, conflicts) in [(GUID_A, true), (GUID_C, false)] {
            let late = side("b", 5, None, SIDE_B);
            let nodes = vec![
                root(1, root_guid, SIBLINGS),
                side("a", 4, Some(GUID_A), SIDE_A),
                late.clone(),
            ];
            let server = serve_nodes(nodes).await;
            let reg = client(&server);
            let e = enc(&reg, &root(1, root_guid, SIBLINGS));
            let held = resolve(&e, "root@1").await.unwrap();
            assert_accepted(&e, &held, &record, "before");
            *late.guid.lock().unwrap() = Some(learned);
            reg.version(&Subject::new("b"), Version::Latest, false)
                .await
                .unwrap();
            let result = e.encode(&held, &record);
            assert_eq!(
                result.is_err(),
                conflicts,
                "root={root_guid:?} learned={learned}: {result:?}"
            );
            if let Err(err) = result {
                assert_conflict(&err);
            }
        }
    }
}

/// The same writer reached twice (a diamond) is one writer: it is no
/// collision with itself, and a refresh that repeats its GUID changes nothing.
#[tokio::test]
async fn one_writer_reached_twice_is_a_valid_alias() {
    let record = json!({"m": {"l": {"x": 1}}, "l": {"x": 2}});
    let nodes = vec![
        root(1, Some(GUID_B), DIAMOND),
        mid(2, Some(GUID_A)),
        leaf(3, Some(GUID_C)),
    ];
    let server = serve_nodes(nodes).await;
    let reg = client(&server);
    let e = enc(&reg, &root(1, Some(GUID_B), DIAMOND));
    let held = resolve(&e, "root@1").await.unwrap();
    let out = e.encode(&held, &record).unwrap();
    assert_eq!(wire_guid(&out.bytes).to_string(), GUID_B);
    for _ in 0..2 {
        reg.version(&Subject::new("leaf"), Version::Latest, false)
            .await
            .unwrap();
        assert_accepted(&e, &held, &record, "after a refresh with the same GUID");
    }
}

/// Negative control for the diamond: a leaf that first had no GUID and later
/// learns the mid's GUID is two writers sharing one GUID.
#[tokio::test]
async fn a_diamond_leaf_learning_the_mid_guid_later_conflicts() {
    let record = json!({"m": {"l": {"x": 1}}, "l": {"x": 2}});
    let l = leaf(3, None);
    let nodes = vec![
        root(1, Some(GUID_B), DIAMOND),
        mid(2, Some(GUID_A)),
        l.clone(),
    ];
    let server = serve_nodes(nodes).await;
    let reg = client(&server);
    let e = enc(&reg, &root(1, Some(GUID_B), DIAMOND));
    let held = resolve(&e, "root@1").await.unwrap();
    assert_accepted(&e, &held, &record, "before");
    *l.guid.lock().unwrap() = Some(GUID_A);
    reg.version(&Subject::new("leaf"), Version::Latest, false)
        .await
        .unwrap();
    assert_conflict(&e.encode(&held, &record).unwrap_err());
}

const TWO: &str = r#"{"type":"object","properties":{"a":{"$ref":"a.json"},"b":{"$ref":"b.json"}}}"#;
const SIDE: &str = r#"{"type":"object","properties":{"x":{"type":"integer"}}}"#;
const RESPELLED: &str = r#"{ "properties": { "x": { "type": "integer" } }, "type": "object" }"#;
const CHANGED: &str = r#"{"type":"object","properties":{"x":{"type":"string"}}}"#;

fn json_side(
    subject: &'static str,
    id: i32,
    guid: Option<&'static str>,
    schema: &'static str,
) -> Node {
    Node {
        json: true,
        ..node(subject, id, guid, schema, &[])
    }
}

fn json_pair(guid: Option<&'static str>) -> Node {
    Node {
        json: true,
        ..node("root", 1, guid, TWO, &[("a.json", "a"), ("b.json", "b")])
    }
}

/// Two subjects bound under two reference names carry the same writer (same
/// text and ID). They are one writer only if they agree on the GUID, whether the
/// GUIDs are known up front or one arrives after the codec was built.
#[tokio::test]
async fn two_subjects_with_one_writer_and_id_must_agree_on_the_guid() {
    let record = json!({"a": {"x": 1}, "b": {"x": 2}});
    // (a's GUID, b's GUID now, b's GUID learned later, conflict)
    let cases = [
        (Some(GUID_A), Some(GUID_A), None, false),
        (Some(GUID_A), Some(GUID_C), None, true),
        (Some(GUID_A), None, Some(GUID_A), false),
        (Some(GUID_A), None, Some(GUID_C), true),
        (None, None, Some(GUID_C), false),
        (None, None, None, false),
    ];
    for (a, b_now, b_later, conflict) in cases {
        let late = json_side("b", 4, b_now, SIDE);
        let rt = json_pair(Some(GUID_B));
        let server = serve_nodes(vec![rt.clone(), json_side("a", 4, a, SIDE), late.clone()]).await;
        let reg = client(&server);
        let e = enc(&reg, &rt);
        let case = format!("a={a:?} b={b_now:?} later={b_later:?}");
        let held = match (resolve(&e, "root@1").await, conflict && b_later.is_none()) {
            (Ok(held), false) => held,
            (Err(err), true) => {
                assert_conflict(&err);
                continue;
            }
            (other, _) => panic!("{case}: {:?}", other.err()),
        };
        assert_accepted(&e, &held, &record, &case);
        if let Some(g) = b_later {
            *late.guid.lock().unwrap() = Some(g);
            reg.version(&Subject::new("b"), Version::Latest, false)
                .await
                .unwrap();
            let result = e.encode(&held, &record);
            assert_eq!(result.is_err(), conflict, "{case}: {result:?}");
            if let Err(err) = result {
                assert_conflict(&err);
            }
        }
    }
}

/// A numeric read that spells a closure member differently is the same
/// writer when the schemas are equivalent and another when they differ. Held
/// and fresh parents agree, whichever came first: the numeric read or the
/// compiled parent.
#[tokio::test]
async fn a_respelled_numeric_member_is_one_writer_and_a_changed_one_is_not() {
    const MID_RESPELLED: &str =
        r#"{"fields":[{"type":"L","name":"l"}],"name":"M","type":"record"}"#;
    const MID_CHANGED: &str = r#"{"type":"record","name":"M","fields":[{"name":"k","type":"L"}]}"#;
    const LEAF_RESPELLED: &str =
        r#"{"fields":[{"type":"int","name":"x"}],"name":"L","type":"record"}"#;
    const LEAF_CHANGED: &str =
        r#"{"type":"record","name":"L","fields":[{"name":"x","type":"string"}]}"#;
    // (member, its id, numeric spelling, conflict)
    let cases = [
        ("mid", 2, MID_RESPELLED, false),
        ("mid", 2, MID_CHANGED, true),
        ("leaf", 3, LEAF_RESPELLED, false),
        ("leaf", 3, LEAF_CHANGED, true),
    ];
    for (member, id, spelling, conflict) in cases {
        for numeric_first in [true, false] {
            let nodes = vec![root(1, None, CHAIN), mid(2, None), leaf(3, None)];
            let target = nodes.iter().find(|n| n.subject == member).unwrap().clone();
            *target.numeric_text.lock().unwrap() = Some(spelling);
            let server = serve_nodes(nodes).await;
            let reg = client(&server);
            let e = enc(&reg, &root(1, None, CHAIN));
            let case = format!("{member} {} numeric_first={numeric_first}", spelling.len());
            let numeric = format!("id:{id}");
            // The equivalent spelling is readable; a changed one may be refused.
            let read = |r: Result<EncodeSchema, CodecError>| {
                if !conflict {
                    r.unwrap_or_else(|err| panic!("{member} numeric read: {err}"));
                }
            };
            let held = if numeric_first {
                read(resolve(&e, &numeric).await);
                match resolve(&e, "root@1").await {
                    Ok(held) => Some(held),
                    Err(err) => {
                        assert!(conflict, "{case}: {err}");
                        assert_conflict(&err);
                        None
                    }
                }
            } else {
                let held = resolve(&e, "root@1").await.unwrap();
                assert_accepted(&e, &held, &chain_record(), &case);
                read(resolve(&e, &numeric).await);
                Some(held)
            };
            if let Some(held) = held {
                let result = e.encode(&held, &chain_record());
                assert_eq!(result.is_err(), conflict, "{case} held: {result:?}");
                if let Err(err) = result {
                    assert_conflict(&err);
                }
            }
            // A parent compiled now sees the same thing.
            let fresh = enc(&reg, &root(1, None, CHAIN));
            match resolve(&fresh, "root@1").await {
                Ok(held) => {
                    assert!(!conflict, "{case} fresh accepted a changed member");
                    assert_accepted(&fresh, &held, &chain_record(), &case);
                }
                Err(err) => {
                    assert!(conflict, "{case} fresh: {err}");
                    assert_conflict(&err);
                }
            }
        }
    }
}

/// Only x and y, outside the graph, give the sibling IDs a shared GUID.
/// Neither owner certifies a global writer or permanently binds the alias.
#[tokio::test]
async fn provisional_sibling_guids_require_the_same_writer() {
    for (right, value, conflict) in [(RESPELLED, json!(2), false), (CHANGED, json!("2"), true)] {
        for retire in ["x", "y"] {
            let server = serve_nodes(vec![
                json_pair(None),
                json_side("a", 4, None, SIDE),
                json_side("b", 5, None, right),
                json_side("x", 4, Some(GUID_A), SIDE),
                json_side("y", 5, Some(GUID_A), right),
            ])
            .await;
            let reg = client(&server);
            let record = json!({"a":{"x":1},"b":{"x":value}});
            let held = numeric::HeldId::prepare_as(&reg, 1, record, DecodeAs::JsonSchema).await;
            for owner in ["x", "y"] {
                reg.version(&Subject::new(owner), Version::Latest, false)
                    .await
                    .unwrap();
                held.check(owner == "y" && conflict).await;
            }
            reg.delete_version(&Subject::new(retire), Version::Number(1), false)
                .await
                .unwrap();
            held.check(false).await;
        }
    }
}

/// Two subjects whose JSON documents are formatted differently but mean the
/// same are one writer when they share an ID, and also when they share only a
/// GUID; the encodings equal those of identical documents. A changed document
/// is another writer and conflicts in both cases.
#[tokio::test]
async fn sibling_aliases_compare_documents_not_their_formatting() {
    let record = json!({"a": {"x": 1}, "b": {"x": 2}});
    let encode = async |b_text: &'static str,
                        ids: (i32, i32),
                        guids: (Option<&'static str>, Option<&'static str>)| {
        let rt = json_pair(Some(GUID_B));
        let server = serve_nodes(vec![
            rt.clone(),
            json_side("a", ids.0, guids.0, SIDE),
            json_side("b", ids.1, guids.1, b_text),
        ])
        .await;
        let reg = client(&server);
        let e = enc(&reg, &rt);
        match resolve(&e, "root@1").await {
            Ok(held) => Ok(e.encode(&held, &record).map(|out| out.bytes)),
            Err(err) => Err(err),
        }
    };
    // (shared ID, no GUIDs) and (distinct IDs, shared GUID only)
    let shapes = [
        ((4, 4), (None, None)),
        ((4, 5), (Some(GUID_A), Some(GUID_A))),
    ];
    for (ids, guids) in shapes {
        let same = encode(SIDE, ids, guids).await.unwrap().unwrap();
        let respelled = encode(RESPELLED, ids, guids)
            .await
            .unwrap_or_else(|e| panic!("{ids:?}: {e}"))
            .unwrap_or_else(|e| panic!("{ids:?}: {e}"));
        assert_eq!(respelled, same, "{ids:?} {guids:?}");
        match encode(CHANGED, ids, guids).await {
            Err(err) => assert_conflict(&err),
            Ok(Err(err)) => assert_conflict(&err),
            Ok(Ok(_)) => panic!("{ids:?} {guids:?}: a changed document was accepted"),
        }
    }
}
