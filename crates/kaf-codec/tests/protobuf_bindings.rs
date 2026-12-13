//! A Protobuf import filename denotes one qualified pin across the entire graph.
use std::sync::Arc;

use kaf_codec::protobuf::ProtoSchema;
use kaf_codec::registry::{NewSchema, Reference, RegistryClient, RegistryConfig, SchemaType};
use kaf_codec::{Compiled, Encoder, EncoderOptions, Subject, Version};
use kaf_testkit::registry::{Mock, Route, route, serve};
use serde_json::json;

const LEFT: &str = r#"syntax="proto3"; message Left { int32 n=1; }"#;
const RIGHT: &str = r#"syntax="proto3"; message Right { string s=1; }"#;
const ROOT: &str = r#"syntax="proto3"; import "left.proto"; import "right.proto";
    message Root { Left left=1; Right right=2; }"#;

fn client(mock: &Mock) -> RegistryClient {
    RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap()
}

fn pin(name: &str, subject: &str, version: i32) -> Reference {
    Reference {
        name: name.into(),
        subject: subject.into(),
        version,
    }
}

fn proto(text: &str, references: Vec<Reference>) -> NewSchema {
    NewSchema {
        references,
        ..NewSchema::new(SchemaType::Protobuf, text)
    }
}

fn version_reply(subject: &str, id: i32, schema: &NewSchema) -> String {
    json!({"subject":subject,"version":1,"id":id,"schemaType":"PROTOBUF",
        "schema":schema.schema,"references":schema.references})
    .to_string()
}

fn get(subject: &str, id: i32, schema: &NewSchema) -> Route {
    route(
        "GET",
        &format!("/subjects/{subject}/versions/1"),
        200,
        &version_reply(subject, id, schema),
    )
}

#[tokio::test]
async fn file_lookup_and_id_only_registration_compare_qualified_pins_not_array_order() {
    let file = proto(
        ROOT,
        vec![
            pin("left.proto", ":.dst:left", 1),
            pin("right.proto", ":.dst:right", 1),
        ],
    );
    for register in [false, true] {
        for (subject, version) in [("left", 1), (":.:left", 1), ("left", 2)] {
            let refs = [
                pin("right.proto", "right", 1),
                pin("left.proto", subject, version),
            ];
            let returned = json!({"subject":":.dst:root","version":1,"id":7,
                "schemaType":"PROTOBUF","schema":ROOT,"references":refs})
            .to_string();
            let mock = serve(vec![
                get(":.dst:left", 1, &proto(LEFT, vec![])),
                get(":.dst:right", 2, &proto(RIGHT, vec![])),
                if register {
                    route("POST", "/subjects/:.dst:root/versions", 200, r#"{"id":7}"#)
                } else {
                    route("POST", "/subjects/:.dst:root", 200, &returned)
                },
                route("GET", "/contexts/.dst/schemas/ids/7", 200, &returned),
            ])
            .await;
            let enc = Encoder::new(Arc::new(client(&mock)), EncoderOptions::default());
            let result = enc
                .from_file(
                    "t",
                    &file,
                    Some(Subject::in_context("root", "dst")),
                    register,
                    false,
                    None,
                )
                .await;
            if subject == "left" && version == 1 {
                let encoded = enc
                    .encode(&result.unwrap(), &json!({"left":{"n":3}}))
                    .unwrap();
                assert_eq!(encoded.bytes, [0, 0, 0, 0, 7, 0, 10, 2, 8, 3]);
                assert_eq!(mock.recorded.requests.lock().unwrap().len(), 4);
            } else {
                let err = result.unwrap_err().to_string();
                assert!(err.contains("conflicting writer"), "{err}");
            }
        }
    }
}

#[tokio::test]
async fn conflicting_direct_imports_are_never_posted() {
    let mock = serve(vec![]).await;
    let reg = client(&mock);
    let owner = Subject::in_context("owner", "dst");
    for (subject, version) in [("right", 1), (":.:left", 1), ("left", 2)] {
        let mut schema = proto(
            ROOT,
            vec![
                pin("left.proto", ":.dst:left", 1),
                pin("left.proto", subject, version),
            ],
        );
        for _ in 0..2 {
            for err in [
                reg.lookup(&owner, &schema, false).await.unwrap_err(),
                reg.register(&owner, &schema, false).await.unwrap_err(),
                reg.check_compatibility(&owner, Version::Latest, &schema, false)
                    .await
                    .unwrap_err(),
            ] {
                assert!(
                    err.to_string().contains("ambiguous Protobuf import"),
                    "{err}"
                );
            }
            schema.references.reverse();
        }
    }
    assert!(mock.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn repeated_qualified_pins_coalesce_but_distinct_aliases_survive() {
    let source = r#"syntax="proto3"; import "left.proto"; message Root { Left left=1; }"#;
    let refs = vec![
        pin("alias.proto", "left", 1),
        pin("left.proto", "left", 1),
        pin("left.proto", ":.dst:left", 1),
    ];
    let mock = serve(vec![
        get(":.dst:left", 1, &proto(LEFT, vec![])),
        route(
            "POST",
            "/subjects/:.dst:root",
            200,
            &json!({"subject":":.dst:root","version":1,"id":7,"schemaType":"PROTOBUF",
                "schema":source,"references":refs[..2]})
            .to_string(),
        ),
    ])
    .await;
    let reg = client(&mock);
    let mut resolved = reg.resolve_references(&refs, ".dst").await.unwrap();
    assert_eq!(resolved.len(), 2);
    Compiled::compile(SchemaType::Protobuf, source, &resolved, "root").unwrap();
    reg.lookup(
        &Subject::in_context("root", "dst"),
        &proto(source, refs),
        false,
    )
    .await
    .unwrap();
    assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);

    // Public compile callers need not come through the registry walker.
    resolved[0].name = "left.proto".into();
    resolved[0].subject = Subject::new("other");
    assert!(Compiled::compile(SchemaType::Protobuf, source, &resolved, "root").is_err());
    let mut raw = vec![
        ("left.proto".into(), LEFT.into()),
        ("left.proto".into(), LEFT.into()),
    ];
    ProtoSchema::compile(source, &raw).unwrap();
    raw[0].1 = RIGHT.into();
    assert!(ProtoSchema::compile(source, &raw).is_err());
}

#[tokio::test]
async fn common_grandchild_names_are_checked_across_imports_before_post() {
    // Each child is valid alone. Both use the same local leaf name and text;
    // the owner context determines whether their pins agree in the root.
    let leaf = proto(r#"syntax="proto3"; message Leaf {}"#, vec![]);
    let child = |name, subject| {
        proto(
            &format!(r#"syntax="proto3"; import "leaf.proto"; message {name} {{ Leaf value=1; }}"#),
            vec![pin("leaf.proto", subject, 1)],
        )
    };
    let left = child("Left", "leaf");
    let root = proto(
        ROOT,
        vec![
            pin("left.proto", ":.west:left", 1),
            pin("right.proto", ":.east:right", 1),
        ],
    );
    for known in [false, true] {
        for shared in [false, true] {
            let right = child("Right", if shared { ":.west:leaf" } else { "leaf" });
            let deps = [
                (":.west:leaf", 1, &leaf),
                (":.east:leaf", 2, &leaf),
                (":.west:left", 3, &left),
                (":.east:right", 4, &right),
            ];
            let mut routes = vec![route("POST", "/subjects/root/versions", 200, r#"{"id":7}"#)];
            for (name, id, schema) in deps {
                routes.push(if known {
                    route(
                        "POST",
                        &format!("/subjects/{name}/versions"),
                        200,
                        &json!({"id":id,"version":1}).to_string(),
                    )
                } else {
                    get(name, id, schema)
                });
            }
            let mock = serve(routes).await;
            let reg = client(&mock);
            let mut plan = reg.writer_checks();
            if known {
                for (name, _, schema) in deps {
                    plan.register(&Subject::parse(name, None), schema, false)
                        .await
                        .unwrap();
                }
            }
            let result = plan.register(&Subject::new("root"), &root, false).await;
            if shared {
                result.unwrap();
            } else {
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains("ambiguous Protobuf import"),
                    "{err}"
                );
            }
            if !known {
                let resolved = reg.resolve_references(&root.references, ".").await;
                if shared {
                    let refs = resolved.unwrap();
                    assert_eq!(refs.len(), 3);
                    Compiled::compile(SchemaType::Protobuf, ROOT, &refs, "root").unwrap();
                } else {
                    assert!(
                        resolved
                            .unwrap_err()
                            .to_string()
                            .contains("ambiguous Protobuf import")
                    );
                }
            }
            let requests = mock.recorded.requests.lock().unwrap();
            assert_eq!(
                requests.iter().filter(|r| r.starts_with("GET ")).count(),
                if known {
                    0
                } else if shared {
                    3
                } else {
                    4
                }
            );
            assert_eq!(
                requests
                    .iter()
                    .any(|r| r.starts_with("POST /subjects/root/")),
                shared
            );
        }
    }
}

#[tokio::test]
async fn parent_preflight_uses_verified_post_bindings() {
    assert_stored_protobuf_budget(false).await;
}

#[tokio::test]
async fn parent_preflight_uses_numbered_get_bindings() {
    assert_stored_protobuf_budget(true).await;
}

async fn assert_stored_protobuf_budget(cached_get: bool) {
    const ROOT_POST: &str = "/subjects/root/versions";
    const EDGE_LIMIT: usize = 1024;
    let (middle, root) = (Subject::new("middle"), Subject::new("root"));
    let parent = proto(
        r#"syntax="proto3"; import "middle.proto"; message Root { Middle mid=1; }"#,
        vec![pin("middle.proto", "middle", 1)],
    );
    for (submitted_edges, stored_edges) in [(1, EDGE_LIMIT), (EDGE_LIMIT, 1)] {
        let middle_file = |edges| {
            proto(
                r#"syntax="proto3"; import "left.proto"; message Middle { Left leaf=1; }"#,
                vec![pin("left.proto", "left", 1); edges],
            )
        };
        let submitted = middle_file(submitted_edges);
        let stored = middle_file(stored_edges);
        // Either the registration itself discloses the stored binding list,
        // or a numbered GET supersedes an echo of the submission.
        let post = if cached_get { &submitted } else { &stored };
        let mock = serve(vec![
            get("left", 1, &proto(LEFT, vec![])),
            get("middle", 2, &stored),
            route(
                "POST",
                "/subjects/middle/versions",
                200,
                &version_reply("middle", 2, post),
            ),
            route("POST", ROOT_POST, 200, r#"{"id":3,"version":1}"#),
        ])
        .await;
        let reg = client(&mock);
        let mut plan = reg.writer_checks();
        assert_eq!(
            plan.register(&middle, &submitted, false).await.unwrap().id,
            2
        );
        if cached_get {
            let get = reg
                .version(&middle, Version::Number(1), false)
                .await
                .unwrap();
            assert_eq!(get.references.len(), stored_edges);
        }
        let count_gets = || {
            mock.recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.starts_with("GET "))
                .count()
        };
        assert_eq!(count_gets(), 1 + usize::from(cached_get));
        let fresh = client(&mock);
        for (reused, mut plan) in [(false, fresh.writer_checks()), (true, plan)] {
            let why = format!(
                "reused={reused} cached_get={cached_get} {submitted_edges}->{stored_edges}"
            );
            let before = count_gets();
            let posts = mock.recorded.count("POST", ROOT_POST);
            let result = plan.register(&root, &parent, false).await;
            if stored_edges == 1 {
                assert_eq!(result.unwrap_or_else(|e| panic!("{why}: {e:?}")).id, 3);
                assert_eq!(mock.recorded.count("POST", ROOT_POST), posts + 1, "{why}");
            } else {
                assert!(
                    matches!(&result, Err(kaf_codec::RegistryError::WriterReference(source))
                    if matches!(source.as_ref(), kaf_codec::RegistryError::ReferenceLimit)),
                    "{why}: {result:?}"
                );
                assert_eq!(mock.recorded.count("POST", ROOT_POST), posts, "{why}");
            }
            if reused {
                assert_eq!(count_gets(), before, "{why}");
            }
        }
    }
}

fn layer(name: &str, child: &str, child_type: &str, edges: usize) -> NewSchema {
    let import = format!("{child}.proto");
    proto(
        &format!(r#"syntax="proto3"; import "{import}"; message {name} {{ {child_type} v=1; }}"#),
        vec![pin(&import, child, 1); edges],
    )
}

fn register(subject: &str, id: i32, schema: &NewSchema) -> Route {
    route(
        "POST",
        &format!("/subjects/{subject}/versions"),
        200,
        &version_reply(subject, id, schema),
    )
}

async fn assert_root_budget(
    mut plan: kaf_codec::registry::WriterChecks<'_>,
    mock: &Mock,
    root: &NewSchema,
    allowed: bool,
    case: &str,
) {
    use kaf_codec::RegistryError;
    let result = plan.register(&Subject::new("root"), root, false).await;
    if allowed {
        assert_eq!(result.unwrap_or_else(|e| panic!("{case}: {e:?}")).id, 4);
    } else {
        assert!(
            matches!(&result, Err(RegistryError::WriterReference(source))
            if matches!(source.as_ref(), RegistryError::ReferenceLimit)),
            "{case}: {result:?}"
        );
    }
    assert_eq!(
        mock.recorded.count("POST", "/subjects/root/versions"),
        usize::from(allowed),
        "{case}"
    );
}

#[tokio::test]
async fn shared_subtree_budget_with_a_known_sibling_first() {
    assert_shared_subtree_budget(false, MiddleRead::Cached).await;
}

#[tokio::test]
async fn shared_subtree_budget_with_a_normalized_sibling_first() {
    assert_shared_subtree_budget(true, MiddleRead::Cached).await;
}

#[tokio::test]
async fn shared_subtree_budget_materializes_an_unread_numbered_sibling() {
    for middle in [MiddleRead::Matching, MiddleRead::Changed] {
        assert_shared_subtree_budget(false, middle).await;
    }
}

#[tokio::test]
async fn shared_subtree_budget_materializes_a_skipped_descendant_of_a_fetched_sibling() {
    for wrapper_first in [false, true] {
        assert_shared_subtree_budget(wrapper_first, MiddleRead::External).await;
        assert_shared_subtree_budget(wrapper_first, MiddleRead::ExternalChangedLeaf).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum MiddleRead {
    Cached,
    Matching,
    Changed,
    External,
    ExternalChangedLeaf,
}

async fn assert_shared_subtree_budget(wrapper_first: bool, mode: MiddleRead) {
    let mut parent = proto(
        r#"syntax="proto3"; import "middle.proto"; import "wrapper.proto";
           message Root { Middle mid=1; Wrapper wrapped=2; }"#,
        vec![
            pin("middle.proto", "middle", 1),
            pin("wrapper.proto", "wrapper", 1),
        ],
    );
    if wrapper_first {
        parent.references.reverse();
    }
    // Two root edges, one wrapper edge, and one shared list of leaf edges.
    let cases: &[(usize, bool)] = match mode {
        MiddleRead::Cached | MiddleRead::External => &[(1024 - 3 + 1, false), (1024 - 3, true)],
        MiddleRead::Matching | MiddleRead::Changed | MiddleRead::ExternalChangedLeaf => {
            &[(1, true)]
        }
    };
    for &(stored_edges, within_budget) in cases {
        let external = matches!(mode, MiddleRead::External | MiddleRead::ExternalChangedLeaf);
        let leaf = proto(LEFT, vec![]);
        let mut stored_leaf = leaf.clone();
        if mode == MiddleRead::ExternalChangedLeaf {
            stored_leaf.schema = LEFT.replace("n=1", "n=2");
        }
        let submitted = layer("Middle", "left", "Left", 1);
        let mut stored = layer("Middle", "left", "Left", stored_edges);
        if mode == MiddleRead::Changed {
            stored.schema = stored.schema.replace("v=1", "v=2");
        }
        let latest = layer("Wrapper", "middle", "Middle", 1);
        let mut numbered = latest.clone();
        numbered.schema.push('\n');
        let mock = serve(vec![
            register("left", 1, &leaf),
            get("left", 1, &stored_leaf),
            register("middle", 2, &submitted),
            get("middle", 2, &stored),
            route(
                "GET",
                "/subjects/wrapper/versions/latest",
                200,
                &version_reply("wrapper", 3, &latest),
            ),
            get("wrapper", 3, &numbered),
            register("root", 4, &parent),
        ])
        .await;
        let reg = client(&mock);
        let mut plan = reg.writer_checks();
        let middle = Subject::new("middle");
        const LEFT_GET: &str = "/subjects/left/versions/1";
        if external {
            // Preflight must GET Middle, but may skip its POST-only child
            // until Wrapper's two spellings require the complete subtree.
            plan.register(&Subject::new("left"), &leaf, false)
                .await
                .unwrap();
            assert_eq!(mock.recorded.count("GET", LEFT_GET), 0);
        } else {
            plan.register(&middle, &submitted, false).await.unwrap();
        }
        const MIDDLE_GET: &str = "/subjects/middle/versions/1";
        if mode == MiddleRead::Cached {
            assert_eq!(
                reg.version(&middle, Version::Number(1), false)
                    .await
                    .unwrap()
                    .references
                    .len(),
                stored_edges
            );
        }
        assert_eq!(
            mock.recorded.count("GET", MIDDLE_GET),
            usize::from(mode == MiddleRead::Cached)
        );
        reg.version(&Subject::new("wrapper"), Version::Latest, false)
            .await
            .unwrap();
        assert_eq!(
            mock.recorded.count("GET", "/subjects/wrapper/versions/1"),
            0
        );
        let case = format!("wrapper_first={wrapper_first} stored_edges={stored_edges} {mode:?}");
        if matches!(mode, MiddleRead::Changed | MiddleRead::ExternalChangedLeaf) {
            let conflict = if external { "left@1" } else { "middle@1" };
            let result = plan.register(&Subject::new("root"), &parent, false).await;
            assert!(
                matches!(&result, Err(kaf_codec::RegistryError::WriterConflict(name)) if name == conflict),
                "{case}: {result:?}"
            );
            assert_eq!(
                mock.recorded.count("POST", "/subjects/root/versions"),
                0,
                "{case}"
            );
        } else {
            assert_root_budget(plan, &mock, &parent, within_budget, &case).await;
        }
        assert_eq!(
            mock.recorded.count("GET", "/subjects/wrapper/versions/1"),
            1,
            "{case}"
        );
        assert_eq!(mock.recorded.count("GET", MIDDLE_GET), 1, "{case}");
        assert_eq!(
            mock.recorded.count("GET", LEFT_GET),
            usize::from(!external || within_budget),
            "{case}"
        );
    }
}

#[tokio::test]
async fn numeric_alias_budget_uses_disclosed_edges_and_the_refreshed_child() {
    let (lower, middle) = (Subject::new("lower"), Subject::new("middle"));
    let parent = proto(
        r#"syntax="proto3"; import "lower.proto"; import "middle.proto";
           message Root { Lower lower=1; Middle mid=2; }"#,
        vec![
            pin("lower.proto", "lower", 1),
            pin("middle.proto", "middle", 1),
        ],
    );
    // At submission the two lists have exactly 1,024 edges. A later
    // numeric spelling forces compilation. Shrink the lower list too:
    // even when Middle comes first it needs the refreshed descendant.
    for (initial, stored_edges, allowed) in [
        (1, 1021, false),
        (1, 1020, true),
        (1, 1, true),
        (1023, 1020, true),
    ] {
        let mut parent = parent.clone();
        if initial > 1 {
            parent.references.reverse();
        }
        let initial_child = layer("Lower", "left", "Left", initial);
        let refreshed_child = layer("Lower", "left", "Left", 2);
        let submitted = layer("Middle", "lower", "Lower", 1024 - initial);
        let stored = layer("Middle", "lower", "Lower", stored_edges);
        let mut numeric = stored.clone();
        numeric.schema.push('\n');
        let mock = serve(vec![
            get("left", 1, &proto(LEFT, vec![])),
            register("lower", 2, &initial_child),
            get("lower", 2, &refreshed_child),
            register("middle", 3, &stored),
            route(
                "GET",
                "/schemas/ids/3",
                200,
                &version_reply("middle", 3, &numeric),
            ),
            register("root", 4, &parent),
        ])
        .await;
        let reg = client(&mock);
        let mut plan = reg.writer_checks();
        plan.register(&lower, &initial_child, false).await.unwrap();
        plan.register(&middle, &submitted, false).await.unwrap();
        assert_eq!(
            reg.version(&lower, Version::Number(1), false)
                .await
                .unwrap()
                .references
                .len(),
            2
        );
        assert_eq!(
            reg.schema_by_id(".", 3).await.unwrap().schema,
            numeric.schema
        );
        assert_root_budget(
            plan,
            &mock,
            &parent,
            allowed,
            &format!("initial={initial} stored_edges={stored_edges}"),
        )
        .await;
        assert_eq!(mock.recorded.count("GET", "/subjects/lower/versions/1"), 1);
        assert_eq!(mock.recorded.count("GET", "/subjects/middle/versions/1"), 0);
        assert_eq!(mock.recorded.count("GET", "/schemas/ids/3"), 1);
    }
}

#[tokio::test]
async fn coherent_alias_budget_for_external_middle_with_a_skipped_child() {
    assert_coherent_alias_budget(false, 1021, false).await;
    assert_coherent_alias_budget(false, 1020, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coherent_alias_budget_for_guid_enrichment_during_a_post() {
    assert_coherent_alias_budget(true, 1020, true).await;
}

async fn assert_coherent_alias_budget(held: bool, new_lower_edges: usize, allowed: bool) {
    use kaf_testkit::registry::{response_gate, serve_with};

    const ROOT_POST: &str = "/subjects/root/versions";
    const MIDDLE_GET: &str = "/subjects/middle/versions/1";
    const GUID: &str = "01010101-0101-0101-0101-010101010101";
    let (lower, middle, root) = (
        Subject::new("lower"),
        Subject::new("middle"),
        Subject::new("root"),
    );
    // Initially Root has 1 + 1 + 1022 edges. The revised Middle adds two
    // edges. Removing two from Lower keeps the total at 1024. Removing
    // only one must fail before POST, not during alias compilation.
    let old_lower = layer("Lower", "left", "Left", 1022);
    let new_lower = layer("Lower", "left", "Left", new_lower_edges);
    let old_middle = layer("Middle", "lower", "Lower", 1);
    let new_middle = layer("Middle", "lower", "Lower", 3);
    let parent = layer("Root", "middle", "Middle", 1);
    let numeric = json!({"schemaType":"PROTOBUF", "schema":format!("{}\n", new_middle.schema),
        "references":new_middle.references, "guid":GUID});
    let routes = [
        get("left", 1, &proto(LEFT, vec![])),
        register("lower", 2, &old_lower),
        get("lower", 2, &new_lower),
        register("middle", 3, &old_middle),
        get("middle", 3, &new_middle),
        route("GET", "/schemas/ids/3", 200, &numeric.to_string()),
        register("root", 4, &parent),
    ];
    let (gate, hold) = response_gate();
    let mock = serve_with(move |method, path, _, _| {
        if held && method == "POST" && path == ROOT_POST {
            hold();
        }
        routes
            .iter()
            .find(|r| r.method == method && r.path == path)
            .and_then(|r| r.responses.front())
            .cloned()
            .unwrap_or_else(|| (404, "{}".into(), vec![]))
    })
    .await;
    let reg = client(&mock);
    let mut plan = reg.writer_checks();
    plan.register(&lower, &old_lower, false).await.unwrap();
    let refresh = async {
        assert_eq!(
            reg.version(&lower, Version::Number(1), false)
                .await
                .unwrap()
                .references
                .len(),
            new_lower_edges
        );
        if held {
            assert_eq!(
                reg.version(&middle, Version::Number(1), false)
                    .await
                    .unwrap()
                    .references
                    .len(),
                3
            );
        }
        assert_eq!(
            reg.schema_by_id(".", 3).await.unwrap().guid.as_deref(),
            Some(GUID)
        );
    };
    if held {
        plan.register(&middle, &old_middle, false).await.unwrap();
        let mut post = Box::pin(plan.register(&root, &parent, false));
        tokio::select! {
            done = &mut post => panic!("finished before the registry observed Root: {done:?}"),
            () = gate.started() => {}
        }
        assert_eq!(mock.recorded.count("GET", MIDDLE_GET), 0);
        refresh.await;
        gate.release();
        assert_eq!(post.await.unwrap().id, 4);
        assert_eq!(mock.recorded.count("POST", ROOT_POST), 1);
    } else {
        refresh.await;
        assert_eq!(mock.recorded.count("GET", MIDDLE_GET), 0);
        assert_root_budget(
            plan,
            &mock,
            &parent,
            allowed,
            &format!("refreshed Lower edges={new_lower_edges}"),
        )
        .await;
    }
    assert_eq!(mock.recorded.count("GET", MIDDLE_GET), 1);
    assert_eq!(mock.recorded.count("GET", "/subjects/lower/versions/1"), 1);
    assert_eq!(mock.recorded.count("GET", "/schemas/ids/3"), 1);
}
