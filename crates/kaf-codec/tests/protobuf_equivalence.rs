//! Equivalent Protobuf writers compare equal across every registry endpoint,
//! and import preflight sees every dependency kind and ordering.
use std::sync::Arc;

use kaf_codec::registry::{
    NewSchema, Reference, RegistryClient, RegistryConfig, RegistryError, SchemaType,
};
use kaf_codec::{Encoder, EncoderOptions, SchemaSelector, Subject, Version};
use kaf_testkit::registry::{Mock, Route, route, serve};
use serde_json::json;

const GUID: &str = "01010101-0101-0101-0101-010101010101";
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

fn get_as(kind: &str, subject: &str, id: i32, text: &str, refs: &[Reference]) -> Route {
    route(
        "GET",
        &format!("/subjects/{subject}/versions/1"),
        200,
        &json!({"subject":subject,"version":1,"id":id,"schemaType":kind,
            "schema":text,"references":refs})
        .to_string(),
    )
}

fn get(subject: &str, id: i32, text: &str, refs: &[Reference]) -> Route {
    get_as("PROTOBUF", subject, id, text, refs)
}

fn posts(mock: &Mock, prefix: &str) -> usize {
    let requests = mock.recorded.requests.lock().unwrap();
    requests
        .iter()
        .filter(|r| r.starts_with(&format!("POST {prefix}")))
        .count()
}

fn gets(mock: &Mock, path: &str) -> usize {
    let requests = mock.recorded.requests.lock().unwrap();
    requests
        .iter()
        .filter(|r| r.starts_with(&format!("GET {path} ")))
        .count()
}

/// The same two pins spelled in different orders, with exact repeats.
fn spellings() -> Vec<Vec<Reference>> {
    let l = || pin("left.proto", "left", 1);
    let r = || pin("right.proto", "right", 1);
    vec![
        vec![l(), r()],
        vec![r(), l()],
        vec![l(), r(), r()],
        vec![r(), l(), l(), r()],
        vec![
            pin("right.proto", ":.dst:right", 1),
            l(),
            pin("left.proto", ":.dst:left", 1),
        ],
    ]
}

#[tokio::test]
async fn file_lookup_accepts_any_order_and_repeats_between_the_post_and_id_replies() {
    let file = proto(
        ROOT,
        vec![
            pin("left.proto", ":.dst:left", 1),
            pin("right.proto", ":.dst:right", 1),
        ],
    );
    let all = spellings();
    for (i, posted) in all.iter().enumerate() {
        for (j, numeric) in all.iter().enumerate() {
            let reply = |refs: &Vec<Reference>| {
                json!({"subject":":.dst:root","version":1,"id":7,"schemaType":"PROTOBUF",
                    "schema":ROOT,"references":refs})
                .to_string()
            };
            let mock = serve(vec![
                get(":.dst:left", 1, LEFT, &[]),
                get(":.dst:right", 2, RIGHT, &[]),
                route("POST", "/subjects/:.dst:root", 200, &reply(posted)),
                route("GET", "/contexts/.dst/schemas/ids/7", 200, &reply(numeric)),
            ])
            .await;
            let enc = Encoder::new(Arc::new(client(&mock)), EncoderOptions::default());
            let schema = enc
                .from_file(
                    "t",
                    &file,
                    Some(Subject::in_context("root", "dst")),
                    false,
                    false,
                    None,
                )
                .await
                .unwrap_or_else(|e| panic!("post spelling {i}, id spelling {j}: {e}"));
            let encoded = enc.encode(&schema, &json!({"left":{"n":3}})).unwrap();
            assert_eq!(encoded.bytes, [0, 0, 0, 0, 7, 0, 10, 2, 8, 3], "{i}/{j}");
        }
    }
}

#[tokio::test]
async fn each_selector_certifies_the_same_qualified_protobuf_binding_set() {
    let selectors = [
        SchemaSelector::parse("root@1", Some(".dst")).unwrap(),
        SchemaSelector::parse("root", Some(".dst")).unwrap(),
        SchemaSelector::Id(7),
        SchemaSelector::Guid(GUID.parse().unwrap()),
    ];
    let variants = spellings();
    for first in 0..selectors.len() {
        let reply = |offset: usize| {
            let refs = &variants[(first + offset) % variants.len()];
            json!({"subject":":.dst:root", "id":7, "guid":GUID, "version":1,
                "schemaType":"PROTOBUF", "schema":ROOT,"references":refs})
            .to_string()
        };
        let global = format!("/schemas/guids/{GUID}");
        let mock = serve(vec![
            get(":.dst:left", 1, LEFT, &[]),
            get(":.dst:right", 2, RIGHT, &[]),
            route("GET", "/subjects/:.dst:root/versions/1", 200, &reply(0)),
            route(
                "GET",
                "/subjects/:.dst:root/versions/latest",
                200,
                &reply(1),
            ),
            route("GET", "/contexts/.dst/schemas/ids/7", 200, &reply(2)),
            route("GET", &global, 200, &reply(3)),
        ])
        .await;
        let mut config = RegistryConfig::new(&mock.url);
        config.context = ".dst".into();
        let reg = Arc::new(RegistryClient::new(config).unwrap());
        let enc = Encoder::new(reg, EncoderOptions::default());
        // Each endpoint gets a turn establishing the initial writer. Every
        // subsequent selection must reconcile it through the real encoder.
        for selector in selectors.iter().cycle().skip(first).take(selectors.len()) {
            let schema = enc.resolve("t", selector, false, None).await.unwrap();
            assert_eq!(schema.info.guid.as_deref(), Some(GUID));
            let encoded = enc.encode(&schema, &json!({"right":{"s":"x"}})).unwrap();
            assert_eq!(encoded.bytes, [0, 0, 0, 0, 7, 0, 18, 3, 10, 1, 120]);
        }
        assert_eq!(gets(&mock, &global), 1);
        assert_eq!(gets(&mock, "/contexts/.dst/schemas/ids/7"), 1);
    }
}

fn grandchild_graph(shared: bool) -> (NewSchema, Vec<Route>) {
    let leaf = r#"syntax="proto3"; message Leaf {}"#;
    let child = |name: &str, subject: &str| {
        proto(
            &format!(r#"syntax="proto3"; import "leaf.proto"; message {name} {{ Leaf value=1; }}"#),
            vec![pin("leaf.proto", subject, 1)],
        )
    };
    let left = child("Left", "leaf");
    let right = child("Right", if shared { ":.west:leaf" } else { "leaf" });
    let root = proto(
        ROOT,
        vec![
            pin("left.proto", ":.west:left", 1),
            pin("right.proto", ":.east:right", 1),
        ],
    );
    let routes = vec![
        get(":.west:leaf", 1, leaf, &[]),
        get(":.east:leaf", 2, leaf, &[]),
        get(":.west:left", 3, &left.schema, &left.references),
        get(":.east:right", 4, &right.schema, &right.references),
        route(
            "POST",
            "/compatibility/subjects/root/versions/latest",
            200,
            r#"{"is_compatible":true}"#,
        ),
    ];
    (root, routes)
}

#[tokio::test]
async fn compatibility_checks_the_import_tree_before_posting() {
    for shared in [false, true] {
        let (root, routes) = grandchild_graph(shared);
        let mock = serve(routes).await;
        let result = client(&mock)
            .check_compatibility(&Subject::new("root"), Version::Latest, &root, false)
            .await;
        let compat_posts = posts(&mock, "/compatibility/");
        if shared {
            assert!(result.unwrap().is_compatible);
            assert_eq!(compat_posts, 1);
        } else {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("ambiguous Protobuf import"), "{err}");
            assert_eq!(compat_posts, 0);
            assert!(
                mock.recorded
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|r| r.starts_with("GET ")),
                "only dependency reads may precede the conflict"
            );
        }
    }
}

fn assert_conflict(err: &RegistryError, child: &str) {
    assert!(
        matches!(err, RegistryError::WriterConflict(name) if name.contains(child)),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_non_protobuf_dependency_is_rejected_before_any_root_post() {
    let avro = r#"{"type":"record","name":"Left","fields":[]}"#;
    let json_schema = r#"{"type":"object"}"#;
    let root = proto(ROOT, vec![pin("left.proto", "left", 1)]);
    for (kind, text) in [("AVRO", avro), ("JSON", json_schema)] {
        // Fetched from the registry during preflight.
        let mock = serve(vec![get_as(kind, "left", 1, text, &[])]).await;
        let reg = client(&mock);
        let owner = Subject::new("root");
        for err in [
            reg.writer_checks()
                .register(&owner, &root, false)
                .await
                .unwrap_err(),
            reg.writer_checks()
                .lookup(&owner, &root, false)
                .await
                .unwrap_err(),
            reg.check_compatibility(&owner, Version::Latest, &root, false)
                .await
                .unwrap_err(),
        ] {
            assert_conflict(&err, "left");
        }
        assert_eq!(posts(&mock, "/"), 0, "{kind}");

        // Already known to the plan from an earlier registration.
        let mock = serve(vec![route(
            "POST",
            "/subjects/left/versions",
            200,
            r#"{"id":1,"version":1}"#,
        )])
        .await;
        let reg = client(&mock);
        let mut plan = reg.writer_checks();
        let schema_type = if kind == "AVRO" {
            SchemaType::Avro
        } else {
            SchemaType::Json
        };
        plan.register(
            &Subject::new("left"),
            &NewSchema::new(schema_type, text),
            false,
        )
        .await
        .unwrap();
        for err in [
            plan.register(&owner, &root, false).await.unwrap_err(),
            plan.lookup(&owner, &root, false).await.unwrap_err(),
        ] {
            assert_conflict(&err, "left");
        }
        assert_eq!(posts(&mock, "/subjects/root"), 0, "{kind}");
        assert_eq!(posts(&mock, "/compatibility"), 0, "{kind}");
        assert_eq!(gets(&mock, "/subjects/left/versions/1"), 0, "{kind}");
    }
}

const PARENT: &str = r#"syntax="proto3"; import "left.proto"; message Parent { Left left=1; }"#;
const PARENT_NORMALIZED: &str =
    r#"syntax = "proto3"; import "left.proto"; message Parent { Left left = 1; }"#;
const TOP: &str = r#"syntax="proto3"; import "parent.proto"; message Top { Parent p=1; }"#;

fn parent_routes() -> Vec<Route> {
    vec![
        get("left", 1, LEFT, &[]),
        get(
            "parent",
            2,
            PARENT_NORMALIZED,
            &[pin("left.proto", "left", 1)],
        ),
        route(
            "POST",
            "/subjects/parent/versions",
            200,
            r#"{"id":2,"version":1}"#,
        ),
        route(
            "POST",
            "/subjects/left/versions",
            200,
            r#"{"id":1,"version":1}"#,
        ),
        route(
            "POST",
            "/subjects/top/versions",
            200,
            r#"{"id":3,"version":1}"#,
        ),
    ]
}

#[tokio::test]
async fn normalized_child_compiles_against_the_pin_not_a_sibling_alias() {
    let parent = proto(PARENT, vec![pin("left.proto", "left", 1)]);
    let spelled = |left_first: bool| {
        let mut refs = vec![pin("left.proto", "left", 1), pin("alias.proto", "left", 1)];
        if !left_first {
            refs.reverse();
        }
        refs.push(pin("parent.proto", "parent", 1));
        proto(TOP, refs)
    };
    for left_first in [true, false] {
        let mock = serve(parent_routes()).await;
        let reg = client(&mock);
        // The first submission observes the parent as written; the dependency
        // read during Top's preflight returns it normalized.
        reg.writer_checks()
            .register(&Subject::new("parent"), &parent, false)
            .await
            .unwrap();
        let before = gets(&mock, "/subjects/left/versions/1");
        reg.writer_checks()
            .register(&Subject::new("top"), &spelled(left_first), false)
            .await
            .unwrap_or_else(|e| panic!("left first: {left_first}: {e}"));
        // The normalized parent was read, and compiling it needed no extra read
        // of the shared pin.
        assert_eq!(gets(&mock, "/subjects/parent/versions/1"), 1);
        assert!(
            gets(&mock, "/subjects/left/versions/1") - before <= 1,
            "left first: {left_first}"
        );
        assert_eq!(posts(&mock, "/subjects/top/"), 1);
    }
}

#[tokio::test]
async fn pending_normalized_parent_still_reads_children_known_to_the_plan() {
    let left = proto(LEFT, vec![]);
    let parent = proto(PARENT, vec![pin("left.proto", "left", 1)]);
    let top = proto(TOP, vec![pin("parent.proto", "parent", 1)]);
    let mock = serve(parent_routes()).await;
    let reg = client(&mock);
    let mut plan = reg.writer_checks();
    plan.register(&Subject::new("left"), &left, false)
        .await
        .unwrap();
    // A separate plan on the same client submits the parent as written.
    reg.writer_checks()
        .register(&Subject::new("parent"), &parent, false)
        .await
        .unwrap();
    plan.register(&Subject::new("top"), &top, false)
        .await
        .unwrap();
    assert_eq!(posts(&mock, "/subjects/top/"), 1);
}
