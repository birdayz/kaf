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

fn get(subject: &str, id: i32, schema: &NewSchema) -> Route {
    route(
        "GET",
        &format!("/subjects/{subject}/versions/1"),
        200,
        &json!({"subject":subject,"version":1,"id":id,"schemaType":"PROTOBUF",
            "schema":schema.schema,"references":schema.references})
        .to_string(),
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
