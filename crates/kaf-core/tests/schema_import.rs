//! Import must not rewrite a reference to a disputed destination pin.

use std::fs;

use kaf_codec::registry::{RegistryClient, RegistryConfig};
use kaf_core::schema_transfer::{TransferError, import};
use kaf_testkit::registry::{Mock, route, serve};
use serde_json::{Value, json};
use tempfile::TempDir;

const LOOKUP: &str = "/subjects/:.dst:dep";
const REGISTER: &str = "/subjects/:.dst:dep/versions";
const PARENT: &str = "/subjects/:.dst:parent";
const GUID: &str = "face0000-0000-0000-0000-000000000001";
const OTHER: &str = "face0000-0000-0000-0000-000000000002";
const SCHEMA: &str = r#"{"$ref":"urn:base"}"#;
const CHANGED: &str = r#"{"type":"number","title":"private-title"}"#;

fn backup(n: i32, last: &str) -> TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::create_dir(dir.join("dep")).unwrap();
    fs::create_dir(dir.join("parent")).unwrap();
    for version in 1..=n {
        let dep = json!({
            "subject":"dep", "version":version, "id":10+version, "schema_type":"json",
            "schema":if version == n { last } else { SCHEMA },
            "references":[{"name":"urn:base", "subject":"base", "version":1}],
            "metadata":{"properties":{"note":format!("private-{version}")}}
        });
        fs::write(dir.join(format!("dep/v{version}.json")), dep.to_string()).unwrap();
    }
    let parent = json!({
        "subject":"parent", "version":1, "id":99, "schema_type":"json",
        "schema":r#"{"$ref":"urn:dep"}"#,
        "references":[{"name":"urn:dep", "subject":"dep", "version":n}]
    });
    fs::write(dir.join("parent/v1.json"), parent.to_string()).unwrap();
    tmp
}

fn found() -> Value {
    // Equivalent JSON and a relative reference in the destination context.
    json!({
        "subject":":.dst:dep", "id":7, "version":5, "guid":GUID,
        "schemaType":"JSON", "schema":r#"{ "$ref": "urn:base" }"#,
        "references":[{"name":"urn:base", "subject":"base", "version":1}]
    })
}

fn client(mock: &Mock) -> RegistryClient {
    RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap()
}

fn requests(mock: &Mock, paths: &[&str]) -> Vec<Value> {
    let reqs = mock.recorded.requests.lock().unwrap();
    assert_eq!(reqs.len(), paths.len(), "{reqs:?}");
    reqs.iter()
        .zip(paths)
        .map(|(req, path)| {
            assert!(req.starts_with(&format!("POST {path} ")), "{req}");
            let body: Value = serde_json::from_str(req.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body["schemaType"], "JSON");
            if !path.starts_with(PARENT) {
                assert_eq!(
                    body["references"],
                    json!([{"name":"urn:base", "subject":":.dst:base", "version":1}])
                );
            }
            body
        })
        .collect()
}

#[tokio::test]
async fn import_checks_all_source_pins_before_preview_or_registration() {
    const REGISTER_PARENT: &str = "/subjects/:.dst:parent/versions";
    let mut cases = vec![(1, 1, 3)];
    for bad in [0, -1, -2] {
        // Bad external pin after a planned dependency, bad source row,
        // and a bad pin that remapping the dependency could otherwise hide.
        cases.extend([(1, 1, bad), (1, bad, 3), (bad, 1, 3)]);
    }
    for (dep, parent, external) in cases {
        let tmp = backup(1, SCHEMA);
        let path = tmp.path().join("dep/v1.json");
        let mut child: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        child["version"] = json!(dep);
        fs::write(path, child.to_string()).unwrap();
        let row = json!({
            "subject":"parent", "version":parent, "id":99, "schema_type":"json",
            "schema":r#"{"allOf":[{"$ref":"urn:dep"},{"$ref":"urn:external"}]}"#,
            "references":[{"name":"urn:dep","subject":"dep","version":dep},
                          {"name":"urn:external","subject":"external","version":external}]
        });
        fs::write(tmp.path().join("parent/v1.json"), row.to_string()).unwrap();
        // Deleted history is not part of the active import plan.
        child["deleted"] = json!(true);
        child["version"] = json!(0);
        child["references"][0]["version"] = json!(-1);
        fs::write(tmp.path().join("dep/v0.json"), child.to_string()).unwrap();
        for dry_run in [true, false] {
            let mock = serve(vec![
                route("POST", LOOKUP, 404, r#"{"error_code":40403}"#),
                route("POST", REGISTER, 200, &found().to_string()),
                route("POST", PARENT, 404, r#"{"error_code":40403}"#),
                route("POST", REGISTER_PARENT, 200, r#"{"id":9,"version":2}"#),
            ])
            .await;
            let result = import(&client(&mock), Some("dst"), tmp.path(), dry_run).await;
            if (dep, parent, external) != (1, 1, 3) {
                assert!(
                    mock.recorded.requests.lock().unwrap().is_empty(),
                    "dep={dep}, parent={parent}, external={external}, dry_run={dry_run}"
                );
                let err = result.unwrap_err();
                assert!(
                    matches!(err, TransferError::Invalid(ref msg) if msg.contains("positive")),
                    "{err}"
                );
                assert!(!err.to_string().contains("private-"));
                continue;
            }
            let rows = result.unwrap();
            assert_eq!(rows.len(), 2);
            if dry_run {
                assert!(rows.iter().all(|r| r.status == "would-register"));
                requests(&mock, &[LOOKUP]);
            } else {
                assert!(rows.iter().all(|r| r.status == "registered"));
                let bodies = requests(&mock, &[LOOKUP, REGISTER, PARENT, REGISTER_PARENT]);
                let refs = json!([{"name":"urn:dep","subject":":.dst:dep","version":5},
                                  {"name":"urn:external","subject":":.dst:external","version":3}]);
                assert_eq!(bodies[2]["references"], refs);
                assert_eq!(bodies[3]["references"], refs);
            }
        }
    }
}

#[tokio::test]
async fn a_root_relative_rewrite_is_unsafe_for_a_relocated_dependency() {
    // Under dir/mid.json, leaf.json selects the integer writer, not the
    // string at /leaf.json. Without a parent both spellings select /leaf.json.
    let tmp = tempfile::tempdir().unwrap();
    let refs = json!([
        {"name":"/dir/leaf.json", "subject":"integer", "version":1},
        {"name":"/leaf.json", "subject":"string", "version":1}
    ]);
    let mid = json!({
        "subject":":.src:mid", "version":1, "id":8, "schema_type":"json",
        "schema":r#"{"$ref":"leaf.json"}"#, "references":refs
    });
    let parent = json!({
        "subject":":.src:parent", "version":1, "id":9, "schema_type":"json",
        "schema":r#"{"$ref":"dir/mid.json"}"#,
        "references":[{"name":"dir/mid.json", "subject":"mid", "version":1}]
    });
    let returned = json!({
        "subject":":.dst:mid", "version":5, "id":11, "schemaType":"JSON",
        "schema":r#"{"$ref":"/leaf.json"}"#, "references":refs
    });
    let save = |subject, row: &Value| {
        let dir = tmp.path().join(subject);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("v1.json"), row.to_string()).unwrap();
    };
    save("mid", &mid);
    let lookup = "/subjects/:.dst:mid";
    let mock = serve(vec![route("POST", lookup, 200, &returned.to_string())]).await;
    let rows = import(&client(&mock), Some(".dst"), tmp.path(), false)
        .await
        .unwrap();
    assert_eq!(rows[0].version, Some(5));
    save("parent", &parent);
    for register in [false, true] {
        let routes = if register {
            vec![
                route("POST", lookup, 404, r#"{"error_code":40403}"#),
                route(
                    "POST",
                    &format!("{lookup}/versions"),
                    200,
                    &returned.to_string(),
                ),
            ]
        } else {
            vec![route("POST", lookup, 200, &returned.to_string())]
        };
        let mock = serve(routes).await;
        let err = import(&client(&mock), Some(".dst"), tmp.path(), false)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("conflicting writers for destination :.dst:mid@5"),
            "{err}"
        );
        let reqs = mock.recorded.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1 + usize::from(register), "{reqs:?}");
        assert!(
            reqs.iter()
                .all(|r| r.starts_with(&format!("POST {lookup}"))),
            "{reqs:?}"
        );
    }

    // A registration can supply the destination version without the writer.
    // The parent must not even be looked up until that exact pin is verified.
    let mut formatted = returned.clone();
    formatted["schema"] = json!(r#"{ "$ref": "leaf.json" }"#);
    let remapped = json!([{"name":"dir/mid.json","subject":":.dst:mid","version":5}]);
    for (status, document, portable) in [
        (200, returned, false),
        (
            403,
            json!({"error_code":40301,"message":"private-contract"}),
            false,
        ),
        (200, formatted, true),
    ] {
        let mock = serve(vec![
            route("POST", lookup, 404, r#"{"error_code":40403}"#),
            route(
                "POST",
                &format!("{lookup}/versions"),
                200,
                r#"{"id":11,"version":5}"#,
            ),
            route(
                "GET",
                &format!("{lookup}/versions/5"),
                status,
                &document.to_string(),
            ),
            route(
                "POST",
                PARENT,
                200,
                &json!({"subject":":.dst:parent","version":2,"id":12,
                "schemaType":"JSON","schema":parent["schema"],"references":remapped})
                .to_string(),
            ),
        ])
        .await;
        let result = import(&client(&mock), Some(".dst"), tmp.path(), false).await;
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 3 + usize::from(portable), "{requests:?}");
        assert!(requests[0].starts_with(&format!("POST {lookup} ")));
        assert!(requests[1].starts_with(&format!("POST {lookup}/versions ")));
        assert!(requests[2].starts_with(&format!("GET {lookup}/versions/5 ")));
        if portable {
            let rows = result.unwrap();
            assert_eq!(rows[0].version, Some(5));
            assert_eq!(rows[1].version, Some(2));
            assert!(requests[3].starts_with(&format!("POST {PARENT} ")));
            let body: Value =
                serde_json::from_str(requests[3].split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body["references"], remapped);
        } else {
            let err = result.unwrap_err();
            assert!(!format!("{err:?}").contains("private-contract"));
            let expected = if status == 403 {
                "403"
            } else {
                "conflicting writers for destination :.dst:mid@5"
            };
            assert!(err.to_string().contains(expected), "{err}");
        }
    }
}

#[tokio::test]
async fn even_the_first_lookup_registration_or_recovery_must_bind_the_submitted_writer() {
    let tmp = backup(1, SCHEMA);
    for (field, value) in [
        ("schema", json!(CHANGED)),
        ("guid", json!("private-malformed-guid")),
        (
            "references",
            json!([{"name":"urn:base","subject":":.:base","version":1}]),
        ),
    ] {
        let mut reply = found();
        reply[field] = value;
        let body = reply.to_string();
        for (register, recovery) in [(false, false), (true, false), (true, true)] {
            let mut paths = vec![LOOKUP];
            let mut routes = vec![];
            if register {
                paths.push(REGISTER);
                let mut lookup = route("POST", LOOKUP, 404, r#"{"error_code":40403}"#);
                if recovery {
                    paths.push(LOOKUP);
                    lookup.responses.push_back((200, body.clone(), vec![]));
                }
                routes.push(lookup);
                routes.push(route(
                    "POST",
                    REGISTER,
                    200,
                    if recovery { r#"{"id":7}"# } else { &body },
                ));
            } else {
                routes.push(route("POST", LOOKUP, 200, &body));
            }
            let mock = serve(routes).await;
            let err = import(&client(&mock), Some("dst"), tmp.path(), false)
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("conflicting writers for destination :.dst:dep@5"),
                "{err}"
            );
            assert!(!format!("{err:?}").contains("private-"));
            requests(&mock, &paths);
        }
    }
}

#[tokio::test]
async fn binding_order_is_incidental_but_import_names_are_not() {
    let tmp = backup(1, SCHEMA);
    let path = tmp.path().join("dep/v1.json");
    let mut entry: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    entry["references"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"urn:two","subject":"two","version":2}));
    fs::write(path, entry.to_string()).unwrap();
    for name in ["urn:two", "urn:changed"] {
        let mut reply = found();
        reply["references"] = json!([
            {"name":name,"subject":"two","version":2},
            {"name":"urn:base","subject":"base","version":1}
        ]);
        let mock = serve(vec![
            route("POST", LOOKUP, 200, &reply.to_string()),
            route("POST", PARENT, 404, r#"{"error_code":40401}"#),
        ])
        .await;
        let result = import(&client(&mock), Some("dst"), tmp.path(), true).await;
        let reqs = mock.recorded.requests.lock().unwrap();
        assert!(reqs[0].starts_with(&format!("POST {LOOKUP} ")));
        if name == "urn:two" {
            assert_eq!(result.unwrap()[1].status, "would-register");
            assert_eq!(reqs.len(), 2);
            assert!(reqs[1].starts_with(&format!("POST {PARENT} ")));
            let body: Value =
                serde_json::from_str(reqs[1].split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body["references"][0]["version"], 5);
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("conflicting writers")
            );
            assert_eq!(reqs.len(), 1);
        }
    }
}

// A provider can rewrite both Avro names and Protobuf layout. In either
// format the normalized root has to compile against the same dependency tree.
#[tokio::test]
async fn normalized_writers_verify_every_remapped_dependency_before_the_parent() {
    for (kind, leaf, dep, middle, normalized, changed, leaf_name, dep_name) in [
        (
            "PROTOBUF",
            r#"syntax="proto3"; message Leaf { string city=1; }"#,
            r#"syntax="proto3"; import "leaf.proto"; message Dep { Leaf to=1; }"#,
            r#"syntax="proto3"; import "dep.proto"; message Middle { Dep to=1; }"#,
            r#"syntax = "proto3"; import "dep.proto"; message Middle { Dep to = 1; }"#,
            r#"syntax = "proto3"; import "dep.proto"; message Middle { Dep to = 2; }"#,
            "leaf.proto",
            "dep.proto",
        ),
        (
            "AVRO",
            r#"{"type":"record","name":"shop.Leaf","fields":[{"name":"city","type":"string"}]}"#,
            r#"{"type":"record","name":"shop.Dep","fields":[{"name":"to","type":"shop.Leaf"}]}"#,
            r#"{"type":"record","name":"shop.Middle","fields":[{"name":"to","type":"shop.Dep"},{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}}]}"#,
            r#"{"type":"record","name":"Middle","namespace":"shop","fields":[{"name":"to","type":"Dep"},{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}}]}"#,
            r#"{"type":"record","name":"Middle","namespace":"shop","fields":[{"name":"to","type":"Dep"},{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":3}}]}"#,
            "shop.Leaf",
            "shop.Dep",
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let refs = |name: &str, subject: &str, version| json!([{"name":name,"subject":subject,"version":version}]);
        let (parent, middle_name) = if kind == "AVRO" {
            (
                r#"{"type":"record","name":"shop.Parent","fields":[{"name":"order","type":"shop.Middle"}]}"#,
                "shop.Middle",
            )
        } else {
            (
                r#"syntax="proto3"; import "middle.proto"; message Parent { Middle order=1; }"#,
                "middle.proto",
            )
        };
        for (subject, schema, references) in [
            ("leaf", leaf, json!([])),
            ("dep", dep, refs(leaf_name, "leaf", 1)),
            ("middle", middle, refs(dep_name, "dep", 1)),
            ("parent", parent, refs(middle_name, "middle", 1)),
        ] {
            let row = json!({"subject":subject,"version":1,"id":1,"schema_type":kind,"schema":schema,"references":references});
            let dir = tmp.path().join(subject);
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("v1.json"), row.to_string()).unwrap();
        }
        let first = json!({"subject":":.dst:leaf","id":7,"version":5,"schemaType":kind,"schema":leaf,"guid":GUID});
        let second = json!({"subject":":.dst:dep","id":8,"version":6,"schemaType":kind,"schema":dep,"references":refs(leaf_name,"leaf",5)});
        for case in [
            "equivalent",
            "changed",
            "malformed",
            "forbidden",
            "missing",
            "wrong id",
            "cached guid",
            "different leaf",
        ] {
            let mut returned = first.clone();
            let mut dependency = second.clone();
            let mut text = normalized;
            let mut status = 200;
            match case {
                // The GET itself can return a normalized spelling. Verify it
                // against only its child bindings, without another GET.
                "equivalent" => {
                    dependency["schema"] = if kind == "AVRO" {
                        json!(
                            r#"{"type":"record","name":"Dep","namespace":"shop","fields":[{"name":"to","type":"Leaf"}]}"#
                        )
                    } else {
                        json!(dep.replace("to=1", "to = 1"))
                    }
                }
                "changed" => text = changed,
                "malformed" => text = r#""private-malformed-schema""#,
                "forbidden" => status = 403,
                "missing" => status = 404,
                "wrong id" => dependency["id"] = json!(80),
                "cached guid" => returned["guid"] = json!(OTHER),
                "different leaf" => returned["schema"] = json!(leaf.replace("city", "region")),
                _ => {}
            }
            if status != 200 {
                returned = json!({"error_code":if status==403 {40301} else {40401},"message":"private-value"});
            }
            let reply = json!({"subject":":.dst:middle","id":9,"version":7,"schemaType":kind,"schema":text,"references":refs(dep_name,"dep",6)});
            let mock = serve(vec![
                route("POST", "/subjects/:.dst:leaf", 200, &first.to_string()),
                route("POST", LOOKUP, 200, &second.to_string()),
                route("POST", "/subjects/:.dst:middle", 200, &reply.to_string()),
                route(
                    "GET",
                    "/subjects/:.dst:dep/versions/6",
                    200,
                    &dependency.to_string(),
                ),
                route(
                    "GET",
                    "/subjects/:.dst:leaf/versions/5",
                    status,
                    &returned.to_string(),
                ),
                route("POST", PARENT, 404, r#"{"error_code":40401}"#),
                route(
                    "POST",
                    "/subjects/:.dst:parent/versions",
                    200,
                    r#"{"id":11,"version":1}"#,
                ),
            ])
            .await;
            let reg = client(&mock);
            let mut paths = vec![];
            if case == "cached guid" {
                reg.version(
                    &kaf_codec::Subject::in_context("leaf", "dst"),
                    kaf_codec::Version::Number(5),
                    false,
                )
                .await
                .unwrap();
                paths.push("GET /subjects/:.dst:leaf/versions/5 ");
            }
            paths.push("POST /subjects/:.dst:leaf ");
            // A GUID conflict with a warmed version is visible on the first POST.
            if case != "cached guid" {
                paths.extend([
                    "POST /subjects/:.dst:dep ",
                    "POST /subjects/:.dst:middle ",
                    "GET /subjects/:.dst:dep/versions/6 ",
                ]);
                // Reject a disputed dependency before walking its children.
                if case != "wrong id" {
                    paths.push("GET /subjects/:.dst:leaf/versions/5 ");
                }
            }
            let result = import(&reg, Some("dst"), tmp.path(), false).await;
            if case == "equivalent" {
                assert_eq!(result.unwrap()[3].status, "registered");
                paths.extend([
                    "POST /subjects/:.dst:parent ",
                    "POST /subjects/:.dst:parent/versions ",
                ]);
            } else {
                let err = result.unwrap_err();
                assert!(!format!("{err:?}").contains("private-"));
                let reason = match case {
                    "forbidden" | "missing" => {
                        let cause = std::error::Error::source(&err)
                            .unwrap()
                            .downcast_ref::<kaf_codec::RegistryError>()
                            .unwrap();
                        assert_eq!(cause.status(), Some(status));
                        assert_eq!(cause.is_auth(), status == 403);
                        // A dependency GET can be missing without the POST being a miss.
                        assert_eq!(
                            cause.error_code(),
                            Some(if status == 403 { 40301 } else { 40401 })
                        );
                        assert!(!cause.is_not_found());
                        assert!(!cause.is_lookup_miss());
                        if status == 403 {
                            "HTTP 403, error 40301"
                        } else {
                            "HTTP 404, error 40401"
                        }
                    }
                    "malformed" => "cannot compile writer",
                    "wrong id" => "conflicting writers for destination :.dst:dep@6",
                    "changed" => "conflicting writers for destination :.dst:middle@7",
                    _ => "conflicting writers for destination :.dst:leaf@5",
                };
                assert!(err.to_string().contains(reason), "{kind} {case}: {err}");
            }
            let reqs = mock.recorded.requests.lock().unwrap();
            assert_eq!(reqs.len(), paths.len(), "{kind} {case}: {reqs:?}");
            for (request, path) in reqs.iter().zip(paths) {
                assert!(request.starts_with(path), "{kind} {case}: {request}");
                if path == "POST /subjects/:.dst:middle " {
                    let body: Value =
                        serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                    assert_eq!(body["references"], refs(dep_name, ":.dst:dep", 6));
                }
            }
        }
    }
}

#[tokio::test]
async fn conflicting_lookup_or_registration_stops_before_the_parent() {
    let tmp = backup(2, SCHEMA);
    for (field, changed) in [
        ("id", json!(8)),
        ("guid", json!(OTHER)),
        ("schemaType", json!("AVRO")),
        ("schema", json!(CHANGED)),
        ("references", json!([])),
        (
            "references",
            json!([{"name":"urn:base","subject":":.:base","version":1}]),
        ),
        (
            "references",
            json!([{"name":"urn:base","subject":"base","version":2}]),
        ),
    ] {
        let mut disputed = found();
        disputed[field] = changed;
        for (dry_run, register) in [(true, false), (false, false), (false, true)] {
            let mut lookup = route("POST", LOOKUP, 200, &found().to_string());
            let mut paths = vec![LOOKUP, LOOKUP];
            let mut routes = vec![];
            if register {
                lookup
                    .responses
                    .push_back((404, json!({"error_code":40403}).to_string(), vec![]));
                // The provider may return just one of the writer fields.
                let mut reply = json!({"id":7,"version":5});
                reply[field] = disputed[field].clone();
                routes.push(route("POST", REGISTER, 200, &reply.to_string()));
                paths.push(REGISTER);
            } else {
                lookup
                    .responses
                    .push_back((200, disputed.to_string(), vec![]));
            }
            routes.push(lookup);
            let mock = serve(routes).await;
            let err = import(&client(&mock), Some("dst"), tmp.path(), dry_run)
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("conflicting writers for destination :.dst:dep@5"),
                "{field}: {err}"
            );
            assert!(!format!("{err:?}").contains("private-"));
            requests(&mock, &paths);
        }
    }
}

#[tokio::test]
async fn id_only_recovery_preserves_writer_and_guid_evidence() {
    for (last, field, changed) in [
        (SCHEMA, "guid", json!(OTHER)),
        (SCHEMA, "schema", json!(CHANGED)),
        (CHANGED, "schema", json!(CHANGED)),
    ] {
        let tmp = backup(2, last);
        let mut recovered = found();
        recovered[field] = changed;
        let mut lookup = route("POST", LOOKUP, 200, &found().to_string());
        lookup
            .responses
            .push_back((404, json!({"error_code":40403}).to_string(), vec![]));
        lookup
            .responses
            .push_back((200, recovered.to_string(), vec![]));
        let mock = serve(vec![lookup, route("POST", REGISTER, 200, r#"{"id":7}"#)]).await;
        let err = import(&client(&mock), Some("dst"), tmp.path(), false)
            .await
            .unwrap_err();
        // If the submitted writer changed, returning ID 7 already contradicts
        // the first lookup. Reject it before attempting to recover a version.
        let (target, paths) = if last == CHANGED {
            (":.dst:dep", &[LOOKUP, LOOKUP, REGISTER][..])
        } else {
            (":.dst:dep@5", &[LOOKUP, LOOKUP, REGISTER, LOOKUP][..])
        };
        assert!(
            matches!(&err, kaf_core::schema_transfer::TransferError::Registry {
            source: kaf_codec::RegistryError::WriterConflict(pin), ..
        } if pin == target),
            "{err}"
        );
        let bodies = requests(&mock, paths);
        assert_eq!(bodies[2]["schema"], last);
        if last != CHANGED {
            assert_eq!(bodies[2], bodies[3]);
        }
    }
}

#[tokio::test]
async fn a_registration_with_omitted_fields_does_not_erase_a_pin() {
    for (last, guid, agrees) in [
        (SCHEMA, "FACE0000000000000000000000000001", true),
        (SCHEMA, OTHER, false),
        (CHANGED, GUID, false),
    ] {
        let tmp = backup(3, last);
        let mut lookup = route("POST", LOOKUP, 200, &found().to_string());
        lookup
            .responses
            .push_back((404, json!({"error_code":40403}).to_string(), vec![]));
        let mut third = found();
        third["guid"] = json!(guid);
        third["schema"] = json!(last);
        lookup.responses.push_back((200, third.to_string(), vec![]));
        let mock = serve(vec![
            lookup,
            route("POST", REGISTER, 200, r#"{"id":7,"version":5}"#),
            route("POST", PARENT, 404, r#"{"error_code":40401}"#),
            route(
                "POST",
                &format!("{PARENT}/versions"),
                200,
                r#"{"id":20,"version":1}"#,
            ),
        ])
        .await;
        let result = import(&client(&mock), Some("dst"), tmp.path(), false).await;
        if agrees {
            let rows = result.unwrap();
            assert!(
                rows[..3]
                    .iter()
                    .all(|r| r.id == Some(7) && r.version == Some(5))
            );
            let bodies = requests(
                &mock,
                &[
                    LOOKUP,
                    LOOKUP,
                    REGISTER,
                    LOOKUP,
                    PARENT,
                    &format!("{PARENT}/versions"),
                ],
            );
            assert_eq!(bodies[4], bodies[5]);
            assert_eq!(
                bodies[4]["references"],
                json!([{"name":"urn:dep","subject":":.dst:dep","version":5}])
            );
        } else {
            let err = result.unwrap_err();
            assert!(
                err.to_string()
                    .contains("conflicting writers for destination :.dst:dep@5"),
                "{err}"
            );
            requests(&mock, &[LOOKUP, LOOKUP, REGISTER, LOOKUP]);
        }
    }
}
