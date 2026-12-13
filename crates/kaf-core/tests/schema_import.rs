//! Import must not rewrite a reference to a disputed destination pin.

use std::fs;

use kaf_codec::registry::{RegistryClient, RegistryConfig};
use kaf_core::schema_transfer::import;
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
        assert!(
            err.to_string()
                .contains("conflicting writers for destination :.dst:dep@5"),
            "{err}"
        );
        let bodies = requests(&mock, &[LOOKUP, LOOKUP, REGISTER, LOOKUP]);
        assert_eq!(bodies[2]["schema"], last);
        assert_eq!(bodies[2], bodies[3]);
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
