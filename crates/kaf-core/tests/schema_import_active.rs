//! Only active destination writers consistent with prior reads can be remapped.

use std::fs;

use kaf_codec::{RegistryClient, RegistryConfig, RegistryError, Subject, Version};
use kaf_core::schema_transfer::{TransferError, import};
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const LOOKUP: &str = "/subjects/:.dst:leaf";
const REGISTER: &str = "/subjects/:.dst:leaf/versions";
const LATEST: &str = "/subjects/:.dst:leaf/versions/latest";
const NUMBERED: &str = "/subjects/:.dst:leaf/versions/5";
const PARENT: &str = "/subjects/:.dst:parent";
const LEAF: &str = r#"syntax="proto3"; message Leaf { string city=1; }"#;
const ROOT: &str = r#"syntax="proto3"; import "leaf.proto"; message Parent { Leaf to=1; }"#;
const A: &str = "face0000-0000-0000-0000-000000000001";
const B: &str = "face0000-0000-0000-0000-000000000002";

fn backup() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let refs = json!([{"name":"leaf.proto", "subject":"leaf", "version":1}]);
    for (name, schema, references) in [("leaf", LEAF, json!([])), ("parent", ROOT, refs)] {
        let row = json!({"subject":name, "version":1, "id":1, "schema_type":"protobuf",
            "schema":schema, "references":references});
        let dir = tmp.path().join(name);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("v1.json"), row.to_string()).unwrap();
    }
    tmp
}

fn leaf() -> Value {
    json!({"subject":":.dst:leaf", "id":7, "version":5, "schemaType":"PROTOBUF", "schema":LEAF})
}

#[tokio::test]
async fn deleted_or_disputed_leaf_never_reaches_a_parent_post() {
    let tmp = backup();
    // In both warm-up orders the raw numbered reply lacks the GUID learned
    // from latest. Even when registration needs recovery, compare with A.
    for reads in [&[][..], &[NUMBERED, LATEST], &[LATEST, NUMBERED]] {
        let mut reply = leaf();
        let expected = if reads.is_empty() {
            reply["deleted"] = json!(true);
            "deleted version"
        } else {
            reply["guid"] = json!(B);
            "conflicting writers for destination :.dst:leaf@5"
        };
        let mut latest = leaf();
        latest["guid"] = json!(A);
        for (stage, dry_run) in [
            ("lookup", true),
            ("lookup", false),
            ("register", false),
            ("recover", false),
        ] {
            let mut paths = vec![LOOKUP];
            let mut routes = vec![
                route("GET", NUMBERED, 200, &leaf().to_string()),
                route("GET", LATEST, 200, &latest.to_string()),
            ];
            if stage == "lookup" {
                routes.push(route("POST", LOOKUP, 200, &reply.to_string()));
            } else {
                let mut lookup = route("POST", LOOKUP, 404, r#"{"error_code":40403}"#);
                paths.push(REGISTER);
                let registered = if stage == "recover" {
                    paths.push(LOOKUP);
                    lookup.responses.push_back((200, reply.to_string(), vec![]));
                    json!({"id":7})
                } else {
                    reply.clone()
                };
                routes.push(lookup);
                routes.push(route("POST", REGISTER, 200, &registered.to_string()));
            }
            let mock = serve(routes).await;
            let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
            let subject = Subject::in_context("leaf", "dst");
            for path in reads {
                let version = if *path == NUMBERED {
                    Version::Number(5)
                } else {
                    Version::Latest
                };
                let result = reg.version(&subject, version, false).await.unwrap();
                assert_eq!(result.guid.as_deref(), (*path == LATEST).then_some(A));
            }
            let err = import(&reg, Some("dst"), tmp.path(), dry_run)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(expected), "{stage}: {err}");
            assert!(matches!(
                err,
                TransferError::Registry {
                    source: RegistryError::WriterConflict(_),
                    ..
                }
            ));
            if !reads.is_empty() {
                let cached = reg
                    .version(&subject, Version::Number(5), false)
                    .await
                    .unwrap();
                assert_eq!(cached.guid, None);
            }
            let reqs = mock.recorded.requests.lock().unwrap();
            assert_eq!(reqs.len(), reads.len() + paths.len(), "{reqs:?}");
            for (req, path) in reqs.iter().zip(reads) {
                assert!(req.starts_with(&format!("GET {path} ")), "{req}");
            }
            for (req, path) in reqs[reads.len()..].iter().zip(paths) {
                assert!(req.starts_with(&format!("POST {path} ")), "{req}");
                let body: Value =
                    serde_json::from_str(req.split_once("\r\n\r\n").unwrap().1).unwrap();
                assert_eq!(body, json!({"schemaType":"PROTOBUF", "schema":LEAF}));
            }
        }
    }
}

#[tokio::test]
async fn matching_leaf_can_be_reused_to_verify_a_normalized_parent() {
    let tmp = backup();
    let mut latest = leaf();
    latest["guid"] = json!(A);
    let refs = json!([{"name":"leaf.proto", "subject":":.dst:leaf", "version":5}]);
    let reply = json!({"subject":":.dst:parent", "id":8, "version":6, "schemaType":"PROTOBUF",
        "schema":ROOT.replace("to=1", "to = 1"), "references":refs});
    let mock = serve(vec![
        route("GET", LATEST, 200, &latest.to_string()),
        route("GET", NUMBERED, 200, &leaf().to_string()),
        route("POST", LOOKUP, 200, &latest.to_string()),
        route("POST", PARENT, 200, &reply.to_string()),
    ])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let subject = Subject::in_context("leaf", "dst");
    reg.version(&subject, Version::Latest, false).await.unwrap();
    let rows = import(&reg, Some("dst"), tmp.path(), false).await.unwrap();
    assert_eq!(rows[0].version, Some(5));
    assert_eq!(rows[1].version, Some(6));
    let cached = reg
        .version(&subject, Version::Number(5), false)
        .await
        .unwrap();
    assert_eq!(cached.guid, None);
    let reqs = mock.recorded.requests.lock().unwrap();
    assert_eq!(reqs.len(), 4, "{reqs:?}");
    assert!(reqs[2].starts_with(&format!("POST {PARENT} ")));
    let body: Value = serde_json::from_str(reqs[2].split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(
        body,
        json!({"schemaType":"PROTOBUF", "schema":ROOT, "references":refs})
    );
    assert!(reqs[3].starts_with(&format!("GET {NUMBERED} ")));
}
