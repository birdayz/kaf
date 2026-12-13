//! An import must reconcile standalone and portable JSON writers even
//! when their only common identity comes from a numbered read-back.

use std::fs;

use kaf_codec::{RegistryClient, RegistryConfig, RegistryError};
use kaf_core::schema_transfer::{TransferError, import};
use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

const ALIAS: &str = ":.east:alias";
const GUID: &str = "face0000-0000-0000-0000-000000000001";
const RELATIVE: &str = r#"{"$ref":"leaf.json"}"#;
const FORMATTED: &str = r#"{ "$ref": "leaf.json" }"#;
const ROOTED: &str = r#"{"$ref":"/leaf.json"}"#;
const PARENT: &str = r#"{"$ref":"dir/mid.json"}"#;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shared {
    LocalId,
    GlobalGuid,
    GuidOnReadback,
}

// The standalone alias sorts before mid. The external leaves have identical
// qualified pins in both contexts. Only mid is loaded under dir/mid.json.
async fn import_pair(shared: Shared, alias_file: &str, alias_stored: &str, conflict: bool) {
    let (mid, parent, id) = match shared {
        Shared::LocalId => (":.east:mid", ":.east:parent", 7),
        Shared::GlobalGuid | Shared::GuidOnReadback => (":.west:mid", ":.west:parent", 11),
    };
    let leaves = json!([
        {"name":"/dir/leaf.json","subject":":.east:integer","version":1},
        {"name":"/leaf.json","subject":":.east:string","version":1}
    ]);
    let binding =
        |subject, version| json!([{"name":"dir/mid.json","subject":subject,"version":version}]);
    let dir = tempfile::tempdir().unwrap();
    for (i, (name, schema, references)) in [
        (ALIAS, alias_file, leaves.clone()),
        (mid, RELATIVE, leaves.clone()),
        (parent, PARENT, binding("mid", 1)),
    ]
    .into_iter()
    .enumerate()
    {
        let row = json!({"subject":name,"version":1,"id":100+i,"schema_type":"json",
            "schema":schema,"references":references});
        let folder = dir.path().join(i.to_string());
        fs::create_dir(&folder).unwrap();
        fs::write(folder.join("v1.json"), row.to_string()).unwrap();
    }

    let mut first = json!({"subject":ALIAS,"version":4,"id":7,"schemaType":"JSON",
        "schema":alias_stored,"references":leaves});
    let mut second = json!({"subject":mid,"version":5,"id":id,"schemaType":"JSON",
        "schema":FORMATTED,"references":leaves});
    if shared != Shared::LocalId {
        first["guid"] = json!(GUID);
        second["guid"] = json!(GUID.to_uppercase());
    }
    let alias_path = format!("/subjects/{ALIAS}");
    let mid_path = format!("/subjects/{mid}");
    let parent_path = format!("/subjects/{parent}");
    let parent_reply = json!({"subject":parent,"version":2,"id":12,"schemaType":"JSON",
        "schema":PARENT,"references":binding(mid, 5)});
    let mut routes = vec![
        route("POST", &alias_path, 200, &first.to_string()),
        route("POST", &parent_path, 200, &parent_reply.to_string()),
    ];
    let body = |schema: &str| json!({"schemaType":"JSON","schema":schema,"references":leaves});
    let mut expected = vec![
        (format!("POST {alias_path}"), Some(body(alias_file))),
        (format!("POST {mid_path}"), Some(body(RELATIVE))),
    ];
    if shared == Shared::GuidOnReadback {
        routes.extend([
            route(
                "POST",
                &mid_path,
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#,
            ),
            route(
                "POST",
                &format!("{mid_path}/versions"),
                200,
                r#"{"id":11,"version":5}"#,
            ),
            route(
                "GET",
                &format!("{mid_path}/versions/5"),
                200,
                &second.to_string(),
            ),
        ]);
        expected.push((format!("POST {mid_path}/versions"), Some(body(RELATIVE))));
        expected.push((format!("GET {mid_path}/versions/5"), None));
    } else {
        routes.push(route("POST", &mid_path, 200, &second.to_string()));
    }
    let mock = serve(routes).await;
    let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let result = import(&reg, None, dir.path(), false).await;
    if conflict {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, TransferError::Registry {
            source: RegistryError::WriterConflict(pin), ..
        } if pin == &format!("{mid}@5")),
            "{err}"
        );
    } else {
        let rows = result.unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!((rows[1].id, rows[1].version), (Some(id), Some(5)));
        assert_eq!(rows[2].subject, parent);
        expected.push((
            format!("POST {parent_path}"),
            Some(json!({"schemaType":"JSON","schema":PARENT,"references":binding(mid, 5)})),
        ));
    }
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), expected.len(), "{requests:?}");
    for (request, (target, wanted)) in requests.iter().zip(expected) {
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(head.split_once(" HTTP/").unwrap().0, target);
        if let Some(wanted) = wanted {
            assert_eq!(serde_json::from_str::<Value>(body).unwrap(), wanted);
        } else {
            assert!(body.is_empty());
        }
    }
}

#[tokio::test]
async fn a_guid_learned_only_on_readback_must_match_an_earlier_writer() {
    let other = r#"{"$ref":"leaf.json","type":"integer"}"#;
    import_pair(Shared::GuidOnReadback, other, other, true).await;
    import_pair(Shared::GuidOnReadback, RELATIVE, RELATIVE, false).await;
}

#[tokio::test]
async fn shared_ids_and_guids_carry_the_standalone_restriction_to_a_portable_alias() {
    // Both POST bodies have the same schema; comparing submissions without
    // retaining the server's standalone-only rewrite would accept this pair.
    for shared in [Shared::LocalId, Shared::GlobalGuid] {
        import_pair(shared, RELATIVE, ROOTED, true).await;
        import_pair(shared, RELATIVE, FORMATTED, false).await;
    }
}
