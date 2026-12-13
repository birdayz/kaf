//! An export stores complete contracts, so check both its requests and files.
use std::fs;

use kaf_core::codec::{RegistryClient, RegistryConfig};
use kaf_core::schema_transfer::{Exported, export};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

#[tokio::test]
async fn export_does_not_fetch_or_write_contracts_outside_the_selected_context() {
    let mut routes = vec![
        route(
            "GET",
            "/subjects",
            200,
            r#"["charge",":.:charge",":.billing:charge",":.other:wrong",":..:wrong"]"#,
        ),
        route(
            "GET",
            "/contexts/.billing/subjects",
            200,
            r#"["charge",":.billing:tax",":.other:wrong",":.billing:charge",":.:charge",":..billing:wrong",":.billing::.other:wrong"]"#,
        ),
    ];
    for (i, name) in [
        "charge",
        ":.billing:charge",
        ":.billing:tax",
        ":.other:wrong",
    ]
    .iter()
    .enumerate()
    {
        let path = format!("/subjects/{name}/versions");
        let contract = json!({
            "subject": name, "version":1, "id":i + 1, "schemaType":"JSON", "schema":"{}",
            "metadata":{"sensitive":["token"],"properties":{"token":format!("private-{name}")}}
        });
        routes.push(route("GET", &path, 200, "[1]"));
        routes.push(route(
            "GET",
            &format!("{path}/1"),
            200,
            &contract.to_string(),
        ));
    }
    let mock = serve(routes).await;
    for (scope, endpoint, expected) in [
        (".", "/subjects", vec!["charge"]),
        (
            ".billing",
            "/contexts/.billing/subjects",
            vec![":.billing:charge", ":.billing:tax"],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let rows = export(&client, Some(scope), dir.path(), None, false)
            .await
            .unwrap();
        assert_eq!(
            rows.iter().map(|r| r.subject.as_str()).collect::<Vec<_>>(),
            expected
        );
        assert!(!serde_json::to_string(&rows).unwrap().contains("private-"));
        let mut files = Vec::new();
        for entry in fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path().join("v1.json");
            let backup: Exported = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            assert_eq!(
                backup.metadata.unwrap()["properties"]["token"],
                format!("private-{}", backup.subject)
            );
            files.push(backup.subject);
        }
        files.sort();
        assert_eq!(files, expected);
        let mut paths = vec![endpoint.to_string()];
        for subject in expected {
            paths.push(format!("/subjects/{subject}/versions"));
            paths.push(format!("/subjects/{subject}/versions/1"));
        }
        let mut requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|r| r.split_whitespace().nth(1).unwrap())
                .collect::<Vec<_>>(),
            paths
        );
        requests.clear();
    }
}
