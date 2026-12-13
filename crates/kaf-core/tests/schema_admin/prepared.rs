//! File actions must keep the dependency reads from compilation, even when
//! the writer plan starts afresh for a registration's optional version lookup.
use super::{Register, action};
use kaf_core::codec::{
    RegistryClient, RegistryConfig, RegistryError, SchemaType, Subject, Version,
};
use kaf_core::schema_file;
use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

const ROOT: &str = r#"{"$ref":"price.json"}"#;
const BINDING: &str = "price.json=price@2";
const MIDDLE: &str = "/subjects/price/versions/2";
const LEAF: &str = "/subjects/amount/versions/1";
const SPARE: &str = "/subjects/spare/versions/1";
const CHECK: &str = "/compatibility/subjects/orders/versions/latest?verbose=true";
const REGISTER: &str = "/subjects/orders/versions";
const LOOKUP: &str = "/subjects/orders";

fn leaf(subject: &str, id: i32, ty: &str) -> Value {
    json!({"subject":subject, "id":id, "version":1, "schemaType":"JSON",
        "schema":json!({"type":ty}).to_string()})
}

async fn fixture(before_miss: impl Fn() + Send + Sync + 'static) -> (Mock, RegistryClient) {
    let server = serve_with(move |method, path, _, _| {
        let reply = match (method, path) {
            ("GET", MIDDLE) => json!({"subject":"price", "id":2, "version":2, "schemaType":"JSON",
                "schema":r#"{"$ref":"amount.json"}"#,
                "references":[{"name":"amount.json", "subject":"amount", "version":1}]}),
            ("GET", LEAF) => leaf("amount", 1, "integer"),
            ("GET", SPARE) => leaf("spare", 3, "boolean"),
            ("GET", "/subjects/amount/versions/latest") => leaf("amount", 4, "string"),
            ("GET", "/subjects/spare/versions/latest") => leaf("spare", 4, "string"),
            ("POST", CHECK) => json!({"is_compatible":true}),
            ("POST", REGISTER) => json!({"id":9}),
            ("POST", LOOKUP) => {
                before_miss();
                let miss = json!({"error_code":40403, "message":"Schema not found"});
                return (404, miss.to_string(), vec![]);
            }
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    (server, reg)
}

// Dispute and refill only one leaf's slot. The file's direct price@2
// reference remains untouched in both cases.
async fn replace_leaf(reg: &RegistryClient, changed: &str) {
    reg.version(&Subject::new("spare"), Version::Number(1), false)
        .await
        .unwrap();
    let subject = Subject::new(changed);
    let latest = || reg.version(&subject, Version::Latest, false);
    let err = latest().await.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    assert_eq!(latest().await.unwrap().id, 4);
}

fn assert_requests(server: &Mock, targets: &[&str]) {
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), targets.len(), "{requests:?}");
    for (request, &target) in requests.iter().zip(targets) {
        let post = matches!(target, CHECK | REGISTER | LOOKUP);
        let method = if post { "POST" } else { "GET" };
        assert!(
            request.starts_with(&format!("{method} {target} HTTP/")),
            "{request}"
        );
        let body = request.split_once("\r\n\r\n").unwrap().1;
        if post {
            let posted: Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                posted,
                json!({"schemaType":"JSON", "schema":ROOT,
                "references":[{"name":"price.json", "subject":"price", "version":2}]})
            );
        } else {
            assert!(body.is_empty());
        }
    }
}

#[tokio::test]
async fn prepared_file_checks_the_grandchild_but_not_unrelated_versions_before_posting() {
    let orders = Subject::new("orders");
    for changed in ["amount", "spare"] {
        let (server, reg) = fixture(|| {}).await;
        let file = schema_file::prepare(
            &reg,
            &orders,
            SchemaType::Json,
            ROOT.into(),
            [BINDING],
            "orders.json",
        )
        .await
        .unwrap();
        replace_leaf(&reg, changed).await;
        let checked = reg
            .check_compatibility_prepared(&orders, Version::Latest, &file, false)
            .await;
        let miss = reg
            .lookup_prepared(&orders, &file, false)
            .await
            .unwrap_err();
        let registered = reg.register_prepared(&orders, &file, false).await;
        let latest = format!("/subjects/{changed}/versions/latest");
        let mut calls = vec![MIDDLE, LEAF, SPARE, &latest, &latest];
        if changed == "amount" {
            for err in [checked.unwrap_err(), miss, registered.unwrap_err()] {
                assert!(
                    matches!(&err, RegistryError::WriterReference(source)
                    if matches!(source.as_ref(), RegistryError::InvalidResponse { url, message }
                        if url.ends_with(LEAF) && message.contains("conflicting writers"))),
                    "{err}"
                );
            }
        } else {
            assert!(checked.unwrap().is_compatible);
            assert!(miss.is_lookup_miss(), "{miss}");
            assert_eq!(registered.unwrap().id, 9);
            calls.extend([CHECK, LOOKUP, REGISTER]);
        }
        assert_requests(&server, &calls);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interactive_id_only_recovery_rechecks_the_file_even_on_a_lookup_miss() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("orders.json");
    std::fs::write(&file, ROOT).unwrap();
    let form = action(
        Register,
        &["orders", file.to_str().unwrap(), "", BINDING, "", "orders"],
    );
    for changed in ["amount", "spare"] {
        let (gate, hold) = response_gate();
        let (server, reg) = fixture(move || {
            hold();
        })
        .await;
        let (report, ()) = tokio::join!(form.execute(&reg, false), async {
            gate.started().await;
            replace_leaf(&reg, changed).await;
            gate.release();
        });
        if changed == "amount" {
            let err = report.unwrap_err();
            assert!(
                err.contains("conflicting writers") && err.contains(LEAF),
                "{err}"
            );
        } else {
            assert_eq!(report.unwrap(), "Registered orders · ID 9");
        }
        let latest = format!("/subjects/{changed}/versions/latest");
        assert_requests(
            &server,
            &[MIDDLE, LEAF, REGISTER, LOOKUP, SPARE, &latest, &latest],
        );
    }
}
