//! Run the same subject-list contract against a loopback registry and the
//! configured provider. Fault injection below is separate from the contract.
use kaf_codec::Subject;
use kaf_codec::registry::{NewSchema, RegistryClient, RegistryConfig, SchemaType};
use kaf_testkit::registry::{route, serve, serve_with};
use kaf_testkit::{Cleanup, unique};
use serde_json::json;

async fn check_lists(client: &RegistryClient, named: &Subject) {
    // The default subject is soft deleted. Its namesake in the other context
    // is still active. A configured context must not change None or Some(".").
    let default = named.name.as_str();
    let qualified = named.qualified();
    let ctx = named.context.as_str();
    for (scope, deleted, mut expected) in [
        (None, false, vec![qualified.as_str()]),
        (None, true, vec![default, qualified.as_str()]),
        (Some("."), false, vec![]),
        (Some("."), true, vec![default]),
        (Some(ctx), false, vec![qualified.as_str()]),
        (Some(ctx), true, vec![qualified.as_str()]),
    ] {
        let mut names = client.subjects(scope, deleted).await.unwrap();
        // Ignore unrelated subjects on a shared provider, but never hide
        // duplicate entries or an unexpected context for this name.
        names.retain(|name| Subject::parse(name, None).name == default);
        names.sort();
        expected.sort();
        assert_eq!(names, expected, "scope={scope:?}, deleted={deleted}");
    }
}

#[tokio::test]
async fn subject_scope_client_contract() {
    let mock = serve_with(|method, target, _, body| {
        let names = match (method, target, body) {
            ("GET", "/subjects?deleted=true", "") => json!([":.billing:charge", "charge"]),
            (
                "GET",
                "/subjects"
                | "/contexts/.billing/subjects"
                | "/contexts/.billing/subjects?deleted=true",
                "",
            ) => json!([":.billing:charge"]),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, names.to_string(), vec![])
    })
    .await;
    let mut cfg = RegistryConfig::new(&mock.url);
    cfg.context = ".billing".into();
    let client = RegistryClient::new(cfg).unwrap();
    check_lists(&client, &Subject::in_context("charge", ".billing")).await;
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.lines().next().unwrap())
            .collect::<Vec<_>>(),
        [
            "GET /subjects HTTP/1.1",
            "GET /subjects?deleted=true HTTP/1.1",
            "GET /subjects HTTP/1.1",
            "GET /subjects?deleted=true HTTP/1.1",
            "GET /contexts/.billing/subjects HTTP/1.1",
            "GET /contexts/.billing/subjects?deleted=true HTTP/1.1",
        ]
    );
}

#[tokio::test]
async fn subject_scope_provider_contract() {
    if kaf_testkit::redpanda_23() {
        eprintln!("Redpanda 23 does not support schema contexts; skipping subject scope contract");
        return;
    }
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping subject scope contract");
        return;
    };
    let guard = Cleanup::registry_only(&url);
    let mut cfg = RegistryConfig::new(&url);
    cfg.context = format!(".{}", unique("schema-it-scope"));
    let default = Subject::new(guard.subject(unique("schema-it-scope-value")));
    let named = Subject::in_context(&default.name, &cfg.context);
    guard.subject(named.qualified());
    let client = RegistryClient::new(cfg).unwrap();
    let schema = NewSchema::new(
        SchemaType::Avro,
        json!({"type":"record", "name":default.name.replace('-', "_"), "fields":[]}).to_string(),
    );
    for subject in [&default, &named] {
        let registered = client.register(subject, &schema, false).await.unwrap();
        // Before registering in the fresh context, only the fallback ID
        // exists. Follow the actual resolved context for its subject links.
        let (context, _) = client
            .schema_by_id_any_context(registered.id)
            .await
            .unwrap();
        assert_eq!(context, subject.context);
        let refs = client
            .subjects_for_id(&context, registered.id)
            .await
            .unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].subject, subject.qualified());
        assert_eq!(refs[0].version, 1);
    }
    client.delete_subject(&default, false).await.unwrap();
    check_lists(&client, &named).await;
}

const INVALID_SUBJECTS: [&str; 9] = [
    "",
    ".",
    "..",
    ":.:",
    ":.:.",
    ":.:..",
    ":.billing:",
    ":.billing:.",
    ":.billing:..",
];

#[tokio::test]
async fn a_numeric_id_can_cross_contexts_only_on_an_explicit_schema_miss() {
    for (status, body, missing) in [
        (
            404,
            r#"{"error_code":40403,"message":"Schema 7 not found"}"#,
            true,
        ),
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":40402,"message":"Version not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#,
            false,
        ),
        (404, "route not found", false),
        (403, r#"{"error_code":40403,"message":"Denied"}"#, false),
    ] {
        let path = "/contexts/.billing/schemas/ids/7";
        let mock = serve(vec![
            route("GET", path, status, body),
            // ID 7 can have a different writer in the default context.
            route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"string\""}"#),
        ])
        .await;
        let mut cfg = RegistryConfig::new(&mock.url);
        cfg.context = ".billing".into();
        let client = RegistryClient::new(cfg).unwrap();
        let result = client.schema_by_id_any_context(7).await;
        if missing {
            let (context, schema) = result.unwrap();
            assert_eq!(context, ".");
            assert_eq!(schema.schema, r#""string""#);
        } else {
            assert_eq!(result.unwrap_err().status(), Some(status));
        }
        let calls = mock.recorded.requests.lock().unwrap();
        assert_eq!(calls.len(), 1 + usize::from(missing), "{status}: {body}");
        assert!(calls[0].starts_with(&format!("GET {path} ")));
        if missing {
            assert!(calls[1].starts_with("GET /schemas/ids/7 "));
        }
    }
}

#[tokio::test]
async fn id_links_use_the_resolved_context_and_preserve_distinct_versions() {
    let mut links = vec![
        json!({"subject":"charge","version":1}),
        json!({"subject":":.billing:charge","version":1}),
        json!({"subject":":.other:wrong","version":2}),
        json!({"subject":":.billing:charge","version":3}),
        json!({"subject":":.:charge","version":1}),
    ];
    links.extend(INVALID_SUBJECTS.map(|name| json!({"subject":name,"version":1})));
    let links = json!(links).to_string();
    let mock = serve(vec![
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7/versions",
            200,
            &links,
        ),
        route("GET", "/schemas/ids/7/versions", 200, &links),
    ])
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    for (context, expected) in [
        (".", vec![("charge", 1)]),
        (
            ".billing",
            vec![(":.billing:charge", 1), (":.billing:charge", 3)],
        ),
    ] {
        let links = client.subjects_for_id(context, 7).await.unwrap();
        assert_eq!(
            links
                .iter()
                .map(|r| (r.subject.as_str(), r.version))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test]
async fn aliases_and_foreign_subjects_are_resolved_before_pagination() {
    let reply = |names: &[&str]| {
        let mut all = names.to_vec();
        all.extend(INVALID_SUBJECTS);
        json!(all).to_string()
    };
    let mock = serve(vec![
        route(
            "GET",
            "/subjects",
            200,
            &reply(&[
                "charge",
                ":.:charge",
                ":.billing:charge",
                ":.billing:charge",
                ":.::.other:wrong",
            ]),
        ),
        route(
            "GET",
            "/contexts/.billing/subjects",
            200,
            &reply(&[
                "charge",
                ":.billing:charge",
                ":.billing:tax",
                ":.other:wrong",
                ":.:wrong",
            ]),
        ),
    ])
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    assert_eq!(
        client.subjects(None, false).await.unwrap(),
        ["charge", ":.billing:charge"]
    );
    assert_eq!(client.subjects(Some("."), false).await.unwrap(), ["charge"]);
    assert_eq!(
        client.subjects(Some("billing"), false).await.unwrap(),
        [":.billing:charge", ":.billing:tax"]
    );
}
