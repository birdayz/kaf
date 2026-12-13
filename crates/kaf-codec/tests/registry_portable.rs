//! A writer at the retrieval root and the same document at dir/mid.json
//! have different bases for resolving a relative JSON Schema reference.

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Compiled, RegistryClient, RegistryConfig, RegistryError, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{Mock, route, serve};
use serde_json::{Value, json};

const REGISTER: &str = "/subjects/:.dst:mid/versions";
const NUMBERED: &str = "/subjects/:.dst:mid/versions/5";
const LATEST: &str = "/subjects/:.dst:mid/versions/latest";
const RELATIVE: &str = r#"{"$ref":"leaf.json","title":"Mid"}"#;
const ROOTED: &str = r#"{"$ref":"/leaf.json","title":"Mid"}"#;
const FORMATTED: &str = r#"{ "title": "Mid", "$ref": "leaf.json" }"#;

fn reference(name: &str, subject: &str, version: i32) -> Reference {
    Reference {
        name: name.into(),
        subject: subject.into(),
        version,
    }
}

fn mid() -> NewSchema {
    let mut file = NewSchema::new(SchemaType::Json, RELATIVE);
    file.references = vec![
        reference("/dir/leaf.json", ":.dst:integer", 1),
        reference("/leaf.json", ":.dst:string", 1),
    ];
    file
}

fn stored(text: &str) -> Value {
    json!({"subject":":.dst:mid","version":5,"id":11,"schemaType":"JSON","schema":text,
        "references":[reference("/leaf.json", "string", 1),reference("/dir/leaf.json", "integer", 1)]})
}

async fn registry(text: &str) -> (Mock, RegistryClient) {
    let leaf = |kind, id| {
        let subject = format!(":.dst:{kind}");
        route(
            "GET",
            &format!("/subjects/{subject}/versions/1"),
            200,
            &json!({"subject":subject,"version":1,"id":id,"schemaType":"JSON",
                "schema":json!({"type":kind}).to_string()})
            .to_string(),
        )
    };
    let reply = stored(text).to_string();
    let mock = serve(vec![
        route("POST", REGISTER, 200, r#"{"id":11,"version":5}"#),
        route("POST", "/subjects/:.dst:mid", 200, &reply),
        route("GET", NUMBERED, 200, &reply),
        route("GET", LATEST, 200, &reply),
        leaf("integer", 2),
        leaf("string", 3),
    ])
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    (mock, client)
}

fn conflict(err: RegistryError) {
    assert!(
        matches!(err, RegistryError::WriterConflict(ref name) if name == ":.dst:mid@5"),
        "{err}"
    );
}

#[tokio::test]
async fn deferred_dependency_cannot_use_the_standalone_root_rewrite() {
    let subject = Subject::in_context("mid", "dst");
    for browse in [None, Some(Version::Number(5)), Some(Version::Latest)] {
        let (mock, reg) = registry(ROOTED).await;
        reg.register(&subject, &mid(), false).await.unwrap();
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 1);
        if let Some(version) = browse {
            // Standalone control. Its accepted normalization cannot become
            // evidence that the stored writer is safe to use as a child.
            let root = reg.version(&subject, version, false).await.unwrap();
            assert_eq!(root.schema, ROOTED);
        }
        let dependency = [reference("dir/mid.json", "mid", 5)];
        conflict(
            reg.resolve_references(&dependency, ".dst")
                .await
                .unwrap_err(),
        );
        let requests = mock.recorded.requests.lock().unwrap();
        assert!(requests[0].starts_with(&format!("POST {REGISTER} ")));
        let version = if browse == Some(Version::Latest) {
            LATEST
        } else {
            NUMBERED
        };
        assert!(requests[1].starts_with(&format!("GET {version} ")));
        if browse.is_some() {
            assert_eq!(requests.len(), 2);
        }
    }
}

#[tokio::test]
async fn portable_readback_is_strict_even_on_a_later_standalone_browse() {
    let (mock, reg) = registry(ROOTED).await;
    let subject = Subject::in_context("mid", "dst");
    let mut plan = reg.writer_checks();
    plan.require_portable(&subject);
    conflict(plan.register(&subject, &mid(), false).await.unwrap_err());
    conflict(
        reg.version(&subject, Version::Number(5), false)
            .await
            .unwrap_err(),
    );
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests[1..]
            .iter()
            .all(|req| req.starts_with(&format!("GET {NUMBERED} ")))
    );
}

#[tokio::test]
async fn a_standalone_lookup_cannot_erase_the_original_submission() {
    let (mock, reg) = registry(ROOTED).await;
    let subject = Subject::in_context("mid", "dst");
    reg.register(&subject, &mid(), false).await.unwrap();
    let mut rooted = mid();
    rooted.schema = ROOTED.into();
    reg.lookup(&subject, &rooted, false).await.unwrap();
    reg.version(&subject, Version::Number(5), false)
        .await
        .unwrap();
    let dependency = [reference("dir/mid.json", "mid", 5)];
    conflict(
        reg.resolve_references(&dependency, ".dst")
            .await
            .unwrap_err(),
    );
    assert_eq!(mock.recorded.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn formatting_only_is_portable_and_readback_warms_the_exact_pin() {
    for portable in [false, true] {
        let (mock, reg) = registry(FORMATTED).await;
        let subject = Subject::in_context("mid", "dst");
        let mut plan = reg.writer_checks();
        if portable {
            plan.require_portable(&subject);
        }
        plan.register(&subject, &mid(), false).await.unwrap();
        assert_eq!(
            mock.recorded.requests.lock().unwrap().len(),
            1 + usize::from(portable)
        );
        assert_eq!(
            reg.version(&subject, Version::Number(5), false)
                .await
                .unwrap()
                .schema,
            FORMATTED
        );
        let docs = reg
            .resolve_references(&[reference("dir/mid.json", "mid", 5)], ".dst")
            .await
            .unwrap();
        assert_eq!(docs.len(), 3);
        let parent = r#"{"$ref":"dir/mid.json"}"#;
        let Compiled::Json(codec) =
            Compiled::compile(SchemaType::Json, parent, &docs, "parent").unwrap()
        else {
            panic!("expected a JSON Schema writer");
        };
        codec.validate(&json!(42)).unwrap();
        assert!(codec.validate(&json!("42")).is_err());
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(
            requests
                .iter()
                .filter(|req| req.starts_with(&format!("GET {NUMBERED} ")))
                .count(),
            1
        );
    }
}
