//! Bound registry work before any format-specific parser sees dependencies.
use kaf_codec::registry::{Reference, RegistryClient, RegistryConfig, RegistryError};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

const LIMIT: usize = 8 * 1024 * 1024;

fn dep(subject: &str) -> Reference {
    Reference {
        name: subject.into(),
        subject: subject.into(),
        version: 1,
    }
}

fn client(url: &str) -> RegistryClient {
    RegistryClient::new(RegistryConfig::new(url)).unwrap()
}

#[tokio::test]
async fn graph_limits_count_nested_edges_and_binding_names_before_fetching() {
    let leaf = json!({"subject":"leaf","version":1,"id":1,"schema":"\"int\""}).to_string();
    let parent = json!({"subject":"parent","version":1,"id":2,"schema":"\"long\"","references":[dep("leaf")]}).to_string();
    let m = serve(vec![
        route("GET", "/subjects/leaf/versions/1", 200, &leaf),
        route("GET", "/subjects/parent/versions/1", 200, &parent),
    ])
    .await;
    let reg = client(&m.url);
    // One top-level reference plus its child. Identical edges coalesce
    // in the result, but not in the work needed to traverse the input.
    let mut refs = vec![dep("parent"); 1023];
    assert_eq!(reg.resolve_references(&refs, ".").await.unwrap().len(), 2);
    refs.push(dep("sentinel"));
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    let mut r = dep("leaf");
    r.name = "n".repeat(LIMIT - r.subject.len() - 1 - leaf.len());
    assert_eq!(
        reg.resolve_references(std::slice::from_ref(&r), ".")
            .await
            .unwrap()
            .len(),
        1
    );
    r.name.push('n');
    assert!(matches!(
        reg.resolve_references(&[r], ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    let huge = Reference {
        name: "n".repeat(LIMIT),
        ..dep("sentinel")
    };
    assert!(matches!(
        reg.resolve_references(&[huge], ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn each_extra_alias_charges_its_expanded_schema_not_another_fetch() {
    let text = json!({"description":"x".repeat(512*1024)}).to_string();
    let leaf = json!({"subject":"leaf","version":1,"id":1,"schemaType":"JSON","schema":text});
    let m = serve(vec![route(
        "GET",
        "/subjects/leaf/versions/1",
        200,
        &leaf.to_string(),
    )])
    .await;
    let reg = client(&m.url);
    let mut refs: Vec<_> = (0..16)
        .map(|n| Reference {
            name: n.to_string(),
            ..dep("leaf")
        })
        .collect();
    assert_eq!(
        reg.resolve_references(&refs[..15], ".")
            .await
            .unwrap()
            .len(),
        15
    );
    refs.push(dep("sentinel"));
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn metadata_and_parent_bodies_are_charged_before_caching_or_descending() {
    let parent = json!({"subject":"parent","version":1,"id":2,"schema":"\"long\"",
        "metadata":{"properties":{"note":"x".repeat(4*1024*1024)}}, "references":[dep("child")]});
    let child = json!({"subject":"child","version":1,"id":1,"schema":"x".repeat(4*1024*1024),
        "references":[dep("sentinel")]});
    let mut next = route("GET", "/subjects/child/versions/1", 200, &child.to_string());
    next.responses.push_back((
        200,
        json!({"subject":"child","version":1,"id":1,"schema":"\"int\""}).to_string(),
        vec![],
    ));
    let m = serve(vec![
        route(
            "GET",
            "/subjects/parent/versions/1",
            200,
            &parent.to_string(),
        ),
        next,
    ])
    .await;
    let reg = client(&m.url);
    let refs = [dep("parent")];
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 2);
    let docs = reg.resolve_references(&refs, ".").await.unwrap();
    assert_eq!(docs[0].info.schema, "\"int\"");
    let requests = m.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[2].starts_with("GET /subjects/child/versions/1 "));
}
