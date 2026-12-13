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
async fn json_lookup_counts_root_relative_rewrites_not_just_distinct_bindings() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    for count in [1024, 1025] {
        let schema = |name| json!({"allOf":vec![json!({"$ref":name}); count]}).to_string();
        let mut writer = NewSchema::new(SchemaType::Json, schema("leaf.json"));
        writer.references.push(dep("leaf.json"));
        let found = json!({
            "subject":"root", "version":1, "id":7, "schemaType":"JSON",
            "schema":schema("/leaf.json"), "references":writer.references,
        });
        let m = serve(vec![route(
            "POST",
            "/subjects/root",
            200,
            &found.to_string(),
        )])
        .await;
        let result = client(&m.url)
            .lookup(&Subject::new("root"), &writer, false)
            .await;
        if count == 1024 {
            assert_eq!(result.unwrap().id, 7);
        } else {
            assert!(matches!(result, Err(RegistryError::WriterConflict(_))));
        }
        assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
    }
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
async fn oversized_chunked_and_truncated_dependencies_are_never_cached() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    // Leave 128 bytes after charging the binding. Neither individual chunk
    // exceeds that. Deliberately omit the terminating chunk: a client waiting
    // for the complete response rather than bounding the stream gets EOF.
    let mut child = dep("child");
    child.name = "x".repeat(LIMIT - 128 - child.subject.len() - 1);
    let refs = [child];
    let chunk = " ".repeat(80);
    for first in [
        format!("Transfer-Encoding: chunked\r\n\r\n50\r\n{chunk}\r\n50\r\n{chunk}\r\n"),
        "Content-Length: 129\r\n\r\n{".to_owned(),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reg = client(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let small =
                json!({"subject":"child","version":1,"id":1,"schema":"\"int\""}).to_string();
            for body in [
                first,
                format!("Content-Length: {}\r\n\r\n{small}", small.len()),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut lines = BufReader::new(&mut socket).lines();
                assert!(
                    lines
                        .next_line()
                        .await
                        .unwrap()
                        .unwrap()
                        .starts_with("GET /subjects/child/versions/1 ")
                );
                while !lines.next_line().await.unwrap().unwrap().is_empty() {}
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\n{body}"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let err = reg.resolve_references(&refs, ".").await.unwrap_err();
        assert!(matches!(err, RegistryError::ReferenceLimit), "{err}");
        let docs = reg.resolve_references(&refs, ".").await.unwrap();
        assert_eq!(docs[0].info.schema, "\"int\"");
        server.await.unwrap();
    }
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
