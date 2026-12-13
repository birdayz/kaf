//! The reference depth limit applies to the longest path, not to the first
//! path that reaches a shared dependency. Every subject is still fetched once.
use kaf_codec::registry::{Reference, RegistryClient, RegistryConfig, RegistryError};
use kaf_testkit::registry::{Mock, route, serve};
use serde_json::json;

fn dep(subject: &str) -> Reference {
    Reference {
        name: subject.into(),
        subject: subject.into(),
        version: 1,
    }
}

// v0 <- v1 <- ... <- v{chain-1}, plus `node` with the given children.
async fn graph(chain: usize, node: &[&str]) -> Mock {
    let version = |name: &str, id: usize, refs: Vec<Reference>| {
        let body = json!({
            "subject":name, "version":1, "id":id, "schema":"\"int\"", "references":refs
        });
        route(
            "GET",
            &format!("/subjects/{name}/versions/1"),
            200,
            &body.to_string(),
        )
    };
    let mut routes: Vec<_> = (0..chain)
        .map(|i| {
            let refs = if i == 0 {
                vec![]
            } else {
                vec![dep(&format!("v{}", i - 1))]
            };
            version(&format!("v{i}"), i + 1, refs)
        })
        .collect();
    routes.push(version("node", 1000, node.iter().map(|c| dep(c)).collect()));
    serve(routes).await
}

async fn resolve(m: &Mock, top: &[&str]) -> Result<usize, RegistryError> {
    let reg = RegistryClient::new(RegistryConfig::new(&m.url)).unwrap();
    let refs: Vec<_> = top.iter().map(|c| dep(c)).collect();
    reg.resolve_references(&refs, ".").await.map(|r| r.len())
}

fn fetched_once(m: &Mock, chain: usize) {
    for i in 0..chain {
        let n = m
            .recorded
            .count("GET", &format!("/subjects/v{i}/versions/1"));
        assert!(n <= 1, "v{i} fetched {n} times");
    }
}

#[tokio::test]
async fn shortcut_edges_do_not_hide_a_deeper_path_in_either_order() {
    // Depth is zero-based: a top-level reference is at depth 0 and the limit
    // allows 32 levels below it, so v32 -> v0 fits and v33 -> v0 does not.
    for order in [["v33", "v32"], ["v32", "v33"]] {
        // The shortcut is a top-level reference ...
        let m = graph(34, &[]).await;
        let result = resolve(&m, &order).await;
        assert!(
            matches!(result, Err(RegistryError::ReferenceDepth(_))),
            "{order:?}: {result:?}"
        );
        fetched_once(&m, 34);
        // ... or an edge inside a fetched node.
        let m = graph(34, &order).await;
        let result = resolve(&m, &["node"]).await;
        assert!(
            matches!(result, Err(RegistryError::ReferenceDepth(_))),
            "node {order:?}: {result:?}"
        );
        fetched_once(&m, 34);
    }
}

#[tokio::test]
async fn shortcut_edges_within_the_limit_are_still_accepted_and_fetched_once() {
    for order in [["v32", "v31"], ["v31", "v32"]] {
        let m = graph(33, &[]).await;
        // v0..v32 and no duplicates despite two paths to each of v0..v31.
        assert_eq!(resolve(&m, &order).await.unwrap(), 33, "{order:?}");
        fetched_once(&m, 33);
    }
    // Below a fetched node everything sits one level deeper: node(0) ->
    // v31(1) -> ... -> v0(32).
    for order in [["v31", "v30"], ["v30", "v31"]] {
        let m = graph(32, &order).await;
        assert_eq!(resolve(&m, &["node"]).await.unwrap(), 33, "node {order:?}");
        fetched_once(&m, 32);
    }
}
