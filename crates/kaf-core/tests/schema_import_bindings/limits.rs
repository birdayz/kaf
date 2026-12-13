//! Preflight walks previously verified rows without the network resolver.
use super::*;
use kaf_codec::Subject;

// Register all rows but the last through one plan, then the last one. A root
// that passes preflight POSTs exactly once; a rejected one sends nothing.
async fn register_last(
    rows: &[(Subject, NewSchema)],
    root_posts: bool,
) -> Result<(), RegistryError> {
    let ((root, schema), accepted) = rows.split_last().unwrap();
    let mut calls: Vec<_> = accepted
        .iter()
        .zip(1..)
        .map(|((subject, schema), id)| matching_post(&subject.name, schema, id, true))
        .collect();
    if root_posts {
        calls.push(matching_post(&root.name, schema, 99, true));
    }
    let server = scripted(&calls, |_| {}).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let mut plan = reg.writer_checks();
    for (subject, row) in accepted {
        plan.require_portable(subject);
        plan.register(subject, row, false).await.unwrap();
    }
    let result = plan.register(root, schema, false).await.map(|_| ());
    assert_requests(&server, &calls);
    result
}

// The last valid row must POST. Only its successor exceeds a cumulative
// budget, even though all individual schemas fit.
async fn rejected_root(rows: &[(Subject, NewSchema)]) -> RegistryError {
    let err = register_last(rows, false).await.unwrap_err();
    let RegistryError::WriterReference(inner) = err else {
        panic!("{err:?}")
    };
    *inner
}

#[tokio::test]
async fn known_chain_accepts_depth_32_and_rejects_the_next_parent_before_post() {
    // Depth is zero-based: the first edge is at depth 0, the 33rd at 32.
    for kind in [SchemaType::Avro, SchemaType::Json] {
        let chain: Vec<_> = (0..=34)
            .map(|i| {
                let name = format!("v{i}");
                let child = (i > 0).then(|| format!("v{}", i - 1));
                let schema = writer(kind, &name, child.as_deref());
                (Subject::new(name), schema)
            })
            .collect();
        let err = rejected_root(&chain).await;
        assert!(matches!(err, RegistryError::ReferenceDepth(_)), "{err:?}");
    }
}

// A chain v0 <- v1 <- ... <- v{top-1} and a root that refers to its newest
// row and, directly, to an older one (a shortcut), in either order.
fn shortcut_rows(
    kind: SchemaType,
    top: usize,
    shortcut: usize,
    shortcut_first: bool,
) -> Vec<(Subject, NewSchema)> {
    let mut rows: Vec<_> = (0..top)
        .map(|i| {
            let name = format!("v{i}");
            let child = (i > 0).then(|| format!("v{}", i - 1));
            let schema = writer(kind, &name, child.as_deref());
            (Subject::new(name), schema)
        })
        .collect();
    let mut children = [format!("v{}", top - 1), format!("v{shortcut}")];
    if shortcut_first {
        children.reverse();
    }
    let text = match kind {
        SchemaType::Avro => {
            let fields: Vec<_> = children
                .iter()
                .enumerate()
                .map(|(i, c)| json!({"name":format!("f{i}"), "type":c}))
                .collect();
            json!({"type":"record", "name":"root", "fields":fields}).to_string()
        }
        _ => {
            let all: Vec<_> = children
                .iter()
                .map(|c| json!({"$ref":format!("urn:shop:{c}")}))
                .collect();
            json!({"allOf":all}).to_string()
        }
    };
    let mut root = NewSchema::new(kind, text);
    for c in &children {
        root.references.push(Reference {
            name: match kind {
                SchemaType::Avro => c.clone(),
                _ => format!("urn:shop:{c}"),
            },
            subject: c.clone(),
            version: 1,
        });
    }
    rows.push((Subject::new("root"), root));
    rows
}

#[tokio::test]
async fn known_shortcut_edges_do_not_hide_the_deepest_path_in_either_order() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for shortcut_first in [false, true] {
            // root -> v33 -> ... -> v0 puts the last edge at depth 33, however
            // shallow the direct root -> v32 edge is.
            let rows = shortcut_rows(kind, 34, 32, shortcut_first);
            let err = rejected_root(&rows).await;
            assert!(
                matches!(err, RegistryError::ReferenceDepth(_)),
                "{kind:?} shortcut_first={shortcut_first}: {err:?}"
            );
            // Controls: the same fan-out one level shallower is accepted, so
            // the limit is on the longest path and nothing else.
            let rows = shortcut_rows(kind, 33, 31, shortcut_first);
            register_last(&rows, true)
                .await
                .unwrap_or_else(|e| panic!("{kind:?} shortcut_first={shortcut_first}: {e:?}"));
        }
    }
}

fn aliases(child: &str, count: usize) -> NewSchema {
    let mut schema = NewSchema::new(SchemaType::Json, "");
    let mut all = Vec::new();
    for i in 0..count {
        let name = format!("urn:shop:{child}:{i}");
        all.push(json!({"$ref":name}));
        schema.references.push(Reference {
            name,
            subject: child.to_owned(),
            version: 1,
        });
    }
    schema.schema = json!({"allOf":all}).to_string();
    schema
}

#[tokio::test]
async fn known_aliases_count_toward_the_parent_edge_limit() {
    // The middle row fits on its own. Its 1023 aliases of one leaf still
    // count as 1023 edges when reached through one or two parent aliases.
    let err = rejected_root(&[
        (Subject::new("a"), writer(SchemaType::Json, "a", None)),
        (Subject::new("b"), aliases("a", 1023)),
        (Subject::new("boundary"), aliases("b", 1)),
        (Subject::new("over"), aliases("b", 2)),
    ])
    .await;
    assert!(matches!(err, RegistryError::ReferenceLimit), "{err:?}");
}
