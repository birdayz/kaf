//! Preflight walks previously verified rows without the network resolver.
use super::*;
use kaf_codec::Subject;

// The last valid row must POST. Only its successor exceeds a cumulative
// budget, even though all individual schemas fit.
async fn rejected_root(rows: &[(Subject, NewSchema)]) -> RegistryError {
    let ((root, schema), accepted) = rows.split_last().unwrap();
    let calls: Vec<_> = accepted
        .iter()
        .zip(1..)
        .map(|((subject, schema), id)| matching_post(&subject.name, schema, id, true))
        .collect();
    let server = scripted(&calls, |_| {}).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let mut plan = reg.writer_checks();
    for (subject, row) in accepted {
        plan.require_portable(subject);
        plan.register(subject, row, false).await.unwrap();
    }
    let err = plan.register(root, schema, false).await.unwrap_err();
    assert_requests(&server, &calls);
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
