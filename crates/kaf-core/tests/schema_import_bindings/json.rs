//! An import must reconcile standalone and portable JSON writers even
//! when their only common identity comes from a numbered read-back.

use super::*;

const ALIAS: &str = ":.east:alias";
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
    let writer = |schema: &str| {
        json!({"schemaType":"JSON","schema":schema,"references":[
            {"name":"/dir/leaf.json","subject":":.east:integer","version":1},
            {"name":"/leaf.json","subject":":.east:string","version":1}
        ]})
    };
    let root = |subject, version| {
        json!({"schemaType":"JSON","schema":PARENT,
        "references":refs("dir/mid.json", subject, version)})
    };
    let alias = writer(alias_file);
    let child = writer(RELATIVE);
    let source = root("mid", 1);
    let mut first = found(ALIAS, 4, 7, &writer(alias_stored));
    let mut second = found(mid, 5, id, &writer(FORMATTED));
    if shared != Shared::LocalId {
        first["guid"] = json!(GUID);
        second["guid"] = json!(GUID.to_uppercase());
    }
    let mut calls = vec![post(ALIAS, &alias, first)];
    if shared == Shared::GuidOnReadback {
        calls.extend([
            miss(mid, &child),
            post(
                &format!("{mid}/versions"),
                &child,
                json!({"id":id,"version":5}),
            ),
            get(&format!("{mid}/versions/5"), second),
        ]);
    } else {
        calls.push(post(mid, &child, second));
    }
    if !conflict {
        let remapped = root(mid, 5);
        calls.push(post(parent, &remapped, found(parent, 2, 12, &remapped)));
    }
    let rows = [(ALIAS, &alias), (mid, &child), (parent, &source)];
    let pin = format!("{mid}@5");
    let imported = run_rows(&rows, None, false, calls, conflict.then_some(&pin)).await;
    if !conflict {
        assert_eq!((imported[1].id, imported[1].version), (Some(id), Some(5)));
        assert_eq!(imported[2].subject, parent);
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
