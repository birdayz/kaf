//! Exercise the collection and compilation bounds independently: a failure
//! during compilation alone is too late to protect the resolver's queue.
use super::*;
use serde_json::json;

fn queue(doc: &Json) -> Result<(), String> {
    References::parse([])?.preflight(doc, &uri::from_str("").unwrap())
}

fn compile_only_limit(doc: &Json) {
    queue(doc).unwrap();
    let err = JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap_err();
    assert!(err.contains("expanded bytes"), "{err}");
}

#[test]
fn mixed_draft_fragments_use_the_registry_default_even_if_visited_in_another_draft() {
    let old = "http://json-schema.org/draft-07/schema#";
    let modern = "https://json-schema.org/draft/2020-12/schema";
    let refs = vec![json!({"$ref":"leaf.json"}); 1024];
    let url = "https://example.test/child.json";
    for (default, other, target) in [
        (
            Draft::Draft202012,
            old,
            json!({"$defs":{"hidden":{"allOf":refs}}}),
        ),
        (Draft::Draft7, modern, json!({"items":[{"allOf":refs}]})),
    ] {
        let child =
            json!({"$schema":other, "examples":[target],"properties":{"x":target}}).to_string();
        for path in ["/examples/0", "/properties/x"] {
            let mut docs = References::parse([("child.json", child.as_str())]).unwrap();
            docs.draft = default;
            let base = uri::from_str("").unwrap();
            docs.preflight(&json!({"$ref":format!("{url}#{path}")}), &base)
                .unwrap();
            let err = docs
                .retrieve(&uri::from_str(url).unwrap())
                .unwrap_err()
                .to_string();
            assert!(err.contains("1024 references"), "{default:?} {path}: {err}");
        }
        let mut control = References::parse([("child.json", child.as_str())]).unwrap();
        control.draft = default;
        control.retrieve(&uri::from_str(url).unwrap()).unwrap();
    }
}

#[test]
fn pointer_shortcuts_neither_bypass_parent_ids_nor_select_unrelated_examples() {
    let target = json!({"allOf":(0..100).map(|i|json!({"$ref":format!("{i}/leaf.json")})).collect::<Vec<_>>()});
    let doc = json!({"$ref":"#/$defs/parent/$defs/target","$defs":{"parent":{
        "$id":format!("https://example.test/{}/", "x".repeat(32*1024)),"$defs":{"target":target}}}});
    assert!(queue(&doc).unwrap_err().contains("expanded bytes"));
    let examples = json!({"examples":[{"type":"integer"}],"properties":{"x":{"$ref":"#/examples/0",
        "examples":[{"allOf":vec![json!({"$ref":"not-selected"});1025]}]}}});
    let c = JsonSchemaCodec::parse(&examples.to_string(), &[]).unwrap();
    c.validate(&json!({"x":42})).unwrap();
    assert!(c.validate(&json!({"x":"42"})).is_err());
}

#[test]
fn uri_queue_charges_long_reference_text_and_unreferenced_ids() {
    for key in ["$ref", "$id"] {
        let docs: Vec<_> = (0..90)
            .map(|i| json!({(key):format!("https://example.test/{i}/{}", "x".repeat(32*1024))}))
            .collect();
        queue(&json!({"allOf":&docs[..80]})).unwrap();
        let err = queue(&json!({"allOf":docs})).unwrap_err();
        assert!(err.contains("expanded bytes"), "{key}: {err}");
    }
}

#[test]
fn custom_draft_tuple_uses_its_draft_for_both_bounds() {
    let meta = r#"{"$schema":"http://json-schema.org/draft-07/schema#"}"#;
    let docs = [("meta.json", meta)];
    let make = |n| {
        json!({"$schema":"https://example.test/meta.json",
        "definitions":{"leaf":{"description":"x".repeat(512*1024),"type":"integer"}},
        "items":vec![json!({"$ref":"#/definitions/leaf"});n]})
    };
    let c = JsonSchemaCodec::parse_refs(&make(15).to_string(), docs).unwrap();
    c.validate(&json!([42])).unwrap();
    let err = JsonSchemaCodec::parse_refs(&make(16).to_string(), docs).unwrap_err();
    assert!(err.contains("expanded bytes"), "{err}");
    let mut node = make(0);
    node["definitions"]["unused"] = json!({"items":vec![json!({"$ref":"#"});1024]});
    let err = JsonSchemaCodec::parse_refs(&node.to_string(), docs).unwrap_err();
    assert!(err.contains("1024 references"), "{err}");
}

#[test]
fn compilation_limits_repeated_small_chains_independently_of_the_queue() {
    let mut root = json!({"$defs":{"leaf":true, "indirect":{"$ref":"#/$defs/leaf"}},
        "allOf":vec![json!({"$ref":"#/$defs/indirect"});512]});
    JsonSchemaCodec::parse(&root.to_string(), &[])
        .unwrap()
        .validate(&json!(1))
        .unwrap();
    root["allOf"]
        .as_array_mut()
        .unwrap()
        .push(json!({"$ref":"#/$defs/leaf"}));
    compile_only_limit(&root);
}

#[test]
fn compilation_depth_is_distinct_from_cycles_and_byte_limits() {
    let mut root = json!({"$ref":"#/$defs/n1","$defs":{}});
    for n in 1..127 {
        root["$defs"][format!("n{n}")] = json!({"$ref":format!("#/$defs/n{}",n+1)});
    }
    root["$defs"]["n127"] = json!({"type":"integer"});
    let c = JsonSchemaCodec::parse(&root.to_string(), &[]).unwrap();
    c.validate(&json!(42)).unwrap();
    assert!(c.validate(&json!("42")).is_err());
    root["$defs"]["n127"] = json!({"$ref":"#/$defs/n128"});
    root["$defs"]["n128"] = json!({});
    let err = JsonSchemaCodec::parse(&root.to_string(), &[]).unwrap_err();
    assert!(err.contains("128 nested schema objects"), "{err}");
    let tree = json!({"type":"object","properties":{"next":{"$ref":"#"}}});
    let c = JsonSchemaCodec::parse(&tree.to_string(), &[]).unwrap();
    c.validate(&json!({"next":{"next":{}}})).unwrap();
    assert!(c.validate(&json!({"next":{"next":1}})).is_err());
}

#[test]
fn schema_dependencies_compile_in_newer_drafts_too() {
    for draft in ["2019-09", "2020-12"] {
        let doc = |n| {
            json!({"$schema":format!("https://json-schema.org/draft/{draft}/schema"),
            "$defs":{"leaf":{"description":"x".repeat(512*1024), "required":["y"]}},
            "dependencies":{"x":{"allOf":vec![json!({"$ref":"#/$defs/leaf"});n]},"z":["u","v"]}})
        };
        let c = JsonSchemaCodec::parse(&doc(15).to_string(), &[]).unwrap();
        c.validate(&json!({"x":1,"y":1})).unwrap();
        assert!(c.validate(&json!({"x":1})).is_err());
        compile_only_limit(&doc(16));
    }
    let root = json!({"$schema":"http://json-schema.org/draft-07/schema#",
        "definitions":{"leaf":true},"dependencies":{"x":{"allOf":vec![json!({"$ref":"#/definitions/leaf"});1000]}}});
    JsonSchemaCodec::parse(&root.to_string(), &[]).unwrap();
}

#[test]
fn nested_unevaluated_filters_recompile_children() {
    for key in ["properties", "contains", "allOf"] {
        let mut doc = json!({"$ref":"#/$defs/leaf"});
        for _ in 0..5 {
            doc = match key {
                "properties" => json!({"properties":{"x":doc},"unevaluatedProperties":false}),
                "contains" => json!({"contains":doc,"unevaluatedItems":false}),
                _ => json!({"allOf":[doc],"unevaluatedProperties":false}),
            };
        }
        doc["$defs"] = json!({"leaf":{"description":"x".repeat(1024)}});
        JsonSchemaCodec::parse(&doc.to_string(), &[])
            .unwrap()
            .validate(&json!(1))
            .unwrap();
        doc["$defs"]["leaf"]["description"] = json!("x".repeat(512 * 1024));
        compile_only_limit(&doc);
    }
    let looped = json!({"$ref":"#","unevaluatedItems":false});
    let err = JsonSchemaCodec::parse(&looped.to_string(), &[]).unwrap_err();
    assert!(
        err.contains("recursive JSON Schema unevaluated filters"),
        "{err}"
    );
}

#[test]
fn anchors_dynamic_and_recursive_references_charge_the_selected_resource() {
    for key in ["$ref", "$dynamicRef", "$recursiveRef"] {
        let make = |n| {
            let big = "x".repeat(512 * 1024);
            if key == "$recursiveRef" {
                json!({"$schema":"https://json-schema.org/draft/2019-09/schema","description":big,
                    "type":"object","properties":{"next":{"allOf":vec![json!({(key):"#"});n]}}})
            } else {
                let anchor = if key == "$ref" {
                    "$anchor"
                } else {
                    "$dynamicAnchor"
                };
                json!({"$defs":{"leaf":{"$id":"https://example.test/inner", (anchor):"a", "description":big,"type":"object"}},
                    "allOf":vec![json!({(key):"https://example.test/inner#a"});n]})
            }
        };
        let c = JsonSchemaCodec::parse(&make(2).to_string(), &[]).unwrap();
        c.validate(&json!({})).unwrap();
        compile_only_limit(&make(16));
    }
}

#[test]
fn repeated_target_budget_includes_object_keys_and_array_storage() {
    for data in [
        json!({("x".repeat(512*1024)):null}),
        json!(vec![1; 512 * 1024 / size_of::<Json>()]),
    ] {
        let doc = |n| json!({"$defs":{"leaf":{"default":data}},"allOf":vec![json!({"$ref":"#/$defs/leaf"});n]});
        JsonSchemaCodec::parse(&doc(2).to_string(), &[]).unwrap();
        compile_only_limit(&doc(16));
    }
}
