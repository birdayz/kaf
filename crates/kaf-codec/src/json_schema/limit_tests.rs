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
    let c = JsonSchemaCodec::parse_refs(
        r#"{"$ref":"child.json#/properties/x"}"#,
        [("child.json", examples.to_string().as_str())],
    )
    .unwrap();
    c.validate(&json!(42)).unwrap();
    assert!(c.validate(&json!("42")).is_err());
}

#[test]
fn external_fragments_are_normalized_before_charging_the_queue() {
    let url = format!("https://example.test/{}/child.json", "x".repeat(128 * 1024));
    let refs: Vec<_> = (0..64)
        .map(|i| json!({"$ref":format!("{i}/leaf.json")}))
        .collect();
    for (base, segment, field, selected) in [
        ("", "examples", "examples", true),
        ("", "%65xamples", "examples", true),
        ("", "%65xamples", "%65xamples", false),
        // A fragment on the base makes referencing reattach, not normalize.
        ("#v", "%65xamples", "examples", false),
        ("#v", "%65xamples", "%65xamples", true),
        ("#v", "a b", "a%20b", true),
    ] {
        let root = json!({"$ref":format!("{url}#/{segment}/0")});
        let child = json!({(field):[{"allOf":refs}]}).to_string();
        let docs = References::parse([("child.json", child.as_str())]).unwrap();
        docs.preflight(&root, &uri::from_str(base).unwrap())
            .unwrap();
        let result = docs.retrieve(&uri::from_str(&url).unwrap());
        if selected {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("expanded bytes"), "{base} {segment}: {err}");
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn node_relative_queue_shortcuts_only_follow_direct_ref_and_schema() {
    let doc = |example: Json, n| {
        let node = json!({"$ref":"#/examples/0", "examples":[example]});
        json!({"allOf":vec![node;n]})
    };
    for key in ["$ref", "$schema"] {
        let target = json!({(key):"child.json"});
        queue(&doc(target.clone(), 512)).unwrap();
        let err = queue(&doc(target, 513)).unwrap_err();
        assert!(err.contains("1024 references"), "{key}: {err}");
    }
    for target in [
        json!({"$dynamicRef":"child.json"}),
        json!({"$recursiveRef":"#"}),
        json!({"allOf":[{"$ref":"child.json"}]}),
    ] {
        queue(&doc(target, 1024)).unwrap();
    }
}

#[test]
fn root_pointer_queue_inherits_the_id_and_skips_scanned_definitions() {
    let target = json!({"allOf":vec![json!({"$ref":"leaf.json"});100]});
    let mut doc = json!({"$ref":"#/examples/0", "examples":[target]});
    queue(&doc).unwrap();
    doc["$id"] = json!(format!("https://example.test/{}/", "x".repeat(32 * 1024)));
    assert!(queue(&doc).unwrap_err().contains("expanded bytes"));

    let def = json!({"allOf":vec![json!({"$ref":"leaf.json"});1023]});
    queue(&json!({"$ref":"#/$defs/used", "$defs":{"used":def}})).unwrap();
}

#[test]
fn queue_node_storage_includes_boolean_schemas() {
    // One node for the root and one for each allOf member.
    let n = 8 * 1024 * 1024 / size_of::<Json>() - 1;
    let mut doc = json!({"allOf":vec![true; n]});
    queue(&doc).unwrap();
    doc["allOf"].as_array_mut().unwrap().push(Json::Bool(true));
    assert!(queue(&doc).unwrap_err().contains("expanded bytes"));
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
fn dependency_arrays_own_the_base_and_keyword_location_in_active_drafts() {
    let id = format!("https://example.test/{}/", "x".repeat(32 * 1024));
    let field = "/~".repeat(8 * 1024);
    let old = "http://json-schema.org/draft-07/schema#";
    for key in ["dependencies", "dependentRequired"] {
        let doc = |n| {
            let fields: serde_json::Map<_, _> = (0..n)
                .map(|i| (format!("x{i}"), json!(["$ref", "#/examples/0"])))
                .collect();
            json!({"$id":id, (key):fields})
        };
        let c = JsonSchemaCodec::parse(&doc(200).to_string(), &[]).unwrap();
        assert!(c.validate(&json!({"x0":1})).is_err());
        c.validate(&json!({"x0":1,"$ref":true,"#/examples/0":2}))
            .unwrap();
        let mut wide = doc(300);
        compile_only_limit(&wide);
        wide["$schema"] = json!(old);
        if key == "dependencies" {
            compile_only_limit(&wide);
        } else {
            JsonSchemaCodec::parse(&wide.to_string(), &[]).unwrap();
        }
        // The escaped parent path alone can also exhaust the budget.
        let mut nested = doc(300);
        nested.as_object_mut().unwrap().remove("$id");
        compile_only_limit(&json!({"properties":{(&field):nested}}));
    }
}

#[test]
fn fetched_legacy_tuples_and_additional_items_compile_even_under_2020_12() {
    let root = r#"{"$ref":"child.json"}"#;
    let parse = |child: &Json| {
        JsonSchemaCodec::parse_refs(root, [("child.json", child.to_string().as_str())])
    };
    // The fetched target itself owns one copy of the large definition.
    let leaf = json!({"description":"x".repeat(512 * 1024), "type":"integer"});
    for tuple in [true, false] {
        let doc = |n| {
            let refs = vec![json!({"$ref":"#/$defs/leaf"}); n];
            if tuple {
                json!({"$defs":{"leaf":leaf}, "items":refs})
            } else {
                json!({"$defs":{"leaf":leaf}, "items":[true], "additionalItems":{"allOf":refs}})
            }
        };
        let c = parse(&doc(14)).unwrap();
        c.validate(&json!([42, 42])).unwrap();
        assert!(c.validate(&json!([42, "42"])).is_err());
        let mut over = doc(15);
        let err = parse(&over).unwrap_err();
        assert!(err.contains("expanded bytes"), "tuple={tuple}: {err}");
        if !tuple {
            over["items"] = json!({"type":"string"});
            parse(&over).unwrap().validate(&json!(["s", "s"])).unwrap();
        }
    }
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
fn nested_filters_charge_owned_inline_data_without_compiling_it_as_a_schema() {
    let big = "x".repeat(512 * 1024);
    for leaf in [
        json!({"const":big}),
        // Short paths keep these cases dependent on the copied name arrays.
        json!({"required":[big]}),
        json!({"dependencies":{"x":[big]}}),
        json!({"dependentRequired":{"x":[big]}}),
        // The validator retains options as well as comparison values.
        json!({"enum":["x".repeat(256 * 1024)]}),
        json!({"x-annotation":{"$ref":"not-a-schema", "value":big}}),
    ] {
        for array in [false, true] {
            let mut doc = leaf.clone();
            for depth in 1..=4 {
                doc = if array {
                    json!({"contains":doc,"unevaluatedItems":false})
                } else {
                    json!({"properties":{"x":doc},"unevaluatedProperties":false})
                };
                if depth == 3 {
                    JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
                }
            }
            // Four doublings: 16 copies plus node overhead exceed 8 MiB.
            compile_only_limit(&doc);
        }
    }
}

#[test]
fn nested_contains_filters_charge_each_pattern_before_regex_compilation() {
    // Exercise the guard directly: even on regression, don't build 2,048
    // regexes. Only the pattern length differs between the two schemas.
    let preflight = |bytes| {
        let mut doc = json!({"pattern":"x".repeat(bytes)});
        for _ in 0..11 {
            doc = json!({"contains":doc,"unevaluatedItems":false});
        }
        queue(&doc).unwrap();
        let draft = Draft::default();
        let base = uri::from_str("").unwrap();
        let registry =
            Registry::try_new(base.as_str(), draft.create_resource(doc.clone())).unwrap();
        limits::Compilation::default().visit(&doc, &registry.resolver(base), draft, 0)
    };
    preflight(2 * 1024).unwrap();
    assert!(matches!(
        preflight(8 * 1024),
        Err(limits::CompileLimit::Budget(_))
    ));
}

#[test]
fn public_parse_checks_repeated_pattern_budget_before_regex_compilation() {
    // An unmatched closing parenthesis fails on the first regex compilation.
    let mut doc = json!({"pattern":format!("){}", "x".repeat(8191))});
    for _ in 0..9 {
        doc = json!({"contains":doc,"unevaluatedItems":false});
    }
    let err = JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap_err();
    assert!(err.contains("regex"), "{err}");

    // One more doubling puts the same 8 KiB pattern over budget with node overhead.
    compile_only_limit(&json!({"contains":doc,"unevaluatedItems":false}));
}

#[test]
fn filter_reference_counts_and_copies_have_independent_cutoffs() {
    let sibling = json!({"$ref":"#/$defs/leaf", "unevaluatedProperties":false});
    for (bytes, n) in [(512 * 1024, 7), (0, 512)] {
        let mut doc = json!({"$defs":{"leaf":{"description":"x".repeat(bytes)}}, "allOf":vec![sibling.clone();n]});
        JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
        doc["allOf"].as_array_mut().unwrap().push(sibling.clone());
        compile_only_limit(&doc);
    }
}

#[test]
fn filter_field_storage_is_additional_to_the_ordinary_location() {
    let mut doc =
        json!({"properties":{("x".repeat(4 * 1024 * 1024)):true}, "unevaluatedProperties":true});
    JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
    doc["unevaluatedProperties"] = Json::Bool(false);
    compile_only_limit(&doc);
}

#[test]
fn inactive_conditionals_and_wrong_draft_references_are_not_filter_cycles() {
    for filter in ["unevaluatedItems", "unevaluatedProperties"] {
        for (draft, ignored, active) in [
            ("2019-09", "$dynamicRef", "$recursiveRef"),
            ("2020-12", "$recursiveRef", "$dynamicRef"),
        ] {
            let mut doc = json!({"$schema":format!("https://json-schema.org/draft/{draft}/schema"), (filter):false, (ignored):"#"});
            JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
            for branch in ["then", "else"] {
                doc[branch] = json!({"$ref":"#"});
                JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
                // The ordinary if validator understands booleans. The separate
                // conditional filter only exists for object-valued conditions.
                doc["if"] = Json::Bool(true);
                JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
                doc["if"] = json!({});
                let err = JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap_err();
                assert!(
                    err.contains("recursive JSON Schema unevaluated filters"),
                    "{err}"
                );
                doc.as_object_mut().unwrap().remove(branch);
                doc.as_object_mut().unwrap().remove("if");
            }
            doc[active] = json!("#");
            let err = JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap_err();
            assert!(
                err.contains("recursive JSON Schema unevaluated filters"),
                "{err}"
            );
        }
    }
}

#[test]
fn filter_recompilation_follows_applicators_and_schema_valued_filters() {
    let target = json!({"$ref":"#/definitions/leaf"});
    let leaf = json!({"description":"x".repeat(512*1024)});
    // Max siblings before 16 copies: three visits for the if condition
    // (regular, filter condition, nested filter), two for branches, and
    // one for the unevaluated schema, compiled only through its filter.
    for (sibling, n) in [
        (json!({"if":target,"then":{},"unevaluatedItems":false}), 5),
        (json!({"if":{},"then":target,"unevaluatedItems":false}), 7),
        (
            json!({"if":{},"else":target,"unevaluatedProperties":false}),
            7,
        ),
        (
            json!({"dependentSchemas":{"x":{"properties":{"y":target}}},"unevaluatedProperties":false}),
            7,
        ),
        (
            json!({"additionalProperties":target,"unevaluatedProperties":false}),
            7,
        ),
        (json!({"unevaluatedProperties":target}), 15),
        (json!({"unevaluatedItems":target}), 15),
    ] {
        let mut doc = json!({"definitions":{"leaf":leaf}, "allOf":vec![sibling.clone();n]});
        JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
        doc["allOf"].as_array_mut().unwrap().push(sibling);
        compile_only_limit(&doc);
    }
    for sibling in [
        json!({"contains":target, "unevaluatedItems":true}),
        json!({"additionalProperties":target, "unevaluatedProperties":true}),
    ] {
        let mut doc = json!({"definitions":{"leaf":leaf}, "allOf":vec![sibling;15]});
        JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
        doc["$schema"] = json!("http://json-schema.org/draft-07/schema#");
        for branch in doc["allOf"].as_array_mut().unwrap() {
            branch["unevaluatedItems"] = Json::Bool(false);
            branch["unevaluatedProperties"] = Json::Bool(false);
        }
        JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
    }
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
