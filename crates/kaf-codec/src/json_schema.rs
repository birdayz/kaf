//! JSON Schema: payloads are JSON; validation is optional (`--validate`).

#[cfg(test)]
mod limit_tests;
mod limits;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::registry::ReferenceBudget;

use jsonschema::{Retrieve, Uri, Validator};
use referencing::{Draft, Registry, uri};
use serde_json::Value as Json;

fn root_references(schema: &Json) -> Option<HashSet<*const Json>> {
    // Mark only actual reference values, not other occurrences of the same
    // string (e.g. const, examples or the name of a property).
    fn collect(
        node: &Json,
        draft: Draft,
        refs: &mut HashSet<*const Json>,
        budget: &mut ReferenceBudget,
    ) -> Result<(), crate::registry::RegistryError> {
        if node.get("$id").is_some()
            || node.get("id").is_some()
            || draft.detect(node).ok() != Some(draft)
        {
            return Ok(());
        }
        if let Some(value) = node.get("$ref") {
            budget.charge(1, 0)?;
            refs.insert(std::ptr::from_ref(value));
        }
        for child in draft.subresources_of(node) {
            collect(child, draft, refs, budget)?;
        }
        Ok(())
    }

    let draft = Draft::default().detect(schema).ok()?;
    let mut refs = HashSet::new();
    collect(schema, draft, &mut refs, &mut ReferenceBudget::default()).ok()?;
    (!refs.is_empty()).then_some(refs)
}

fn rootable(relative: &str) -> bool {
    referencing::UriRef::parse(relative).is_ok_and(|uri| {
        !uri.has_scheme()
            && uri.authority().is_none()
            && !uri.path().as_str().is_empty()
            && !uri.path().as_str().starts_with('/')
    })
}

/// Redpanda returns e.g. `address.json` as `/address.json` even without
/// normalize=true. At the writer root (json-schema:///) they resolve to
/// the same URI. Never apply this to instance data or under another base.
pub(crate) fn same_writer(a: &Json, b: &Json) -> bool {
    fn rooted(relative: &str, absolute: &str) -> bool {
        absolute.strip_prefix('/') == Some(relative) && rootable(relative)
    }

    fn equal(a: &Json, b: &Json, refs: &HashSet<*const Json>) -> bool {
        match (a, b) {
            (Json::Object(x), Json::Object(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .all(|(key, v)| y.get(key).is_some_and(|w| equal(v, w, refs)))
            }
            (Json::Array(x), Json::Array(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(v, w)| equal(v, w, refs))
            }
            (Json::String(x), Json::String(y)) if x != y => {
                refs.contains(&std::ptr::from_ref(a)) && (rooted(x, y) || rooted(y, x))
            }
            _ => a == b,
        }
    }

    a == b || root_references(a).is_some_and(|refs| equal(a, b, &refs))
}

/// Canonical standalone writer and, separately, the original slash choices
/// in sorted schema order. Use exactly the reference sites of same_writer.
pub(crate) fn root_spelling(schema: &mut Json) -> Option<Vec<u8>> {
    fn visit(node: &mut Json, refs: &HashSet<*const Json>, spelling: &mut Vec<u8>) {
        let reference = refs.contains(&std::ptr::from_ref(node));
        match node {
            Json::String(path) if reference => {
                if rootable(path) {
                    path.insert(0, '/');
                    spelling.push(0);
                } else if path.strip_prefix('/').is_some_and(rootable) {
                    spelling.push(1);
                }
            }
            Json::Array(items) => {
                for item in items {
                    visit(item, refs, spelling);
                }
            }
            Json::Object(map) => {
                for item in map.values_mut() {
                    visit(item, refs, spelling);
                }
            }
            // Value compares -0.0 and 0.0 equal, but serializes them differently.
            Json::Number(n) if n.is_f64() && n.as_f64() == Some(0.0) => *node = Json::from(0.0),
            _ => {}
        }
    }

    schema.sort_all_objects();
    let refs = root_references(schema)?;
    let mut spelling = Vec::new();
    visit(schema, &refs, &mut spelling);
    (!spelling.is_empty()).then_some(spelling)
}

/// A parsed registry JSON Schema with its references.
#[derive(Debug)]
pub struct JsonSchemaCodec {
    schema: Json,
    validator: Validator,
}

/// Serves referenced schemas by their reference name: an absolute URI, or a
/// relative name resolved against the referencing schema.
pub(crate) struct References {
    names: HashMap<referencing::UriRef<String>, usize>,
    docs: Vec<(Json, usize)>,
    retrievals: Mutex<ReferenceBudget>,
    draft: Draft,
    queue: Mutex<limits::Queue>,
}

impl References {
    pub(crate) fn parse<'a>(
        refs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, String> {
        let mut budget = ReferenceBudget::default();
        let mut names = HashMap::new();
        let mut docs = Vec::new();
        let mut parsed = HashMap::new();
        for (name, text) in refs {
            budget
                .charge(1, name.len() + text.len())
                .map_err(|e| e.to_string())?;
            let original = referencing::UriRef::parse(name)
                .map_err(|e| format!("invalid JSON Schema reference name {name:?}: {e}"))?;
            // Removing ./ must never introduce a scheme or an absolute path.
            let raw = name.strip_prefix("./").unwrap_or(name);
            let key = referencing::UriRef::parse(raw)
                .map_err(|e| format!("invalid JSON Schema reference name {name:?}: {e}"))?
                .normalize();
            // Relative dot segments require a retrieval base. Do not ignore
            // such a binding and accidentally match a shorter public suffix.
            if key.has_scheme() != original.has_scheme()
                || (raw != name && raw.starts_with('/'))
                || key.fragment().is_some()
                || (!key.has_scheme()
                    && (key.authority().is_some()
                        || key
                            .path()
                            .as_str()
                            .split('/')
                            .any(|p| matches!(p, "." | ".."))))
            {
                return Err(format!(
                    "use an absolute URI or a plain path for JSON Schema reference {name:?}"
                ));
            }
            let index = match parsed.get(text) {
                Some(&index) => index,
                None => {
                    let doc = serde_json::from_str(text)
                        .map_err(|e| format!("invalid referenced JSON Schema {name}: {e}"))?;
                    let index = docs.len();
                    parsed.insert(text, index);
                    docs.push((doc, text.len()));
                    index
                }
            };
            if (!key.has_scheme() && key.path().as_str().is_empty())
                || names.insert(key, index).is_some()
            {
                return Err(format!(
                    "empty or duplicate JSON Schema reference name {name:?}"
                ));
            }
        }
        Ok(Self {
            names,
            docs,
            retrievals: Mutex::default(),
            draft: Draft::default(),
            queue: Mutex::default(),
        })
    }

    fn preflight(&self, doc: &Json, base: &Uri<String>) -> Result<(), String> {
        self.queue
            .lock()
            .map_err(|_| "reference budget unavailable")?
            .document(doc, base, self.draft)
            .map_err(|e| e.to_string())
    }

    pub(crate) fn documents(&self) -> impl Iterator<Item = &Json> {
        self.docs.iter().map(|(doc, _)| doc)
    }

    /// The validator and field masks must agree. Neither should select a
    /// document by hash iteration order when multiple suffixes match.
    pub(crate) fn lookup(&self, uri: &Uri<String>) -> Result<&Json, String> {
        self.document(uri).map(|(doc, _)| doc)
    }

    fn document(&self, uri: &Uri<String>) -> Result<&(Json, usize), String> {
        let u = uri.as_str();
        let mut matches = self.names.iter().filter(|(name, _)| {
            if name.has_scheme() {
                return u == name.as_str();
            }
            let path = uri.path().as_str();
            let relative = name.path().as_str();
            name.query() == uri.query()
                && (path == relative
                    || (!relative.starts_with('/')
                        && path
                            .strip_suffix(relative)
                            .is_some_and(|p| p.ends_with('/'))))
        });
        let (_, doc) = matches
            .next()
            .ok_or_else(|| format!("schema reference {u} is not among the registry references"))?;
        if matches.next().is_some() {
            return Err(format!(
                "ambiguous JSON Schema reference {u}; use distinct registry reference names"
            ));
        }
        Ok(&self.docs[*doc])
    }
}

impl Retrieve for References {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> Result<Json, Box<dyn std::error::Error + Send + Sync>> {
        let (doc, len) = self.document(uri)?;
        self.retrievals
            .lock()
            .map_err(|_| "reference budget unavailable")?
            .charge(1, *len)?;
        self.preflight(doc, uri)?;
        Ok(doc.clone())
    }
}

impl JsonSchemaCodec {
    /// Parses a schema; `references` are `(reference name, schema text)` pairs.
    pub fn parse(schema: &str, references: &[(String, String)]) -> Result<Self, String> {
        Self::parse_refs(
            schema,
            references.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        )
    }

    pub(crate) fn parse_refs<'a>(
        schema: &str,
        references: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, String> {
        let schema: Json =
            serde_json::from_str(schema).map_err(|e| format!("invalid JSON Schema: {e}"))?;
        let mut docs = References::parse(references)?;
        let invalid = |e| format!("invalid JSON Schema: {e}");
        // Match jsonschema's draft selection for a registered custom meta-schema.
        let draft = match Draft::default().detect(&schema) {
            Err(referencing::Error::UnknownSpecification { specification }) => {
                let meta = uri::from_str(&specification).map_err(invalid)?;
                Draft::default()
                    .detect(docs.lookup(&meta)?)
                    .map_err(invalid)?
            }
            other => other.map_err(invalid)?,
        };
        docs.draft = draft;
        let root = draft.create_resource_ref(&schema);
        let base = uri::from_str(root.id().unwrap_or("json-schema:///")).map_err(invalid)?;
        docs.preflight(&schema, &base)?;
        // Populate exactly the registry that will be used to compile. Resolve
        // pointers, anchors and nested IDs through it, not a second URI matcher.
        let registry = Registry::options()
            .draft(draft)
            .retriever(docs)
            .build([(base.as_str(), draft.create_resource(schema.clone()))])
            .map_err(invalid)?;
        let resolver = registry
            .resolver(base)
            .in_subresource(root)
            .map_err(invalid)?;
        limits::Compilation::default()
            .visit(&schema, &resolver, draft, 0)
            .map_err(|e| e.to_string())?;
        let validator = jsonschema::options()
            .with_draft(draft)
            .with_registry(registry)
            .with_retriever(referencing::DefaultRetriever)
            .build(&schema)
            .map_err(|e| format!("invalid JSON Schema: {e}"))?;
        Ok(Self { schema, validator })
    }

    pub fn schema(&self) -> &Json {
        &self.schema
    }

    /// The schema's `title` (used by record name strategies, like Confluent).
    pub fn title(&self) -> Option<String> {
        self.schema
            .get("title")
            .and_then(Json::as_str)
            .map(str::to_string)
    }

    /// Validates a value; the error lists up to five violations with their paths.
    pub fn validate(&self, value: &Json) -> Result<(), String> {
        let errors: Vec<String> = self
            .validator
            .iter_errors(value)
            .take(5)
            .map(|e| {
                let path = e.instance_path.to_string();
                format!("{}: {e}", if path.is_empty() { "$" } else { &path })
            })
            .collect();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "value does not match the JSON Schema: {}",
                errors.join("; ")
            ))
        }
    }
}

/// Parses a JSON payload.
pub fn decode(bytes: &[u8]) -> Result<Json, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("payload is not JSON: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_with_references() {
        let address =
            r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#;
        let customer = r#"{"title":"Customer","type":"object","properties":{
            "name":{"type":"string"},"home":{"$ref":"address.json"}},"required":["name"]}"#;
        let c =
            JsonSchemaCodec::parse(customer, &[("address.json".into(), address.into())]).unwrap();
        assert_eq!(c.title().as_deref(), Some("Customer"));
        c.validate(&json!({"name": "ada", "home": {"city": "Berlin"}}))
            .unwrap();
        let err = c.validate(&json!({"name": 1, "home": {}})).unwrap_err();
        assert!(err.contains("/name"), "{err}");
        assert!(err.contains("city"), "{err}");
        let abs = r#"{"$ref":"https://example.com/address.json"}"#;
        let c = JsonSchemaCodec::parse(
            abs,
            &[("https://example.com/address.json".into(), address.into())],
        )
        .unwrap();
        assert!(c.validate(&json!({})).is_err());
        assert!(JsonSchemaCodec::parse("{", &[]).is_err());
        assert!(JsonSchemaCodec::parse(r#"{"type": 5}"#, &[]).is_err());
    }

    #[test]
    fn registry_documents_must_match_unambiguously() {
        let root = r#"{"$ref":"https://example.com/dir/address.json"}"#;
        let city = r#"{"type":"string"}"#;
        let absolute = "https://example.com/dir/address.json";
        let relative = "dir/address.json";
        for name in [absolute, relative, "./dir/address.json", "address.json"] {
            let c = JsonSchemaCodec::parse(root, &[(name.into(), city.into())]).unwrap();
            c.validate(&json!("Berlin")).unwrap();
            assert!(c.validate(&json!(1)).is_err());
        }
        for names in [
            [absolute, relative],
            [relative, "address.json"],
            [relative, "./dir/address.json"],
            ["", relative],
        ] {
            let refs = [
                (names[0].into(), city.into()),
                (names[1].into(), "{}".into()),
            ];
            assert!(JsonSchemaCodec::parse(root, &refs).is_err(), "{names:?}");
            let reversed = [refs[1].clone(), refs[0].clone()];
            assert!(
                JsonSchemaCodec::parse(root, &reversed).is_err(),
                "{names:?}"
            );
        }
    }

    #[test]
    fn registry_names_are_normalized_and_match_only_paths_or_exact_absolute_uris() {
        let absolute = "https://example.test/address.json";
        let short = "address.json";
        for name in [short, absolute] {
            let root = json!({"$ref":format!("https://example.test/other?next=/{name}")});
            assert!(
                JsonSchemaCodec::parse(&root.to_string(), &[(name.into(), "{}".into())]).is_err()
            );
        }
        let upper = "HTTPS://EXAMPLE.TEST/address.json";
        let root = json!({"$ref":absolute}).to_string();
        JsonSchemaCodec::parse(&root, &[(upper.into(), "{}".into())]).unwrap();
        for name in [upper, "dir/./address.json"] {
            let root = json!({"$ref":name}).to_string();
            let refs = [(name.into(), "{}".into()), (short.into(), "{}".into())];
            assert!(JsonSchemaCodec::parse(&root, &refs).is_err());
        }
        let root = json!({"$ref":format!("https://example.test/nested/{absolute}")});
        assert!(
            JsonSchemaCodec::parse(&root.to_string(), &[(absolute.into(), "{}".into())]).is_err()
        );
    }

    #[test]
    fn registered_meta_schema_selects_the_same_draft_for_collection_and_compilation() {
        let schema = r#"{"$schema":"https://example.test/meta.json","items":[{"type":"integer"}]}"#;
        let meta = r#"{"$schema":"http://json-schema.org/draft-07/schema#"}"#;
        let c = JsonSchemaCodec::parse_refs(schema, [("meta.json", meta)]).unwrap();
        c.validate(&json!([42])).unwrap();
        assert!(c.validate(&json!(["42"])).is_err());
    }

    #[test]
    fn invalid_bindings_fail_before_retrieval() {
        for name in [
            "../address.json",
            "//host/address.json",
            "address.json#fragment",
            "./v1:private/address.json",
            ".//host/address.json",
        ] {
            let err = JsonSchemaCodec::parse_refs("{}", [(name, "{}")]).unwrap_err();
            assert!(err.contains("plain path"), "{name}: {err}");
        }
    }

    #[test]
    fn aliases_share_documents_and_retrieval_cannot_expand_without_limit() {
        let large = json!({"description":"x".repeat(512*1024)}).to_string();
        let references = References::parse([("a", large.as_str()), ("b", large.as_str())]).unwrap();
        assert_eq!(references.documents().count(), 1);
        let uri = referencing::uri::from_str("https://example.test/a").unwrap();
        for _ in 0..15 {
            references.retrieve(&uri).unwrap();
        }
        assert!(
            references
                .retrieve(&uri)
                .unwrap_err()
                .to_string()
                .contains("expanded bytes")
        );
        let names: Vec<_> = (0..16).map(|n| n.to_string()).collect();
        let bindings = names.iter().map(|name| (name.as_str(), large.as_str()));
        let err = JsonSchemaCodec::parse_refs("{}", bindings).unwrap_err();
        assert!(err.contains("expanded bytes"), "{err}");
    }

    #[test]
    fn absolute_host_names_are_not_empty_relative_paths() {
        let root = r#"{"$ref":"https://example.test"}"#;
        let named = [(
            "https://example.test",
            r#"{"type":"string","confluent:tags":["PII"]}"#,
        )];
        let c = JsonSchemaCodec::parse_refs(root, named).unwrap();
        c.validate(&json!("text")).unwrap();
        assert!(c.validate(&json!(5)).is_err());
        let s = crate::registry::Schema {
            schema_type: crate::registry::SchemaType::Json,
            schema: root.into(),
            rule_set: Some(json!({"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]})),
            ..Default::default()
        };
        let mask = crate::contract::Contract::of_named(&s, &named).unwrap();
        assert!(!mask.payload);
        let mut v = json!("text");
        assert_eq!(mask.mask(&mut v), ["$"]);
        assert_eq!(v, "<encrypted>");
        for name in ["?private", "./?private"] {
            let err = JsonSchemaCodec::parse_refs("{}", [(name, "{}")]).unwrap_err();
            assert!(err.contains("empty or duplicate"), "{err}");
        }
        JsonSchemaCodec::parse_refs("{}", [("item?private", "{}")]).unwrap();
    }

    #[test]
    fn validator_and_binding_limits_are_independent() {
        let mut names = Vec::new();
        let mut refs = vec![];
        let tiny = [("leaf.json".to_owned(), "{}".to_owned())];
        let docs = References::parse([("leaf.json", "{}")]).unwrap();
        for i in 0..1025 {
            names.push((format!("{i}.json"), "{}".to_string()));
            refs.push(json!({"$ref":format!("{i}/leaf.json")}));
            let uri =
                referencing::uri::from_str(&format!("https://example.test/{i}/leaf.json")).unwrap();
            assert_eq!(docs.retrieve(&uri).is_ok(), i < 1024);
            if i >= 1023 {
                let root = json!({"allOf":refs}).to_string();
                assert_eq!(JsonSchemaCodec::parse(&root, &tiny).is_ok(), i < 1024);
                assert_eq!(JsonSchemaCodec::parse("{}", &names).is_ok(), i < 1024);
            }
        }
    }

    #[test]
    fn inherited_bases_are_charged_before_the_validator_queues_references() {
        let base = format!(
            "https://example.test/{}/parent.json",
            "x".repeat(128 * 1024)
        );
        let refs: Vec<_> = (0..100)
            .map(|i| json!({"$ref":format!("{i}/leaf.json")}))
            .collect();
        let parent = json!({"allOf":refs});
        let text = parent.to_string();
        let docs = References::parse([("parent.json", text.as_str())]).unwrap();
        let err = docs
            .retrieve(&uri::from_str(&base).unwrap())
            .unwrap_err()
            .to_string();
        assert!(err.contains("expanded bytes"), "{err}");
        let mut nested = parent.clone();
        nested["$id"] = json!(base);
        for root in [json!({"$ref":base}), json!({"allOf":[nested]})] {
            let text = parent.to_string();
            let err = JsonSchemaCodec::parse_refs(
                &root.to_string(),
                [("parent.json", text.as_str()), ("leaf.json", "{}")],
            )
            .unwrap_err();
            assert!(err.contains("expanded bytes"), "{err}");
        }
    }

    #[test]
    fn inherited_uris_and_escaped_property_locations_are_owned_even_by_boolean_nodes() {
        let uri = format!("https://example.test/{}/parent.json", "x".repeat(32 * 1024));
        let name = "/~".repeat(8 * 1024);
        for count in [200, 300] {
            let wide = json!({"allOf":vec![true;count]});
            let text = wide.to_string();
            let root = json!({"$ref":uri});
            let property = json!({"properties":{(&name):wide}});
            let indirect =
                json!({"properties":{(&name):{"$ref":"#/$defs/wide"}},"$defs":{"wide":wide}});
            for schema in [root, property, indirect] {
                let result = JsonSchemaCodec::parse_refs(
                    &schema.to_string(),
                    [("parent.json", text.as_str())],
                );
                if count == 200 {
                    result.unwrap();
                } else {
                    let err = result.unwrap_err();
                    assert!(err.contains("expanded bytes"), "{err}");
                }
            }
        }
    }

    #[test]
    fn repeated_uses_charge_the_resolved_target_not_just_distinct_retrievals() {
        let large = json!({"description":"x".repeat(512*1024),"type":"string"});
        let external = large.to_string();
        for name in ["large.json", "#/$defs/large", "#/examples/0"] {
            for n in [15, 16] {
                let mut root = json!({"allOf":vec![json!({"$ref":name});n]});
                if name == "#/$defs/large" {
                    root["$defs"] = json!({"large":large});
                }
                if name == "#/examples/0" {
                    root["examples"] = json!([large]);
                }
                let result = JsonSchemaCodec::parse_refs(
                    &root.to_string(),
                    [("large.json", external.as_str())],
                );
                if n == 15 {
                    result.unwrap().validate(&json!("s")).unwrap();
                } else {
                    let err = result.unwrap_err();
                    assert!(err.contains("expanded bytes"), "{name}: {err}");
                }
            }
        }
    }

    #[test]
    fn root_reference_spelling_is_not_a_general_json_rewrite() {
        let a = json!({"$ref":"address.json"});
        let b = json!({"$ref":"/address.json"});
        let pairs = |node: &Json| {
            [
                json!({"properties":{"home":{"$id":"nested/","allOf":[node]}}}),
                json!({"$schema":"http://json-schema.org/draft-04/schema#","id":"https://example.test/a/","items":node}),
                json!({"$schema":"https://example.test/meta","allOf":[node]}),
                json!({"const":node,"allOf":[a]}),
                json!({"examples":[node]}),
                json!({"enum":[node]}),
                json!({"properties":{"$ref":{"default":node}}}),
            ]
        };
        let canonical = |mut schema: Json| {
            let spelling = root_spelling(&mut schema);
            (schema.to_string(), spelling)
        };
        for (x, y) in pairs(&a).into_iter().zip(pairs(&b)) {
            assert!(!same_writer(&x, &y), "{x}");
            assert_ne!(canonical(x).0, canonical(y).0);
        }
        for path in [
            "", "#anchor", "?query", "/host", "//host", "urn:x", "bad path",
        ] {
            let relative = json!({"$ref":path});
            let rooted = json!({"$ref":format!("/{path}")});
            assert!(!same_writer(&relative, &rooted));
            assert_ne!(canonical(relative).0, canonical(rooted).0);
        }
        let doc = |node| json!({"properties":{"$ref":{"allOf":[node]}},"const":a});
        assert!(same_writer(&doc(&a), &doc(&b)));
        assert!(same_writer(&doc(&b), &doc(&a)));
        // Object order is immaterial, but each reference has its own spelling.
        let first = canonical(json!({"properties":{"x":a, "y":b}, "minimum":-0.0}));
        let reordered = canonical(json!({"minimum":0.0, "properties":{"y":b, "x":a}}));
        let swapped = canonical(json!({"properties":{"x":b, "y":a}, "minimum":0.0}));
        assert_eq!(first, reordered);
        assert_eq!(first.0, swapped.0);
        assert_ne!(first.1, swapped.1);
    }

    #[test]
    fn literal_instance_data_only_becomes_a_schema_when_referenced() {
        let data = vec![json!({"$ref":"not-a-schema.json"}); 1025];
        let doc = json!({"examples":data,"const":data,"default":data,"enum":[data]});
        JsonSchemaCodec::parse(&doc.to_string(), &[]).unwrap();
        let mut pointed = json!({"examples":[{"allOf":data}]});
        JsonSchemaCodec::parse(&pointed.to_string(), &[]).unwrap();
        pointed["$ref"] = json!("#/examples/0");
        let err = References::parse([])
            .unwrap()
            .preflight(&pointed, &uri::from_str("").unwrap())
            .unwrap_err();
        assert!(err.contains("1024 references"), "{err}");
        let err = JsonSchemaCodec::parse(&pointed.to_string(), &[]).unwrap_err();
        assert!(err.contains("1024 references"), "{err}");
        let root = json!({"$ref":"https://example.test/doc.json#/examples/0"});
        let child = json!({"examples":[{"allOf":data}]}).to_string();
        let err = JsonSchemaCodec::parse_refs(&root.to_string(), [("doc.json", child.as_str())])
            .unwrap_err();
        assert!(err.contains("1024 references"), "{err}");
    }

    #[test]
    fn the_queue_counts_occurrences_before_retrieval_even_for_one_local_pointer() {
        let base = uri::from_str("").unwrap();
        for n in [1024, 1025] {
            let node = json!({"$ref":"#/$defs/thing"});
            let root = json!({"$defs":{"thing":{"type":"string"}},"allOf":vec![node;n]});
            let preflight = References::parse([]).unwrap().preflight(&root, &base);
            let parsed = JsonSchemaCodec::parse(&root.to_string(), &[]);
            if n == 1024 {
                preflight.unwrap();
                parsed.unwrap().validate(&json!("s")).unwrap();
            } else {
                for err in [preflight.unwrap_err(), parsed.unwrap_err()] {
                    assert!(err.contains("1024 references"), "{err}");
                }
            }
        }
    }

    #[test]
    fn queue_charges_escaping_across_fetched_documents_and_drafts() {
        // 45 * 32 KiB per document. The pair exceeds 8 MiB only when
        // allowing for percent escaping, not for unescaped inherited IDs.
        for id in ["$id", "id"] {
            for key in ["$ref", "$schema", "$dynamicRef", "$recursiveRef"] {
                let doc = |name: &str| {
                    let mut value = json!({(id):format!("https://example.test/{name}/{}", "x".repeat(32*1024)),
                        "definitions":{"unused":{"allOf":vec![json!({(key):"#"});44]}}});
                    if id == "id" {
                        value["$schema"] = json!("http://json-schema.org/draft-04/schema#");
                    }
                    value.to_string()
                };
                let (a, b) = (doc("a"), doc("b"));
                let refs = [("a", a.as_str()), ("b", b.as_str())];
                let first = uri::from_str("https://example.test/a").unwrap();
                let second = uri::from_str("https://example.test/b").unwrap();
                for single in [&first, &second] {
                    References::parse(refs).unwrap().retrieve(single).unwrap();
                }
                let docs = References::parse(refs).unwrap();
                docs.retrieve(&first).unwrap();
                let err = docs.retrieve(&second).unwrap_err().to_string();
                assert!(err.contains("expanded bytes"), "{key} {id}: {err}");
            }
        }
    }

    #[test]
    fn decodes_json_payloads() {
        assert_eq!(decode(br#"{"a":1}"#).unwrap(), json!({"a": 1}));
        assert!(decode(b"\x00\x01").is_err());
    }
}
