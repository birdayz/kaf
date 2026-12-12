//! JSON Schema: payloads are JSON; validation is optional (`--validate`).

use std::collections::HashMap;

use jsonschema::{Retrieve, Uri, Validator};
use serde_json::Value as Json;

/// A parsed registry JSON Schema with its references.
#[derive(Debug)]
pub struct JsonSchemaCodec {
    schema: Json,
    validator: Validator,
}

/// Serves referenced schemas by their reference name: an absolute URI, or a
/// relative name resolved against the referencing schema.
pub(crate) struct References(HashMap<referencing::UriRef<String>, Json>);

impl References {
    pub(crate) fn parse<'a>(
        refs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, String> {
        let mut docs = HashMap::new();
        for (name, text) in refs {
            let doc: Json = serde_json::from_str(text)
                .map_err(|e| format!("invalid referenced JSON Schema {name}: {e}"))?;
            let raw = name.strip_prefix("./").unwrap_or(name);
            let key = referencing::UriRef::parse(raw)
                .map_err(|e| format!("invalid JSON Schema reference name {name:?}: {e}"))?
                .normalize();
            // Relative dot segments require a retrieval base. Do not ignore
            // such a binding and accidentally match a shorter public suffix.
            if key.fragment().is_some()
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
            if raw.is_empty() || docs.insert(key, doc).is_some() {
                return Err(format!(
                    "empty or duplicate JSON Schema reference name {name:?}"
                ));
            }
        }
        Ok(Self(docs))
    }

    pub(crate) fn documents(&self) -> impl Iterator<Item = &Json> {
        self.0.values()
    }

    /// The validator and field masks must agree. Neither should select a
    /// document by hash iteration order when multiple suffixes match.
    pub(crate) fn lookup(&self, uri: &Uri<String>) -> Result<&Json, String> {
        let u = uri.as_str();
        let mut matches = self.0.iter().filter(|(name, _)| {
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
        Ok(doc)
    }
}

impl Retrieve for References {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> Result<Json, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.lookup(uri)?.clone())
    }
}

impl JsonSchemaCodec {
    /// Parses a schema; `references` are `(reference name, schema text)` pairs.
    pub fn parse(schema: &str, references: &[(String, String)]) -> Result<Self, String> {
        let schema: Json =
            serde_json::from_str(schema).map_err(|e| format!("invalid JSON Schema: {e}"))?;
        let docs = References::parse(references.iter().map(|(k, v)| (k.as_str(), v.as_str())))?;
        let validator = jsonschema::options()
            .with_retriever(docs)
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
    fn decodes_json_payloads() {
        assert_eq!(decode(br#"{"a":1}"#).unwrap(), json!({"a": 1}));
        assert!(decode(b"\x00\x01").is_err());
    }
}
