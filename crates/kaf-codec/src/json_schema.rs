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
struct References(HashMap<String, Json>);

impl Retrieve for References {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> Result<Json, Box<dyn std::error::Error + Send + Sync>> {
        let u = uri.as_str();
        self.0
            .iter()
            .find(|(name, _)| {
                u == name.as_str() || u.ends_with(&format!("/{}", name.trim_start_matches("./")))
            })
            .map(|(_, v)| v.clone())
            .ok_or_else(|| {
                format!("schema reference {u} is not among the registry references").into()
            })
    }
}

impl JsonSchemaCodec {
    /// Parses a schema; `references` are `(reference name, schema text)` pairs.
    pub fn parse(schema: &str, references: &[(String, String)]) -> Result<Self, String> {
        let schema: Json =
            serde_json::from_str(schema).map_err(|e| format!("invalid JSON Schema: {e}"))?;
        let mut refs = HashMap::new();
        for (name, text) in references {
            let v: Json = serde_json::from_str(text)
                .map_err(|e| format!("invalid referenced JSON Schema {name}: {e}"))?;
            refs.insert(name.clone(), v);
        }
        let validator = jsonschema::options()
            .with_retriever(References(refs))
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
    fn decodes_json_payloads() {
        assert_eq!(decode(br#"{"a":1}"#).unwrap(), json!({"a": 1}));
        assert!(decode(b"\x00\x01").is_err());
    }
}
