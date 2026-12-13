//! Schema Registry REST types (Confluent API, also spoken by Redpanda, Karapace
//! and Apicurio's ccompat layer).
//!
//! Registry JSON is camelCase; kaf's own output is snake_case (RFC 0009), so these
//! types deserialize camelCase and serialize snake_case.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// Schema format. Registries omit `schemaType` for Avro.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum SchemaType {
    #[default]
    Avro,
    Protobuf,
    Json,
}

impl SchemaType {
    /// The registry's spelling (`AVRO`, `PROTOBUF`, `JSON`).
    pub fn registry_name(self) -> &'static str {
        match self {
            SchemaType::Avro => "AVRO",
            SchemaType::Protobuf => "PROTOBUF",
            SchemaType::Json => "JSON",
        }
    }

    /// kaf's spelling (`avro`, `protobuf`, `json`).
    pub fn as_str(self) -> &'static str {
        match self {
            SchemaType::Avro => "avro",
            SchemaType::Protobuf => "protobuf",
            SchemaType::Json => "json",
        }
    }
}

impl fmt::Display for SchemaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SchemaType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "avro" | "avsc" => Ok(SchemaType::Avro),
            "protobuf" | "proto" => Ok(SchemaType::Protobuf),
            "json" | "jsonschema" | "json-schema" => Ok(SchemaType::Json),
            _ => Err(format!(
                "unknown schema type {s:?}: expected avro, protobuf or json"
            )),
        }
    }
}

impl Serialize for SchemaType {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SchemaType {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// A reference from one schema to another subject version (imports, named types).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reference {
    /// Import name (Protobuf file name, Avro full name, JSON Schema URL).
    pub name: String,
    pub subject: String,
    pub version: i32,
}

/// A schema as returned by `GET /schemas/ids/{id}` or `/schemas/guids/{guid}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct Schema {
    #[serde(default, deserialize_with = "nullable_type")]
    pub schema_type: SchemaType,
    pub schema: String,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "nullable_vec"
    )]
    pub references: Vec<Reference>,
    /// Data contract metadata (Confluent): tags, properties, sensitive fields.
    #[serde(default, skip_serializing_if = "is_null_or_none")]
    pub metadata: Option<Value>,
    /// Data contract rules (Confluent). Shown, never executed (RFC 0005).
    #[serde(default, skip_serializing_if = "is_null_or_none")]
    pub rule_set: Option<Value>,
    /// Numeric ID, when the endpoint returns it (GUID lookups).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<i32>,
    /// GUID (Confluent Platform 8 / Cloud).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guid: Option<String>,
}

/// One version of a subject (`GET /subjects/{s}/versions/{v}`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct SubjectVersionInfo {
    pub subject: String,
    pub version: i32,
    pub id: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guid: Option<String>,
    #[serde(default, deserialize_with = "nullable_type")]
    pub schema_type: SchemaType,
    pub schema: String,
    #[serde(default, deserialize_with = "nullable_vec")]
    pub references: Vec<Reference>,
    #[serde(default, skip_serializing_if = "is_null_or_none")]
    pub metadata: Option<Value>,
    #[serde(default, skip_serializing_if = "is_null_or_none")]
    pub rule_set: Option<Value>,
    #[serde(default)]
    pub deleted: bool,
}

impl SubjectVersionInfo {
    pub fn to_schema(&self) -> Schema {
        Schema {
            schema_type: self.schema_type,
            schema: self.schema.clone(),
            references: self.references.clone(),
            metadata: self.metadata.clone(),
            rule_set: self.rule_set.clone(),
            id: Some(self.id),
            guid: self.guid.clone(),
        }
    }
}

/// A subject/version pair (`GET /schemas/ids/{id}/versions`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectVersionRef {
    pub subject: String,
    pub version: i32,
}

/// A schema to register or check.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NewSchema {
    pub schema_type: SchemaType,
    pub schema: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<Reference>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_set: Option<Value>,
}

impl NewSchema {
    pub fn new(schema_type: SchemaType, schema: impl Into<String>) -> Self {
        Self {
            schema_type,
            schema: schema.into(),
            ..Default::default()
        }
    }

    /// The request body: registries expect `schemaType` in upper case and omit it
    /// for Avro in older versions, so it is only sent for non-Avro schemas.
    pub(crate) fn body(&self) -> Value {
        let mut v = serde_json::json!({ "schema": self.schema });
        if self.schema_type != SchemaType::Avro {
            v["schemaType"] = self.schema_type.registry_name().into();
        }
        if !self.references.is_empty() {
            v["references"] = serde_json::to_value(&self.references).unwrap_or(Value::Null);
        }
        if let Some(m) = &self.metadata {
            v["metadata"] = m.clone();
        }
        if let Some(r) = &self.rule_set {
            v["ruleSet"] = r.clone();
        }
        v
    }
}

/// Result of registering a schema. Keep the original result for version
/// recovery: serialized summaries do not carry the local writer proof.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub struct Registered {
    #[serde(skip)]
    pub(super) publication: Option<std::sync::Arc<super::writer::RegistrationProof>>,
    pub id: i32,
    #[serde(skip_serializing)]
    pub(crate) subject: Option<String>,
    /// Returned by newer registries; looked up otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guid: Option<String>,
    #[serde(default, skip_serializing)]
    pub(super) deleted: bool,
    // Newer providers can return a full writer. Do not copy contract data
    // into the registration summary, but retain it for input protection.
    #[serde(skip_serializing)]
    pub(crate) schema_type: Option<SchemaType>,
    #[serde(skip_serializing)]
    pub(crate) schema: Option<String>,
    #[serde(skip_serializing)]
    pub(crate) references: Option<Vec<Reference>>,
    #[serde(skip_serializing)]
    pub(crate) metadata: Option<Value>,
    #[serde(skip_serializing)]
    pub(crate) rule_set: Option<Value>,
}

impl fmt::Debug for Registered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Registered")
            .field("id", &self.id)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// Only fields actually reported by the provider can dispute a held writer.
/// In particular, an explicit empty reference list is not an omission.
pub(super) struct WriterEvidence<'a> {
    pub(super) kind: Option<SchemaType>,
    pub(super) text: Option<&'a str>,
    pub(super) references: Option<&'a [Reference]>,
}

impl<'a> WriterEvidence<'a> {
    pub(super) fn binding(
        &self,
        submitted: &'a NewSchema,
    ) -> (SchemaType, &'a str, &'a [Reference]) {
        (
            self.kind.unwrap_or(submitted.schema_type),
            self.text.unwrap_or(&submitted.schema),
            self.references.unwrap_or(&submitted.references),
        )
    }
}

impl Registered {
    pub(super) fn identifies(&self, qualified: &str) -> bool {
        self.id > 0 && self.subject.as_deref().is_none_or(|s| s == qualified)
    }

    pub(super) fn writer_evidence(&self) -> WriterEvidence<'_> {
        WriterEvidence {
            kind: self.schema_type,
            text: self.schema.as_deref(),
            references: self.references.as_deref(),
        }
    }

    /// Fill omitted fields for input protection, not as evidence of a match.
    pub(super) fn writer_binding<'a>(
        &'a self,
        submitted: &'a NewSchema,
    ) -> (SchemaType, &'a str, &'a [Reference]) {
        self.writer_evidence().binding(submitted)
    }
}

/// Result of a compatibility check.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Compatibility {
    pub is_compatible: bool,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "nullable_vec"
    )]
    pub messages: Vec<String>,
}

fn is_null_or_none(v: &Option<Value>) -> bool {
    matches!(v, None | Some(Value::Null))
}

fn nullable_vec<'de, D, T>(d: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(d)?.unwrap_or_default())
}

fn nullable_type<'de, D: Deserializer<'de>>(d: D) -> Result<SchemaType, D::Error> {
    Ok(Option::<SchemaType>::deserialize(d)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_registry_json_and_serializes_snake_case() {
        let v: SubjectVersionInfo = serde_json::from_str(
            r#"{"subject":"s","version":2,"id":7,"schemaType":"PROTOBUF","schema":"x",
                "references":[{"name":"a.proto","subject":"a","version":1}],
                "ruleSet":{"domainRules":[]},"deleted":false}"#,
        )
        .unwrap();
        assert_eq!(v.schema_type, SchemaType::Protobuf);
        assert_eq!(v.references.len(), 1);
        let out = serde_json::to_value(&v).unwrap();
        assert_eq!(out["schema_type"], "protobuf");
        assert!(out.get("rule_set").is_some());
        let avro: Schema = serde_json::from_str(r#"{"schema":"\"string\""}"#).unwrap();
        assert_eq!(avro.schema_type, SchemaType::Avro);
        let null_refs: Schema =
            serde_json::from_str(r#"{"schema":"x","schemaType":null,"references":null}"#).unwrap();
        assert!(null_refs.references.is_empty());
    }

    #[test]
    fn request_body_omits_avro_type() {
        let b = NewSchema::new(SchemaType::Avro, "\"int\"").body();
        assert!(b.get("schemaType").is_none());
        let p = NewSchema::new(SchemaType::Protobuf, "syntax=\"proto3\";").body();
        assert_eq!(p["schemaType"], "PROTOBUF");
    }
}
