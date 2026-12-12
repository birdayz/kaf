//! Data contracts (RFC 0005): rules that encrypt fields (CSFLE).
//!
//! kaf does not execute rules. For schemas whose rule set has `ENCRYPT` rules,
//! the fields they cover (by tag) are shown as `<encrypted>` instead of the
//! ciphertext, and `ENCRYPT_PAYLOAD` rules mark the whole value.
//! Tags come from the schema (`confluent:tags` on Avro and JSON Schema fields,
//! `(confluent.field_meta).tags` on Protobuf fields) and from the schema's
//! `metadata.tags` (keys `full.Record.name.field`).

use std::collections::{HashMap, HashSet};

use prost_reflect::{DescriptorPool, MessageDescriptor, Value as PValue};
use serde_json::Value as Json;

use crate::registry::{Schema, SchemaType};

/// What replaces encrypted values.
pub const ENCRYPTED: &str = "<encrypted>";

/// Where encrypted fields are, mirroring the schema's structure.
#[derive(Clone, Debug, PartialEq)]
enum Mask {
    Encrypted,
    Record(Vec<(String, Mask)>),
    /// Array items or map values.
    Items(Box<Mask>),
    Union(Vec<Mask>),
    /// A named type, resolved in [`Contract::named`].
    Named(String),
}

/// The encryption rules of one schema and the fields they cover.
#[derive(Clone, Debug, Default)]
pub struct Contract {
    /// An `ENCRYPT_PAYLOAD` rule: the whole value is ciphertext.
    pub payload: bool,
    root: Option<Mask>,
    named: HashMap<String, Mask>,
    /// Records, enums and messages of the schema that have encrypted fields.
    pub fields: Vec<String>,
}

impl Contract {
    /// Protection is known as soon as the ID lookup returns, before any
    /// references are fetched or the writer schema is compiled.
    pub(crate) fn enabled(rules: Option<&Json>) -> bool {
        rules.is_some_and(|r| rules_of_type(r, "ENCRYPT") || rules_of_type(r, "ENCRYPT_PAYLOAD"))
    }

    pub(crate) fn whole() -> Self {
        Self {
            payload: true,
            ..Default::default()
        }
    }

    /// The contract of a registry schema, or `None` without encryption rules.
    pub fn of(schema: &Schema, references: &[&str]) -> Option<Self> {
        let refs: Vec<_> = references.iter().map(|text| ("", *text)).collect();
        Self::of_named(schema, &refs)
    }

    pub(crate) fn of_named(schema: &Schema, references: &[(&str, &str)]) -> Option<Self> {
        let rules = schema.rule_set.as_ref()?;
        let tags = encrypt_tags(rules)?;
        let payload = rules_of_type(rules, "ENCRYPT_PAYLOAD");
        let meta = metadata_tags(schema.metadata.as_ref());
        let mut c = Contract {
            payload,
            ..Default::default()
        };
        if tags.is_empty() {
            return Some(Self::whole());
        }
        let ctx = Ctx {
            tags: &tags,
            meta: &meta,
        };
        match schema.schema_type {
            SchemaType::Avro => {
                for text in references
                    .iter()
                    .map(|(_, text)| *text)
                    .chain([schema.schema.as_str()])
                {
                    if let Ok(j) = serde_json::from_str::<Json>(text) {
                        let m = avro_mask(&ctx, &j, "", &mut c.named);
                        c.root = m;
                    }
                }
            }
            SchemaType::Json => {
                c.root = json_mask(&ctx, &schema.schema, references).ok().flatten();
            }
            SchemaType::Protobuf => {}
        }
        c.finish()
    }

    /// Protobuf contracts need the compiled descriptors; `pool` has the
    /// schema's file and its imports.
    pub fn of_protobuf(schema: &Schema, pool: &DescriptorPool) -> Option<Self> {
        let rules = schema.rule_set.as_ref()?;
        let tags = encrypt_tags(rules)?;
        let mut c = Contract {
            payload: rules_of_type(rules, "ENCRYPT_PAYLOAD"),
            ..Default::default()
        };
        let meta = metadata_tags(schema.metadata.as_ref());
        let ctx = Ctx {
            tags: &tags,
            meta: &meta,
        };
        if !tags.is_empty() {
            for m in pool.all_messages() {
                if m.is_map_entry() {
                    continue;
                }
                if let Some(mask) = proto_message_mask(&ctx, pool, &m) {
                    c.named.insert(m.full_name().to_string(), mask);
                }
            }
        }
        c.finish()
    }

    fn finish(mut self) -> Option<Self> {
        let mut fields: Vec<String> = Vec::new();
        for (name, mask) in &self.named {
            collect_paths(mask, name, &mut fields);
        }
        if let Some(root) = &self.root {
            collect_paths(root, "$", &mut fields);
        }
        fields.sort();
        self.fields = fields;
        // A missing mask is not evidence that the data is safe to show.
        if self.fields.is_empty() {
            return Some(Self::whole());
        }
        Some(self)
    }

    /// Replaces encrypted fields of an Avro or JSON Schema value; returns the
    /// paths replaced.
    pub fn mask(&self, value: &mut Json) -> Vec<String> {
        let mut out = Vec::new();
        if self.payload {
            *value = Json::String(ENCRYPTED.into());
            out.push("$".into());
        } else if let Some(root) = &self.root {
            self.apply(value, root, "", &mut out);
        }
        out
    }

    /// Replaces encrypted fields of a Protobuf message of type `message`.
    pub fn mask_message(&self, value: &mut Json, message: &str) -> Vec<String> {
        let mut out = Vec::new();
        if self.payload {
            *value = Json::String(ENCRYPTED.into());
            out.push("$".into());
        } else if let Some(m) = self.named.get(message) {
            self.apply(value, m, "", &mut out);
        }
        out
    }

    fn apply(&self, v: &mut Json, m: &Mask, path: &str, out: &mut Vec<String>) {
        let join = |k: &str| {
            if path.is_empty() {
                k.to_string()
            } else {
                format!("{path}.{k}")
            }
        };
        match (m, &mut *v) {
            (Mask::Encrypted, Json::Null) => {}
            (Mask::Encrypted, v) => {
                *v = Json::String(ENCRYPTED.into());
                out.push(path.to_string());
            }
            (Mask::Named(n), v) => {
                let hit = self.named.get(n).or_else(|| {
                    // Unqualified names: match on the last segment.
                    self.named
                        .iter()
                        .find(|(k, _)| {
                            k.rsplit('.').next() == Some(n.rsplit('.').next().unwrap_or(n))
                        })
                        .map(|(_, m)| m)
                });
                if let Some(m) = hit {
                    self.apply(v, m, path, out);
                }
            }
            (Mask::Record(fields), Json::Object(o)) => {
                for (name, fm) in fields {
                    if let Some(fv) = o.get_mut(name) {
                        self.apply(fv, fm, &join(name), out);
                    }
                }
                // Avro JSON wraps union values: {"Record": {...}}.
                if o.len() == 1 && fields.iter().all(|(n, _)| !o.contains_key(n)) {
                    for inner in o.values_mut() {
                        self.apply(inner, m, path, out);
                    }
                }
            }
            (Mask::Items(im), Json::Array(items)) => {
                for (i, it) in items.iter_mut().enumerate() {
                    self.apply(it, im, &format!("{path}[{i}]"), out);
                }
            }
            (Mask::Items(im), Json::Object(map)) => {
                for (k, it) in map.iter_mut() {
                    self.apply(it, im, &format!("{path}[{k}]"), out);
                }
            }
            (Mask::Union(branches), v) => {
                for b in branches {
                    self.apply(v, b, path, out);
                }
                if let Json::Object(o) = v
                    && o.len() == 1
                {
                    for inner in o.values_mut() {
                        for b in branches {
                            self.apply(inner, b, path, out);
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

struct Ctx<'a> {
    tags: &'a HashSet<String>,
    /// `full.Record.field` → tags from the schema's metadata.
    meta: &'a HashMap<String, Vec<String>>,
}

impl Ctx<'_> {
    fn covers<'t>(&self, own: impl IntoIterator<Item = &'t str>, key: &str) -> bool {
        own.into_iter().any(|t| self.tags.contains(t))
            || self
                .meta
                .get(key)
                .is_some_and(|ts| ts.iter().any(|t| self.tags.contains(t)))
    }
}

/// Tags of enabled `ENCRYPT` rules; `None` without any encryption rule.
fn encrypt_tags(rules: &Json) -> Option<HashSet<String>> {
    let mut tags = HashSet::new();
    let mut any = false;
    for r in all_rules(rules) {
        let ty = r.get("type").and_then(Json::as_str).unwrap_or_default();
        if r.get("disabled").and_then(Json::as_bool).unwrap_or(false) {
            continue;
        }
        if ty == "ENCRYPT" || ty == "ENCRYPT_PAYLOAD" {
            any = true;
            for t in r.get("tags").and_then(Json::as_array).into_iter().flatten() {
                if let Some(t) = t.as_str() {
                    tags.insert(t.to_string());
                }
            }
        }
    }
    any.then_some(tags)
}

fn rules_of_type(rules: &Json, ty: &str) -> bool {
    all_rules(rules).any(|r| {
        r.get("type").and_then(Json::as_str) == Some(ty)
            && !r.get("disabled").and_then(Json::as_bool).unwrap_or(false)
    })
}

fn all_rules(rules: &Json) -> impl Iterator<Item = &Json> {
    ["domainRules", "migrationRules", "encodingRules"]
        .into_iter()
        .filter_map(|k| rules.get(k).and_then(Json::as_array))
        .flatten()
}

fn metadata_tags(meta: Option<&Json>) -> HashMap<String, Vec<String>> {
    let mut out = HashMap::new();
    if let Some(Json::Object(tags)) = meta.and_then(|m| m.get("tags")) {
        for (k, v) in tags {
            let list = v
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|t| t.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            out.insert(k.clone(), list);
        }
    }
    out
}

fn str_list(v: Option<&Json>) -> Vec<&str> {
    v.and_then(Json::as_array)
        .map(|a| a.iter().filter_map(Json::as_str).collect())
        .unwrap_or_default()
}

fn collect_paths(m: &Mask, prefix: &str, out: &mut Vec<String>) {
    match m {
        Mask::Record(fields) => {
            for (n, f) in fields {
                match f {
                    Mask::Encrypted => out.push(format!("{prefix}.{n}")),
                    other => collect_paths(other, &format!("{prefix}.{n}"), out),
                }
            }
        }
        Mask::Items(i) => collect_paths(i, prefix, out),
        Mask::Union(bs) => bs.iter().for_each(|b| collect_paths(b, prefix, out)),
        Mask::Encrypted | Mask::Named(_) => {}
    }
}

// ---- Avro ----

const AVRO_PRIMITIVES: &[&str] = &[
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

/// The mask of an Avro schema node; named records are stored in `named`.
fn avro_mask(ctx: &Ctx, s: &Json, ns: &str, named: &mut HashMap<String, Mask>) -> Option<Mask> {
    match s {
        Json::String(n) if AVRO_PRIMITIVES.contains(&n.as_str()) => None,
        Json::String(n) => Some(Mask::Named(qualify(n, ns))),
        Json::Array(branches) => {
            let ms: Vec<Mask> = branches
                .iter()
                .filter_map(|b| avro_mask(ctx, b, ns, named))
                .collect();
            (!ms.is_empty()).then_some(Mask::Union(ms))
        }
        Json::Object(o) => match o.get("type").and_then(Json::as_str) {
            Some("record" | "error") => {
                let name = o.get("name").and_then(Json::as_str).unwrap_or_default();
                let ns = o
                    .get("namespace")
                    .and_then(Json::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        name.rsplit_once('.')
                            .map(|(n, _)| n.to_string())
                            .unwrap_or_else(|| ns.to_string())
                    });
                let full = qualify(name, &ns);
                let mut fields = Vec::new();
                for f in o
                    .get("fields")
                    .and_then(Json::as_array)
                    .into_iter()
                    .flatten()
                {
                    let fname = f.get("name").and_then(Json::as_str).unwrap_or_default();
                    let key = format!("{full}.{fname}");
                    if ctx.covers(str_list(f.get("confluent:tags")), &key) {
                        fields.push((fname.to_string(), Mask::Encrypted));
                    } else if let Some(t) = f.get("type")
                        && let Some(m) = avro_mask(ctx, t, &ns, named)
                    {
                        fields.push((fname.to_string(), m));
                    }
                }
                let m = (!fields.is_empty()).then_some(Mask::Record(fields));
                if let Some(m) = &m {
                    named.insert(full.clone(), m.clone());
                    return Some(Mask::Named(full));
                }
                None
            }
            Some("array") => o
                .get("items")
                .and_then(|i| avro_mask(ctx, i, ns, named))
                .map(|m| Mask::Items(Box::new(m))),
            Some("map") => o
                .get("values")
                .and_then(|i| avro_mask(ctx, i, ns, named))
                .map(|m| Mask::Items(Box::new(m))),
            // Logical types and nested "type": {...} wrappers.
            Some(_) => o.get("type").and_then(|t| avro_mask(ctx, t, ns, named)),
            None => o.get("type").and_then(|t| avro_mask(ctx, t, ns, named)),
        },
        _ => None,
    }
}

fn qualify(name: &str, ns: &str) -> String {
    if name.contains('.') || ns.is_empty() {
        name.to_string()
    } else {
        format!("{ns}.{name}")
    }
}

// ---- JSON Schema ----

/// Resolve only registered resources and JSON pointers. If we cannot trace
/// every branch (e.g. recursive refs), discard the partial mask, not the rule.
fn json_mask(ctx: &Ctx, schema: &str, references: &[(&str, &str)]) -> Result<Option<Mask>, ()> {
    let root = serde_json::from_str(schema).map_err(|_| ())?;
    let mut docs = HashMap::new();
    for &(name, text) in references {
        let doc = serde_json::from_str(text).map_err(|_| ())?;
        if name.is_empty() || docs.insert(name, doc).is_some() {
            return Err(());
        }
    }
    let mut budget = 4096;
    json_mask_node(ctx, &root, &root, &docs, 0, &mut budget)
}

fn json_mask_node(
    ctx: &Ctx,
    s: &Json,
    root: &Json,
    docs: &HashMap<&str, Json>,
    depth: usize,
    budget: &mut usize,
) -> Result<Option<Mask>, ()> {
    if depth > 32 || *budget == 0 {
        return Err(());
    }
    *budget -= 1;
    let Some(o) = s.as_object() else {
        return Ok(None);
    };
    if ctx.covers(str_list(o.get("confluent:tags")), "") {
        return Ok(Some(Mask::Encrypted));
    }
    // Unsupported schema applicators can hide fields even when a sibling's
    // mask is known. Fall back to the whole side rather than part of it.
    if [
        "$dynamicRef",
        "$recursiveRef",
        "patternProperties",
        "prefixItems",
        "if",
        "then",
        "else",
        "contains",
        "dependentSchemas",
        "dependencies",
        "not",
        "additionalItems",
    ]
    .iter()
    .any(|k| o.contains_key(*k))
        || [
            "additionalProperties",
            "unevaluatedProperties",
            "unevaluatedItems",
        ]
        .iter()
        .any(|k| o.get(*k).is_some_and(Json::is_object))
        || o.get("items").is_some_and(Json::is_array)
    {
        return Err(());
    }
    let mut parts = Vec::new();
    if let Some(r) = o.get("$ref").and_then(Json::as_str) {
        let (name, path) = r.split_once('#').unwrap_or((r, ""));
        let doc = if name.is_empty() {
            root
        } else {
            docs.get(name).ok_or(())?
        };
        let target = doc.pointer(path).ok_or(())?;
        if let Some(m) = json_mask_node(ctx, target, doc, docs, depth + 1, budget)? {
            parts.push(m);
        }
    }
    let title = o.get("title").and_then(Json::as_str).unwrap_or_default();
    let mut fields = Vec::new();
    for (name, p) in o
        .get("properties")
        .and_then(Json::as_object)
        .into_iter()
        .flatten()
    {
        let key = format!("{title}.{name}");
        if ctx.covers(str_list(p.get("confluent:tags")), &key) {
            fields.push((name.clone(), Mask::Encrypted));
        } else if let Some(m) = json_mask_node(ctx, p, root, docs, depth + 1, budget)? {
            fields.push((name.clone(), m));
        }
    }
    if !fields.is_empty() {
        parts.push(Mask::Record(fields));
    }
    if let Some(items) = o.get("items")
        && let Some(m) = json_mask_node(ctx, items, root, docs, depth + 1, budget)?
    {
        parts.push(Mask::Items(Box::new(m)));
    }
    for k in ["allOf", "anyOf", "oneOf"] {
        for b in o.get(k).and_then(Json::as_array).into_iter().flatten() {
            if let Some(m) = json_mask_node(ctx, b, root, docs, depth + 1, budget)? {
                parts.push(m);
            }
        }
    }
    Ok(match parts.len() {
        0 => None,
        1 => parts.pop(),
        _ => Some(Mask::Union(parts)),
    })
}

// ---- Protobuf ----

fn proto_message_mask(ctx: &Ctx, pool: &DescriptorPool, m: &MessageDescriptor) -> Option<Mask> {
    let ext = pool.get_extension_by_name("confluent.field_meta");
    let mut fields = Vec::new();
    for f in m.fields() {
        let own: Vec<String> = ext
            .as_ref()
            .and_then(|e| {
                let opts = f.options();
                if !opts.has_extension(e) {
                    return None;
                }
                match &*opts.get_extension(e) {
                    PValue::Message(meta) => {
                        meta.get_field_by_name("tags").and_then(|t| match &*t {
                            PValue::List(l) => Some(
                                l.iter()
                                    .filter_map(|v| v.as_str().map(str::to_string))
                                    .collect(),
                            ),
                            _ => None,
                        })
                    }
                    _ => None,
                }
            })
            .unwrap_or_default();
        let key = format!("{}.{}", m.full_name(), f.name());
        let name = f.json_name().to_string();
        if ctx.covers(own.iter().map(String::as_str), &key) {
            fields.push((name, Mask::Encrypted));
            continue;
        }
        let inner = match f.kind() {
            prost_reflect::Kind::Message(t) if t.is_map_entry() => t
                .map_entry_value_field()
                .kind()
                .as_message()
                .map(|v| Mask::Named(v.full_name().to_string())),
            prost_reflect::Kind::Message(t) => Some(Mask::Named(t.full_name().to_string())),
            _ => None,
        };
        if let Some(i) = inner {
            let is_items = f.is_list() || f.is_map();
            fields.push((
                name,
                if is_items {
                    Mask::Items(Box::new(i))
                } else {
                    i
                },
            ));
        }
    }
    (!fields.is_empty()).then_some(Mask::Record(fields))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(ty: SchemaType, text: &str, rules: Json, meta: Option<Json>) -> Schema {
        Schema {
            schema_type: ty,
            schema: text.into(),
            rule_set: Some(rules),
            metadata: meta,
            ..Default::default()
        }
    }

    fn encrypt_pii() -> Json {
        json!({"domainRules": [{"name": "enc", "kind": "TRANSFORM", "type": "ENCRYPT", "mode": "WRITEREAD",
                                "tags": ["PII"], "params": {"encrypt.kek.name": "k"}}]})
    }

    #[test]
    fn avro_tagged_fields_nested_and_metadata() {
        let s = schema(
            SchemaType::Avro,
            r#"{"type":"record","name":"Order","namespace":"shop","fields":[
                {"name":"id","type":"long"},
                {"name":"ssn","type":"string","confluent:tags":["PII"]},
                {"name":"other","type":"string","confluent:tags":["PUBLIC"]},
                {"name":"card","type":"string"},
                {"name":"ship","type":["null",{"type":"record","name":"Addr","fields":[
                    {"name":"street","type":"string","confluent:tags":["PII"]},{"name":"city","type":"string"}]}],"default":null},
                {"name":"history","type":{"type":"array","items":"Addr"}}]}"#,
            encrypt_pii(),
            Some(json!({"tags": {"shop.Order.card": ["PII"]}})),
        );
        let c = Contract::of(&s, &[]).unwrap();
        let mut v = json!({"id": 1, "ssn": "AbC=", "other": "x", "card": "zzz",
                           "ship": {"street": "xx", "city": "Berlin"},
                           "history": [{"street": "a", "city": "b"}]});
        let paths = c.mask(&mut v);
        assert_eq!(
            v,
            json!({"id": 1, "ssn": "<encrypted>", "other": "x", "card": "<encrypted>",
                   "ship": {"street": "<encrypted>", "city": "Berlin"},
                   "history": [{"street": "<encrypted>", "city": "b"}]})
        );
        assert_eq!(paths, ["ssn", "card", "ship.street", "history[0].street"]);
        assert!(
            c.fields.contains(&"shop.Order.ssn".to_string()),
            "{:?}",
            c.fields
        );

        // Avro JSON style wraps union values.
        let mut w = json!({"id": 1, "ssn": "x", "other": "x", "card": "y", "ship": {"shop.Addr": {"street": "s", "city": "c"}}, "history": []});
        c.mask(&mut w);
        assert_eq!(w["ship"]["shop.Addr"]["street"], ENCRYPTED);
        // Null stays null.
        let mut n =
            json!({"id": 1, "ssn": null, "other": "x", "card": "y", "ship": null, "history": []});
        c.mask(&mut n);
        assert_eq!(n["ssn"], Json::Null);
    }

    #[test]
    fn no_rules_disabled_rules_and_payload() {
        let text = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"string","confluent:tags":["PII"]}]}"#;
        let plain = Schema {
            schema: text.into(),
            ..Default::default()
        };
        assert!(Contract::of(&plain, &[]).is_none());
        let disabled =
            json!({"domainRules": [{"type": "ENCRYPT", "tags": ["PII"], "disabled": true}]});
        assert!(Contract::of(&schema(SchemaType::Avro, text, disabled, None), &[]).is_none());
        let other = json!({"domainRules": [{"type": "CEL", "tags": ["PII"]}]});
        assert!(Contract::of(&schema(SchemaType::Avro, text, other, None), &[]).is_none());
        let payload = json!({"domainRules": [{"type": "ENCRYPT_PAYLOAD", "params": {}}]});
        let c = Contract::of(&schema(SchemaType::Avro, text, payload, None), &[]).unwrap();
        let mut v = json!({"a": "x"});
        assert_eq!(c.mask(&mut v), ["$"]);
        assert_eq!(v, json!("<encrypted>"));
    }

    #[test]
    fn json_schema_tags_and_refs() {
        let s = schema(
            SchemaType::Json,
            r##"{"title":"User","type":"object","properties":{
                "name":{"type":"string"},
                "ssn":{"type":"string","confluent:tags":["PII"]},
                "home":{"$ref":"#/definitions/addr"}},
              "definitions":{"addr":{"type":"object","properties":{"street":{"type":"string","confluent:tags":["PII"]}}}}}"##,
            encrypt_pii(),
            None,
        );
        let c = Contract::of(&s, &[]).unwrap();
        let mut v = json!({"name": "a", "ssn": "x", "home": {"street": "s"}});
        c.mask(&mut v);
        assert_eq!(
            v,
            json!({"name": "a", "ssn": "<encrypted>", "home": {"street": "<encrypted>"}})
        );
    }

    #[test]
    fn protobuf_options_and_metadata() {
        let src = r#"syntax = "proto3"; package p; import "confluent/meta.proto";
            message Addr { string street = 1 [(confluent.field_meta).tags = "PII"]; string city = 2; }
            message User { string name = 1; string ssn = 2 [(confluent.field_meta).tags = "PII"]; string card_no = 3;
                           Addr home = 4; repeated Addr past = 5; map<string, Addr> by_name = 6; }"#;
        let compiled = crate::protobuf::ProtoSchema::compile(src, &[]).unwrap();
        let s = schema(
            SchemaType::Protobuf,
            src,
            encrypt_pii(),
            Some(json!({"tags": {"p.User.card_no": ["PII"]}})),
        );
        let c = Contract::of_protobuf(&s, compiled.file().parent_pool()).unwrap();
        let mut v = json!({"name": "n", "ssn": "x", "cardNo": "c", "home": {"street": "s", "city": "c"},
                           "past": [{"street": "t", "city": "c"}], "byName": {"k": {"street": "u", "city": "c"}}});
        let paths = c.mask_message(&mut v, "p.User");
        assert_eq!(v["ssn"], ENCRYPTED);
        assert_eq!(v["cardNo"], ENCRYPTED);
        assert_eq!(v["name"], "n");
        assert_eq!(v["home"]["street"], ENCRYPTED);
        assert_eq!(v["home"]["city"], "c");
        assert_eq!(v["past"][0]["street"], ENCRYPTED);
        assert_eq!(v["byName"]["k"]["street"], ENCRYPTED);
        assert_eq!(paths.len(), 5, "{paths:?}");
    }
}
