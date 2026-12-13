//! Data contracts (RFC 0005): rules that encrypt fields (CSFLE).
//!
//! kaf does not execute rules. For schemas whose rule set has `ENCRYPT` rules,
//! the fields they cover (by tag) are shown as `<encrypted>` instead of the
//! ciphertext, and `ENCRYPT_PAYLOAD` rules mark the whole value.
//! Tags come from the schema (`confluent:tags` on Avro and JSON Schema fields,
//! `(confluent.field_meta).tags` on Protobuf fields) and from the schema's
//! `metadata.tags` (keys `full.Record.name.field`).

use std::collections::{HashMap, HashSet};

use apache_avro::schema::Name;
use prost_reflect::{DescriptorPool, MessageDescriptor, Value as PValue};
use serde_json::Value as Json;

use crate::json_schema::References;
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
    /// Avro JSON alone wraps a branch in a one-key object.
    Union(Vec<Mask>),
    /// JSON Schema compositions apply at the current instance only.
    All(Vec<Mask>),
    ArrayItems(Box<Mask>),
    /// A resolved metadata path follows the instance through any arrays,
    /// even if only one of several allowed shapes declared this field.
    JsonField(String, Box<Mask>),
    /// A named type, resolved in [`Contract::named`].
    Named(String),
}

/// The encryption rules of one schema and the fields they cover.
#[derive(Clone, Debug, Default)]
pub struct Contract {
    /// Mask the whole side, either for ENCRYPT_PAYLOAD or because the
    /// field-level mask could not be established safely.
    pub payload: bool,
    root: Option<Mask>,
    named: HashMap<String, Mask>,
    /// Sorted schema paths of encrypted fields, starting at a type name
    /// or `$`. Unlike the instance paths from `mask` and `mask_message`, they
    /// do not include array indexes or map keys.
    pub fields: Vec<String>,
}

impl Contract {
    /// Protection is known as soon as the ID lookup returns, before any
    /// references are fetched or the writer schema is compiled.
    pub(crate) fn enabled(rules: Option<&Json>) -> bool {
        rules.is_some_and(|r| encryption_rules(r).next().is_some())
    }

    /// A parent mask uses imported text or descriptors, not the imported
    /// metadata. Reuse the root's tag selection; unrelated metadata is safe,
    /// malformed tags or a selected path cannot be accounted for here.
    pub(crate) fn unhandled_dependency_tags(rules: Option<&Json>) -> impl Fn(&Json) -> bool {
        let selected = rules.and_then(encrypt_tags);
        move |metadata| {
            selected.as_ref().is_none_or(|tags| {
                tags.is_empty()
                    || metadata_tags(Some(metadata), tags).is_none_or(|paths| !paths.is_empty())
            })
        }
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
        let Some(meta) = metadata_tags(schema.metadata.as_ref(), &tags) else {
            return Some(Self::whole());
        };
        let mut c = Contract::default();
        if tags.is_empty() {
            return Some(Self::whole());
        }
        let mut ctx = Ctx {
            tags: &tags,
            meta,
            matched: false,
            json_paths: Default::default(),
        };
        match schema.schema_type {
            SchemaType::Avro => {
                let mut names = AvroNames::default();
                for text in references
                    .iter()
                    .map(|(_, text)| *text)
                    .chain([schema.schema.as_str()])
                {
                    let Ok(j) = serde_json::from_str::<Json>(text) else {
                        return Some(Self::whole());
                    };
                    let Ok(mask) = avro_mask(&mut ctx, &j, None, &mut names) else {
                        return Some(Self::whole());
                    };
                    c.root = mask;
                }
                // Only a known, untagged type may be missing from the mask.
                // Check after all definitions, including recursive types.
                if !names.referenced.is_subset(&names.defined) {
                    return Some(Self::whole());
                }
                c.named = names.masks;
            }
            SchemaType::Json => {
                c.root = json_mask(&mut ctx, &schema.schema, references)
                    .ok()
                    .flatten();
            }
            SchemaType::Protobuf => {}
        }
        c.finish(ctx)
    }

    /// Protobuf contracts need the compiled descriptors; `pool` has the
    /// schema's file and its imports.
    pub fn of_protobuf(schema: &Schema, pool: &DescriptorPool) -> Option<Self> {
        let rules = schema.rule_set.as_ref()?;
        let tags = encrypt_tags(rules)?;
        let mut c = Contract::default();
        let Some(meta) = metadata_tags(schema.metadata.as_ref(), &tags) else {
            return Some(Self::whole());
        };
        let mut ctx = Ctx {
            tags: &tags,
            meta,
            matched: false,
            json_paths: Default::default(),
        };
        // Well-known types such as StringValue serialize to scalars rather
        // than their descriptor's fields. A field mask cannot follow them.
        if ctx
            .meta
            .keys()
            .any(|key| key.starts_with("google.protobuf."))
        {
            return Some(Self::whole());
        }
        if !tags.is_empty() {
            for m in pool.all_messages() {
                if m.is_map_entry() {
                    continue;
                }
                match proto_message_mask(&mut ctx, pool, &m) {
                    Some(Mask::Encrypted) => return Some(Self::whole()),
                    Some(mask) => {
                        c.named.insert(m.full_name().to_string(), mask);
                    }
                    None => {}
                }
            }
        }
        c.finish(ctx)
    }

    fn finish(mut self, ctx: Ctx<'_>) -> Option<Self> {
        // Precautionary masks (e.g. Any) are not evidence of a tag match.
        if !ctx.matched || ctx.meta.values().any(|resolved| !resolved) {
            return Some(Self::whole());
        }
        let mut walk = Walk::new();
        for (name, mask) in &self.named {
            if collect_paths(mask, name, &mut walk).is_err() {
                return Some(Self::whole());
            }
        }
        if let Some(root) = &self.root
            && collect_paths(root, "$", &mut walk).is_err()
        {
            return Some(Self::whole());
        }
        walk.paths.sort();
        self.fields = walk.paths;
        // A missing mask is not evidence that the data is safe to show.
        if self.fields.is_empty() {
            return Some(Self::whole());
        }
        Some(self)
    }

    /// Replaces encrypted fields of an Avro or JSON Schema value; returns the
    /// paths replaced.
    pub fn mask(&self, value: &mut Json) -> Vec<String> {
        self.mask_root(value, self.root.as_ref())
    }

    /// Replaces encrypted fields of a Protobuf message of type `message`.
    pub fn mask_message(&self, value: &mut Json, message: &str) -> Vec<String> {
        self.mask_root(value, self.named.get(message))
    }

    fn mask_root(&self, value: &mut Json, mask: Option<&Mask>) -> Vec<String> {
        let mut walk = Walk::new();
        if self.payload || mask.is_some_and(|m| self.apply(value, m, "", &mut walk).is_err()) {
            *value = Json::String(ENCRYPTED.into());
            return vec!["$".into()];
        }
        walk.paths
    }

    fn apply(&self, v: &mut Json, m: &Mask, path: &str, walk: &mut Walk) -> Result<(), ()> {
        walk.budget.visit()?;
        walk.budget.charge(path.len())?;
        match (m, &mut *v) {
            (Mask::Encrypted, Json::Null) => {}
            (Mask::Encrypted, v) => {
                *v = Json::String(ENCRYPTED.into());
                walk.paths
                    .push(if path.is_empty() { "$" } else { path }.to_string());
            }
            (Mask::Named(n), v) => {
                walk.budget.charge(n.len())?;
                if let Some(m) = self.named.get(n) {
                    self.apply(v, m, path, walk)?;
                }
            }
            (Mask::JsonField(name, next), Json::Object(o)) => {
                walk.budget.charge(name.len())?;
                if let Some(child) = o.get_mut(name) {
                    let field = if path.is_empty() {
                        name.clone()
                    } else {
                        format!("{path}.{name}")
                    };
                    self.apply(child, next, &field, walk)?;
                }
            }
            (Mask::JsonField(..), Json::Array(items)) => {
                for (i, item) in items.iter_mut().enumerate() {
                    self.apply(item, m, &format!("{path}[{i}]"), walk)?;
                }
            }
            (Mask::Record(fields), Json::Object(o)) => {
                for (name, fm) in fields {
                    walk.budget.visit()?;
                    walk.budget.charge(name.len())?;
                    if let Some(fv) = o.get_mut(name) {
                        let child = if path.is_empty() {
                            name.clone()
                        } else {
                            format!("{path}.{name}")
                        };
                        self.apply(fv, fm, &child, walk)?;
                    }
                }
            }
            (Mask::Items(im) | Mask::ArrayItems(im), Json::Array(items)) => {
                for (i, it) in items.iter_mut().enumerate() {
                    self.apply(it, im, &format!("{path}[{i}]"), walk)?;
                }
            }
            (Mask::Items(im), Json::Object(map)) => {
                for (k, it) in map.iter_mut() {
                    walk.budget.charge(k.len())?;
                    self.apply(it, im, &format!("{path}[{k}]"), walk)?;
                }
            }
            (Mask::Union(branches) | Mask::All(branches), v) => {
                for b in branches {
                    self.apply(v, b, path, walk)?;
                }
                if matches!(m, Mask::Union(_))
                    && let Json::Object(o) = v
                    && o.len() == 1
                {
                    for inner in o.values_mut() {
                        for b in branches {
                            self.apply(inner, b, path, walk)?;
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Compilation bounds the mask itself. Separately bound work on each record:
/// repeated branches and collections can otherwise multiply the traversal.
struct Walk {
    budget: Budget,
    paths: Vec<String>,
}

impl Walk {
    fn new() -> Self {
        Self {
            budget: Budget::new(65_536),
            paths: Vec::new(),
        }
    }
}

// A single long map key can be repeated in thousands of field paths. Bound
// expanded text as well as visits, both when following refs and at runtime.
struct Budget {
    nodes: usize,
    bytes: usize,
}

impl Budget {
    fn new(nodes: usize) -> Self {
        Self {
            nodes,
            bytes: 4 * 1024 * 1024,
        }
    }

    fn visit(&mut self) -> Result<(), ()> {
        self.nodes = self.nodes.checked_sub(1).ok_or(())?;
        Ok(())
    }

    fn charge(&mut self, len: usize) -> Result<(), ()> {
        self.bytes = self.bytes.checked_sub(len).ok_or(())?;
        Ok(())
    }
}

struct Ctx<'a> {
    tags: &'a HashSet<String>,
    /// Every selected metadata path must resolve, even if a sibling has
    /// inline tags. Keep resolved selectors for repeated references.
    meta: HashMap<String, bool>,
    matched: bool,
    json_paths: std::collections::BTreeSet<String>,
}

impl Ctx<'_> {
    fn metadata(&mut self, key: &str) -> bool {
        if let Some(resolved) = self.meta.get_mut(key) {
            *resolved = true;
            self.matched = true;
            return true;
        }
        false
    }

    fn covers<'t>(&mut self, own: impl IntoIterator<Item = &'t str>, key: &str) -> bool {
        let covered = self.metadata(key) || own.into_iter().any(|t| self.tags.contains(t));
        self.matched |= covered;
        covered
    }

    fn covers_json(&mut self, schema: &Json, budget: &mut Budget) -> Result<bool, ()> {
        let mut covered = false;
        if let Some(tags) = schema.get("confluent:tags") {
            for tag in tags.as_array().ok_or(())? {
                let tag = tag.as_str().ok_or(())?;
                budget.charge(tag.len() + 1)?;
                covered |= self.tags.contains(tag);
            }
        }
        self.matched |= covered;
        Ok(covered)
    }
}

fn encryption_rules(rules: &Json) -> impl Iterator<Item = &Json> {
    ["domainRules", "migrationRules", "encodingRules"]
        .into_iter()
        .filter_map(|k| rules.get(k).and_then(Json::as_array))
        .flatten()
        .filter(|rule| {
            matches!(
                rule.get("type").and_then(Json::as_str),
                Some("ENCRYPT" | "ENCRYPT_PAYLOAD")
            ) && rule.get("disabled").and_then(Json::as_bool) != Some(true)
        })
}

/// An untagged rule cannot be narrowed to a set of fields. Mask everything.
fn encrypt_tags(rules: &Json) -> Option<HashSet<String>> {
    let mut tags = HashSet::new();
    for r in encryption_rules(rules) {
        let selected = str_list(r.get("tags")).unwrap_or_default();
        if r["type"] == "ENCRYPT_PAYLOAD" || selected.is_empty() {
            return Some(HashSet::new());
        }
        tags.extend(selected.into_iter().map(str::to_string));
    }
    (!tags.is_empty()).then_some(tags)
}

fn metadata_tags(meta: Option<&Json>, selected: &HashSet<String>) -> Option<HashMap<String, bool>> {
    let mut out = HashMap::new();
    if let Some(tags) = meta.and_then(|m| m.get("tags")) {
        for (k, v) in tags.as_object()? {
            let tags = str_list(Some(v))?;
            if tags.iter().any(|tag| selected.contains(*tag)) {
                // Confluent wildcards can cover more than one field. Do not
                // keep a partial mask when an active pattern is unsupported.
                if k.contains(['*', '?']) {
                    return None;
                }
                out.insert(k.clone(), false);
            }
        }
    }
    Some(out)
}

fn str_list(v: Option<&Json>) -> Option<Vec<&str>> {
    match v {
        None => Some(Vec::new()),
        Some(tags) => tags.as_array()?.iter().map(Json::as_str).collect(),
    }
}

fn collect_paths(m: &Mask, prefix: &str, walk: &mut Walk) -> Result<(), ()> {
    walk.budget.visit()?;
    walk.budget.charge(prefix.len())?;
    match m {
        Mask::Record(fields) => {
            for (n, f) in fields {
                collect_paths(f, &format!("{prefix}.{n}"), walk)?;
            }
        }
        Mask::JsonField(name, next) => collect_paths(next, &format!("{prefix}.{name}"), walk)?,
        Mask::Items(i) | Mask::ArrayItems(i) => collect_paths(i, prefix, walk)?,
        Mask::Union(bs) | Mask::All(bs) => {
            for b in bs {
                collect_paths(b, prefix, walk)?;
            }
        }
        Mask::Encrypted => walk.paths.push(prefix.to_string()),
        Mask::Named(_) => {}
    }
    Ok(())
}

// ---- Avro ----

const AVRO_PRIMITIVES: &[&str] = &[
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

#[derive(Default)]
struct AvroNames {
    defined: HashSet<Name>,
    referenced: HashSet<Name>,
    masks: HashMap<String, Mask>,
}

/// Use the writer parser's name resolution for both declarations and uses:
/// even in a namespace, a leading dot explicitly selects the null namespace.
fn avro_mask(
    ctx: &mut Ctx,
    s: &Json,
    ns: Option<&str>,
    names: &mut AvroNames,
) -> Result<Option<Mask>, ()> {
    Ok(match s {
        Json::String(n) if AVRO_PRIMITIVES.contains(&n.as_str()) => None,
        Json::String(n) => {
            let name = Name::new_with_enclosing_namespace(n, ns).map_err(|_| ())?;
            let mask = Mask::Named(name.fullname(None));
            names.referenced.insert(name);
            Some(mask)
        }
        Json::Array(branches) => {
            let mut ms = Vec::new();
            for branch in branches {
                ms.extend(avro_mask(ctx, branch, ns, names)?);
            }
            (!ms.is_empty()).then_some(Mask::Union(ms))
        }
        Json::Object(o) => match o.get("type").and_then(Json::as_str) {
            Some(kind @ ("record" | "enum" | "fixed")) => {
                let name = Name::new_with_enclosing_namespace(
                    s["name"].as_str().ok_or(())?,
                    s["namespace"].as_str().or(ns),
                )
                .map_err(|_| ())?;
                if !names.defined.insert(name.clone()) {
                    return Err(());
                }
                if kind != "record" {
                    return Ok(None);
                }
                let full = name.fullname(None);
                let mut fields = Vec::new();
                for f in s["fields"].as_array().ok_or(())? {
                    let fname = f["name"].as_str().ok_or(())?;
                    let key = format!("{full}.{fname}");
                    // Even a masked field can define a named type used by
                    // later, untagged fields. Discover those definitions first.
                    let nested = avro_mask(ctx, &f["type"], name.namespace(), names)?;
                    if str_list(f.get("confluent:tags")).is_none_or(|tags| ctx.covers(tags, &key)) {
                        fields.push((fname.to_string(), Mask::Encrypted));
                    } else if let Some(m) = nested {
                        fields.push((fname.to_string(), m));
                    }
                }
                if fields.is_empty() {
                    return Ok(None);
                }
                names.masks.insert(full.clone(), Mask::Record(fields));
                Some(Mask::Named(full))
            }
            Some("array") => {
                avro_mask(ctx, &s["items"], ns, names)?.map(|m| Mask::Items(Box::new(m)))
            }
            Some("map") => {
                avro_mask(ctx, &s["values"], ns, names)?.map(|m| Mask::Items(Box::new(m)))
            }
            // Logical types and nested "type": {...} wrappers.
            _ => avro_mask(ctx, &s["type"], ns, names)?,
        },
        _ => return Err(()),
    })
}

// ---- JSON Schema ----

/// Resolve only registered resources and JSON pointers. If we cannot trace
/// every branch (e.g. recursive refs), discard the partial mask, not the rule.
fn json_mask(ctx: &mut Ctx, schema: &str, references: &[(&str, &str)]) -> Result<Option<Mask>, ()> {
    let root = serde_json::from_str(schema).map_err(|_| ())?;
    let docs = References::parse(references.iter().copied()).map_err(|_| ())?;
    let doc = Document {
        root: &root,
        base: referencing::uri::from_str("").map_err(|_| ())?,
        docs: &docs,
    };
    doc.check_resources()?;
    let mut budget = Budget::new(4096);
    let root_mask = json_mask_node(ctx, &root, &doc, "$", 0, &mut budget)?;
    if ctx.json_paths.is_empty() {
        return Ok(root_mask);
    }
    let mut masks = Vec::from_iter(root_mask);
    for path in &ctx.json_paths {
        let mut mask = Mask::Encrypted;
        for name in path.strip_prefix("$.").ok_or(())?.rsplit('.') {
            budget.visit()?;
            mask = Mask::JsonField(name.to_owned(), Box::new(mask));
        }
        masks.push(mask);
    }
    Ok(Some(Mask::All(masks)))
}

fn declares_resource(node: &Json) -> bool {
    ["$id", "id"]
        .iter()
        .any(|key| node.get(key).is_some_and(Json::is_string))
}

#[derive(Clone)]
struct Document<'a> {
    root: &'a Json,
    base: referencing::Uri<String>,
    docs: &'a References,
}

impl<'a> Document<'a> {
    fn resolve(&self, r: &str, budget: &mut Budget) -> Result<(Self, &'a Json), ()> {
        // A URI fragment is percent-decoded before JSON pointer lookup.
        // Never follow a literal escape or guess the base of an embedded ID.
        budget.charge(r.len() + self.base.as_str().len())?;
        if r.contains('%') {
            return Err(());
        }
        let (name, path) = r.split_once('#').unwrap_or((r, ""));
        let next = if name.is_empty() {
            self.clone()
        } else {
            // Use each registered document's retrieval URI as its next base.
            let base =
                referencing::uri::resolve_against(&self.base.borrow(), name).map_err(|_| ())?;
            let root = self.docs.lookup(&base).map_err(|_| ())?;
            Self {
                root,
                base,
                docs: self.docs,
            }
        };
        let target = referencing::pointer(next.root, path).ok_or(())?;
        Ok((next, target))
    }

    // A pointer may skip a change of base, or select a schema in what would
    // otherwise be instance data. An ID in that subtree can shadow a binding
    // used elsewhere, even under $defs or a field the mask already covers.
    fn check_resources(&self) -> Result<(), ()> {
        let default = referencing::Draft::default()
            .detect(self.root)
            .map_err(|_| ())?;
        let mut budget = Budget::new(65_536);
        let mut pending = vec![(self.clone(), self.root)];
        let mut seen = HashSet::with_capacity(self.docs.documents().count() + 1);
        while let Some((doc, resource)) = pending.pop() {
            if !seen.insert((doc.base.clone(), std::ptr::from_ref(resource))) {
                continue;
            }
            // referencing detects a draft at each document and separately
            // queued fragment, not at every child of that resource.
            let draft = default.detect(resource).map_err(|_| ())?;
            budget.visit()?;
            let mut nodes = vec![resource];
            while let Some(node) = nodes.pop() {
                if declares_resource(node) || draft.detect(node).is_err() {
                    return Err(());
                }
                for child in draft.subresources_of(node) {
                    budget.visit()?;
                    nodes.push(child);
                }
                if let Some(r) = node.get("$ref").and_then(Json::as_str) {
                    let (next, target) = doc.resolve(r, &mut budget)?;
                    // The writer already occupies its retrieval URI. A
                    // registered binding there cannot take precedence.
                    if next.base == self.base && !std::ptr::eq(next.root, self.root) {
                        return Err(());
                    }
                    // While collecting external resources, referencing also
                    // follows direct refs at a node-relative pointer. A second
                    // target could load resources unseen by the field walk.
                    if let Some(path) = r.strip_prefix('#')
                        && !path.is_empty()
                        && let Some(other) = referencing::pointer(node, path)
                        && !std::ptr::eq(other, target)
                        && (other["$ref"].is_string() || other["$schema"].is_string())
                    {
                        return Err(());
                    }
                    if next.base != doc.base && !std::ptr::eq(target, next.root) {
                        pending.push((next.clone(), next.root));
                    }
                    pending.push((next, target));
                }
            }
        }
        Ok(())
    }
}

fn json_mask_node(
    ctx: &mut Ctx,
    s: &Json,
    document: &Document<'_>,
    instance: &str,
    depth: usize,
    budget: &mut Budget,
) -> Result<Option<Mask>, ()> {
    budget.visit()?;
    let Some(o) = s.as_object() else {
        return Ok(None);
    };
    // A JSON pointer may enter an otherwise non-schema location.
    if declares_resource(s) || (instance == "$" && ctx.metadata("$")) {
        return Err(());
    }
    if ctx.covers_json(s, budget)? {
        return Ok(Some(Mask::Encrypted));
    }
    if depth > 32 {
        return Err(());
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
        let (next, target) = document.resolve(r, budget)?;
        if let Some(m) = json_mask_node(ctx, target, &next, instance, depth + 1, budget)? {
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
        budget.charge(instance.len() + title.len() + name.len())?;
        let child = format!("{instance}.{name}");
        // A dotted property name cannot unambiguously identify a path.
        if !ctx.meta.is_empty() && name.contains('.') {
            return Err(());
        }
        let by_title = !title.is_empty()
            && !title.starts_with('$')
            && ctx.metadata(&format!("{title}.{name}"));
        if ctx.metadata(&child) || by_title {
            budget.visit()?;
            ctx.json_paths.insert(child);
        } else if let Some(m) = json_mask_node(ctx, p, document, &child, depth + 1, budget)? {
            fields.push((name.clone(), m));
        }
    }
    if !fields.is_empty() {
        parts.push(Mask::Record(fields));
    }
    if let Some(items) = o.get("items")
        && let Some(m) = json_mask_node(ctx, items, document, instance, depth + 1, budget)?
    {
        parts.push(Mask::ArrayItems(Box::new(m)));
    }
    for k in ["allOf", "anyOf", "oneOf"] {
        for b in o.get(k).and_then(Json::as_array).into_iter().flatten() {
            if let Some(m) = json_mask_node(ctx, b, document, instance, depth + 1, budget)? {
                parts.push(m);
            }
        }
    }
    Ok(match parts.len() {
        0 => None,
        1 => parts.pop(),
        _ => Some(Mask::All(parts)),
    })
}

// ---- Protobuf ----

fn proto_nested(message: &MessageDescriptor) -> Mask {
    // Any expands to the fields of a runtime-selected type, not the
    // static Any descriptor. Keep the opaque container protected.
    if message.full_name() == "google.protobuf.Any" {
        Mask::Encrypted
    } else {
        Mask::Named(message.full_name().to_string())
    }
}

fn proto_message_mask(ctx: &mut Ctx, pool: &DescriptorPool, m: &MessageDescriptor) -> Option<Mask> {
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
            // Registry files can define a well-known type with inline tags.
            // Its canonical JSON may omit the field name entirely.
            if m.full_name().starts_with("google.protobuf.") {
                return Some(Mask::Encrypted);
            }
            fields.push((name, Mask::Encrypted));
            continue;
        }
        let inner = match f.kind() {
            prost_reflect::Kind::Message(t) if t.is_map_entry() => t
                .map_entry_value_field()
                .kind()
                .as_message()
                .map(proto_nested),
            prost_reflect::Kind::Message(t) => Some(proto_nested(&t)),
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
    fn encrypted_avro_definition_also_masks_later_named_uses() {
        let source = r#"{"type":"record","name":"shop.R","namespace":"ignored","fields":[
            {"name":"primary","confluent:tags":["PII"],"type":{"type":"record","name":"Person","fields":[
                {"name":"ssn","type":"string","confluent:tags":["PII"]},{"name":"city","type":"string"}]}},
            {"name":"secondary","type":"Person"}]}"#;
        let c = Contract::of(&schema(SchemaType::Avro, source, encrypt_pii(), None), &[]).unwrap();
        assert!(c.fields.contains(&"shop.Person.ssn".to_string()));
        let person = json!({"ssn":"QUJD", "city":"Berlin"});
        let mut v = json!({"primary":person,"secondary":person});
        assert_eq!(c.mask(&mut v), ["primary", "secondary.ssn"]);
        assert_eq!(
            v,
            json!({"primary":ENCRYPTED, "secondary":{"ssn":ENCRYPTED,"city":"Berlin"}})
        );
    }

    #[test]
    fn repeated_map_keys_cannot_amplify_mask_paths_without_limit() {
        let source = r#"{"type":"map","values":{"type":"array","items":{
            "type":"record","name":"Person","fields":[
                {"name":"ssn","type":"string","confluent:tags":["PII"]}]}}}"#;
        let c = Contract::of(&schema(SchemaType::Avro, source, encrypt_pii(), None), &[]).unwrap();
        let mut v = json!({("k".repeat(8192)): vec![json!({"ssn":"QUJD"}); 513]});
        assert_eq!(c.mask(&mut v), ["$"]);
        assert_eq!(v, ENCRYPTED);

        // Untagged children expand instance paths but emit no warning paths.
        for (count, over) in [(128, false), (513, true)] {
            let fields: serde_json::Map<_, _> =
                (0..count).map(|i| (i.to_string(), json!({}))).collect();
            let c = protected_json(json!({"properties":{"card":{"confluent:tags":["PII"]},
                ("k".repeat(8192)):{"properties":fields}}}));
            assert_eq!(c.payload, over);
        }
        // Conversely, composition expands warning paths without revisiting
        // the long property name during schema expansion.
        for (count, over) in [(64, false), (128, true)] {
            let branches = vec![json!({"confluent:tags":["PII"]}); 5];
            let fields: serde_json::Map<_, _> = (0..count)
                .map(|i| (i.to_string(), json!({"allOf":branches})))
                .collect();
            let c =
                protected_json(json!({"properties":{("k".repeat(8192)):{"properties":fields}}}));
            assert_eq!(c.payload, over);
        }
    }

    #[test]
    fn named_masks_use_full_names_and_bound_repeated_lookups() {
        let source = r#"{"type":"record","name":"Order","fields":[
            {"name":"a","type":{"type":"record","name":"private.Person","fields":[
                {"name":"name","type":"string","confluent:tags":["PII"]}]}},
            {"name":"b","type":{"type":"record","name":"public.Person","fields":[
                {"name":"name","type":"string"}]}},
            {"name":"c","type":"private.Person"},{"name":"d","type":"public.Person"}]}"#;
        let c = Contract::of(&schema(SchemaType::Avro, source, encrypt_pii(), None), &[]).unwrap();
        let person = json!({"name":"Ada"});
        let mut v = json!({"a":person,"b":person,"c":person,"d":person});
        assert_eq!(c.mask(&mut v), ["a.name", "c.name"]);
        assert_eq!(v["b"], person);
        assert_eq!(v["d"], person);
        let source = json!({"type":"array","items":{"type":"record","name":"X".repeat(8192),
            "fields":[{"name":"name","type":"string","confluent:tags":["PII"]}]}});
        let c = Contract::of(
            &schema(SchemaType::Avro, &source.to_string(), encrypt_pii(), None),
            &[],
        )
        .unwrap();
        let mut small = json!([person]);
        assert_eq!(c.mask(&mut small), ["[0].name"]);
        let mut large = Json::Array(vec![person; 513]);
        assert_eq!(c.mask(&mut large), ["$"]);
        assert_eq!(large, ENCRYPTED);
    }

    #[test]
    fn unresolved_avro_names_are_not_untagged_types() {
        for (reference, whole) in [("Country", false), ("Code", false), (".Country", true)] {
            let source = json!({"type":"record","name":"shop.User","fields":[
                {"name":"ssn","type":"string","confluent:tags":["PII"]},
                {"name":"country","type":{"type":"enum","name":"Country","symbols":["DE"]}},
                {"name":"code","type":{"type":"fixed","name":"Code","size":2}},
                {"name":"other","type":reference}]});
            let s = schema(SchemaType::Avro, &source.to_string(), encrypt_pii(), None);
            let c = Contract::of(&s, &[]).unwrap();
            let mut value = json!({"ssn":"private", "country":"DE", "code":"DE", "other":"DE"});
            let paths = c.mask(&mut value);
            if whole {
                assert_eq!(paths, ["$"]);
                assert_eq!(value, ENCRYPTED);
            } else {
                assert_eq!(paths, ["ssn"]);
                assert_eq!(value["other"], "DE");
            }
        }
    }

    #[test]
    fn selected_wildcards_override_nonempty_inline_masks() {
        let source = r#"{"type":"record","name":"User","fields":[
            {"name":"card","type":"string","confluent:tags":["PII"]},{"name":"ssn","type":"string"}]}"#;
        let proto = r#"syntax="proto3"; import "confluent/meta.proto"; message User {
            string card = 1 [(confluent.field_meta).tags="PII"]; string ssn = 2; }"#;
        let pool = crate::protobuf::ProtoSchema::compile(proto, &[]).unwrap();
        for (tag, whole) in [("PII", true), ("OTHER", false)] {
            let s = |ty, src: &str| {
                schema(
                    ty,
                    src,
                    encrypt_pii(),
                    Some(json!({"tags":{"**.ssn":[tag]}})),
                )
            };
            let contracts = [
                Contract::of(&s(SchemaType::Avro, source), &[]),
                Contract::of(
                    &s(
                        SchemaType::Json,
                        r#"{"properties":{"card":{"confluent:tags":["PII"]},"ssn":{}}}"#,
                    ),
                    &[],
                ),
                Contract::of_protobuf(&s(SchemaType::Protobuf, proto), pool.file().parent_pool()),
            ];
            for (i, c) in contracts.into_iter().enumerate() {
                let c = c.unwrap();
                let mut v = json!({"card":"QUJD","ssn":"abc"});
                let paths = if i == 2 {
                    c.mask_message(&mut v, "User")
                } else {
                    c.mask(&mut v)
                };
                if whole {
                    assert_eq!(v, ENCRYPTED);
                    assert_eq!(paths, ["$"]);
                } else {
                    assert_eq!(v, json!({"card":ENCRYPTED,"ssn":"abc"}));
                    assert_eq!(paths, ["card"]);
                }
            }
        }
    }

    #[test]
    fn json_metadata_must_account_for_every_selected_path() {
        let source = json!({"title":"User","properties":{"home":{"type":"object"},
            "card":{"confluent:tags":["PII"]}}, "allOf":[{"properties":{"ssn":{}}}]})
        .to_string();
        for path in ["$", "$.home.ssn", "User.ssn", "User.ss?"] {
            for tag in ["PII", "OTHER"] {
                let m = json!({"tags":{(path):[tag]}});
                let s = schema(SchemaType::Json, &source, encrypt_pii(), Some(m));
                let c = Contract::of(&s, &[]).unwrap();
                let mut value = json!({"card":"A","ssn":"B","home":{"ssn":"C"}});
                let paths = c.mask(&mut value);
                if tag == "PII" {
                    assert_eq!(paths, ["$"], "{path}");
                    assert_eq!(value, ENCRYPTED);
                } else {
                    assert_eq!(paths, ["card"]);
                    assert_eq!(value["home"]["ssn"], "C");
                }
            }
        }
    }

    #[test]
    fn selected_json_metadata_applies_to_instances_not_only_declared_shapes() {
        for home in [
            json!({"type":["array","object"],"items":{"properties":{"ssn":{}}}}),
            json!({"type":["array","object"],"properties":{"ssn":{}}}),
        ] {
            let doc = json!({"properties":{"home":home}}).to_string();
            let s = schema(
                SchemaType::Json,
                &doc,
                encrypt_pii(),
                Some(json!({"tags":{"$.home.ssn":["PII"]}})),
            );
            let c = Contract::of(&s, &[]).unwrap();
            let mut object = json!({"home":{"ssn":"private","city":"Berlin"}});
            assert_eq!(c.mask(&mut object), ["home.ssn"]);
            assert_eq!(object, json!({"home":{"ssn":ENCRYPTED,"city":"Berlin"}}));
            let mut array = json!({"home":[[{"ssn":"private"}],{"ssn":"private"}]});
            assert_eq!(c.mask(&mut array), ["home[0][0].ssn", "home[1].ssn"]);
            assert_eq!(
                array,
                json!({"home":[[{"ssn":ENCRYPTED}],{"ssn":ENCRYPTED}]})
            );
        }
    }

    #[test]
    fn json_metadata_charges_missing_field_names_in_each_array_element() {
        let name = "n".repeat(8192);
        let doc = json!({"items":{"properties":{(&name):{}}}}).to_string();
        let s = schema(
            SchemaType::Json,
            &doc,
            encrypt_pii(),
            Some(json!({"tags":{(format!("$.{name}")):["PII"]}})),
        );
        let c = Contract::of(&s, &[]).unwrap();
        let mut small = json!([{}, {}]);
        assert!(c.mask(&mut small).is_empty());
        assert_eq!(small, json!([{}, {}]));
        let mut large = Json::Array(vec![json!({}); 513]);
        assert_eq!(c.mask(&mut large), ["$"]);
        assert_eq!(large, ENCRYPTED);
    }

    #[test]
    fn literal_matches_do_not_make_patterns_or_ambiguous_names_safe() {
        for (title, path) in [
            ("User", "User.ss?"),
            ("User", "User.ss*"),
            ("", ".ssn"),
            ("User", "$.home.ssn"),
            ("User", "$"),
        ] {
            let mut properties =
                json!({"card":{"confluent:tags":["PII"]},"ssn":{},"ss?":{},"ss*":{}});
            if path == "$.home.ssn" {
                properties["home.ssn"] = json!({});
                properties["home"] = json!({});
            }
            let doc = json!({"title":title,"properties":properties}).to_string();
            for tag in ["OTHER", "PII"] {
                let s = schema(
                    SchemaType::Json,
                    &doc,
                    encrypt_pii(),
                    Some(json!({"tags":{(path):[tag]}})),
                );
                let c = Contract::of(&s, &[]).unwrap();
                assert_eq!(c.payload, tag == "PII", "{path}: {tag}");
                let mut value = json!({"card":"A","ssn":"B","home":{"ssn":"C"}});
                let paths = c.mask(&mut value);
                if tag == "PII" {
                    assert_eq!(value, ENCRYPTED);
                    assert_eq!(paths, ["$"]);
                } else {
                    assert_eq!(paths, ["card"]);
                    assert_eq!(value["ssn"], "B");
                }
            }
        }
    }

    #[test]
    fn malformed_tags_cannot_remove_a_mask_and_titles_cannot_claim_instance_paths() {
        let source = json!({"properties":{"card":{"confluent:tags":["PII"]},
            "home":{},"other":{"title":"$.home","properties":{"ssn":{}}}}})
        .to_string();
        for meta in [
            json!({"tags":{"$.home.ssn":["PII"]}}),
            json!({"tags":{"$.card":["PII",7]}}),
            json!({"tags":"PII"}),
        ] {
            let s = schema(SchemaType::Json, &source, encrypt_pii(), Some(meta));
            assert!(Contract::of(&s, &[]).unwrap().payload);
        }
        let mut malformed = encrypt_pii();
        malformed["domainRules"][0]["tags"] = json!(["PII", 7]);
        assert!(
            Contract::of(&schema(SchemaType::Json, &source, malformed, None), &[])
                .unwrap()
                .payload
        );
        let avro = r#"{"type":"record","name":"User","fields":[
            {"name":"card","type":"string","confluent:tags":["PII"]},{"name":"ssn","type":"string","confluent:tags":"PII"}]}"#;
        let c = Contract::of(&schema(SchemaType::Avro, avro, encrypt_pii(), None), &[]).unwrap();
        let mut v = json!({"card":"A","ssn":"B"});
        c.mask(&mut v);
        assert_eq!(v["ssn"], ENCRYPTED);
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

    fn protected_json(doc: Json) -> Contract {
        Contract::of(
            &schema(SchemaType::Json, &doc.to_string(), encrypt_pii(), None),
            &[],
        )
        .unwrap()
    }

    #[test]
    fn composition_never_treats_a_public_json_object_as_an_avro_wrapper() {
        let leaf = json!({"properties":{"secret":{"confluent:tags":["PII"]}}});
        let mut doc = leaf.clone();
        let mut value = json!({"secret":"public"});
        for _ in 0..32 {
            let mut next = leaf.clone();
            next["allOf"] = Json::Array(vec![doc]);
            doc = next;
            value = json!({"public":value});
        }
        let c = protected_json(doc);
        let mut copy = value.clone();
        assert!(c.mask(&mut copy).is_empty());
        assert_eq!(copy, value);
        let mut value = json!({"public":{"secret":"public"}});
        assert!(c.mask(&mut value).is_empty());
        assert_eq!(value["public"]["secret"], "public");
    }

    #[test]
    fn item_masks_keep_siblings_visible_and_fall_back_on_work_limit() {
        let c = protected_json(json!({"properties":{"name":{"type":"string"},
            "ids":{"type":"array","items":{"type":"string","confluent:tags":["PII"]}}}}));
        assert_eq!(c.fields, ["$.ids"]);
        let mut v = json!({"name":"Ada","ids":["a","b"]});
        assert_eq!(c.mask(&mut v), ["ids[0]", "ids[1]"]);
        assert_eq!(v, json!({"name":"Ada","ids":[ENCRYPTED, ENCRYPTED]}));
        let mixed =
            protected_json(json!({"type":["object","array"],"items":{"confluent:tags":["PII"]}}));
        let mut object = json!({"name":"Ada"});
        assert!(mixed.mask(&mut object).is_empty());
        assert_eq!(object, json!({"name":"Ada"}));
        let mut array = json!(["Ada"]);
        assert_eq!(mixed.mask(&mut array), ["[0]"]);
        assert_eq!(array, json!([ENCRYPTED]));
        let mut large = json!({"ids":[]});
        large["ids"] = Json::Array(vec![Json::Null; 65_537]);
        assert_eq!(c.mask(&mut large), ["$"]);
        assert_eq!(large, ENCRYPTED);
        let root = protected_json(json!({"type":"string","confluent:tags":["PII"]}));
        let mut text = json!("private");
        assert_eq!(root.mask(&mut text), ["$"]);
        assert_eq!(text, ENCRYPTED);
    }

    #[test]
    fn json_resource_scan_counts_unused_boolean_subschemas_before_masking() {
        // Only the resource scan visits the unused definition. Its other
        // four visits are the writer, two properties and the definition itself.
        let writer = |n| {
            protected_json(json!({
                "properties":{
                    "name":{"type":"string"},
                    "ssn":{"type":"string","confluent:tags":["PII"]}
                },
                "$defs":{"unused":{"allOf":vec![true; n]}}
            }))
        };
        let mut value = json!({"name":"Ada","ssn":"private"});
        let selective = writer(65_536 - 4);
        assert!(!selective.payload);
        assert_eq!(selective.mask(&mut value), ["ssn"]);
        assert_eq!(value, json!({"name":"Ada","ssn":ENCRYPTED}));

        let mut value = json!({"name":"Ada","ssn":"private"});
        let protected = writer(65_536 - 4 + 1);
        assert!(protected.payload);
        assert_eq!(protected.mask(&mut value), ["$"]);
        assert_eq!(value, ENCRYPTED);
    }

    #[test]
    fn json_mask_limits_apply_during_schema_expansion() {
        let tag = json!({"confluent:tags":["PII"]});
        let fields = |count| {
            (0..count)
                .map(|i| (i.to_string(), tag.clone()))
                .collect::<serde_json::Map<_, _>>()
        };
        let long = "x".repeat(8192);
        assert!(!protected_json(json!({"title":long,"properties":fields(32)})).payload);
        assert!(protected_json(json!({"title":long,"properties":fields(513)})).payload);
        assert!(!protected_json(json!({"properties":fields(4095)})).payload);
        assert!(protected_json(json!({"properties":fields(4096)})).payload);
        for count in [32, 513] {
            for repeated in [
                json!({"$ref":format!("#/$defs/{long}")}),
                json!({"confluent:tags":[long,"PII"]}),
            ] {
                let c = protected_json(json!({"$defs":{"node":repeated,(long.clone()):tag},
                    "allOf":vec![json!({"$ref":"#/$defs/node"});count]}));
                assert_eq!(c.payload, count == 513);
            }
        }
    }

    #[test]
    fn repeated_retrieval_uris_and_property_tags_are_charged_once() {
        let path = format!("https://example.org/{}/parent.json", "x".repeat(8192));
        for count in [32, 513] {
            let s = schema(
                SchemaType::Json,
                &json!({"$ref":path}).to_string(),
                encrypt_pii(),
                None,
            );
            let parent = json!({"allOf":vec![json!({"$ref":"leaf.json"});count]}).to_string();
            let leaf = r#"{"properties":{"name":{"confluent:tags":["PII"]}}}"#;
            let c = Contract::of_named(&s, &[(&path, &parent), ("leaf.json", leaf)]).unwrap();
            assert_eq!(c.payload, count == 513);
        }
        let c = protected_json(json!({"$defs":{"node":{"properties":{
            "secret":{"confluent:tags":["PII"]},"public":{"confluent:tags":["x".repeat(8192)]}}}},
            "allOf":vec![json!({"$ref":"#/$defs/node"});300]}));
        assert!(!c.payload);
    }

    #[test]
    fn only_a_matching_query_supplies_validation_and_masks() {
        let public = r#"{"type":"integer"}"#;
        let private = r#"{"type":"string","confluent:tags":["PII"]}"#;
        let source = json!({"properties":{"a":{"$ref":"address.json?public"},
            "b":{"$ref":"address.json?private"}}})
        .to_string();
        let refs = [
            ("address.json?public", public),
            ("address.json?private", private),
        ];
        let codec = crate::json_schema::JsonSchemaCodec::parse_refs(&source, refs).unwrap();
        let mut v = json!({"a":1,"b":"secret"});
        codec.validate(&v).unwrap();
        assert!(codec.validate(&json!({"a":"secret","b":1})).is_err());
        let s = schema(SchemaType::Json, &source, encrypt_pii(), None);
        let c = Contract::of_named(&s, &refs).unwrap();
        assert_eq!(c.mask(&mut v), ["b"]);
        assert_eq!(v, json!({"a":1,"b":ENCRYPTED}));
    }

    #[test]
    fn uri_query_cannot_resolve_a_public_mask() {
        for name in ["address.json", "https://example.test/address.json"] {
            let src = json!({"properties":{"sibling":{"confluent:tags":["PII"]},
                "home":{"$ref":format!("https://example.test/other?next=/{name}")}}});
            let s = schema(SchemaType::Json, &src.to_string(), encrypt_pii(), None);
            let c = Contract::of_named(&s, &[(name, "{}")]).unwrap();
            assert!(c.payload);
        }
    }

    #[test]
    fn instance_identifiers_do_not_hide_public_json_fields() {
        let data = json!({"id":"A","$id":"not-a-resource"});
        let mut doc = json!({"properties":{"ssn":{"confluent:tags":["PII"]},"name":{}},
            "examples":[data],"default":data,"const":data,"enum":[data]});
        let mask = protected_json(doc.clone());
        let mut value = json!({"ssn":"secret","name":"Ada"});
        assert_eq!(mask.mask(&mut value), ["ssn"]);
        assert_eq!(value, json!({"ssn":ENCRYPTED,"name":"Ada"}));
        doc["$ref"] = json!("#/examples/0");
        assert!(protected_json(doc).payload);
    }

    #[test]
    fn incomplete_json_masks_never_keep_only_the_obvious_fields() {
        let tag = json!({"confluent:tags":["PII"]});
        let base = json!({"properties":{"sibling":tag}});
        for mut extra in [
            json!({"patternProperties":{"^secret":tag}}),
            json!({"$ref":"#/$defs/embedded/$defs/node", "$defs":{
                "embedded":{"$id":"nested", "$defs":{"node":{"$ref":"#/$defs/value"}, "value":tag}},
                "value":{}}}),
            json!({"additionalProperties":tag}),
            json!({"items":[tag]}),
            json!({"allOf":vec![json!({});4097]}),
        ] {
            extra["properties"] = base["properties"].clone();
            let c = protected_json(extra);
            let mut v = json!({"sibling":"x", "secret":"QUJD"});
            assert_eq!(c.mask(&mut v), ["$"]);
            assert_eq!(v, ENCRYPTED);
        }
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
