//! Bound two distinct expansions in jsonschema: collecting the resources,
//! then compiling validator nodes (including copies behind lazy references).

use std::collections::{HashMap, HashSet};

use referencing::{Draft, Resolver, Uri, uri};
use serde_json::Value as Json;

use crate::registry::{ReferenceBudget, RegistryError};

#[derive(Default)]
pub(super) struct Queue {
    budget: ReferenceBudget,
    // The retriever gets a fragmentless URI. referencing also queues the
    // pointer target, which need not be in a standard schema location.
    pointers: HashMap<Uri<String>, HashSet<String>>,
}

impl Queue {
    pub(super) fn document(
        &mut self,
        root: &Json,
        base: &Uri<String>,
        default: Draft,
    ) -> Result<(), RegistryError> {
        let pointers = self.pointers.remove(base).unwrap_or_default();
        let draft = default.detect(root).unwrap_or(default);
        // A root pointer may deliberately select a schema in instance data.
        // Only visit it separately if the walk under parent IDs missed it.
        let mut pending = root
            .get("$ref")
            .and_then(Json::as_str)
            .and_then(|r| r.strip_prefix('#'))
            .and_then(|path| referencing::pointer(root, path));
        self.visit(root, draft, base, base.as_str().len(), &mut pending)?;
        if let Some(target) = pending {
            let resource = draft.create_resource_ref(root);
            let id = resource.id().unwrap_or_default();
            let resolved = uri::resolve_against(&base.borrow(), id).ok();
            self.visit(
                target,
                draft,
                resolved.as_ref().unwrap_or(base),
                base.as_str().len() + id.len() * 3,
                &mut None,
            )?;
        }
        // referencing::handle_fragment also queues the fragment, using the
        // registry's default draft. This does not make it the document root:
        // only chase direct node-relative references here. Compilation resolves
        // local pointers in the actual resource (including any nested IDs).
        for path in pointers {
            if let Some(target) = referencing::pointer(root, &path) {
                let draft = default.detect(target).unwrap_or(default);
                self.visit(target, draft, base, base.as_str().len(), &mut None)?;
            }
        }
        Ok(())
    }

    fn visit(
        &mut self,
        node: &Json,
        draft: Draft,
        base: &Uri<String>,
        mut inherited: usize,
        pending: &mut Option<&Json>,
    ) -> Result<(), RegistryError> {
        self.budget.charge(0, size_of::<Json>())?;
        if pending.is_some_and(|target| std::ptr::eq(target, node)) {
            *pending = None;
        }
        if !node.is_object() {
            return Ok(());
        }
        let resource = draft.create_resource_ref(node);
        let resolved;
        let base = if let Some(id) = resource.id() {
            inherited = inherited
                .saturating_add(id.len().saturating_mul(3))
                .saturating_add(1);
            self.budget.charge(0, inherited)?;
            resolved = uri::resolve_against(&base.borrow(), id).ok();
            resolved.as_ref().unwrap_or(base)
        } else {
            base
        };
        self.references(node, base, inherited, false)?;
        // Do not mistake instance data in examples, defaults, enum or const
        // for schemas. Follow the same draft as the registry's resource queue.
        for child in draft.subresources_of(node) {
            self.visit(child, draft, base, inherited, pending)?;
        }
        Ok(())
    }

    fn references(
        &mut self,
        node: &Json,
        base: &Uri<String>,
        inherited: usize,
        shortcut: bool,
    ) -> Result<(), RegistryError> {
        for key in ["$ref", "$schema", "$dynamicRef", "$recursiveRef"] {
            if shortcut && !matches!(key, "$ref" | "$schema") {
                continue;
            }
            let Some(reference) = node.get(key).and_then(Json::as_str) else {
                continue;
            };
            self.budget.charge(
                1,
                inherited
                    .saturating_add(reference.len().saturating_mul(3))
                    .saturating_add(1),
            )?;
            if !matches!(key, "$ref" | "$schema") {
                continue;
            }
            if let Some(path) = reference.strip_prefix('#') {
                // collect_external_resources chases only direct references
                // at this node-relative pointer, not its schema children.
                if path.starts_with('/')
                    && let Some(target) = referencing::pointer(node, path)
                {
                    self.references(target, base, inherited, true)?;
                }
            } else if let Some((target, path)) = external_pointer(base, reference) {
                self.pointers.entry(target).or_default().insert(path);
            }
        }
        Ok(())
    }
}

/// Match referencing 0.33's collect_external_resources: normalization of the
/// whole URI decodes unreserved characters in the fragment (e.g. %65 → e).
fn external_pointer(base: &Uri<String>, reference: &str) -> Option<(Uri<String>, String)> {
    let (name, path) = reference.split_once('#')?;
    if !path.is_empty() && !path.starts_with('/') {
        return None;
    }
    if base.has_fragment() {
        // With a fragment on the base, referencing resolves the name alone
        // and reattaches the escaped fragment without normalizing it.
        let mut base = base.clone();
        base.set_fragment(None);
        let target = uri::resolve_against(&base.borrow(), name).ok()?;
        let path = if uri::EncodedString::new(path).is_some() {
            path.to_owned()
        } else {
            let mut encoded = String::new();
            uri::encode_to(path, &mut encoded);
            encoded
        };
        return Some((target, path));
    }
    let mut target = uri::resolve_against(&base.borrow(), reference).ok()?;
    let path = target.fragment()?.as_str().to_owned();
    target.set_fragment(None);
    Some((target, path))
}

/// The validator owns its location at every node. JSON Pointer escapes '~'
/// and '/' as two bytes, including in arbitrary property and pattern names.
fn segment(name: &str) -> usize {
    1 + name.len() + name.bytes().filter(|b| matches!(b, b'~' | b'/')).count()
}

fn active_reference(draft: Draft, key: &str) -> bool {
    key == "$ref"
        || (key == "$recursiveRef" && draft == Draft::Draft201909)
        || (key == "$dynamicRef" && draft == Draft::Draft202012)
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CompileLimit {
    #[error(transparent)]
    Budget(#[from] RegistryError),
    #[error(
        "JSON Schema compilation exceeds 128 nested schema objects; shorten the schema or reference chain"
    )]
    Depth,
    #[error(
        "cannot bound recursive JSON Schema unevaluated filters; simplify the filter or its references"
    )]
    FilterCycle,
}

#[derive(Default)]
pub(super) struct Compilation {
    budget: ReferenceBudget,
    active: Vec<*const Json>,
    filters: Vec<*const Json>,
}

impl Compilation {
    // Count an owned copy, not a schema traversal. Both reference targets
    // and inline validator data can be retained once per compilation.
    fn owned(&mut self, node: &Json) -> Result<(), RegistryError> {
        self.budget.charge(0, size_of::<Json>())?;
        match node {
            Json::String(s) => self.budget.charge(0, s.len())?,
            Json::Object(map) => {
                for (key, value) in map {
                    self.budget.charge(0, key.len())?;
                    self.owned(value)?;
                }
            }
            Json::Array(items) => {
                for item in items {
                    self.owned(item)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn visit(
        &mut self,
        node: &Json,
        resolver: &Resolver<'_>,
        draft: Draft,
        location: usize,
    ) -> Result<(), CompileLimit> {
        self.validator(node, resolver, draft, location, false)
    }

    fn validator(
        &mut self,
        node: &Json,
        resolver: &Resolver<'_>,
        draft: Draft,
        location: usize,
        filter_copy: bool,
    ) -> Result<(), CompileLimit> {
        let base = resolver.base_uri().as_str().len();
        self.budget.charge(0, base + location)?;
        let Some(map) = node.as_object() else {
            return Ok(());
        };
        if self.active.len() >= 128 {
            return Err(CompileLimit::Depth);
        }
        self.active.push(std::ptr::from_ref(node));
        for key in ["$ref", "$dynamicRef", "$recursiveRef"] {
            if !active_reference(draft, key) {
                continue;
            }
            let Some(reference) = node.get(key).and_then(Json::as_str) else {
                continue;
            };
            self.budget
                .charge(1, base + reference.len() + location + segment(key))?;
            let target = if key == "$recursiveRef" {
                resolver.lookup_recursive_ref()
            } else {
                resolver.lookup(reference)
            };
            // Unresolved references are diagnosed by the validator.
            if let Ok(target) = target {
                // A reference owns its whole target, including inline data.
                // Only additional filter copies need charging below it.
                self.owned(target.contents())?;
                if !self.active.contains(&std::ptr::from_ref(target.contents())) {
                    self.visit(
                        target.contents(),
                        target.resolver(),
                        target.draft(),
                        location + segment(key),
                    )?;
                }
            }
        }

        // Count inline data throughout a recompiled subtree, including the
        // ordinary children alongside the filter's copies. A true filter is inert.
        let mut child_copy = filter_copy;
        if draft >= Draft::Draft201909 {
            for key in ["unevaluatedProperties", "unevaluatedItems"] {
                if node.get(key).is_some_and(|v| v.as_bool() != Some(true)) {
                    child_copy = true;
                    self.filter(node, resolver, draft, location, key)?;
                }
            }
        }

        // Follow jsonschema 0.33's keyword compilers, not the registry's
        // subresources_of: the latter skips e.g. legacy tuples in 2020-12
        // documents, which aren't meta-validated when fetched via a reference.
        let legacy_ref = draft < Draft::Draft201909 && map.contains_key("$ref");
        for (keyword, value) in map {
            let key = keyword.as_str();
            if (legacy_ref && key != "$ref") || !draft.is_known_keyword(key) {
                // compiler::compile_with retains these as annotations.
                if filter_copy {
                    self.budget.charge(0, key.len())?;
                    self.owned(value)?;
                }
                continue;
            }
            let path = location + segment(key);
            match (key, value) {
                (
                    "properties" | "patternProperties" | "dependencies" | "dependentSchemas"
                    | "dependentRequired",
                    Json::Object(fields),
                ) => {
                    for (name, field) in fields {
                        if matches!(key, "dependencies" | "dependentRequired") && field.is_array() {
                            // SchemaNode::from_array uses the keyword's location,
                            // not a subschema per required property name.
                            self.budget.charge(0, base + path + name.len())?;
                            if filter_copy {
                                self.owned(field)?;
                            }
                        } else if key != "dependentRequired" {
                            self.child(field, resolver, draft, path + segment(name), child_copy)?;
                        }
                    }
                }
                ("prefixItems", _) if draft != Draft::Draft202012 => {}
                ("allOf" | "anyOf" | "oneOf" | "items" | "prefixItems", Json::Array(items)) => {
                    for (i, item) in items.iter().enumerate() {
                        let index = 2 + i.checked_ilog10().unwrap_or(0) as usize;
                        self.child(item, resolver, draft, path + index, child_copy)?;
                    }
                }
                ("additionalItems", _) if !map.get("items").is_some_and(Json::is_array) => {}
                ("then" | "else", _) if !map.contains_key("if") => {}
                ("if", _) if !map.contains_key("then") && !map.contains_key("else") => {}
                (
                    "additionalItems"
                    | "additionalProperties"
                    | "contains"
                    | "if"
                    | "then"
                    | "else"
                    | "items"
                    | "not"
                    | "propertyNames",
                    _,
                ) => {
                    self.child(value, resolver, draft, path, child_copy)?;
                }
                // Each pattern validator builds its own regex. Count the
                // source text before jsonschema starts compiling patterns.
                ("pattern", Json::String(pattern)) if filter_copy => {
                    self.budget.charge(0, pattern.len())?;
                }
                ("const" | "required" | "enum", _) if filter_copy => {
                    self.owned(value)?;
                    if key == "enum" {
                        // Both the options for errors and the values for matching.
                        self.owned(value)?;
                    }
                }
                _ => {}
            }
        }
        self.active.pop();
        Ok(())
    }

    /// jsonschema 0.33 builds separate evaluated-field/index filters. These
    /// recompile child validators, and also recurse into combinators and
    /// references in the filter's original context. Nested filters multiply.
    fn filter(
        &mut self,
        node: &Json,
        resolver: &Resolver<'_>,
        draft: Draft,
        location: usize,
        key: &str,
    ) -> Result<(), CompileLimit> {
        let Some(map) = node.as_object() else {
            return Ok(());
        };
        let ptr = std::ptr::from_ref(node);
        if self.filters.contains(&ptr) {
            return Err(CompileLimit::FilterCycle);
        }
        if self.filters.len() >= 128 {
            return Err(CompileLimit::Depth);
        }
        self.filters.push(ptr);
        let properties = key == "unevaluatedProperties";
        self.budget.charge(
            0,
            resolver.base_uri().as_str().len() + location + size_of::<Json>(),
        )?;
        for (name, value) in map {
            match name.as_str() {
                name if active_reference(draft, name) => {
                    // The 2019 filters follow $recursiveRef by presence.
                    let reference = match (name, value.as_str()) {
                        ("$recursiveRef", _) => "#",
                        (_, Some(reference)) => reference,
                        _ => continue,
                    };
                    self.budget
                        .charge(1, reference.len() + resolver.base_uri().as_str().len())?;
                    let target = if name == "$recursiveRef" {
                        resolver.lookup_recursive_ref()
                    } else {
                        resolver.lookup(reference)
                    };
                    if let Ok(target) = target {
                        self.owned(target.contents())?;
                        self.filter(target.contents(), resolver, draft, location, key)?;
                    }
                }
                "allOf" | "anyOf" | "oneOf" => {
                    for schema in value
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|v| v.is_object())
                    {
                        self.child(schema, resolver, draft, location, true)?;
                        self.filter(schema, resolver, draft, location, key)?;
                    }
                }
                "if" | "then" | "else" if map.get("if").is_some_and(Json::is_object) => {
                    if name == "if" {
                        self.child(value, resolver, draft, location, true)?;
                    }
                    self.filter(value, resolver, draft, location, key)?;
                }
                "properties" | "patternProperties" | "dependentSchemas" if properties => {
                    if let Some(fields) = value.as_object() {
                        for (field, schema) in fields {
                            self.budget.charge(0, field.len())?;
                            if name == "dependentSchemas" {
                                self.filter(schema, resolver, draft, location, key)?;
                            } else {
                                self.child(schema, resolver, draft, location, true)?;
                            }
                        }
                    }
                }
                _ if name == key
                    || (properties && name == "additionalProperties")
                    || (!properties && name == "contains") =>
                {
                    self.child(value, resolver, draft, location, true)?;
                }
                _ => {}
            }
        }
        self.filters.pop();
        Ok(())
    }

    fn child(
        &mut self,
        node: &Json,
        resolver: &Resolver<'_>,
        draft: Draft,
        location: usize,
        filter_copy: bool,
    ) -> Result<(), CompileLimit> {
        let draft = draft.detect(node).unwrap_or_default();
        if let Ok(sub) = resolver.in_subresource(draft.create_resource_ref(node)) {
            self.validator(node, &sub, draft, location, filter_copy)?;
        }
        Ok(())
    }
}
