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
        doc: &Json,
        base: &Uri<String>,
        default: Draft,
    ) -> Result<(), RegistryError> {
        // referencing::handle_fragment enqueues the selected resource in
        // addition to the document. Its fallback draft is the registry's,
        // not the draft declared on the containing document.
        let pointers = self.pointers.remove(base).unwrap_or_default();
        self.resource(doc, base, default)?;
        for path in pointers {
            if let Some(target) = referencing::pointer(doc, &path) {
                self.resource(target, base, default)?;
            }
        }
        Ok(())
    }

    fn resource(
        &mut self,
        root: &Json,
        base: &Uri<String>,
        default: Draft,
    ) -> Result<(), RegistryError> {
        let draft = default.detect(root).unwrap_or(default);
        let mut scanned = HashSet::new();
        self.visit(root, draft, base, base.as_str().len(), &mut scanned)?;
        // A pointer from the root may deliberately select a schema in data
        // such as examples. Never preempt the real traversal under parent IDs.
        if let Some(path) = root
            .get("$ref")
            .and_then(Json::as_str)
            .and_then(|r| r.strip_prefix('#'))
            && let Some(target) = referencing::pointer(root, path)
            && !scanned.contains(&std::ptr::from_ref(target))
        {
            let resource = draft.create_resource_ref(root);
            let id = resource.id().unwrap_or_default();
            let resolved = uri::resolve_against(&base.borrow(), id).ok();
            self.visit(
                target,
                draft,
                resolved.as_ref().unwrap_or(base),
                base.as_str().len() + id.len() * 3,
                &mut scanned,
            )?;
        }
        Ok(())
    }

    fn visit(
        &mut self,
        node: &Json,
        draft: Draft,
        base: &Uri<String>,
        mut inherited: usize,
        scanned: &mut HashSet<*const Json>,
    ) -> Result<(), RegistryError> {
        self.budget.charge(0, size_of::<Json>())?;
        if !node.is_object() {
            return Ok(());
        }
        scanned.insert(std::ptr::from_ref(node));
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
            self.visit(child, draft, base, inherited, scanned)?;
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
            if let Some((name, path)) = reference.split_once('#')
                && path.starts_with('/')
            {
                if name.is_empty() {
                    // collect_external_resources chases only direct references
                    // at this node-relative pointer, not its schema children.
                    if let Some(target) = referencing::pointer(node, path) {
                        self.references(target, base, inherited, true)?;
                    }
                } else if let Ok(target) = uri::resolve_against(&base.borrow(), name) {
                    self.pointers
                        .entry(target)
                        .or_default()
                        .insert(path.to_owned());
                }
            }
        }
        Ok(())
    }
}

/// The validator owns its location at every node. JSON Pointer escapes '~'
/// and '/' as two bytes, including in arbitrary property and pattern names.
fn segment(name: &str) -> usize {
    1 + name.len() + name.bytes().filter(|b| matches!(b, b'~' | b'/')).count()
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
    // A repeated reference is not free: jsonschema can retain a separate
    // clone of its entire target even if the registry fetched it only once.
    fn target(&mut self, node: &Json) -> Result<(), RegistryError> {
        self.budget.charge(0, size_of::<Json>())?;
        match node {
            Json::String(s) => self.budget.charge(0, s.len())?,
            Json::Object(map) => {
                for (key, value) in map {
                    self.budget.charge(0, key.len())?;
                    self.target(value)?;
                }
            }
            Json::Array(items) => {
                for item in items {
                    self.target(item)?;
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
                self.target(target.contents())?;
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

        if draft >= Draft::Draft201909 {
            for key in ["unevaluatedProperties", "unevaluatedItems"] {
                if node.get(key).is_some_and(|v| v.as_bool() != Some(true)) {
                    self.filter(node, resolver, draft, location, key)?;
                }
            }
        }

        // Draft::subresources_of yields children in document order without
        // paths. Match them to direct, array and map entries in a single pass.
        let mut children = draft.subresources_of(node).peekable();
        let mut child = |value: &Json,
                         keyword: &str,
                         path: usize,
                         dependency: bool|
         -> Result<bool, CompileLimit> {
            if children
                .next_if(|next| std::ptr::eq(*next, value))
                .is_none()
                && !dependency
            {
                return Ok(false);
            }
            // Definitions compile where referenced, with the caller's path.
            if !matches!(keyword, "$defs" | "definitions") {
                let draft = draft.detect(value).unwrap_or_default();
                if let Ok(next) = resolver.in_subresource(draft.create_resource_ref(value)) {
                    self.visit(value, &next, draft, path)?;
                }
            }
            Ok(true)
        };
        for (keyword, value) in map {
            let path = location + segment(keyword);
            if child(value, keyword, path, false)? {
                continue;
            }
            match value {
                Json::Object(fields) => {
                    for (name, field) in fields {
                        // jsonschema accepts schema dependencies in every
                        // draft even where referencing no longer lists them.
                        let dependency = keyword == "dependencies" && !field.is_array();
                        child(field, keyword, path + segment(name), dependency)?;
                    }
                }
                Json::Array(items) => {
                    for (i, item) in items.iter().enumerate() {
                        child(
                            item,
                            keyword,
                            path + 1 + i.checked_ilog10().unwrap_or(0) as usize + 1,
                            false,
                        )?;
                    }
                }
                _ => {}
            }
        }
        if children.next().is_some() {
            return Err(RegistryError::ReferenceLimit.into());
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
                "$ref" | "$recursiveRef" | "$dynamicRef" => {
                    let Some(reference) = value.as_str() else {
                        continue;
                    };
                    self.budget
                        .charge(1, reference.len() + resolver.base_uri().as_str().len())?;
                    let target = if name == "$recursiveRef" {
                        resolver.lookup_recursive_ref()
                    } else {
                        resolver.lookup(reference)
                    };
                    if let Ok(target) = target {
                        self.target(target.contents())?;
                        self.filter(target.contents(), resolver, draft, location, key)?;
                    }
                }
                "allOf" | "anyOf" | "oneOf" => {
                    for schema in value.as_array().into_iter().flatten() {
                        self.filter_child(schema, resolver, draft, location)?;
                        self.filter(schema, resolver, draft, location, key)?;
                    }
                }
                "if" | "then" | "else" => {
                    if name == "if" {
                        self.filter_child(value, resolver, draft, location)?;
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
                                self.filter_child(schema, resolver, draft, location)?;
                            }
                        }
                    }
                }
                _ if name == key
                    || (properties && name == "additionalProperties")
                    || (!properties && name == "contains") =>
                {
                    self.filter_child(value, resolver, draft, location)?;
                }
                _ => {}
            }
        }
        self.filters.pop();
        Ok(())
    }

    fn filter_child(
        &mut self,
        node: &Json,
        resolver: &Resolver<'_>,
        draft: Draft,
        location: usize,
    ) -> Result<(), CompileLimit> {
        let draft = draft.detect(node).unwrap_or_default();
        if let Ok(sub) = resolver.in_subresource(draft.create_resource_ref(node)) {
            self.visit(node, &sub, draft, location)?;
        }
        Ok(())
    }
}
