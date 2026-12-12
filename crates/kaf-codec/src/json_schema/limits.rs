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
        draft: Draft,
    ) -> Result<(), RegistryError> {
        let pointers = self.pointers.remove(base).unwrap_or_default();
        let mut visited = HashSet::new();
        self.visit(doc, draft, base, base.as_str().len(), &mut visited)?;
        for path in pointers {
            if let Some(target) = referencing::pointer(doc, &path) {
                self.visit(
                    target,
                    draft.detect(target).unwrap_or(draft),
                    base,
                    base.as_str().len(),
                    &mut visited,
                )?;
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
        visited: &mut HashSet<*const Json>,
    ) -> Result<(), RegistryError> {
        if !visited.insert(std::ptr::from_ref(node)) {
            return Ok(());
        }
        // Bound percent escaping before the registry allocates resolved URIs.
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
        for key in ["$ref", "$schema", "$dynamicRef", "$recursiveRef"] {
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
                    // collect_external_resources also follows pointers relative
                    // to the current node before the resolver is available.
                    if let Some(target) = referencing::pointer(node, path) {
                        self.visit(target, draft, base, inherited, visited)?;
                    }
                } else if let Ok(target) = uri::resolve_against(&base.borrow(), name) {
                    self.pointers
                        .entry(target)
                        .or_default()
                        .insert(path.to_owned());
                }
            }
        }
        // Do not mistake instance data in examples, defaults, enum or const
        // for schemas. Follow the same draft as the registry's resource queue.
        for child in draft.subresources_of(node) {
            self.visit(child, draft, base, inherited, visited)?;
        }
        Ok(())
    }
}

/// The validator owns its location at every node. JSON Pointer escapes '~'
/// and '/' as two bytes, including in arbitrary property and pattern names.
fn segment(name: &str) -> usize {
    1 + name.len() + name.bytes().filter(|b| matches!(b, b'~' | b'/')).count()
}

#[derive(Default)]
pub(super) struct Compilation {
    budget: ReferenceBudget,
    active: Vec<*const Json>,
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
    ) -> Result<(), RegistryError> {
        let base = resolver.base_uri().as_str().len();
        self.budget.charge(0, base + location)?;
        let Some(map) = node.as_object() else {
            return Ok(());
        };
        if self.active.len() >= 128 {
            return Err(RegistryError::ReferenceLimit);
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

        // Draft::subresources_of yields children in document order without
        // paths. Match them to direct, array and map entries in a single pass.
        let mut children = draft.subresources_of(node).peekable();
        let mut child = |value: &Json, keyword: &str, path: usize| -> Result<bool, RegistryError> {
            if children
                .next_if(|next| std::ptr::eq(*next, value))
                .is_none()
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
            if child(value, keyword, path)? {
                continue;
            }
            match value {
                Json::Object(fields) => {
                    for (name, field) in fields {
                        child(field, keyword, path + segment(name))?;
                    }
                }
                Json::Array(items) => {
                    for (i, item) in items.iter().enumerate() {
                        child(
                            item,
                            keyword,
                            path + 1 + i.checked_ilog10().unwrap_or(0) as usize + 1,
                        )?;
                    }
                }
                _ => {}
            }
        }
        if children.next().is_some() {
            return Err(RegistryError::ReferenceLimit);
        }
        self.active.pop();
        Ok(())
    }
}
