//! Masking always compares exact schema text and qualified bindings. Writer
//! verification may additionally prove an alias against pinned imports.

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Fingerprint([u8; 32]);

impl Fingerprint {
    pub(super) fn of(context: &str, schema: &Schema) -> Result<Self, RegistryError> {
        Self::new(
            context,
            schema.schema_type,
            &schema.schema,
            &schema.references,
        )
    }

    pub(super) fn new(
        context: &str,
        format: SchemaType,
        text: &str,
        references: &[Reference],
    ) -> Result<Self, RegistryError> {
        let mut hash = Sha256::new();
        let mut field = |value: &str| {
            hash.update(value.len().to_be_bytes());
            hash.update(value);
        };
        field(format.registry_name());
        field(text);
        for (name, subject, version) in writer::bindings(context, references)? {
            field(name);
            field(&subject.context);
            field(&subject.name);
            field(&version.to_string());
        }
        Ok(Self(hash.finalize().into()))
    }
}

type Binding<'a> = (SchemaType, &'a str, &'a [Reference]);

// A digest miss is not proof of a dispute. Retain the checked document and
// share the bounded import graph, never a client or a way to refetch it.
#[derive(Clone)]
pub(crate) struct TypedWriter {
    source: Source,
    imports: Arc<[ResolvedReference]>,
    standalone: bool,
}

#[derive(Clone)]
enum Source {
    Root(SchemaType, Arc<str>, Arc<[Reference]>),
    Import(Arc<SubjectVersionInfo>),
}

impl fmt::Debug for TypedWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedWriter")
            .field("kind", &self.binding().0)
            .finish_non_exhaustive()
    }
}

impl TypedWriter {
    pub(crate) fn new(
        (kind, text, references): Binding<'_>,
        imports: Arc<[ResolvedReference]>,
        standalone: bool,
    ) -> Self {
        Self {
            source: Source::Root(kind, text.into(), references.into()),
            imports,
            standalone,
        }
    }

    pub(super) fn dependency(
        dep: &ResolvedReference,
        documents: &Arc<[ResolvedReference]>,
    ) -> Self {
        Self {
            source: Source::Import(dep.info.clone()),
            imports: documents.clone(),
            standalone: false,
        }
    }

    pub(super) fn import(identity: &VersionIdentity, documents: &Arc<[ResolvedReference]>) -> Self {
        let source = if let Some(cached) = &identity.cached {
            Source::Import(cached.info.clone())
        } else {
            let post = identity.observed();
            Source::Root(post.schema_type, post.schema, post.references)
        };
        Self {
            source,
            imports: documents.clone(),
            standalone: false,
        }
    }

    pub(super) fn imports(&self) -> &[ResolvedReference] {
        &self.imports
    }

    pub(super) fn binding(&self) -> Binding<'_> {
        match &self.source {
            Source::Root(kind, text, refs) => (*kind, text, refs),
            Source::Import(info) => (info.schema_type, &info.schema, &info.references),
        }
    }

    pub(super) fn fingerprint(&self, context: &str) -> Result<Fingerprint, RegistryError> {
        let (kind, text, refs) = self.binding();
        Fingerprint::new(context, kind, text, refs)
    }

    pub(crate) fn matches(&self, context: &str, other: Binding<'_>) -> bool {
        self.matches_across(context, context, other)
    }

    pub(super) fn matches_across(
        &self,
        context: &str,
        owner: &str,
        (kind, text, refs): Binding<'_>,
    ) -> bool {
        let (expected, prior, bindings) = self.binding();
        if expected != kind || !same_imports(context, bindings, owner, refs) {
            return false;
        }
        if prior == text {
            return true;
        }
        if kind != SchemaType::Protobuf {
            let (Ok(a), Ok(b)) = (
                serde_json::from_str::<Value>(prior),
                serde_json::from_str::<Value>(text),
            ) else {
                return false;
            };
            if a == b {
                return true;
            }
            if kind == SchemaType::Json {
                return self.standalone && crate::json_schema::same_writer(&a, &b);
            }
        }
        // Siblings and ancestors cannot supply an imported writer's names.
        let subtree;
        let imports = if bindings.is_empty() {
            &[][..]
        } else if let Source::Import(info) = &self.source {
            let Some(index) = self.imports.iter().position(|dep| {
                dep.subject.context == context
                    && dep.info.subject == info.subject
                    && dep.info.version == info.version
            }) else {
                return false;
            };
            subtree = writer::closure(&self.imports[index], &self.imports[..index]);
            subtree.as_slice()
        } else {
            &self.imports
        };
        let compile = |s| crate::Compiled::compile(kind, s, imports, "writer");
        matches!((compile(prior), compile(text)), (Ok(a), Ok(b)) if a.same_writer(&b))
    }
}

fn same_imports(context: &str, refs: &[Reference], owner: &str, other: &[Reference]) -> bool {
    if context == owner {
        return same_bindings(context, refs, other);
    }
    // Even identical relative spellings can select different children.
    writer::bindings(context, refs)
        .ok()
        .zip(writer::bindings(owner, other).ok())
        .is_some_and(|(a, b)| a == b)
}

/// The GUID endpoint may be unavailable, or return no numeric ID. Neither
/// the first successful GET nor the first verified binding can be replaced
/// during the client's lifetime. Thus a concurrent miss cannot overwrite a
/// writer already being compiled, even if the two selectors use different IDs.
#[derive(Default)]
pub(super) struct GuidAuthority {
    // Publications and confirmations are serialized by ProtectedInputs.
    // Importing codecs retain read-only access to both write-once cells.
    pub(super) response: OnceLock<Arc<Schema>>,
    verified: OnceLock<(String, Fingerprint, Option<TypedWriter>)>,
}

// Never include the registry's raw schema or metadata in a codec's Debug.
impl fmt::Debug for GuidAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GuidAuthority").finish_non_exhaustive()
    }
}

impl GuidAuthority {
    /// The context whose references the verified spelling was compiled in.
    pub(super) fn owner(&self) -> Option<&str> {
        self.verified.get().map(|(owner, ..)| owner.as_str())
    }

    // Global replies have no owner. Interpret relative references in the
    // context where the writer was verified, not the context of a later GET.
    pub(super) fn publish(&self, context: &str, schema: Arc<Schema>) -> Option<Arc<Schema>> {
        if let Some((owner, writer, typed)) = self.verified.get() {
            if Fingerprint::of(owner, &schema).ok()? != *writer
                && !typed
                    .as_ref()
                    .is_some_and(|known| known.matches(owner, schema.binding()))
            {
                return None;
            }
        } else if let Some(previous) = self.response.get()
            && !previous.same_writer_in(context, &schema)
        {
            return None;
        }
        Some(self.response.get_or_init(|| schema).clone())
    }

    /// Inspecting a local claim is not enough to assign a context to a
    /// global response. Only a successful verification can do that.
    pub(super) fn agrees(&self, context: &str, writer: Fingerprint) -> bool {
        self.agrees_cached(context, writer, &Default::default(), None)
    }

    // Only the context-relative comparison of this immutable response can
    // be memoized. A later verification fixes its actual reference bindings.
    pub(super) fn agrees_cached(
        &self,
        context: &str,
        writer: Fingerprint,
        matches_reply: &[OnceLock<bool>; 2],
        typed: Option<&TypedWriter>,
    ) -> bool {
        if let Some((owner, previous, verified)) = self.verified.get() {
            if *previous == writer {
                // The digest vouches for the verified spelling only. A rooted
                // spelling disclosed since is not portable to an import.
                return typed.is_none_or(|t| t.standalone)
                    || self.response.get().is_none_or(|reply| {
                        Fingerprint::of(context, reply).ok() == Some(writer)
                            || typed.is_some_and(|known| known.matches(context, reply.binding()))
                    });
            }
            return *matches_reply[1].get_or_init(|| {
                typed.is_some_and(|known| {
                    verified.as_ref().map_or_else(
                        || {
                            self.response.get().is_some_and(|reply| {
                                known.matches_across(context, owner, reply.binding())
                            })
                        },
                        |other| known.matches_across(context, owner, other.binding()),
                    )
                })
            });
        }
        self.response.get().is_none_or(|reply| {
            *matches_reply[0].get_or_init(|| {
                Fingerprint::of(context, reply).ok() == Some(writer)
                    || typed.is_some_and(|known| known.matches(context, reply.binding()))
            })
        })
    }

    pub(super) fn confirm(
        &self,
        context: &str,
        writer: Fingerprint,
        typed: Option<&TypedWriter>,
    ) -> bool {
        if !self.agrees_cached(context, writer, &Default::default(), typed) {
            return false;
        }
        self.verified
            .get_or_init(|| (context.to_owned(), writer, typed.cloned()));
        true
    }
}

impl Schema {
    pub(crate) fn binding(&self) -> Binding<'_> {
        (self.schema_type, &self.schema, &self.references)
    }

    pub(crate) fn same_writer_in(&self, context: &str, other: &Self) -> bool {
        self.same_writer_across(context, other, context)
    }

    pub(crate) fn same_writer_across(&self, owner: &str, other: &Self, other_owner: &str) -> bool {
        if self.schema_type != other.schema_type || self.schema != other.schema {
            return false;
        }
        same_imports(owner, &self.references, other_owner, &other.references)
    }
}

impl ProtectedInputs {
    pub(super) fn watch_global(&mut self, guid: Uuid) -> Arc<GuidAuthority> {
        self.global.entry(guid).or_default().clone()
    }

    // Both publishing a numeric GET and certifying a selector must check the
    // exact same prior observation. Callers handle stale revisions separately.
    pub(super) fn numeric_conflict(
        &mut self,
        key: &LocalId,
        guid: Option<Uuid>,
        writer: Fingerprint,
        schema: &Schema,
        typed: Option<&TypedWriter>,
    ) -> bool {
        let prior = self.numeric.get(key);
        let other = self
            .cached_guid(key)
            .or_else(|| prior.and_then(|state| state.verified))
            .zip(guid)
            .filter(|(a, b)| a != b);
        if other.is_none()
            && (prior
                .and_then(|state| state.writer)
                .is_none_or(|old| old == writer)
                || prior
                    .and_then(|state| state.typed.as_ref())
                    .is_some_and(|known| known.matches(&key.0, schema.binding()))
                || typed
                    .zip(self.numeric_writer(key))
                    .is_some_and(|(known, other)| known.matches(&key.0, other.binding())))
        {
            return false;
        }
        self.invalidate_numeric(key);
        if let Some((a, b)) = other {
            self.dispute_guids(key.clone(), a, b, schema.schema_type);
        }
        true
    }
}
