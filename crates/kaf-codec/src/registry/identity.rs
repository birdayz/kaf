//! Masking always compares exact schema text and qualified bindings. Writer
//! verification may additionally prove an alias against pinned imports.

use super::*;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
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

// A disclosure without references constrains every binding of this writer;
// an explicit empty list, like any supplied list, constrains just that one.
type JsonKey = (Fingerprint, Option<Fingerprint>);

#[derive(Clone, Copy)]
pub(super) struct JsonSpelling {
    key: JsonKey,
    slashes: Fingerprint,
}

impl JsonSpelling {
    pub(super) fn new(context: &str, text: &str, refs: Option<&[Reference]>) -> Option<Self> {
        // Most schemas contain no references. A key can also be spelled
        // with JSON Unicode escapes, so never require the literal '$ref'.
        if !text.contains("$ref") && !text.contains(r"\u") {
            return None;
        }
        let mut schema = serde_json::from_str(text).ok()?;
        let slashes = crate::json_schema::root_spelling(&mut schema)?;
        let writer = Fingerprint(Sha256::digest(serde_json::to_vec(&schema).ok()?).into());
        let bindings = refs
            .map(|rs| Fingerprint::new(context, SchemaType::Json, "", rs))
            .transpose()
            .ok()?;
        Some(Self {
            key: (writer, bindings),
            slashes: Fingerprint(Sha256::digest(slashes).into()),
        })
    }
}

// A spelling observation cannot certify a writer or fill a GET cache. Retain
// only digests, independently for each standalone writer and binding. None
// means two distinct spellings: neither can be trusted under a parent URI.
#[derive(Default, Debug)]
pub(super) struct JsonSpellings {
    revision: AtomicU64,
    writers: Mutex<HashMap<JsonKey, Option<Fingerprint>>>,
}

impl JsonSpellings {
    pub(super) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    pub(super) fn record(&self, spelling: JsonSpelling) {
        self.insert(spelling.key, Some(spelling.slashes));
    }

    fn insert(&self, key: JsonKey, slashes: Option<Fingerprint>) {
        let mut writers = lock(&self.writers);
        // Bound contradictory reports per identity. One extra key marks
        // overflow: refuse imports with rewritable references, never roots.
        if writers.len() > MAX_REFERENCES {
            return;
        }
        match writers.get_mut(&key) {
            Some(known) if known.is_none() || *known == slashes => return,
            Some(known) => *known = None,
            None => {
                writers.insert(key, slashes);
            }
        }
        self.revision.fetch_add(1, Ordering::Release);
    }

    // Each import is immutable. Recheck only after a new observation;
    // ordinary codec reuse needs no hashing, allocation or lock.
    pub(super) fn restricts(
        &self,
        context: &str,
        (kind, text, refs): Binding<'_>,
        checked: &AtomicU64,
    ) -> bool {
        let revision = self.revision.load(Ordering::Acquire);
        let previous = checked.load(Ordering::Relaxed);
        if kind != SchemaType::Json || previous == revision {
            return false;
        }
        // Spellings accumulate for the life of this pin. A conflict cannot
        // be undone by another POST, and revisions are bounded above.
        if previous == u64::MAX {
            return true;
        }
        if let Some(import) = JsonSpelling::new(context, text, Some(refs)) {
            let writers = lock(&self.writers);
            if writers.len() > MAX_REFERENCES
                || [import.key, (import.key.0, None)].iter().any(|key| {
                    writers
                        .get(key)
                        .is_some_and(|known| *known != Some(import.slashes))
                })
            {
                checked.store(u64::MAX, Ordering::Relaxed);
                return true;
            }
        }
        checked.store(revision, Ordering::Relaxed);
        false
    }
}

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

    pub(super) fn as_import(&self) -> Self {
        Self {
            standalone: false,
            ..self.clone()
        }
    }

    pub(super) fn standalone(&self) -> bool {
        self.standalone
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

    pub(crate) fn matches_across(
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
    // Importing codecs retain read-only access to the first documents.
    pub(super) response: OnceLock<Arc<Schema>>,
    verified: OnceLock<(String, Fingerprint, TypedWriter)>,
    pub(super) spellings: JsonSpellings,
    standalone_only: AtomicBool,
}

// The GUID's first documents are immutable. Their presence and spelling
// revision suffice to fence an already checked comparison without compiling.
#[derive(Default, Eq, PartialEq)]
pub(super) struct GuidDisclosure {
    response: bool,
    verified: bool,
    standalone_only: bool,
    spellings: u64,
}

// A pin compares two immutable documents. Before certification the GET's
// relative bindings are provisional, so that comparison has its own cell.
#[derive(Default, Debug)]
pub(super) struct GuidMatches {
    provisional: OnceLock<bool>,
    verified: OnceLock<bool>,
    response: OnceLock<bool>,
    spelling_revision: AtomicU64,
}

// Never include the registry's raw schema or metadata in a codec's Debug.
impl fmt::Debug for GuidAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GuidAuthority").finish_non_exhaustive()
    }
}

impl GuidAuthority {
    pub(super) fn disclosure(&self) -> GuidDisclosure {
        GuidDisclosure {
            response: self.response.get().is_some(),
            verified: self.verified.get().is_some(),
            standalone_only: self.standalone_only.load(Ordering::Acquire),
            spellings: self.spellings.revision(),
        }
    }

    pub(super) fn bindings_match(&self, context: &str, schema: &Schema) -> bool {
        self.bindings_match_writer(context, schema.binding())
    }

    pub(super) fn bindings_match_writer(&self, context: &str, writer: Binding<'_>) -> bool {
        let (owner, (kind, _, references)) = if let Some((owner, _, typed)) = self.verified.get() {
            (owner.as_str(), typed.binding())
        } else if let Some(reply) = self.response.get() {
            (context, reply.binding())
        } else {
            return true;
        };
        kind == writer.0 && same_imports(context, writer.2, owner, references)
    }

    // Global replies have no owner. Interpret relative references in the
    // context where the writer was verified, not the context of a later GET.
    pub(super) fn publish(&self, context: &str, schema: Arc<Schema>) -> Option<Arc<Schema>> {
        if let Some((owner, writer, typed)) = self.verified.get() {
            if Fingerprint::of(owner, &schema).ok()? != *writer
                && !typed.matches(owner, schema.binding())
            {
                return None;
            }
        } else if let Some(previous) = self.response.get()
            && !previous.same_writer_in(context, &schema)
        {
            return None;
        }
        self.accept_spelling(schema.binding());
        Some(self.response.get_or_init(|| schema).clone())
    }

    // Only after standalone equivalence has been proved. A racing GET or
    // another local ID can supply a spelling that wins neither cache slot.
    fn accept_spelling(&self, (kind, text, _): Binding<'_>) {
        if let Some((_, _, first)) = self.verified.get()
            && JsonScope::from_spelling(kind, first.binding().1, text) == JsonScope::StandaloneOnly
        {
            self.standalone_only.store(true, Ordering::Release);
        }
    }

    // A numeric GET can disclose a GUID before any writer is certified.
    // Keep its spelling (and any proven local rewrite) scoped to those
    // bindings; neither an inspection nor a POST establishes a GUID owner.
    pub(super) fn observe_numeric(
        &self,
        context: &str,
        (_, text, refs): Binding<'_>,
        restricted: bool,
    ) {
        if let Some(spelling) = JsonSpelling::new(context, text, Some(refs)) {
            self.spellings
                .insert(spelling.key, (!restricted).then_some(spelling.slashes));
        }
    }

    /// Inspecting a local claim is not enough to assign a context to a
    /// global response. Only a successful verification can do that.
    pub(super) fn agrees(&self, context: &str, writer: Fingerprint) -> bool {
        self.agrees_cached(context, writer, &Default::default(), None)
    }

    pub(super) fn agrees_cached(
        &self,
        context: &str,
        writer: Fingerprint,
        matches: &GuidMatches,
        typed: Option<&TypedWriter>,
    ) -> bool {
        // A memoized match applies only to those immutable documents, not
        // to later disclosures. Spelling evidence never certifies a GUID.
        if let Some(import) = typed.filter(|known| !known.standalone)
            && import.binding().0 == SchemaType::Json
            && (self.standalone_only.load(Ordering::Acquire)
                || self
                    .spellings
                    .restricts(context, import.binding(), &matches.spelling_revision))
        {
            return false;
        }
        let (owner, response) = if let Some((owner, previous, verified)) = self.verified.get() {
            if *previous != writer
                && !*matches.verified.get_or_init(|| {
                    typed.is_some_and(|known| {
                        known.matches_across(context, owner, verified.binding())
                    })
                })
            {
                return false;
            }
            // Certification allows standalone-only rewrites. An import must
            // also agree with the GET, even if it arrives after this check.
            if typed.is_none_or(|known| known.standalone) {
                return true;
            }
            (owner.as_str(), &matches.response)
        } else {
            (context, &matches.provisional)
        };
        self.response.get().is_none_or(|reply| {
            *response.get_or_init(|| {
                Fingerprint::of(owner, reply).ok() == Some(writer)
                    || typed
                        .is_some_and(|known| known.matches_across(context, owner, reply.binding()))
            })
        })
    }

    pub(super) fn confirm(&self, context: &str, writer: Fingerprint, typed: &TypedWriter) -> bool {
        if !self.agrees_cached(context, writer, &Default::default(), Some(typed)) {
            return false;
        }
        self.accept_spelling(typed.binding());
        self.verified
            .get_or_init(|| (context.to_owned(), writer, typed.clone()));
        true
    }
}

impl RegistryClient {
    // A GET alone has no context. Once verified, the global document's
    // relative bindings stay in the context of that first certification.
    pub(crate) fn verified_guid_owner(&self, guid: Uuid) -> Option<String> {
        let known = lock(&self.protected_inputs);
        let (owner, ..) = known.global.get(&guid)?.verified.get()?;
        Some(owner.clone())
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
        self.schema == other.schema && self.same_bindings_across(owner, other, other_owner)
    }

    pub(crate) fn same_bindings_across(
        &self,
        owner: &str,
        other: &Self,
        other_owner: &str,
    ) -> bool {
        self.schema_type == other.schema_type
            && same_imports(owner, &self.references, other_owner, &other.references)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_spelling_overflow_is_bounded_and_only_blocks_rewritable_imports() {
        let posts = JsonSpellings::default();
        let record = |index| {
            let schema = format!(r#"{{"$ref":"other-{index}.json"}}"#);
            let spelling = JsonSpelling::new(".", &schema, None).unwrap();
            posts.record(spelling);
            posts.record(spelling);
        };
        let import = (SchemaType::Json, r#"{"\u0024ref":"leaf.json"}"#, &[][..]);
        let checked = AtomicU64::default();
        for index in 0..MAX_REFERENCES {
            record(index);
        }
        assert!(!posts.restricts(".", import, &checked));
        record(MAX_REFERENCES);
        assert!(posts.restricts(".", import, &checked));
        record(MAX_REFERENCES + 1);
        assert_eq!(lock(&posts.writers).len(), MAX_REFERENCES + 1);
        assert!(posts.restricts(".", import, &checked));
        let literal = r#"{"const":{"$ref":"leaf.json"}}"#;
        assert!(!posts.restricts(".", (SchemaType::Json, literal, &[]), &Default::default()));
    }
}
