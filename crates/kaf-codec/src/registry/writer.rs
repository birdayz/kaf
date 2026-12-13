//! Bind POST replies and dependencies read during preflight or normalization
//! to the writer actually submitted. Protection is recorded by the response
//! methods before rejecting mismatches here.

use super::*;
use crate::Compiled;

/// One registration plan. Its destination pins, context-local IDs and global
/// GUIDs must agree across all rows, even for versionless registrations.
/// A fresh plan drops these comparisons, not the client's verified version
/// observations (GETs and POSTs). A delete through this client detaches that
/// subject's cache generation. After an external recreation, use a fresh client.
pub struct WriterChecks<'a> {
    reg: &'a RegistryClient,
    pub(crate) proof: VersionProof,
    pins: HashMap<(Subject, i32), Arc<Pin>>,
    ids: HashMap<LocalId, Arc<Pin>>,
    guids: HashMap<Uuid, (String, Arc<Pin>)>,
    dependencies: HashSet<Subject>,
}

struct Pin {
    // Reusing a prior POST in preflight must not revive an evicted version.
    publication: Option<VersionPin>,
    standalone: bool,
    scope: JsonScope,
    id: i32,
    guid: Option<Uuid>,
    kind: SchemaType,
    text: String,
    references: Vec<Reference>,
    // Don't repeatedly compile a normalized spelling returned on each lookup.
    normalized: Option<Box<str>>,
}

type Binding<'a> = (SchemaType, &'a str, &'a [Reference]);

impl RegistryClient {
    /// Check all lookups, registrations and dependency reads in one import
    /// against a shared set of qualified destination pins.
    pub fn writer_checks(&self) -> WriterChecks<'_> {
        WriterChecks {
            reg: self,
            proof: VersionProof::default(),
            pins: HashMap::new(),
            ids: HashMap::new(),
            guids: HashMap::new(),
            dependencies: HashSet::new(),
        }
    }

    /// Register a schema, verifying any writer supplied in the response.
    pub async fn register(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        self.writer_checks()
            .register(subject, schema, normalize)
            .await
    }

    /// Find a registered writer matching this schema and its qualified bindings.
    pub async fn lookup(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        self.writer_checks()
            .lookup(subject, schema, normalize)
            .await
    }

    /// An ID-only registration succeeds even if the version lookup is
    /// unavailable. Never turn an explicit writer contradiction into success.
    pub async fn registration_version(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
        registered: &Registered,
    ) -> Result<Option<i32>, RegistryError> {
        match self
            .writer_checks()
            .registration_version(subject, schema, normalize, registered)
            .await
        {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.is_writer_error() => Err(e),
            Err(_) => Ok(None),
        }
    }
}

impl WriterChecks<'_> {
    /// Call before the first lookup for each subject referenced by this plan.
    /// Its destination version is not known yet, so any version may be reused
    /// under a parent's retrieval URI rather than the writer root.
    pub fn require_portable(&mut self, subject: &Subject) {
        self.dependencies.insert(subject.clone());
    }

    // Resolve unknown Protobuf imports before POST, even when the response
    // might be ID-only or byte-identical and require no compilation.
    pub(super) async fn preflight(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
    ) -> Result<(), RegistryError> {
        schema
            .validate_subjects(subject)
            .map_err(RegistryError::Config)?;
        if schema.schema_type == SchemaType::Protobuf && !schema.references.is_empty() {
            let (docs, proof) = self
                .reg
                .tracked_walk_references(
                    &schema.references,
                    &subject.context,
                    &mut HashMap::new(),
                    Some(self),
                )
                .await
                .map_err(|e| reference_error(e.source))?;
            self.proof.extend(proof);
            self.proof.check()?;
            if !self.check_dependencies(&docs, true)? {
                // A normalized spelling needs its entire subtree, including
                // imports that the preflight could skip as already known.
                self.resolve(&schema.references, &subject.context).await?;
            }
        }
        Ok(())
    }

    pub(super) fn known_import(
        &self,
        subject: &Subject,
        version: i32,
        proof: &mut VersionProof,
    ) -> Result<Option<&[Reference]>, RegistryError> {
        let Some(pin) = self.pins.get(&(subject.clone(), version)) else {
            return Ok(None);
        };
        if pin.kind != SchemaType::Protobuf {
            return Err(RegistryError::WriterConflict(format!(
                "{subject}@{version}"
            )));
        }
        if let Some(publication) = &pin.publication {
            publication.check()?;
            proof.dependencies.push(publication.clone());
        }
        Ok(Some(&pin.references))
    }

    /// Register and reconcile the response against this plan's observations.
    pub async fn register(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        self.preflight(subject, schema).await?;
        let binding = self.reg.version_binding(subject)?;
        let r = self
            .reg
            .register_response(subject, schema, normalize)
            .await?;
        let mut pin = Pin::new(r.id, schema.schema_type, &schema.schema, &schema.references);
        let destination = r
            .version
            .map_or_else(|| subject.qualified(), |v| format!("{subject}@{v}"));
        pin.guid(r.guid.as_deref(), &destination)?;
        self.verify(
            &binding,
            r.version,
            pin,
            r.writer_binding(schema),
            r.schema.is_none(),
            &destination,
        )
        .await?;
        Ok(r)
    }

    /// Look up the submitted writer and reconcile it against this plan.
    pub async fn lookup(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        self.find(subject, schema, normalize, None).await
    }

    /// Recover a required destination version, including all evidence from
    /// the follow-up lookup. An unavailable version is an error here.
    pub async fn registration_version(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
        registered: &Registered,
    ) -> Result<i32, RegistryError> {
        if let Some(version) = registered.version {
            return Ok(version);
        }
        Ok(self
            .find(subject, schema, normalize, Some(registered))
            .await?
            .version)
    }

    async fn find(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
        registered: Option<&Registered>,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        self.preflight(subject, schema).await?;
        let binding = self.reg.version_binding(subject)?;
        let found = self
            .reg
            .lookup_response(subject, schema, normalize, registered.map(|r| r.id))
            .await?;
        let destination = format!("{subject}@{}", found.version);
        let mut pin = Pin::new(
            found.id,
            schema.schema_type,
            &schema.schema,
            &schema.references,
        );
        if let Some(r) = registered {
            pin.guid(r.guid.as_deref(), &destination)?;
        }
        pin.guid(found.guid.as_deref(), &destination)?;
        self.verify(
            &binding,
            Some(found.version),
            pin,
            (found.schema_type, &found.schema, &found.references),
            false,
            &destination,
        )
        .await?;
        Ok(found)
    }

    async fn verify(
        &mut self,
        binding: &VersionBinding<'_>,
        version: Option<i32>,
        mut pin: Pin,
        response: Binding<'_>,
        submitted: bool,
        destination: &str,
    ) -> Result<(), RegistryError> {
        let subject = binding.subject;
        pin.standalone = !self.dependencies.contains(subject);
        if let Some(previous) = version.and_then(|v| self.pins.get(&(subject.clone(), v)))
            && previous.text == pin.text
            && previous.kind == pin.kind
            && same_bindings(&subject.context, &pin.references, &previous.references)
        {
            pin.normalized.clone_from(&previous.normalized);
        }
        let mut texts = HashSet::new();
        // A numbered GET can omit the GUID observed via latest. Consult
        // the generation captured *before* POST, not just its raw document.
        let observed = version.and_then(|v| binding.observed(v));
        if let Some(prior) = &observed {
            pin.standalone &= prior.scope != JsonScope::Portable;
            if prior.id != pin.id || prior.guid.zip(pin.guid).is_some_and(|(a, b)| a != b) {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            pin.guid = pin.guid.or(prior.guid);
            let known = (
                prior.schema_type,
                prior.schema.as_ref(),
                prior.references.as_ref(),
            );
            if pin.needs_compile(&subject.context, known, destination)? {
                texts.insert(known.1);
            }
        }
        // A plan may also know this ID from another subject. Keep that
        // evidence separate from the client's actual version observation.
        let reported_guid = pin.guid;
        let scope = JsonScope::for_post(
            pin.kind,
            pin.standalone,
            &pin.text,
            response.1,
            observed.as_ref(),
        );
        pin.scope = scope;
        let earlier = self.compare_plan(subject, version, &mut pin, destination)?;
        texts.extend(earlier.iter().map(|p| p.text.as_str()));
        if pin.needs_compile(&subject.context, response, destination)? {
            texts.insert(response.1);
        }
        if !texts.is_empty() {
            let refs = self.resolve(&pin.references, &subject.context).await?;
            // A dependency GET can be the first observation of this ID or
            // GUID. Check the root against those writers before publication.
            let dependencies = self.compare_plan(subject, version, &mut pin, destination)?;
            texts.extend(dependencies.iter().map(|p| p.text.as_str()));
            pin.normalized = pin.compile(&refs, texts, destination)?;
        }
        self.proof.check()?;
        if let Some(number) = version {
            let checked_guid = pin.guid;
            // Commit only verified bindings. Preserve the server spelling
            // (or the submitted fallback), never synthesizing a GET result.
            let post = VersionObservation {
                id: pin.id,
                guid: reported_guid,
                schema_type: response.0,
                schema: response.1.into(),
                references: response.2.into(),
                submitted,
                scope,
            };
            // An ID and version alone prove nothing about the stored $ref.
            // Reuse a known document, never a previous submitted fallback.
            let read_back = post.scope == JsonScope::Portable
                && submitted
                && observed.as_ref().is_none_or(|o| o.submitted);
            pin.guid = binding.publish_post(number, observed.as_ref(), post, &mut self.proof)?;
            pin.publication.clone_from(&self.proof.root);
            if read_back {
                let stored = self
                    .reg
                    .fetch_version(
                        binding,
                        Version::Number(number),
                        VersionRead::Browse { deleted: false },
                    )
                    .await
                    .map_err(reference_error)?;
                self.proof.check()?;
                pin.guid(stored.guid.as_deref(), destination)?;
            }
            // A read-back or concurrent verification may add a GUID.
            pin.guid = pin.guid.or(checked_guid);
            if pin.guid != checked_guid {
                let extra = self.compare_plan(subject, version, &mut pin, destination)?;
                if !extra.is_empty() {
                    let refs = self.resolve(&pin.references, &subject.context).await?;
                    pin.normalized =
                        pin.compile(&refs, extra.iter().map(|p| p.text.as_str()), destination)?;
                }
            }
        }
        self.remember(subject, version, pin);
        Ok(())
    }

    // A pin fixes the local ID. An ID in turn fixes one writer and, once
    // known, one GUID. A GUID fixes a writer, not a particular numeric ID.
    fn compare_plan(
        &self,
        subject: &Subject,
        version: Option<i32>,
        pin: &mut Pin,
        destination: &str,
    ) -> Result<Vec<Arc<Pin>>, RegistryError> {
        let context = &subject.context;
        if let Some(v) = version
            && let Some(previous) = self.pins.get(&(subject.clone(), v))
            && previous.id != pin.id
        {
            return Err(RegistryError::WriterConflict(destination.into()));
        }
        let local = self.ids.get(&(context.clone(), pin.id));
        if let Some(previous) = local {
            if previous.guid.zip(pin.guid).is_some_and(|(a, b)| a != b) {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            pin.guid = pin.guid.or(previous.guid);
        }
        let mut earlier = Vec::new();
        let global = pin
            .guid
            .and_then(|g| self.guids.get(&g))
            .filter(|(_, p)| local.is_none_or(|l| !Arc::ptr_eq(l, p)));
        for (owner, previous) in local
            .map(|p| (context, p))
            .into_iter()
            .chain(global.map(|(owner, p)| (owner, p)))
        {
            // The same unqualified name can select different children in
            // the two owners' contexts, even for byte-identical schemas.
            let compatible = if context == owner {
                same_bindings(context, &pin.references, &previous.references)
            } else {
                bindings(context, &pin.references)? == bindings(owner, &previous.references)?
            };
            if previous.kind != pin.kind || !compatible {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            if previous.normalized.as_deref() != Some(&pin.text)
                && pin.needs_text_comparison(&previous.text, destination)?
            {
                earlier.push(previous.clone());
            }
            // A standalone-only rewrite cannot certify a dependency via an
            // alias of the same ID or GUID under another subject.
            if pin.kind == SchemaType::Json {
                let spelling = JsonScope::from_spelling(pin.kind, &pin.text, &previous.text);
                pin.scope = pin
                    .scope
                    .merge(previous.scope)
                    .and_then(|scope| scope.merge(spelling))
                    .ok_or_else(|| RegistryError::WriterConflict(destination.into()))?;
            }
        }
        Ok(earlier)
    }

    fn remember(&mut self, subject: &Subject, version: Option<i32>, pin: Pin) {
        let pin = Arc::new(pin);
        if let Some(version) = version {
            self.pins.insert((subject.clone(), version), pin.clone());
        }
        if let Some(guid) = pin.guid {
            self.guids
                .insert(guid, (subject.context.clone(), pin.clone()));
        }
        self.ids.insert((subject.context.clone(), pin.id), pin);
    }

    async fn resolve(
        &mut self,
        refs: &[Reference],
        context: &str,
    ) -> Result<Vec<ResolvedReference>, RegistryError> {
        let (docs, proof) = self
            .reg
            .resolve_tracked(refs, context)
            .await
            .map_err(reference_error)?;
        self.proof.extend(proof);
        self.proof.check()?;
        self.check_dependencies(&docs, false)?;
        Ok(docs)
    }

    // Postorder, including cache hits. Return false only if a preflight
    // omitted known documents now needed to compare normalized spellings.
    fn check_dependencies(
        &mut self,
        docs: &[ResolvedReference],
        preflight: bool,
    ) -> Result<bool, RegistryError> {
        let mut checked = HashSet::new();
        for (i, dep) in docs.iter().enumerate() {
            let info = &dep.info;
            // The walk keeps aliases for compilation. Check each actual
            // version only once, without cloning its subtree for every alias.
            if !checked.insert((&dep.subject, info.version)) {
                continue;
            }
            let name = format!("{}@{}", dep.subject, info.version);
            let mut pin = Pin::new(info.id, info.schema_type, &info.schema, &info.references);
            pin.guid(info.guid.as_deref(), &name)?;
            // The raw numbered document can omit a GUID learned via latest.
            if let Some(known) = self
                .reg
                .version_binding(&dep.subject)?
                .observed(info.version)
            {
                if known.id != pin.id || known.guid.zip(pin.guid).is_some_and(|(a, b)| a != b) {
                    return Err(RegistryError::WriterConflict(name));
                }
                pin.guid = pin.guid.or(known.guid);
            }
            let version = Some(info.version);
            let earlier = self.compare_plan(&dep.subject, version, &mut pin, &name)?;
            if !earlier.is_empty() {
                if preflight && !pin.references.is_empty() {
                    return Ok(false);
                }
                pin.normalized = pin.compile(
                    &closure(dep, &docs[..i]),
                    earlier.iter().map(|p| p.text.as_str()),
                    &name,
                )?;
            }
            self.remember(&dep.subject, version, pin);
        }
        Ok(true)
    }
}

impl Pin {
    fn new(id: i32, kind: SchemaType, text: &str, references: &[Reference]) -> Self {
        Self {
            publication: None,
            standalone: false,
            scope: if kind == SchemaType::Json {
                JsonScope::Portable
            } else {
                JsonScope::Any
            },
            id,
            guid: None,
            kind,
            text: text.into(),
            references: references.to_vec(),
            normalized: None,
        }
    }

    fn guid(&mut self, guid: Option<&str>, destination: &str) -> Result<(), RegistryError> {
        if let Some(guid) = guid {
            let guid = Uuid::parse_str(guid).map_err(|_| {
                RegistryError::WriterConflict(format!("{destination} (invalid schema GUID)"))
            })?;
            if *self.guid.get_or_insert(guid) != guid {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
        }
        Ok(())
    }

    // Only Avro and Protobuf may require compiling both spellings.
    fn needs_compile(
        &self,
        context: &str,
        (kind, text, refs): Binding<'_>,
        destination: &str,
    ) -> Result<bool, RegistryError> {
        if kind != self.kind || !same_bindings(context, &self.references, refs) {
            return Err(RegistryError::WriterConflict(destination.into()));
        }
        self.needs_text_comparison(text, destination)
    }

    fn needs_text_comparison(&self, text: &str, destination: &str) -> Result<bool, RegistryError> {
        let kind = self.kind;
        if text == self.text || self.normalized.as_deref() == Some(text) {
            return Ok(false);
        }
        if kind != SchemaType::Protobuf {
            let parse = |s: &str| {
                serde_json::from_str::<Value>(s)
                    .map_err(|_| RegistryError::WriterCompilation(destination.into()))
            };
            let (submitted, received) = (parse(&self.text)?, parse(text)?);
            if submitted == received {
                return Ok(false);
            }
            if kind == SchemaType::Json {
                return if self.standalone && crate::json_schema::same_writer(&submitted, &received)
                {
                    Ok(false)
                } else {
                    Err(RegistryError::WriterConflict(destination.into()))
                };
            }
        }
        Ok(true)
    }

    fn compile<'a>(
        &self,
        refs: &[ResolvedReference],
        texts: impl IntoIterator<Item = &'a str>,
        destination: &str,
    ) -> Result<Option<Box<str>>, RegistryError> {
        let compile = |text| {
            Compiled::compile(self.kind, text, refs, "writer")
                .map_err(|_| RegistryError::WriterCompilation(destination.into()))
        };
        let root = compile(&self.text)?;
        let mut normalized = None;
        for text in texts {
            if !root.same_writer(&compile(text)?) {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            normalized = Some(text.into());
        }
        Ok(normalized)
    }
}

// A registration may return an ID and version without its normalized text.
// A subsequent version GET then has to prove equivalence before it is cached.
fn pending_comparison(
    prior: &VersionObservation,
    subject: &Subject,
    info: &SubjectVersionInfo,
    standalone: bool,
) -> Result<Option<Pin>, RegistryError> {
    let name = format!("{subject}@{}", info.version);
    if prior.id != info.id {
        return Err(RegistryError::WriterConflict(name));
    }
    let mut pin = Pin::new(
        prior.id,
        prior.schema_type,
        &prior.schema,
        &prior.references,
    );
    pin.guid = prior.guid;
    pin.guid(info.guid.as_deref(), &name)?;
    pin.standalone = standalone && prior.scope != JsonScope::Portable;
    let binding = (
        info.schema_type,
        info.schema.as_str(),
        info.references.as_slice(),
    );
    Ok(pin
        .needs_compile(&subject.context, binding, &name)?
        .then_some(pin))
}

pub(super) async fn same_submission(
    reg: &RegistryClient,
    subject: &Subject,
    prior: &VersionObservation,
    info: &SubjectVersionInfo,
) -> Result<(), RegistryError> {
    if let Some(pin) = pending_comparison(prior, subject, info, true)? {
        let refs = reg
            .resolve_references(&info.references, &subject.context)
            .await
            .map_err(reference_error)?;
        pin.compile(
            &refs,
            [info.schema.as_str()],
            &format!("{subject}@{}", info.version),
        )?;
    }
    Ok(())
}

pub(super) fn same_dependency(
    prior: &VersionObservation,
    dep: &ResolvedReference,
    preceding: &[ResolvedReference],
) -> Result<(), RegistryError> {
    if let Some(pin) = pending_comparison(prior, &dep.subject, &dep.info, false)? {
        // Reuse the walk's bounded closure. Starting a new walk per child
        // would also reopen cycles in a malformed dependency graph.
        let refs = closure(dep, preceding);
        pin.compile(
            &refs,
            [dep.info.schema.as_str()],
            &format!("{}@{}", dep.subject, dep.info.version),
        )?;
    }
    Ok(())
}

// A differently spelled dependency must compile against its own subtree,
// never against unrelated siblings or another round of registry reads.
fn closure(dep: &ResolvedReference, preceding: &[ResolvedReference]) -> Vec<ResolvedReference> {
    let protobuf = dep.info.schema_type == SchemaType::Protobuf;
    let children = |node: &ResolvedReference| {
        node.info
            .references
            .iter()
            .map(|r| {
                (
                    Subject::parse(&r.subject, Some(&node.subject.context)),
                    r.version,
                    protobuf.then(|| r.name.clone()),
                )
            })
            .collect::<Vec<_>>()
    };
    let mut needed: HashSet<_> = children(dep).into_iter().collect();
    let mut result = Vec::new();
    for node in preceding.iter().rev() {
        if needed.is_empty() {
            break;
        }
        if needed.remove(&(
            node.subject.clone(),
            node.info.version,
            protobuf.then(|| node.name.clone()),
        )) {
            result.push(node.clone());
            needed.extend(children(node));
        }
    }
    result.reverse();
    result
}

// Name, qualified subject and version are the binding, not array order.
pub(super) fn bindings<'a>(
    context: &str,
    refs: &'a [Reference],
) -> Result<Vec<(&'a str, Subject, i32)>, RegistryError> {
    // A short relative reference can expand to a long qualified subject.
    // Bound this copy just like the dependency walk, before sorting.
    let mut budget = ReferenceBudget::default();
    budget.charge(refs.len(), 0)?;
    let mut bindings = Vec::with_capacity(refs.len());
    for r in refs {
        let subject = budget.binding(r, context)?;
        bindings.push((r.name.as_str(), subject, r.version));
    }
    bindings.sort_unstable();
    bindings.dedup();
    Ok(bindings)
}

pub(crate) fn same_bindings(context: &str, a: &[Reference], b: &[Reference]) -> bool {
    a == b
        || bindings(context, a)
            .ok()
            .zip(bindings(context, b).ok())
            .is_some_and(|(a, b)| a == b)
}

fn reference_error(mut source: RegistryError) -> RegistryError {
    // Provider errors can quote complete private contracts. Retain the typed
    // cause so callers can distinguish permission, transport and budget errors.
    match &mut source {
        RegistryError::WriterConflict(_)
        | RegistryError::WriterCompilation(_)
        | RegistryError::WriterReference(_) => return source,
        RegistryError::Api { message, .. } | RegistryError::InvalidResponse { message, .. } => {
            *message = "check the registry logs for details".into();
        }
        RegistryError::ReferenceDepth(subject) => *subject = "writer reference".into(),
        _ => {}
    }
    RegistryError::WriterReference(Box::new(source))
}
