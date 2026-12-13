//! Bind POST replies and any dependencies read during normalization to the
//! writer actually submitted. Protection is recorded by the response methods
//! before rejecting mismatches here.

use super::*;
use crate::Compiled;

/// One registration plan. Keep identities local to the operation: a later
/// import may legitimately see a subject deleted and recreated.
pub struct WriterChecks<'a> {
    reg: &'a RegistryClient,
    pins: HashMap<(Subject, i32), Pin>,
    dependencies: HashSet<Subject>,
}

struct Pin {
    standalone: bool,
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
            pins: HashMap::new(),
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
        &self,
        subject: &Subject,
        schema: &NewSchema,
    ) -> Result<(), RegistryError> {
        schema
            .validate_subjects(subject)
            .map_err(RegistryError::Config)?;
        if schema.schema_type == SchemaType::Protobuf && !schema.references.is_empty() {
            self.reg
                .walk_references(
                    &schema.references,
                    &subject.context,
                    &mut HashMap::new(),
                    Some(self),
                )
                .await
                .map_err(|e| reference_error(e.source))?;
        }
        Ok(())
    }

    pub(super) fn known_import(
        &self,
        subject: &Subject,
        version: i32,
    ) -> Result<Option<&[Reference]>, RegistryError> {
        let Some(pin) = self.pins.get(&(subject.clone(), version)) else {
            return Ok(None);
        };
        if pin.kind != SchemaType::Protobuf {
            return Err(RegistryError::WriterConflict(format!(
                "{subject}@{version}"
            )));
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
        let found = self.reg.lookup_response(subject, schema, normalize).await?;
        let destination = format!("{subject}@{}", found.version);
        let mut pin = Pin::new(
            found.id,
            schema.schema_type,
            &schema.schema,
            &schema.references,
        );
        if let Some(r) = registered {
            if found.id != r.id {
                return Err(self.reg.invalid(&["subjects".into(), subject.qualified()],
                    "lookup returned a different schema ID after registration; check the registered version"));
            }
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
        let key = version.map(|v| (subject.clone(), v));
        let mut earlier = None;
        if let Some(previous) = key.as_ref().and_then(|k| self.pins.get(k)) {
            if previous.id != pin.id || previous.guid.zip(pin.guid).is_some_and(|(a, b)| a != b) {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            pin.guid = pin.guid.or(previous.guid);
            if pin.text == previous.text {
                pin.normalized.clone_from(&previous.normalized);
            }
            let binding = (
                previous.kind,
                previous.text.as_str(),
                previous.references.as_slice(),
            );
            if pin.needs_compile(&subject.context, binding, destination)? {
                earlier = Some(previous.text.clone());
            }
        }
        let mut texts = HashSet::new();
        if let Some(text) = earlier.as_deref() {
            texts.insert(text);
        }
        // A numbered GET can omit the GUID observed via latest. Consult
        // the generation captured *before* POST, not just its raw document.
        let observed = version.and_then(|v| binding.observed(v));
        if let Some(prior) = &observed {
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
        if pin.needs_compile(&subject.context, response, destination)? {
            texts.insert(response.1);
        }
        if !texts.is_empty() {
            let refs = self
                .reg
                .resolve_references(&pin.references, &subject.context)
                .await
                .map_err(reference_error)?;
            // Resolve once. The walk returns dependencies first, including
            // cache hits. Verify *their* identities before compiling the root.
            for (i, dep) in refs.iter().enumerate() {
                let info = &dep.info;
                let dep_key = (dep.subject.clone(), info.version);
                let name = format!("{}@{}", dep.subject, info.version);
                // A successfully resolved acyclic graph cannot contain its
                // own root pin. A GET for that pin supplied another writer.
                if key.as_ref() == Some(&dep_key) {
                    return Err(RegistryError::WriterConflict(name));
                }
                // Remember GET-only pins too: a later POST may bind one.
                let previous = self.pins.entry(dep_key).or_insert_with(|| {
                    Pin::new(info.id, info.schema_type, &info.schema, &info.references)
                });
                previous.standalone = false;
                if previous.id != info.id {
                    return Err(RegistryError::WriterConflict(name));
                }
                previous.guid(info.guid.as_deref(), &name)?;
                let binding = (
                    info.schema_type,
                    info.schema.as_str(),
                    info.references.as_slice(),
                );
                if previous.needs_compile(&dep.subject.context, binding, &name)? {
                    let children = closure(dep, &refs[..i]);
                    previous.normalized = previous.compile(&children, [binding.1], &name)?;
                }
            }
            pin.normalized = pin.compile(&refs, texts, destination)?;
        }
        if let Some(key) = key {
            // Commit only verified bindings. Preserve the server spelling
            // (or the submitted fallback), never synthesizing a GET result.
            let post = VersionObservation {
                id: pin.id,
                guid: pin.guid,
                schema_type: response.0,
                schema: response.1.into(),
                references: response.2.into(),
                submitted,
            };
            pin.guid = binding.publish_post(key.1, observed.as_ref(), post)?;
            self.pins.insert(key, pin);
        }
        Ok(())
    }
}

impl Pin {
    fn new(id: i32, kind: SchemaType, text: &str, references: &[Reference]) -> Self {
        Self {
            standalone: false,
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
    pin.standalone = standalone;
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
pub(crate) fn same_bindings(context: &str, a: &[Reference], b: &[Reference]) -> bool {
    fn bindings<'a>(context: &str, refs: &'a [Reference]) -> Option<Vec<(&'a str, Subject, i32)>> {
        let mut bindings = Vec::with_capacity(refs.len());
        for r in refs {
            let subject = Subject::parse_checked(&r.subject, Some(context)).ok()?;
            bindings.push((r.name.as_str(), subject, r.version));
        }
        bindings.sort_unstable();
        bindings.dedup();
        Some(bindings)
    }
    a == b
        || bindings(context, a)
            .zip(bindings(context, b))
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
