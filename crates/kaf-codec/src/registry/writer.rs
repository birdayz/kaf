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
}

struct Pin {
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
    /// Register and reconcile the response against this plan's observations.
    pub async fn register(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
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
            subject,
            r.version,
            pin,
            r.writer_binding(schema),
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
            subject,
            Some(found.version),
            pin,
            (found.schema_type, &found.schema, &found.references),
            &destination,
        )
        .await?;
        Ok(found)
    }

    async fn verify(
        &mut self,
        subject: &Subject,
        version: Option<i32>,
        mut pin: Pin,
        response: Binding<'_>,
        destination: &str,
    ) -> Result<(), RegistryError> {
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
            self.pins.insert(key, pin);
        }
        Ok(())
    }
}

impl Pin {
    fn new(id: i32, kind: SchemaType, text: &str, references: &[Reference]) -> Self {
        Self {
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
            if kind == SchemaType::Json {
                return if crate::json_schema::same_writer(&submitted, &received) {
                    Ok(false)
                } else {
                    Err(RegistryError::WriterConflict(destination.into()))
                };
            }
            if submitted == received {
                return Ok(false);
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

// A differently spelled dependency must compile against its own subtree,
// never against unrelated siblings or another round of registry reads.
fn closure(dep: &ResolvedReference, preceding: &[ResolvedReference]) -> Vec<ResolvedReference> {
    let children = |node: &ResolvedReference| {
        node.info
            .references
            .iter()
            .map(|r| {
                (
                    Subject::parse(&r.subject, Some(&node.subject.context)),
                    r.version,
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
        if needed.remove(&(node.subject.clone(), node.info.version)) {
            result.push(node.clone());
            needed.extend(children(node));
        }
    }
    result.reverse();
    result
}

// Name, qualified subject and version are the binding, not array order.
fn same_bindings(context: &str, a: &[Reference], b: &[Reference]) -> bool {
    fn bindings<'a>(context: &str, refs: &'a [Reference]) -> Option<Vec<(&'a str, Subject, i32)>> {
        let mut bindings = Vec::with_capacity(refs.len());
        for r in refs {
            let subject = Subject::parse_checked(&r.subject, Some(context)).ok()?;
            bindings.push((r.name.as_str(), subject, r.version));
        }
        bindings.sort_unstable();
        Some(bindings)
    }
    a == b
        || (a.len() == b.len()
            && bindings(context, a)
                .zip(bindings(context, b))
                .is_some_and(|(a, b)| a == b))
}

fn reference_error(mut source: RegistryError) -> RegistryError {
    // Provider errors can quote complete private contracts. Retain the typed
    // cause so callers can distinguish permission, transport and budget errors.
    match &mut source {
        RegistryError::Api { message, .. } | RegistryError::InvalidResponse { message, .. } => {
            *message = "check the registry logs for details".into();
        }
        RegistryError::ReferenceDepth(subject) => *subject = "writer reference".into(),
        _ => {}
    }
    RegistryError::WriterReference(Box::new(source))
}
