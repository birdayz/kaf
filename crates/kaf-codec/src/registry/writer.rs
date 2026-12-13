//! Bind POST replies and dependencies read during preflight or normalization
//! to the writer actually submitted. Protection is recorded by the response
//! methods before rejecting mismatches here.

use super::*;
use crate::Compiled;
use mutation::Disclosure;

/// One registration plan. Its destination pins, context-local IDs and global
/// GUIDs must agree across all rows, even for versionless registrations.
/// A fresh plan drops these comparisons, not the client's verified version
/// observations (GETs and POSTs). A delete through this client invalidates
/// only the affected version when known, or the whole subject when deleting
/// it or when the affected number is unknown. A definite rejection preserves
/// observations unless the registry reports the target missing or already
/// deleted. After an external recreation, use a fresh client.
pub struct WriterChecks<'a> {
    reg: &'a RegistryClient,
    pub(crate) proof: VersionProof,
    // Replaceable only when this row reconciles the newly learned identity.
    incomplete: HashMap<(Subject, i32), DependencyWatch>,
    owner: Option<DependencyWatch>,
    recovery: Option<Arc<Mutex<RecoveryProgress>>>,
    started: bool,
    // One postorder graph for this row and all its retained comparisons.
    imports: Arc<[ResolvedReference]>,
    pins: HashMap<(Subject, i32), Arc<Pin>>,
    ids: HashMap<LocalId, Arc<Pin>>,
    guids: HashMap<Uuid, (String, Arc<Pin>)>,
    dependencies: HashSet<Subject>,
    #[cfg(test)]
    after_enrichment: Option<fn(&VersionBinding<'_>)>,
    /// Runs after the HTTP observer armed its comparison and before verify.
    #[cfg(test)]
    after_register: Option<for<'r> fn(&'r RegistryClient) -> futures::future::BoxFuture<'r, ()>>,
}

// A registration can outlive its plan. Its root pin retains the published
// slot or, for an ID-only receipt, the still-possible version numbers.
pub(super) struct RegistrationProof {
    id: i32,
    guid: Option<String>,
    submitted: Receipt,
    // Resolving a cold Avro spelling replaces the missing-document watches
    // with verified dependencies. Keep the documents and their proof together.
    resolved: OnceLock<Arc<Receipt>>,
    progress: OnceLock<Arc<Mutex<RecoveryProgress>>>,
}

// A dependency GET can consume a cold watch before the next GET fails or
// the future is dropped. Keep its slot and the newly discovered edges, not
// an unverified spelling. The complete graph still needs postorder checks.
#[derive(Default)]
pub(super) struct RecoveryProgress {
    pins: VersionProof,
    seen: HashMap<(Subject, i32), DependencyWatch>,
    deferred: Option<Arc<DeferredNumeric>>,
    winner: Option<Arc<Receipt>>,
}

// A lookup and a numeric GET can use different Avro names. Expire the
// unverified ID for other readers, but let this receipt finish comparing
// both actual disclosures on the immediately following revision only.
struct DeferredNumeric {
    expired: Weak<()>,
    revision: u64,
    numeric: NumericWriter,
    lookup: Box<str>,
    guid: Option<Uuid>,
}

impl DeferredNumeric {
    fn restore(
        &self,
        plan: &mut WriterChecks<'_>,
        key: &LocalId,
    ) -> Result<Option<Uuid>, RegistryError> {
        let conflict = || stale_id(key.1);
        // Never refresh another pin (including a dependency of the same ID).
        let original = plan
            .proof
            .numeric
            .iter_mut()
            .rfind(|pin| Weak::ptr_eq(&pin.lease, &self.expired))
            .ok_or_else(conflict)?;
        let Some(DependencyWatch::Writer { evidence, .. }) = &mut plan.owner else {
            return Err(conflict());
        };
        let previous = evidence.value().map_err(stale_pin)?;
        if previous.zip(self.guid).is_some_and(|(a, b)| a != b) {
            return Err(conflict());
        }
        evidence.known = previous.or(self.guid);
        let mut known = lock(&plan.reg.protected_inputs);
        if known.revision(key) != self.revision {
            return Err(conflict());
        }
        *original = known.watch_guid(key.clone(), evidence)?;
        evidence.value().map_err(stale_pin)
    }

    fn agrees(&self, context: &str, writer: &TypedWriter) -> bool {
        // Unverified spellings already agree on kind and qualified bindings.
        let (kind, _, refs) = self.numeric.binding();
        writer.matches(context, self.numeric.binding())
            && writer.matches(context, (kind, &self.lookup, refs))
    }
}

impl RecoveryProgress {
    fn expire(
        progress: &Mutex<Self>,
        reg: &RegistryClient,
        key: &LocalId,
        revision: u64,
        reported: &WriterEvidence<'_>,
        guid: Option<Uuid>,
    ) {
        let mut progress = lock(progress);
        let inputs = &reg.protected_inputs;
        let mut known = lock(inputs);
        if known.revision(key) != revision {
            return;
        }
        let guid_conflict = |known: &ProtectedInputs| {
            known
                .cached_guid(key)
                .or_else(|| known.numeric.get(key)?.verified)
                .zip(guid)
                .is_some_and(|(a, b)| a != b)
        };
        if guid_conflict(&known) {
            known.invalidate_numeric(key);
            return;
        }
        let watch = known
            .numeric
            .get(key)
            .and_then(|state| state.watched_guid.as_ref());
        let (Some(watch), Some(numeric), Some(text)) =
            (watch, known.comparison_writer(key), reported.text)
        else {
            known.expire_numeric(key);
            return;
        };
        let mut deferred = DeferredNumeric {
            expired: Arc::downgrade(&watch.lease),
            revision,
            numeric,
            lookup: text.into(),
            guid,
        };
        if let Some(winner) = progress.winner.clone() {
            // The winning receipt is immutable. Release both locks while
            // comparing the alias and verifying the winner's dependencies.
            drop(known);
            drop(progress);
            let mut fence = deferred
                .agrees(&key.0, &winner.writer)
                .then(|| winner.checked_fence(reg))
                .flatten();
            #[cfg(test)]
            if fence.is_some() {
                reply_tests::after_winner_check(reply_tests::WinnerCheck::Numeric);
            }
            loop {
                let mut known = lock(inputs);
                if known.revision(key) != revision {
                    return;
                }
                if guid_conflict(&known) {
                    known.invalidate_numeric(key);
                    return;
                }
                match fence.as_ref().map(|f| f.status(&known)) {
                    Some(FenceStatus::Current) => return,
                    Some(FenceStatus::Changed) => {
                        drop(known);
                        fence = winner.checked_fence(reg);
                        #[cfg(test)]
                        if fence.is_some() {
                            reply_tests::after_winner_check(reply_tests::WinnerCheck::Numeric);
                        }
                    }
                    _ => {
                        known.expire_numeric(key);
                        return;
                    }
                }
            }
        }
        deferred.revision = known.expire_numeric(key).revision;
        progress.deferred = Some(Arc::new(deferred));
    }

    pub(super) fn observe(
        &mut self,
        reg: &RegistryClient,
        subject: &Subject,
        info: &SubjectVersionInfo,
    ) -> Result<(), RegistryError> {
        if self.winner.is_some() {
            return Ok(());
        }
        let key = (subject.clone(), info.version);
        if !matches!(self.seen.get(&key), Some(DependencyWatch::Writer { .. })) {
            reg.version_binding(subject)?.capture_dependency(
                reg,
                info.version,
                &mut self.pins,
                &mut self.seen,
            )?;
        }
        // Fence even the children we have not reached yet. A deletion and
        // refill between attempts must not authorize a new subtree.
        for r in &info.references {
            let child = Subject::parse(&r.subject, Some(&subject.context));
            if !self.seen.contains_key(&(child.clone(), r.version)) {
                reg.version_binding(&child)?.capture_dependency(
                    reg,
                    r.version,
                    &mut self.pins,
                    &mut self.seen,
                )?;
            }
        }
        Ok(())
    }
}

struct Receipt {
    // Even an ID-only receipt must agree with the submitted writer. Keep
    // that comparison target private: it never certifies a numeric GET.
    writer: TypedWriter,
    pins: VersionProof,
    // A follow-up lookup can itself resolve a cold writer during normalization.
    incomplete: HashMap<(Subject, i32), DependencyWatch>,
    owner: Option<DependencyWatch>,
}

impl RegistrationProof {
    fn current(&self) -> &Receipt {
        self.resolved.get().map_or(&self.submitted, Arc::as_ref)
    }

    // Concurrent recoveries must use the same pinned graph. Check the
    // winning publication, even if this caller resolved its own imports.
    fn retain(&self, plan: &WriterChecks<'_>, writer: TypedWriter) -> Result<(), RegistryError> {
        // A cancelled peer can expire this plan's ID lease just before
        // publication. Never discard the deferred comparison for that plan.
        let progress = self.progress.get().map(|p| lock(p));
        if progress.as_ref().is_some_and(|p| p.deferred.is_some()) {
            plan.proof.check().map_err(stale_pin)?;
        }
        let winner = self.resolved.get_or_init(|| Arc::new(plan.receipt(writer)));
        if let Some(mut progress) = progress {
            *progress = RecoveryProgress {
                winner: Some(winner.clone()),
                ..Default::default()
            };
        }
        winner.check(plan.reg)
    }
}

impl Receipt {
    fn cold_avro(&self) -> bool {
        self.writer.binding().0 == SchemaType::Avro && has_cold(&self.incomplete)
    }

    fn check(&self, reg: &RegistryClient) -> Result<(), RegistryError> {
        self.pins.check().map_err(stale_pin)?;
        check_watches(reg, &self.incomplete, self.owner.as_ref()).map_err(stale_pin)
    }

    fn checked_fence(&self, reg: &RegistryClient) -> Option<ReceiptFence<'_>> {
        let mut fence = ReceiptFence {
            receipt: self,
            watches: Vec::with_capacity(self.incomplete.len() + usize::from(self.owner.is_some())),
        };
        {
            // Capture before checking: any new disclosure during the
            // unlocked proof must also be considered at the locked decision.
            let known = lock(&reg.protected_inputs);
            // Receipt proof pins fence leases; typed import evidence is on
            // the pending numeric pin of each dependency watch.
            debug_assert!(self.pins.numeric.iter().all(|pin| pin.import.is_none()));
            for watch in self.incomplete.values().chain(&self.owner) {
                fence.watches.push((watch, watch_stamp(watch, &known)?));
            }
        }
        self.check(reg).is_ok().then_some(fence)
    }

    fn leases_live(&self) -> bool {
        self.pins
            .root
            .iter()
            .chain(&self.pins.dependencies)
            .all(|pin| pin.check().is_ok())
            && self
                .pins
                .numeric
                .iter()
                .all(|pin| pin.lease.strong_count() != 0)
    }
}

// A checked lease can gain writer evidence without being retired. Keep
// those monotonic inputs alongside the leases, not just a successful verdict.
type NumericStamp = (bool, bool, u64);

fn numeric_stamp(pin: &NumericPin) -> Option<NumericStamp> {
    pin.import.as_ref()?;
    Some((
        pin.documents.first.get().is_some(),
        pin.documents.standalone_only.load(Ordering::Acquire),
        pin.documents.posts.revision(),
    ))
}

#[derive(Default, Eq, PartialEq)]
struct WatchStamp {
    version_guid: Option<Uuid>,
    numeric_guid: Option<Uuid>,
    numeric_writer: Option<NumericStamp>,
    global: identity::GuidDisclosure,
}

fn watch_stamp(watch: &DependencyWatch, known: &ProtectedInputs) -> Option<WatchStamp> {
    match watch {
        DependencyWatch::Cold(pin) => pin.check().ok().map(|()| WatchStamp::default()),
        DependencyWatch::Writer {
            evidence,
            pending_writer,
            global,
            ..
        } => {
            // Provisional owner sets belong to codecs, not receipts. They
            // cannot be rechecked by just reading the receipt's GUID cells.
            if evidence.observed.is_some()
                || pending_writer
                    .as_ref()
                    .is_some_and(|pin| pin.lease.strong_count() == 0)
            {
                return None;
            }
            let version_guid = evidence
                .version
                .as_ref()
                .and_then(|cell| cell.get())
                .copied();
            let numeric_guid = evidence
                .numeric
                .as_ref()
                .and_then(|cell| cell.get())
                .copied();
            let global = global
                .as_ref()
                .and(evidence.known.or(version_guid).or(numeric_guid))
                .and_then(|guid| known.global.get(&guid))
                .map_or_else(Default::default, |authority| authority.disclosure());
            Some(WatchStamp {
                version_guid,
                numeric_guid,
                numeric_writer: pending_writer.as_ref().and_then(numeric_stamp),
                global,
            })
        }
    }
}

struct ReceiptFence<'a> {
    receipt: &'a Receipt,
    watches: Vec<(&'a DependencyWatch, WatchStamp)>,
}

enum FenceStatus {
    Current,
    Changed,
    Stale,
}

impl ReceiptFence<'_> {
    // Only atomic reads and lookups of evidence for this receipt. Do not
    // resolve GUID owners or compare writer documents under the cache locks.
    fn status(&self, known: &ProtectedInputs) -> FenceStatus {
        if !self.receipt.leases_live() {
            return FenceStatus::Stale;
        }
        let mut changed = false;
        for (watch, stamp) in &self.watches {
            let Some(current) = watch_stamp(watch, known) else {
                return FenceStatus::Stale;
            };
            changed |= current != *stamp;
        }
        // Retry only on progress: GUID/document cells fill once, spelling
        // revisions are bounded, and replacement retires the original lease.
        if changed {
            FenceStatus::Changed
        } else {
            FenceStatus::Current
        }
    }
}

fn has_cold(imports: &HashMap<(Subject, i32), DependencyWatch>) -> bool {
    imports
        .values()
        .any(|w| matches!(w, DependencyWatch::Cold(_)))
}

// At recovery the receipt can outlive its plan. A newly identified owner
// is harmless only if it cannot alias a pinned descendant. New import
// evidence still needs the original plan's comparisons against all siblings.
fn check_watches(
    reg: &RegistryClient,
    imports: &HashMap<(Subject, i32), DependencyWatch>,
    owner: Option<&DependencyWatch>,
) -> Result<(), RegistryError> {
    for dependency in imports.values() {
        dependency.check(reg, |_| false)?;
    }
    if let Some(owner) = owner {
        owner.check(reg, |late| {
            !imports.values().any(|dep| {
                matches!(dep, DependencyWatch::Writer { checked: Some(id), .. } if *id == late)
            })
        })?;
    }
    Ok(())
}

#[derive(Clone)]
struct Pin {
    // Keep the exact GET or POST token, not just a reusable version number.
    publication: Option<VersionPin>,
    standalone: bool,
    scope: JsonScope,
    id: i32,
    guid: Option<Uuid>,
    kind: SchemaType,
    text: String,
    references: Vec<Reference>,
    // Compiler input only. Share each document across aliases and receipts.
    document: OnceLock<Arc<SubjectVersionInfo>>,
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
            incomplete: HashMap::new(),
            owner: None,
            recovery: None,
            started: false,
            imports: Arc::default(),
            pins: HashMap::new(),
            ids: HashMap::new(),
            guids: HashMap::new(),
            dependencies: HashSet::new(),
            #[cfg(test)]
            after_enrichment: None,
            #[cfg(test)]
            after_register: None,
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

    /// A numeric ID whose writer another reply contradicted stays disputed
    /// until it is read afresh; no result may report it before then.
    fn check_id_undisputed(&self, key: &LocalId) -> Result<(), RegistryError> {
        if lock(&self.protected_inputs)
            .numeric
            .get(key)
            .is_some_and(|state| state.disputed)
        {
            return Err(stale_id(key.1));
        }
        Ok(())
    }

    fn check_receipt_writer(
        &self,
        key: &LocalId,
        writer: &TypedWriter,
        require_undisputed: bool,
    ) -> Result<(), RegistryError> {
        let conflict = || RegistryError::WriterConflict(format!("schema ID {}", key.1));
        let (numeric, documents) = {
            let known = lock(&self.protected_inputs);
            let Some(state) = known.numeric.get(key) else {
                return Ok(());
            };
            // File encoders can refresh a disputed ID after registration.
            // Reporting the ID as accepted has no such verification step.
            if (require_undisputed && state.disputed)
                || (!writer.standalone() && state.standalone_only())
            {
                return Err(conflict());
            }
            (known.comparison_writer(key), state.documents.clone())
        };
        // Compare outside the lock. A POST at another subject can be the
        // only disclosure of a rewrite, even before the first ID GET.
        if !writer.standalone()
            && documents.is_some_and(|docs| {
                docs.posts
                    .restricts(&key.0, writer.binding(), &Default::default())
            })
            || numeric.is_some_and(|other| !writer.matches(&key.0, other.binding()))
        {
            return Err(conflict());
        }
        Ok(())
    }

    // A GUID reply can use the same short Avro name as a numeric GET. A
    // different kind or binding remains a conflict without reading imports.
    fn cold_guid_alias(
        &self,
        context: &str,
        writer: &TypedWriter,
        guid: Uuid,
    ) -> Result<bool, RegistryError> {
        let authority = lock(&self.protected_inputs).watch_global(guid);
        if !authority.bindings_match_writer(context, writer.binding()) {
            return Err(stale_pin(RegistryError::WriterConflict(
                "schema GUID".into(),
            )));
        }
        Ok(!authority.agrees_cached(
            context,
            writer.fingerprint(context)?,
            &Default::default(),
            Some(writer),
        ))
    }

    // Either endpoint can spell a previously unread Avro type as Price
    // or shop.Price. Only a text mismatch with the same bindings needs I/O.
    async fn resolve_receipt<'a>(
        &self,
        subject: &'a Subject,
        schema: &NewSchema,
        registered: &'a Registered,
    ) -> Result<(VersionBinding<'a>, &'a RegistrationProof), RegistryError> {
        // Validate the client, subject, slot, dependencies and submitted
        // writer before any GET, even if an alias needs compilation.
        let (binding, proof) = self.registration_pins(subject, registered)?;
        let receipt = proof.current();
        if !receipt.writer.matches(
            &subject.context,
            (schema.schema_type, &schema.schema, &schema.references),
        ) {
            return Err(RegistryError::WriterConflict(subject.qualified()));
        }
        let key = (subject.context.clone(), proof.id);
        let numeric = self.check_receipt_writer(&key, &receipt.writer, true);
        if !receipt.cold_avro() {
            receipt.check(self)?;
            numeric.map_err(stale_pin)?;
            return Ok((binding, proof));
        }
        let (kind, text, refs) = receipt.writer.binding();
        let mut resolve = numeric.is_err();
        if let Err(error) = numeric {
            self.check_id_undisputed(&key)?;
            let other = lock(&self.protected_inputs).comparison_writer(&key);
            if !other.is_some_and(|writer| {
                let (other_kind, _, bindings) = writer.binding();
                kind == other_kind && same_bindings(&key.0, refs, bindings)
            }) {
                return Err(stale_pin(error));
            }
        }

        let mut guid = match &receipt.owner {
            Some(DependencyWatch::Writer { evidence, .. }) => {
                evidence.value().map_err(stale_pin)?
            }
            _ => None,
        };
        if let Some(guid) = guid {
            resolve |= self.cold_guid_alias(&key.0, &receipt.writer, guid)?;
        }
        if !resolve
            && proof.progress.get().is_none_or(|p| {
                let p = lock(p);
                p.seen.is_empty() && p.deferred.is_none()
            })
        {
            receipt.check(self)?;
            return Ok((binding, proof));
        }

        // Defer only the global spelling comparison. Preserve the GUID
        // evidence, all original structural pins and any partial walk.
        let mut plan = self.writer_checks();
        plan.proof = receipt.pins.clone();
        plan.incomplete = receipt.incomplete.clone();
        plan.owner = receipt.owner.clone();
        if let Some(DependencyWatch::Writer { global, .. }) = &mut plan.owner {
            *global = None;
        }
        let progress = proof.progress.get_or_init(Default::default);
        let deferred = {
            let progress = lock(progress);
            progress.pins.check().map_err(stale_pin)?;
            plan.incomplete.retain(|key, watch| {
                !matches!(watch, DependencyWatch::Cold(_))
                    || !matches!(progress.seen.get(key), Some(DependencyWatch::Writer { .. }))
            });
            progress.deferred.clone()
        };
        if let Some(retry) = &deferred {
            let updated = retry.restore(&mut plan, &key)?;
            if updated != guid
                && let Some(guid) = updated
            {
                self.cold_guid_alias(&key.0, &receipt.writer, guid)?;
            }
            guid = updated;
        }
        plan.check_proof()?;
        plan.recovery = Some(progress.clone());
        let mut root = Pin::new(proof.id, kind, text, refs);
        root.guid = guid;
        plan.remember(subject, None, root);
        plan.resolve(refs, &key.0).await.map_err(reference_error)?;
        let writer = TypedWriter::new(
            (kind, text, refs),
            plan.imports.clone(),
            receipt.writer.standalone(),
        );
        if let Some(retry) = deferred
            && !retry.agrees(&key.0, &writer)
        {
            return Err(stale_id(key.1));
        }
        if let Some(owner) = &mut plan.owner {
            owner.attach_global(&key.0, writer.clone())?;
        }
        plan.check_proof()?;
        proof.retain(&plan, writer)?;
        self.registration_binding(subject, registered)
    }

    // Version reporting must still prove the registration, even when the
    // optional lookup cannot run or is cut short.
    fn registration_binding<'a>(
        &self,
        subject: &'a Subject,
        registered: &'a Registered,
    ) -> Result<(VersionBinding<'a>, &'a RegistrationProof), RegistryError> {
        let (binding, proof) = self.registration_pins(subject, registered)?;
        let receipt = proof.current();
        receipt.check(self)?;
        let key = (subject.context.clone(), proof.id);
        self.check_receipt_writer(&key, &receipt.writer, true)
            .map_err(stale_pin)?;
        Ok((binding, proof))
    }

    fn registration_pins<'a>(
        &self,
        subject: &'a Subject,
        registered: &'a Registered,
    ) -> Result<(VersionBinding<'a>, &'a RegistrationProof), RegistryError> {
        let mut binding = self.version_binding(subject)?;
        let conflict = || RegistryError::WriterConflict(subject.qualified());
        let proof = registered
            .publication
            .as_deref()
            .filter(|p| p.id == registered.id && p.guid == registered.guid)
            .ok_or_else(conflict)?;
        // A recovery can add a numbered publication to the original
        // ID-only lease. Validate the public receipt against the latter.
        let root = proof
            .submitted
            .pins
            .root
            .as_ref()
            .filter(|pin| {
                pin.number == registered.version
                    && Weak::ptr_eq(&pin.attached, &binding.request.attached)
            })
            .ok_or_else(conflict)?;
        if let Some(number) = root.number {
            // Check the actual publication, not the pre-POST revision: an
            // older read may have retired a previous slot for this number.
            root.check()
                .map_err(|_| RegistryError::WriterConflict(format!("{subject}@{number}")))?;
        } else {
            binding.request.unversioned = Some(root.slot.clone());
            binding.request.unknown.clone_from(&root.unknown);
            binding.check(None)?;
        }
        Ok((binding, proof))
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

    /// [`registration_version`](Self::registration_version) whose recovery
    /// lookup may use at most `budget`. When it runs out the version is
    /// unknown (`None`), but only after the registration's proof is checked
    /// again: a writer or dependency retired while the lookup was pending is
    /// an error, never a successful registration.
    pub async fn registration_version_within(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
        registered: &Registered,
        budget: std::time::Duration,
    ) -> Result<Option<i32>, RegistryError> {
        match tokio::time::timeout(
            budget,
            self.registration_version(subject, schema, normalize, registered),
        )
        .await
        {
            Ok(found) => found,
            Err(_) => {
                self.registration_binding(subject, registered)?;
                Ok(None)
            }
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

    fn submission_pin(&self, subject: &Subject, id: i32, schema: &NewSchema) -> Pin {
        let mut pin = Pin::new(id, schema.schema_type, &schema.schema, &schema.references);
        pin.standalone = !self.dependencies.contains(subject);
        pin
    }

    // A detached dependency is a hard writer error. In particular a miss
    // during ID-only recovery cannot hide that the plan is now invalid.
    fn check_proof(&self) -> Result<(), RegistryError> {
        self.proof.check().map_err(stale_pin)?;
        check_watches(self.reg, &self.incomplete, self.owner.as_ref()).map_err(stale_pin)
    }

    pub(super) fn check(
        &self,
        binding: &VersionBinding<'_>,
        version: Option<i32>,
    ) -> Result<(), RegistryError> {
        binding.check(version)?;
        self.check_proof()
    }

    // Rebuild only this row's closure. Earlier publications stay on their
    // pins, not in a growing list of unrelated rows checked at every POST.
    async fn preflight(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
    ) -> Result<(), RegistryError> {
        schema
            .validate_subjects(subject)
            .map_err(RegistryError::Config)?;
        // A file encoder can supply its compilation proof on the first call.
        if self.started {
            self.proof = VersionProof::default();
            self.incomplete.clear();
            self.imports = Arc::default();
            self.owner = None;
            self.recovery = None;
        }
        self.started = true;
        self.check_proof()?;
        if schema.schema_type == SchemaType::Protobuf && !schema.references.is_empty() {
            // Fetch unknown imports and check filename collisions. This walk
            // can skip known pins, so its partial documents cannot establish
            // the subtree of a numeric alias. Compare in known_closure once
            // every descendant has been visited in this row.
            let (_, proof) = self
                .reg
                .tracked_walk_references(
                    &schema.references,
                    &subject.context,
                    &mut HashMap::new(),
                    Some(self),
                    None,
                )
                .await
                .map_err(|e| reference_error(e.source))?;
            self.proof.extend(proof);
            self.check_proof()?;
        }
        if !schema.references.is_empty()
            && !self
                .known_closure(subject, schema)
                .await
                .map_err(reference_error)?
        {
            // A normalized alias needs its actual subtree for compilation.
            self.resolve(&schema.references, &subject.context).await?;
        }
        self.check_proof()
    }

    // Follow plan pins and additional client observations in their owner's
    // context. A fresh plan must compare the same IDs and GUIDs as a file
    // prepared from the same documents, without fetching unknown imports.
    async fn known_closure(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
    ) -> Result<bool, RegistryError> {
        let mut walk = ReferenceWalk::default();
        // Charge aliases from this walk's first observation, not an earlier
        // row's submission or a compiler fallback saved on its pin.
        let mut aliases = HashMap::<_, (usize, HashSet<String>)>::new();
        // Check a writer when the DFS returns to its siblings. A numeric
        // alias may need compilation, and every descendant must already
        // carry this walk's document rather than a prior row's submission.
        let mut checks = Vec::<(usize, Subject, i32, Pin, DependencyEvidence)>::new();
        walk.expand(&schema.references, &subject.context, 0)?;
        loop {
            if let Some((resume, ..)) = checks.last()
                && *resume == walk.stack.len()
            {
                let (_, child, version, mut pin, evidence) = checks.pop().unwrap();
                if !pin.attach_document(&child, version, &evidence.writer) {
                    pin.document =
                        OnceLock::from(evidence.writer.document(&child, version, evidence.guid));
                }
                if !self.check_dependency(&child, version, pin, evidence, None)? {
                    return Ok(false);
                }
                continue;
            }
            let Some((r, context, depth, _)) = walk.stack.pop() else {
                break;
            };
            let child = Subject::parse(&r.subject, Some(&context));
            let key = (child.clone(), r.version);
            if !walk.enter(&(child.qualified(), r.version), depth)? {
                if let Some((bytes, names)) = aliases.get_mut(&key)
                    && names.insert(r.name)
                {
                    walk.budget.charge(0, *bytes)?;
                }
                continue;
            }
            let previous = self.pins.get(&key).cloned();
            if let Some(pin) = &previous {
                pin.publication
                    .as_ref()
                    .expect("verified version")
                    .check()
                    .map_err(stale_pin)?;
            }
            let binding = self.reg.version_binding(&child)?;
            let Some(mut evidence) = binding.capture_dependency(
                self.reg,
                r.version,
                &mut self.proof,
                &mut self.incomplete,
            )?
            else {
                if previous.is_some() {
                    return Err(RegistryError::WriterConflict(format!(
                        "{child}@{}",
                        r.version
                    )));
                }
                continue;
            };
            // A submitted fallback is not the stored JSON document, even
            // under an explicit $id. Bound the read against the remaining
            // budget, then charge only the winner: a concurrent browse can
            // cache the same writer with different-sized metadata.
            if let DependencyWriter::Post(post) = &evidence.writer
                && post.submitted
                && post.schema_type == SchemaType::Json
            {
                self.read_stored(&binding, r.version, walk.budget.clone())
                    .await?;
                evidence = binding
                    .capture_dependency(self.reg, r.version, &mut self.proof, &mut self.incomplete)?
                    .ok_or_else(|| {
                        RegistryError::WriterConflict(format!("{child}@{}", r.version))
                    })?;
            }
            let (kind, text, refs) = evidence.writer.binding();
            let bytes = match &evidence.writer {
                DependencyWriter::Get(_, bytes) => *bytes,
                DependencyWriter::Post(_) => text.len(),
            };
            walk.budget.charge(0, bytes)?;
            if kind != schema.schema_type {
                return Err(RegistryError::WriterConflict(format!(
                    "{child}@{}",
                    r.version
                )));
            }
            if kind != SchemaType::Avro {
                aliases.insert(key, (text.len(), HashSet::from([r.name])));
            }
            // Qualified targets can agree while their literal bindings cost
            // different amounts. Always descend through the captured writer.
            let resume = walk.stack.len();
            walk.expand(refs, &child.context, depth + 1)?;
            let pin = if let Some(previous) = previous {
                previous
                    .publication
                    .as_ref()
                    .expect("verified version")
                    .check()
                    .map_err(stale_pin)?;
                if previous.kind != kind || previous.scope == JsonScope::StandaloneOnly {
                    return Err(RegistryError::WriterConflict(format!(
                        "{child}@{}",
                        r.version
                    )));
                }
                if evidence.numeric_alias.is_none()
                    && (evidence.guid.is_none() || previous.guid == evidence.guid)
                    && previous.attach_document(&child, r.version, &evidence.writer)
                {
                    continue;
                }
                (*previous).clone()
            } else {
                Pin::new(evidence.id, kind, text, refs)
            };
            checks.push((resume, child, r.version, pin, evidence));
        }
        let (docs, _) = self.pinned_references(&schema.references, &subject.context)?;
        self.imports = docs.into();
        self.attach_imports()?;
        Ok(true)
    }

    // A held response can race a compatible new GUID. Reconcile it before
    // comparing the owner. An entirely new writer can have new descendants:
    // we cannot prove those weren't deleted while the request was in flight.
    fn check_reply(
        &mut self,
        binding: &VersionBinding<'_>,
        version: Option<i32>,
    ) -> Result<(), RegistryError> {
        binding.check(version)?;
        self.proof.check().map_err(stale_pin)?;
        let mut enriched = Vec::new();
        for (key, pending) in &self.incomplete {
            if let Err(stale) = pending.check(self.reg, |_| false) {
                let Some(pin) = self.pins.get(key) else {
                    return Err(stale_pin(stale));
                };
                enriched.push((key.clone(), pin.clone()));
            }
        }
        if !enriched.is_empty() {
            for ((subject, number), pin) in enriched {
                let conflict = || RegistryError::WriterConflict(format!("{subject}@{number}"));
                let evidence = self
                    .reg
                    .version_binding(&subject)?
                    .capture_dependency(self.reg, number, &mut self.proof, &mut self.incomplete)?
                    .ok_or_else(conflict)?;
                // Reconcile identity only. A compatible GET can change the
                // number of repeated edges without changing a lease. Keep
                // the entire graph that was checked before the request.
                if !self.check_dependency(&subject, number, (*pin).clone(), evidence, None)? {
                    return Err(conflict());
                }
            }
            self.attach_imports()?;
            #[cfg(test)]
            if let Some(after) = self.after_enrichment.take() {
                after(binding);
            }
            self.check_proof()?;
        }
        // Reconciling an alias may compile both spellings. The destination
        // must still be current after that work, even for a terminal miss.
        binding.check(version)
    }

    pub(super) fn known_import(
        &self,
        subject: &Subject,
        version: i32,
        proof: &mut VersionProof,
    ) -> Result<Option<DependencyWriter>, RegistryError> {
        let Some(pin) = self.pins.get(&(subject.clone(), version)) else {
            return Ok(None);
        };
        if pin.kind != SchemaType::Protobuf || pin.scope == JsonScope::StandaloneOnly {
            return Err(RegistryError::WriterConflict(format!(
                "{subject}@{version}"
            )));
        }
        // Recheck the original publication as well as today's dependency
        // eligibility. A replacement could have exactly the same ID and text.
        let original = pin.publication.as_ref().expect("verified version");
        original.check().map_err(stale_pin)?;
        // A stored writer can coalesce repeated bindings from the submission.
        let (dependency, writer) = self
            .reg
            .version_binding(subject)?
            .dependency_snapshot(version)?;
        original.check().map_err(stale_pin)?;
        proof.dependencies.push(dependency);
        Ok(Some(writer))
    }

    /// Check compatibility without discarding the prepared dependency proof.
    pub async fn check_compatibility(
        &mut self,
        subject: &Subject,
        version: Version,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Compatibility, RegistryError> {
        let mut binding = self.reg.version_binding(subject)?;
        let number = match version {
            Version::Number(n) => Some(n),
            Version::Latest => None,
        };
        self.preflight(subject, schema).await?;
        // Preflight itself can read older versions of the same subject.
        // Follow the moving head from here through all attempts and replies.
        binding.watch(Some(version));
        self.check(&binding, number)?;
        let mut q = vec![("verbose", "true".to_string())];
        q.extend(flag("normalize", normalize));
        let reply = self
            .reg
            .send_bounded(
                Method::POST,
                &[
                    "compatibility",
                    "subjects",
                    &subject.qualified(),
                    "versions",
                    &version.as_path(),
                ],
                &q,
                Some(&schema.body()),
                None,
                super::Operation::Writer(WriterPost {
                    plan: self,
                    binding: &binding,
                    number,
                    registration: None,
                }),
            )
            .await;
        // A missing subject can turn into an affirmative result in the UI.
        // Never propagate (or record) a stale miss after the head changed.
        self.check_reply(&binding, number)?;
        if let Err(error) = &reply {
            binding.observe_miss(error, Some(version))?;
            self.check_proof()?;
        }
        reply.map(|(compatibility, _)| compatibility)
    }

    /// Register and reconcile the response against this plan's observations.
    /// An ID that another reply has disputed is not reported until it has
    /// been read afresh.
    pub async fn register(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        let r = self
            .register_for_encoding(subject, schema, normalize)
            .await?;
        self.reg
            .check_id_undisputed(&(subject.context.clone(), r.id))?;
        Ok(r)
    }

    /// [`register`](Self::register) for the file encoder, which reads the ID
    /// afresh itself before relying on the receipt, so a disputed ID is only
    /// provisional here.
    pub(crate) async fn register_for_encoding(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        let mut binding = self.reg.version_binding(subject)?;
        self.preflight(subject, schema).await?;
        let unversioned = binding.begin_registration()?;
        self.check(&binding, None)?;
        let comparison = Arc::new(mutation::PendingNumeric::new(self.reg));
        let post = WriterPost {
            plan: self,
            binding: &binding,
            number: None,
            registration: Some((schema, comparison.clone())),
        };
        let mut r = match self.reg.register_response(post, schema, normalize).await {
            Ok(r) => r,
            // A deleted reply can itself revoke the pins. Keep that diagnosis.
            Err(error @ RegistryError::WriterConflict(_)) => return Err(error),
            Err(error) => {
                self.check_reply(&binding, None)?;
                return Err(error);
            }
        };
        let mut pin = self.submission_pin(subject, r.id, schema);
        let destination = r
            .version
            .map_or_else(|| subject.qualified(), |v| format!("{subject}@{v}"));
        pin.guid(r.guid.as_deref(), &destination)?;
        #[cfg(test)]
        if let Some(after) = self.after_register.take() {
            after(self.reg).await;
        }
        let pending = LiveComparison::arm(
            self,
            &binding,
            r.version,
            &pin,
            r.writer_evidence(),
            ReplyFence::Registration(&comparison),
            &destination,
        )?;
        self.check_reply(&binding, r.version)?;
        if r.version.is_none() {
            // File encoders can keep using this proof after the POST, even
            // when no lookup is requested to recover the version.
            self.proof.root = Some(unversioned);
        }
        let writer = self
            .verify(&binding, pin, schema, pending, &destination)
            .await?;
        r.publication = Some(Arc::new(RegistrationProof {
            id: r.id,
            guid: r.guid.clone(),
            submitted: self.receipt(writer),
            resolved: OnceLock::new(),
            progress: OnceLock::new(),
        }));
        Ok(r)
    }

    fn receipt(&self, writer: TypedWriter) -> Receipt {
        Receipt {
            writer,
            pins: self.proof.clone(),
            incomplete: self.incomplete.clone(),
            owner: self.owner.clone(),
        }
    }

    /// Look up the submitted writer and reconcile it against this plan. An
    /// ID that another reply has disputed is not reported until it has been
    /// read afresh.
    pub async fn lookup(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        let found = self.lookup_for_encoding(subject, schema, normalize).await?;
        self.reg
            .check_id_undisputed(&(subject.context.clone(), found.id))?;
        Ok(found)
    }

    /// [`lookup`](Self::lookup) for the file encoder, which reads the ID
    /// afresh itself before relying on the result, so a disputed ID is only
    /// provisional here.
    pub(crate) async fn lookup_for_encoding(
        &mut self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        let binding = self.reg.version_binding(subject)?;
        self.find(binding, schema, normalize, None).await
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
        let (binding, proof) = self
            .reg
            .resolve_receipt(subject, schema, registered)
            .await?;
        let promote = schema.schema_type == SchemaType::Json
            && proof.submitted.writer.standalone()
            && self.dependencies.contains(subject);
        // A caller-only rewrite may match at the root, but it must not
        // replace the original submission before an ID-only lookup either.
        if promote
            && !proof.submitted.writer.as_import().matches(
                &subject.context,
                (schema.schema_type, &schema.schema, &schema.references),
            )
        {
            return Err(RegistryError::WriterConflict(
                registered
                    .version
                    .map_or_else(|| subject.qualified(), |v| format!("{subject}@{v}")),
            ));
        }
        if let Some(version) = registered.version {
            self.check_recovery(proof)?;
            if promote {
                self.promote_dependency(&binding, version, schema, proof)
                    .await?;
            }
            return Ok(version);
        }
        let result = self.find(binding, schema, normalize, Some(proof)).await;
        if result.as_ref().is_err_and(|e| !e.is_writer_error()) {
            // Even a miss may have raced the first ID disclosure. Reconcile
            // it before reporting an ID without its optional version.
            self.reg
                .resolve_receipt(subject, schema, registered)
                .await?;
            self.check_recovery(proof)?;
        }
        Ok(result?.version)
    }

    async fn read_stored(
        &self,
        binding: &VersionBinding<'_>,
        version: i32,
        mut budget: ReferenceBudget,
    ) -> Result<(), RegistryError> {
        self.reg
            .fetch_version(
                binding,
                Version::Number(version),
                VersionRead::Stored(&mut budget),
            )
            .await?;
        binding.check(Some(version))?;
        binding.dependency_pin(version)?;
        self.proof.check().map_err(stale_pin)
    }

    // A fresh plan may use an earlier standalone registration as an import.
    // Keep the original receipt usable at the root, but never let its submitted
    // fallback vouch for a relative reference under another document's URI.
    async fn promote_dependency(
        &mut self,
        binding: &VersionBinding<'_>,
        version: i32,
        schema: &NewSchema,
        proof: &RegistrationProof,
    ) -> Result<(), RegistryError> {
        let subject = binding.subject;
        let context = &subject.context;
        let name = format!("{subject}@{version}");
        let receipt = proof.current();
        let mut pin = self.submission_pin(subject, proof.id, schema);
        if binding.needs_readback(version).map_err(reference_error)? {
            self.read_stored(binding, version, ReferenceBudget::default())
                .await
                .map_err(reference_error)?;
            self.check_proof()?;
            receipt.check(self.reg)?;
        }
        let publication = binding.dependency_pin(version)?;
        let writer = receipt.writer.as_import();
        self.reg
            .check_receipt_writer(&(context.clone(), proof.id), &writer, true)
            .map_err(stale_pin)?;
        let mut owner = receipt.owner.clone();
        if let Some(watch) = &mut owner {
            watch.attach_global(context, writer)?;
            if let DependencyWatch::Writer { evidence, .. } = watch {
                pin.guid = evidence.value()?;
            }
        }
        self.compare_plan(subject, Some(version), &mut pin, &name)?;
        check_watches(self.reg, &receipt.incomplete, owner.as_ref()).map_err(stale_pin)?;
        receipt.pins.check().map_err(stale_pin)?;
        publication.check().map_err(stale_pin)?;
        pin.publication = Some(publication);
        self.remember(subject, Some(version), pin);
        Ok(())
    }

    // A transfer can reuse the registering plan. Its cold watches must also
    // learn imports resolved outside this plan, checking earlier rows' pins.
    fn check_recovery(&mut self, proof: &RegistrationProof) -> Result<(), RegistryError> {
        if let Some(receipt) = proof.resolved.get() {
            self.check_dependencies(receipt.writer.imports())?;
            // Only replace the registering row's own cold comparison, never
            // another row's evidence on a reused transfer plan.
            if let (
                Some(DependencyWatch::Writer {
                    global: Some(a), ..
                }),
                Some(DependencyWatch::Writer {
                    global: Some(b), ..
                }),
            ) = (&self.owner, &proof.submitted.owner)
                && Arc::ptr_eq(a, b)
            {
                self.owner.clone_from(&receipt.owner);
            }
        }
        self.check_proof()
    }

    fn check_lookup_reply(
        &mut self,
        binding: &VersionBinding<'_>,
        version: Option<i32>,
        registered: Option<&RegistrationProof>,
    ) -> Result<(), RegistryError> {
        // A peer may have filled our cold watches while this lookup was
        // pending. Replay its verified graph against this plan, retaining
        // both sets of structural pins. Unrelated disclosures still fail.
        if self.recovery.is_some()
            && let Some(proof) = registered
            && let Some(winner) = proof.resolved.get()
        {
            self.proof.check().map_err(stale_pin)?;
            winner.check(self.reg)?;
            self.proof.extend(winner.pins.clone());
            self.check_recovery(proof)?;
        }
        // Check even a miss: a stale lookup must never trigger registration.
        self.check_reply(binding, version)
    }

    async fn find(
        &mut self,
        mut binding: VersionBinding<'_>,
        schema: &NewSchema,
        normalize: bool,
        registered: Option<&RegistrationProof>,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        let subject = binding.subject;
        self.preflight(subject, schema).await?;
        if let Some(proof) = registered {
            let publication = proof.current();
            self.proof.extend(publication.pins.clone());
            self.incomplete.extend(publication.incomplete.clone());
            self.owner.clone_from(&publication.owner);
            if publication.cold_avro() {
                self.recovery = Some(proof.progress.get_or_init(Default::default).clone());
                // The lookup can race a new global spelling. Verify checks
                // it with the response; a miss goes through resolve_receipt.
                if let Some(DependencyWatch::Writer { global, .. }) = &mut self.owner {
                    *global = None;
                }
            }
        }
        binding.watch(None);
        // Recovery already knows the ID. A dispute and refill during HTTP
        // must retire the old receipt, not the replacement numeric writer.
        let revision = registered.map(|proof| {
            lock(&self.reg.protected_inputs).revision(&(subject.context.clone(), proof.id))
        });
        self.check(&binding, None)?;
        let post = WriterPost {
            plan: self,
            binding: &binding,
            number: None,
            registration: None,
        };
        let found = match self
            .reg
            .lookup_response(post, schema, normalize, registered.map(|r| r.id))
            .await
        {
            Ok(found) => found,
            Err(error @ RegistryError::WriterConflict(_)) => return Err(error),
            Err(error) => {
                self.check_lookup_reply(&binding, None, registered)?;
                binding.observe_miss(&error, None)?;
                self.check_proof()?;
                return Err(error);
            }
        };
        let destination = format!("{subject}@{}", found.version);
        let wrong_id = registered.is_some_and(|r| r.id != found.id);
        let mut pin = self.submission_pin(subject, found.id, schema);
        if let Err(error) = pin.guid(found.guid.as_deref(), &destination) {
            return Err(if wrong_id {
                self.reg.lookup_id_mismatch(subject)
            } else {
                error
            });
        }
        // A valid reply is registry evidence even if this plan is stale or
        // its original receipt names a different GUID. Guard only the fields
        // the lookup itself disclosed, before merging either source.
        let pending = LiveComparison::arm(
            self,
            &binding,
            Some(found.version),
            &pin,
            WriterEvidence {
                kind: Some(found.schema_type),
                text: Some(&found.schema),
                references: Some(&found.references),
            },
            ReplyFence::Lookup(revision.filter(|_| !wrong_id)),
            &destination,
        );
        if wrong_id {
            // The row is evidence for its own ID and slot, not for the
            // registered ID. It cannot supply the receipt's version.
            self.check_lookup_reply(&binding, None, registered)?;
            return Err(self.reg.lookup_id_mismatch(subject));
        }
        let pending = pending?;
        self.check_lookup_reply(&binding, Some(found.version), registered)?;
        if let Some(r) = registered {
            // A fresh lookup plan must not relax the original import contract.
            pin.standalone &= r.submitted.writer.standalone();
            // A previous lookup may have established a GUID even when
            // neither the original POST nor a fresh ID GET supplies it.
            if let Some(DependencyWatch::Writer { evidence, .. }) = &r.current().owner
                && let Some(guid) = evidence.known
            {
                pin.merge_guid(guid, &destination)?;
            }
            pin.guid(r.guid.as_deref(), &destination)?;
        }
        let verified = self
            .verify(&binding, pin, schema, pending, &destination)
            .await;
        // Verification can itself dispute the accepted ID. Report that
        // contradiction even when the lookup also named a version.
        if verified.is_err()
            && let Some(proof) = registered
        {
            self.reg
                .check_id_undisputed(&(subject.context.clone(), proof.id))?;
        }
        let verified = verified?;
        if let Some(proof) = registered {
            // The first ID spelling (or the lookup itself) can require
            // imports only after dispatch. Keep the closure verified here,
            // not the cold watches invalidated by our own child GETs.
            let original = &proof.submitted;
            if original.cold_avro() && !has_cold(&self.incomplete) {
                if !verified.matches(&subject.context, original.writer.binding()) {
                    return Err(RegistryError::WriterConflict(subject.qualified()));
                }
                proof.retain(self, verified)?;
            }
            let key = (subject.context.clone(), proof.id);
            self.reg
                .check_receipt_writer(&key, &proof.current().writer, true)
                .map_err(stale_pin)?;
        }
        Ok(found)
    }

    async fn verify(
        &mut self,
        binding: &VersionBinding<'_>,
        mut pin: Pin,
        schema: &NewSchema,
        mut pending: LiveComparison<'_>,
        destination: &str,
    ) -> Result<TypedWriter, RegistryError> {
        let subject = binding.subject;
        let version = pending.version;
        if let Some(previous) = version.and_then(|v| self.pins.get(&(subject.clone(), v)))
            && previous.text == pin.text
            && previous.kind == pin.kind
            && same_bindings(&subject.context, &pin.references, &previous.references)
        {
            pin.normalized.clone_from(&previous.normalized);
        }
        let reported = &pending.reported;
        let reported_guid = pending.guid;
        let mut observed = pending.observed.take();
        let numeric = pending.numeric.take();
        if pending
            .numeric_guid
            .zip(pin.guid)
            .is_some_and(|(a, b)| a != b)
            || pending.disclosure == Disclosure::Conflict
        {
            return Err(RegistryError::WriterConflict(destination.into()));
        }
        if let (Some(number), Some(prior)) = (version, observed.as_mut()) {
            pin.standalone &= prior.scope != JsonScope::Portable;
            // Revoke only a contradiction between registry observations.
            // A request differing from two agreeing replies is not evidence
            // against an already prepared writer.
            if prior.id != pin.id {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            let against_slot = reported.compare(
                &subject.context,
                (prior.schema_type, &prior.schema, &prior.references),
            );
            if prior.guid.zip(pin.guid).is_some_and(|(a, b)| a != b)
                || against_slot == Disclosure::Conflict
            {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            if prior.schema_type == SchemaType::Json {
                // An omitted writer is the caller's text, not a second registry
                // document. A real slash rewrite affects every existing parent,
                // even if this lookup cannot be published as a portable pin.
                if let Some(text) = reported.text
                    && prior.schema.as_ref() != text
                {
                    let scope = Pin::compare_json(&prior.schema, text, destination)?;
                    if scope == JsonScope::StandaloneOnly {
                        binding.restrict_to_root(number);
                        prior.scope = scope;
                    }
                }
                if !pin.standalone && prior.scope == JsonScope::StandaloneOnly {
                    return Err(RegistryError::WriterConflict(destination.into()));
                }
            }
            pin.guid = pin.guid.or(prior.guid);
        }
        // Even a versionless leaf receipt must not outlive its ID. Never
        // publish an inferred numeric GUID as a version observation.
        let (guid, watch) =
            self.reg
                .watch_writer_guid(&subject.context, pin.id, pin.guid, &mut self.proof)?;
        pin.guid = guid;
        self.owner = Some(watch);
        let response = reported.binding(schema);
        // Whether the registry itself disclosed the whole writer, not the caller.
        let disclosed = reported.text.is_some()
            && (reported.kind.is_some() || response.0 == SchemaType::Avro)
            && (reported.references.is_some() || response.2.is_empty());
        let scope = JsonScope::for_post(
            pin.kind,
            pin.standalone,
            &pin.text,
            response.1,
            observed.as_ref(),
        );
        pin.scope = scope;
        let known = [
            observed.as_ref().map(|prior| {
                (
                    prior.schema_type,
                    prior.schema.as_ref(),
                    prior.references.as_ref(),
                )
            }),
            numeric.as_ref().map(NumericWriter::binding),
        ];
        if let Err(error) = self
            .check_submission(binding, version, &mut pin, known, response, destination)
            .await
        {
            return Err(pending.rejected(self, schema, error).await);
        }
        self.check(binding, version)?;
        let typed = TypedWriter::new(
            (pin.kind, &pin.text, &pin.references),
            self.imports.clone(),
            pin.standalone,
        );
        // Resolving imports can race the first ID GET. That fills an empty
        // numeric slot without changing its lease. Check the new document
        // before publishing a version, using the same imports as the POST.
        if let Err(error) = self.reg.check_receipt_writer(&pending.key, &typed, false) {
            return Err(pending.rejected(self, schema, error).await);
        }
        if numeric.is_some() {
            pending.id_alias = Some(Disclosure::Compatible);
        }
        if observed.is_some() {
            pending.slot_alias = Some(Disclosure::Compatible);
        }
        // A POST can be the first claim for this GUID, including a partial
        // receipt. Compare the validated submission without certifying it.
        if let Some(owner) = &mut self.owner {
            owner.attach_global(&subject.context, typed.clone())?;
        }
        self.check(binding, version)?;
        let writer = disclosed
            .then(|| Fingerprint::new(&subject.context, response.0, response.1, response.2))
            .transpose()?;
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
                writer,
                submitted: reported.text.is_none(),
                scope,
            };
            // An ID and version alone prove nothing about the stored $ref.
            // Reuse a known document, never a previous submitted fallback.
            let need_document = post.scope == JsonScope::Portable && post.submitted;
            let version_guid =
                binding.publish_post(self.reg, number, observed.as_ref(), post, &mut self.proof)?;
            pin.guid = version_guid.get().copied();
            pin.publication.clone_from(&self.proof.root);
            self.check(binding, version)?;
            let read_back =
                need_document && binding.needs_readback(number).map_err(reference_error)?;
            if read_back {
                let stored = self
                    .reg
                    .fetch_version(
                        binding,
                        Version::Number(number),
                        VersionRead::Stored(&mut ReferenceBudget::default()),
                    )
                    .await
                    .map_err(reference_error)?;
                self.check(binding, version)?;
                pin.guid(stored.guid.as_deref(), destination)?;
            }
            // A read-back or concurrent verification may add a GUID.
            if pin.guid.zip(checked_guid).is_some_and(|(a, b)| a != b) {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
            pin.guid = pin.guid.or(checked_guid);
            // Compatible version reads can fill this cell in place without
            // revoking the publication. Keep the exact cell through recovery.
            if let Some(DependencyWatch::Writer {
                evidence, checked, ..
            }) = &mut self.owner
            {
                evidence.version = Some(version_guid);
                evidence.known = pin.guid;
                *checked = pin.guid;
            }
            if pin.guid != checked_guid {
                let extra = self.compare_plan(subject, version, &mut pin, destination)?;
                if !extra.is_empty() {
                    let refs = self.resolve(&pin.references, &subject.context).await?;
                    self.check(binding, version)?;
                    pin.normalized =
                        pin.compile(&refs, extra.iter().map(|p| p.text.as_str()), destination)?;
                }
            }
            if (read_back || pin.guid != checked_guid)
                && let Err(error) = self.reg.check_receipt_writer(&pending.key, &typed, false)
            {
                return Err(pending.rejected(self, schema, error).await);
            }
        }
        self.check(binding, version)?;
        pending.finished = true;
        self.remember(subject, version, pin);
        Ok(typed)
    }

    // Validate the effective response and the submission against every known
    // writer. A failed submission alone does not dispute the provider's pin.
    async fn check_submission(
        &mut self,
        binding: &VersionBinding<'_>,
        version: Option<i32>,
        pin: &mut Pin,
        observations: [Option<Binding<'_>>; 2],
        response: Binding<'_>,
        destination: &str,
    ) -> Result<(), RegistryError> {
        let subject = binding.subject;
        let mut texts = HashSet::new();
        for known in observations.into_iter().flatten() {
            if pin.needs_compile(&subject.context, known, destination)? {
                texts.insert(known.1);
            }
        }
        let earlier = self.compare_plan(subject, version, pin, destination)?;
        texts.extend(earlier.iter().map(|p| p.text.as_str()));
        if pin.needs_compile(&subject.context, response, destination)? {
            texts.insert(response.1);
        }
        // A GUID GET may be the only normalized response, even when both
        // the numeric reply and the lookup repeat the submitted spelling.
        let mut resolve = !texts.is_empty();
        if pin.kind == SchemaType::Avro
            && let Some(guid) = pin.guid
            && has_cold(&self.incomplete)
        {
            let writer = TypedWriter::new(
                (pin.kind, &pin.text, &pin.references),
                self.imports.clone(),
                pin.standalone,
            );
            resolve |= self.reg.cold_guid_alias(&subject.context, &writer, guid)?;
        }
        if resolve {
            let refs = self.resolve(&pin.references, &subject.context).await?;
            self.check(binding, version)?;
            // A dependency GET can be the first observation of this ID or
            // GUID. Check the root against those writers before publication.
            let dependencies = self.compare_plan(subject, version, pin, destination)?;
            texts.extend(dependencies.iter().map(|p| p.text.as_str()));
            pin.normalized = pin.compile(&refs, texts, destination)?;
        }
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
        {
            previous
                .publication
                .as_ref()
                .expect("verified version")
                .check()
                .map_err(stale_pin)?;
            if previous.id != pin.id {
                return Err(RegistryError::WriterConflict(destination.into()));
            }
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

    // Attach once per actual version, even if it has several import names.
    // Compatible late evidence replaces the watch but not its pinned graph.
    fn attach_imports(&mut self) -> Result<(), RegistryError> {
        for dep in self.imports.iter() {
            let key = (dep.subject.clone(), dep.info.version);
            if let Some(watch @ DependencyWatch::Writer { global: None, .. }) =
                self.incomplete.get_mut(&key)
            {
                let typed = TypedWriter::dependency(dep, &self.imports);
                watch.attach_global(&dep.subject.context, typed)?;
            }
        }
        Ok(())
    }

    // Reconstruct the compiler's postorder using this plan's documents,
    // including verified POSTs that must not satisfy a GET. A cold child
    // leaves no complete closure; only a caller allowed to read can fill it.
    fn pinned_references(
        &self,
        refs: &[Reference],
        context: &str,
    ) -> Result<(Vec<ResolvedReference>, bool), RegistryError> {
        let mut walk = ReferenceWalk::default();
        // Existing plan pins already paid for their documents. Separately
        // bound the text used to compile this row (including filename aliases).
        let mut text = ReferenceBudget::default();
        let mut complete = true;
        let mut seen = HashSet::new();
        let mut docs = Vec::new();
        walk.expand(refs, context, 0)?;
        while let Some((r, owner, depth, document)) = walk.stack.pop() {
            let subject = Subject::parse(&r.subject, Some(&owner));
            if let Some(info) = document {
                docs.push(ResolvedReference {
                    name: r.name,
                    subject,
                    info,
                });
                continue;
            }
            let key = (subject.qualified(), r.version);
            let first = walk.enter(&key, depth)?;
            let Some(pin) = self.pins.get(&(subject.clone(), r.version)) else {
                complete = false;
                continue;
            };
            pin.publication
                .as_ref()
                .expect("verified version")
                .check()
                .map_err(stale_pin)?;
            let alias = (pin.kind != SchemaType::Avro).then(|| r.name.clone());
            if !seen.insert((key, alias)) {
                continue;
            }
            text.charge(0, pin.document_len())?;
            let info = pin.document.get_or_init(|| {
                compiler_document(
                    &subject,
                    r.version,
                    pin.id,
                    pin.guid,
                    (pin.kind, &pin.text, &pin.references),
                )
            });
            walk.stack.push((r, owner, depth, Some(info.clone())));
            if first {
                walk.expand(&info.references, &subject.context, depth + 1)?;
            }
        }
        Ok((docs, complete))
    }

    async fn resolve(
        &mut self,
        refs: &[Reference],
        context: &str,
    ) -> Result<Vec<ResolvedReference>, RegistryError> {
        let (docs, proof) = self
            .reg
            .resolve_tracking(refs, context, self.recovery.as_deref())
            .await
            .map_err(reference_error)?;
        self.proof.extend(proof);
        // This walk may itself have filled an unknown dependency. Keep its
        // original structural token and reconcile the newly read identities.
        self.proof.check().map_err(stale_pin)?;
        self.check_dependencies(&docs)?;
        // Every version and numeric lease is now in the complete proof.
        // Ensure none replaced a generation seen before the interruption.
        if let Some(progress) = &self.recovery {
            lock(progress).pins.check().map_err(stale_pin)?;
        }
        self.check_proof()?;
        Ok(docs)
    }

    /// Record an already resolved dependency closure (a prepared file's) in
    /// this plan, after checking its proof still holds.
    pub(crate) fn seed(&mut self, docs: &[ResolvedReference]) -> Result<(), RegistryError> {
        self.check_proof()?;
        self.check_dependencies(docs)?;
        self.check_proof()
    }

    // A fully resolved postorder, including cache hits.
    fn check_dependencies(&mut self, docs: &[ResolvedReference]) -> Result<(), RegistryError> {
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
            pin.document = OnceLock::from(info.clone());
            let binding = self.reg.version_binding(&dep.subject)?;
            let evidence = binding
                .capture_dependency(
                    self.reg,
                    info.version,
                    &mut self.proof,
                    &mut self.incomplete,
                )?
                .ok_or_else(|| RegistryError::WriterConflict(name.clone()))?;
            if !self.check_dependency(
                &dep.subject,
                info.version,
                pin,
                evidence,
                Some((dep, &docs[..i])),
            )? {
                return Err(RegistryError::WriterConflict(name));
            }
        }
        self.imports = docs.into();
        self.attach_imports()
    }

    // Both resolved files and known client history establish the same
    // local ID and global GUID constraints. Latest may supply an omitted GUID.
    fn check_dependency(
        &mut self,
        subject: &Subject,
        version: i32,
        mut pin: Pin,
        evidence: DependencyEvidence,
        resolved: Option<(&ResolvedReference, &[ResolvedReference])>,
    ) -> Result<bool, RegistryError> {
        let name = format!("{subject}@{version}");
        if evidence.id != pin.id || evidence.guid.zip(pin.guid).is_some_and(|(a, b)| a != b) {
            return Err(RegistryError::WriterConflict(name));
        }
        pin.guid = pin.guid.or(evidence.guid);
        // A previous row may have published this same pin as a root, but
        // a normalized numeric alias must now work under its parent's URI.
        pin.standalone = false;
        pin.publication = Some(evidence.publication);
        let earlier = self.compare_plan(subject, Some(version), &mut pin, &name)?;
        let alias = evidence
            .numeric_alias
            .as_ref()
            .map(|writer| pin.numeric_alias(&subject.context, writer))
            .transpose()?
            .flatten();
        if !earlier.is_empty() || alias.is_some() {
            let refs = if let Some((dep, prior)) = resolved {
                closure(dep, prior)
            } else {
                // Use the document pinned by the same walk as its children,
                // not the submission or a later disclosure on this node alone.
                let Some(document) = pin.document.get() else {
                    return Ok(false);
                };
                // A newly discovered external alias needs its actual subtree,
                // not just POSTs preflight skipped for a different version.
                if !earlier.is_empty()
                    && !document.references.is_empty()
                    && !self.pins.contains_key(&(subject.clone(), version))
                {
                    return Ok(false);
                }
                let (docs, true) =
                    self.pinned_references(&document.references, &subject.context)?
                else {
                    return Ok(false);
                };
                docs
            };
            let texts = earlier.iter().map(|p| p.text.as_str()).chain(alias);
            pin.normalized = pin.compile(&refs, texts, &name)?;
        }
        self.remember(subject, Some(version), pin);
        Ok(true)
    }
}

enum ReplyFence<'a> {
    Registration(&'a mutation::PendingNumeric),
    Lookup(Option<u64>),
}

// A failed or interrupted submission says nothing about the registry. Keep
// the actual reply across every await, including diagnostic comparisons,
// and reconcile it with the still-current ID and version on every exit.
struct LiveComparison<'a> {
    reg: &'a RegistryClient,
    request: &'a VersionRequest,
    version: Option<i32>,
    claim: Option<Weak<()>>,
    key: LocalId,
    revision: Option<u64>,
    reported: WriterEvidence<'a>,
    observed: Option<VersionObservation>,
    numeric: Option<NumericWriter>,
    numeric_guid: Option<Uuid>,
    disclosure: Disclosure,
    guid: Option<Uuid>,
    recovery: Option<Arc<Mutex<RecoveryProgress>>>,
    slot_alias: Option<Disclosure>,
    id_alias: Option<Disclosure>,
    finished: bool,
}

impl<'a> LiveComparison<'a> {
    fn arm(
        plan: &WriterChecks<'a>,
        binding: &'a VersionBinding<'_>,
        version: Option<i32>,
        pin: &Pin,
        reported: WriterEvidence<'a>,
        fence: ReplyFence<'_>,
        destination: &str,
    ) -> Result<Self, RegistryError> {
        let mut pending = Self {
            reg: plan.reg,
            request: &binding.request,
            version,
            claim: None,
            key: (binding.subject.context.clone(), pin.id),
            revision: None,
            reported,
            observed: None,
            numeric: None,
            numeric_guid: None,
            disclosure: Disclosure::Compatible,
            guid: pin.guid,
            recovery: match fence {
                ReplyFence::Lookup(Some(_)) => plan.recovery.clone(),
                _ => None,
            },
            slot_alias: None,
            id_alias: None,
            finished: false,
        };
        // A stale slot must not hide a numeric contradiction, or vice versa.
        let slot: Result<(), RegistryError> = version.map_or(Ok(()), |number| {
            (pending.observed, pending.claim) = binding.observed(number)?.unzip();
            Ok(())
        });
        {
            let mut known = lock(&pending.reg.protected_inputs);
            let revision = known.revision(&pending.key);
            match fence {
                ReplyFence::Registration(post) if !post.handoff(revision) => {
                    return Err(RegistryError::WriterConflict(destination.into()));
                }
                ReplyFence::Lookup(Some(prior)) if prior != revision => {
                    return Err(stale_id(pin.id));
                }
                _ => {}
            }
            // Guard even an empty cache: its first publication leaves the
            // revision unchanged while the reply is being verified.
            pending.revision = Some(revision);
            let (numeric, guid, disclosure) = known.post_numeric(&pending.key, &pending.reported);
            if guid.zip(pin.guid).is_none_or(|(a, b)| a == b) && disclosure != Disclosure::Conflict
            {
                known.note_post(
                    &pending.key,
                    pin.guid.or(guid),
                    &pending.reported,
                    disclosure,
                );
            }
            (pending.numeric, pending.numeric_guid, pending.disclosure) =
                (numeric, guid, disclosure);
        }
        slot?;
        Ok(pending)
    }

    fn current(&self, versions: &VersionStore, n: i32) -> bool {
        self.request.current(versions, n)
            && self.claim.as_ref().is_none_or(|claim| {
                versions
                    .entries
                    .get(&n)
                    .is_some_and(|entry| claim.ptr_eq(&Arc::downgrade(&entry.claim)))
            })
    }

    fn observed_slot(&self) -> Option<(VersionObservation, Weak<()>)> {
        let n = self.version?;
        let versions = lock(&self.request.versions);
        let entry = versions.entries.get(&n)?;
        (self.current(&versions, n) && entry.agrees(self.key.1, self.guid))
            .then(|| (entry.observed(), Arc::downgrade(&entry.claim)))
    }

    fn slot_binding(prior: &VersionObservation) -> Binding<'_> {
        (prior.schema_type, &prior.schema, &prior.references)
    }

    fn prove_winner_alias<'r>(
        &self,
        prior: &VersionObservation,
        winner: &'r Receipt,
    ) -> Option<ReceiptFence<'r>> {
        let (Some(kind), Some(text), Some(references)) = (
            self.reported.kind,
            self.reported.text,
            self.reported.references,
        ) else {
            return None;
        };
        // Both disclosed spellings must agree under the winner's pinned
        // imports. Do not fetch imports or hold cache locks while compiling.
        let context = &self.key.0;
        if !winner.writer.matches(context, Self::slot_binding(prior))
            || !winner.writer.matches(context, (kind, text, references))
        {
            return None;
        }
        winner.checked_fence(self.reg)
    }

    async fn rejected(
        &mut self,
        plan: &WriterChecks<'_>,
        schema: &NewSchema,
        error: RegistryError,
    ) -> RegistryError {
        // Never repeat a failed import request just to diagnose the failure.
        if !matches!(
            error,
            RegistryError::WriterConflict(_) | RegistryError::WriterCompilation(_)
        ) {
            return error;
        }
        let context = &self.key.0;
        if let Some((prior, claim)) = self.observed_slot() {
            self.claim = Some(claim);
            let other = Self::slot_binding(&prior);
            if self.reported.compare(context, other) == Disclosure::Unverified {
                self.slot_alias = Some(
                    self.reported
                        .compare_alias(plan, context, other, schema)
                        .await,
                );
            }
        }
        let current = {
            let known = lock(&self.reg.protected_inputs);
            if self.revision != Some(known.revision(&self.key))
                || matches!(
                    self.slot_alias,
                    Some(Disclosure::Conflict | Disclosure::Unverified)
                )
            {
                return error;
            }
            known.comparison_writer(&self.key)
        };
        if let Some(other) = current.as_ref().map(NumericWriter::binding)
            && self.reported.compare(context, other) == Disclosure::Unverified
        {
            self.id_alias = Some(
                self.reported
                    .compare_alias(plan, context, other, schema)
                    .await,
            );
        }
        error
    }
}

impl Drop for LiveComparison<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Inspect the slot under the same lock used for cleanup. Only an
        // unverified alias with a winning receipt needs an unlocked check.
        // Recovery observes dependencies in progress -> versions lock order.
        let mut progress = self.recovery.as_ref().map(|p| lock(p));
        let winner = progress.as_ref().and_then(|p| p.winner.clone());
        let mut versions = self.version.map(|_| lock(&self.request.versions));
        let mut compared = None;
        let inputs = &self.reg.protected_inputs;
        let (number, slot, changed_id, mut known) = 'compare: loop {
            let (number, mut slot, changed_id) = 'slot: {
                let number = self.version.filter(|&n| {
                    versions
                        .as_ref()
                        .is_some_and(|store| self.current(store, n))
                });
                let Some(entry) = number.and_then(|n| versions.as_mut()?.entries.get_mut(&n))
                else {
                    break 'slot (number, Disclosure::Compatible, false);
                };
                if entry.id != self.key.1 {
                    break 'slot (number, Disclosure::Compatible, true);
                }
                if !entry.agrees(self.key.1, self.guid) {
                    break 'slot (number, Disclosure::Conflict, false);
                }
                let prior = entry.observed();
                let mut slot = self
                    .reported
                    .compare(&self.key.0, Self::slot_binding(&prior));
                if slot == Disclosure::Unverified {
                    slot = self.slot_alias.unwrap_or(slot);
                }
                if slot == Disclosure::Unverified
                    && compared.is_none()
                    && let Some(winner) = &winner
                {
                    self.claim = Some(Arc::downgrade(&entry.claim));
                    drop(versions);
                    drop(progress.take());
                    let fence = self.prove_winner_alias(&prior, winner);
                    #[cfg(test)]
                    if fence.is_some() {
                        reply_tests::after_winner_check(reply_tests::WinnerCheck::Slot);
                    }
                    // Changes under the same Avro claim already proved writer
                    // equivalence. Keep either verdict across those changes;
                    // current() excludes a replaced claim on the next pass.
                    compared = Some(fence);
                    versions = Some(lock(&self.request.versions));
                    continue 'compare;
                }
                if slot == Disclosure::StandaloneOnly {
                    entry.set_scope(JsonScope::StandaloneOnly);
                }
                (number, slot, false)
            };
            let known = lock(inputs);
            if slot == Disclosure::Unverified
                && let Some(fence) = compared.as_ref().and_then(Option::as_ref)
            {
                match fence.status(&known) {
                    FenceStatus::Current => slot = Disclosure::Compatible,
                    FenceStatus::Changed => {
                        // The comparison still applies to this claim, but
                        // its dependencies must be checked on the new evidence.
                        let receipt = fence.receipt;
                        drop(known);
                        drop(versions);
                        compared = Some(receipt.checked_fence(self.reg));
                        #[cfg(test)]
                        if compared.as_ref().is_some_and(Option::is_some) {
                            reply_tests::after_winner_check(reply_tests::WinnerCheck::Slot);
                        }
                        versions = Some(lock(&self.request.versions));
                        continue 'compare;
                    }
                    FenceStatus::Stale => {}
                }
            }
            break (number, slot, changed_id, known);
        };
        let mut id = Disclosure::Compatible;
        if let Some(revision) = self.revision
            && known.revision(&self.key) == revision
        {
            let (_, guid, numeric) = known.post_numeric(&self.key, &self.reported);
            let guid_conflict = guid.zip(self.guid).is_some_and(|(a, b)| a != b);
            id = if guid_conflict || slot == Disclosure::Conflict {
                Disclosure::Conflict
            } else if numeric == Disclosure::Unverified {
                self.id_alias.unwrap_or(numeric)
            } else {
                numeric
            };
            match id {
                // A verified numeric GUID can be contradicted without an
                // ID document. A numbered claim alone is not numeric proof.
                Disclosure::Conflict if guid_conflict => known.invalidate_numeric(&self.key),
                Disclosure::Conflict => known.dispute_numeric(&self.key, revision),
                Disclosure::Unverified if self.recovery.is_none() => {
                    known.expire_numeric(&self.key);
                }
                Disclosure::StandaloneOnly => {
                    known.note_post(&self.key, self.guid.or(guid), &self.reported, id)
                }
                _ => {}
            }
        }
        if let Some((versions, n)) = versions.as_mut().zip(number) {
            if changed_id || id == Disclosure::Conflict || slot == Disclosure::Conflict {
                versions.invalidate(n, VersionChange::ConflictingPost);
            } else if slot == Disclosure::Unverified {
                versions.invalidate(n, VersionChange::ConflictingGets);
            }
        }
        drop(known);
        drop(versions);
        drop(progress);
        if id == Disclosure::Unverified
            && let (Some(progress), Some(revision)) = (&self.recovery, self.revision)
        {
            RecoveryProgress::expire(
                progress,
                self.reg,
                &self.key,
                revision,
                &self.reported,
                self.guid,
            );
        }
    }
}

impl WriterEvidence<'_> {
    // Only the registry document's own bindings can establish equivalence.
    // A missing child or an unparseable spelling proves neither outcome.
    async fn compare_alias(
        &self,
        plan: &WriterChecks<'_>,
        context: &str,
        (kind, old, bindings): Binding<'_>,
        schema: &NewSchema,
    ) -> Disclosure {
        let recovery = plan
            .recovery
            .as_deref()
            .filter(|_| same_bindings(context, bindings, &schema.references));
        if kind != SchemaType::Json
            && let Some(text) = self.text
            && let Ok((refs, proof)) = plan.reg.resolve_tracking(bindings, context, recovery).await
            && let Ok(before) = Compiled::compile(kind, old, &refs, "writer")
            && let Ok(after) = Compiled::compile(kind, text, &refs, "writer")
            && proof.check().is_ok()
        {
            if before.same_writer(&after) {
                Disclosure::Compatible
            } else {
                Disclosure::Conflict
            }
        } else {
            Disclosure::Unverified
        }
    }
}

// Compiler input only. A verified POST or a submitted fallback never
// satisfies a GET, even when the schema text is identical.
fn compiler_document(
    subject: &Subject,
    version: i32,
    id: i32,
    guid: Option<Uuid>,
    (schema_type, text, references): Binding<'_>,
) -> Arc<SubjectVersionInfo> {
    Arc::new(SubjectVersionInfo {
        subject: subject.qualified(),
        version,
        id,
        guid: guid.map(|g| g.to_string()),
        schema_type,
        schema: text.into(),
        references: references.to_vec(),
        metadata: None,
        rule_set: None,
        deleted: false,
    })
}

impl DependencyWriter {
    pub(super) fn binding(&self) -> Binding<'_> {
        match self {
            Self::Get(info, _) => (info.schema_type, &info.schema, &info.references),
            Self::Post(post) => (post.schema_type, &post.schema, &post.references),
        }
    }

    fn document(
        &self,
        subject: &Subject,
        version: i32,
        guid: Option<Uuid>,
    ) -> Arc<SubjectVersionInfo> {
        match self {
            Self::Get(info, _) => info.clone(),
            Self::Post(post) => compiler_document(subject, version, post.id, guid, self.binding()),
        }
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
            document: OnceLock::new(),
            normalized: None,
        }
    }

    // False means the caller needs a new pin: a compatible GET or a more
    // complete POST superseded this input without replacing the publication.
    fn attach_document(&self, subject: &Subject, version: i32, writer: &DependencyWriter) -> bool {
        let info = self
            .document
            .get_or_init(|| writer.document(subject, version, self.guid));
        match writer {
            DependencyWriter::Get(get, _) => Arc::ptr_eq(info, get),
            DependencyWriter::Post(post) => {
                info.schema == post.schema.as_ref() && info.references == post.references.as_ref()
            }
        }
    }

    // A verified alias can keep the submitted spelling in text while the
    // compiler receives the registry's longer (or shorter) document.
    fn document_len(&self) -> usize {
        self.document
            .get()
            .map_or(self.text.len(), |info| info.schema.len())
    }

    fn guid(&mut self, guid: Option<&str>, destination: &str) -> Result<(), RegistryError> {
        if let Some(guid) = guid {
            let guid = Uuid::parse_str(guid).map_err(|_| {
                RegistryError::WriterConflict(format!("{destination} (invalid schema GUID)"))
            })?;
            self.merge_guid(guid, destination)?;
        }
        Ok(())
    }

    fn merge_guid(&mut self, guid: Uuid, destination: &str) -> Result<(), RegistryError> {
        if *self.guid.get_or_insert(guid) != guid {
            return Err(RegistryError::WriterConflict(destination.into()));
        }
        Ok(())
    }

    fn numeric_alias<'a>(
        &self,
        context: &str,
        numeric: &'a NumericWriter,
    ) -> Result<Option<&'a str>, RegistryError> {
        let binding = numeric.binding();
        Ok(self
            .needs_compile(context, binding, &format!("schema ID {}", self.id))?
            .then_some(binding.1))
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
        if text == self.text || self.normalized.as_deref() == Some(text) {
            return Ok(false);
        }
        match self.kind {
            SchemaType::Protobuf => Ok(true),
            SchemaType::Avro => {
                Ok(Self::parse(&self.text, destination)? != Self::parse(text, destination)?)
            }
            SchemaType::Json => match Self::compare_json(&self.text, text, destination)? {
                JsonScope::StandaloneOnly if !self.standalone => {
                    Err(RegistryError::WriterConflict(destination.into()))
                }
                _ => Ok(false),
            },
        }
    }

    fn parse(text: &str, destination: &str) -> Result<Value, RegistryError> {
        serde_json::from_str(text).map_err(|_| RegistryError::WriterCompilation(destination.into()))
    }

    fn compare_json(
        original: &str,
        text: &str,
        destination: &str,
    ) -> Result<JsonScope, RegistryError> {
        let before = Self::parse(original, destination)?;
        let after = Self::parse(text, destination)?;
        if before == after {
            Ok(JsonScope::Any)
        } else if crate::json_schema::same_writer(&before, &after) {
            Ok(JsonScope::StandaloneOnly)
        } else {
            Err(RegistryError::WriterConflict(destination.into()))
        }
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
    binding: &VersionBinding<'_>,
    check: &GetComparison,
    info: &SubjectVersionInfo,
) -> Result<VersionProof, RegistryError> {
    let subject = binding.subject;
    // Revoke only a contradicted writer, not one with an unreadable child.
    let dispute = |error: RegistryError| {
        if matches!(error, RegistryError::WriterConflict(_)) {
            reg.dispute_get(&binding.request, subject, check, info)
        } else {
            error
        }
    };
    let Some(pin) = pending_comparison(&check.prior, subject, info, true).map_err(dispute)? else {
        return Ok(VersionProof::default());
    };
    let (refs, proof) = reg
        .resolve_tracked(&info.references, &subject.context)
        .await
        .map_err(reference_error)?;
    let comparison = pin.compile(
        &refs,
        [info.schema.as_str()],
        &format!("{subject}@{}", info.version),
    );
    proof.check()?;
    comparison.map_err(dispute)?;
    Ok(proof)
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
pub(super) fn closure(
    dep: &ResolvedReference,
    preceding: &[ResolvedReference],
) -> Vec<ResolvedReference> {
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
    check_pins(refs).map_err(|message| RegistryError::Config(message.into()))?;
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

// Version tokens only produce local, redaction-safe errors. Keep the exact
// failed URL, but never let optional recovery treat it as an unavailable GET.
fn stale_pin(source: RegistryError) -> RegistryError {
    RegistryError::WriterReference(Box::new(source))
}

fn stale_id(id: i32) -> RegistryError {
    stale_pin(RegistryError::WriterConflict(format!("schema ID {id}")))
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

#[cfg(test)]
mod reply_tests;

#[cfg(test)]
#[tokio::test]
async fn known_closure_charges_the_nested_binding_at_the_byte_boundary() {
    use kaf_testkit::registry::{route, serve};

    let server = serve(vec![route(
        "POST",
        "/subjects/b/versions",
        200,
        r#"{"id":7,"version":1,"schemaType":"JSON","schema":"{\"$ref\":\"urn:shop:a\"}"}"#,
    )])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let mut plan = reg.writer_checks();
    let mut middle = NewSchema::new(SchemaType::Json, r#"{"$ref":"urn:shop:a"}"#);
    middle.references.push(Reference {
        name: "urn:shop:a".into(),
        subject: "a".into(),
        version: 1,
    });
    plan.register(&Subject::new("b"), &middle, false)
        .await
        .unwrap();

    // Each edge adds a one-byte owner context and a one-byte subject.
    // Use preflight directly to avoid sending an 8 MiB alias over HTTP.
    let fixed = 2 + 2 + middle.schema.len() + "urn:shop:a".len() + "urn:shop:".len();
    let parent = |extra| {
        let name = format!("urn:shop:{}", "x".repeat(8 * 1024 * 1024 - fixed + extra));
        let mut schema = NewSchema::new(SchemaType::Json, format!(r#"{{"$ref":"{name}"}}"#));
        schema.references.push(Reference {
            name,
            subject: "b".into(),
            version: 1,
        });
        schema
    };
    let root = Subject::new("parent");
    plan.preflight(&root, &parent(0)).await.unwrap();
    let err = plan.preflight(&root, &parent(1)).await.unwrap_err();
    assert!(
        matches!(&err, RegistryError::WriterReference(inner)
        if matches!(inner.as_ref(), RegistryError::ReferenceLimit)),
        "{err:?}"
    );
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 1);
}
