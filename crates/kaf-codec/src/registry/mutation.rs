//! Fencing and cancellation for Schema Registry mutations. Keep the retry
//! loop caller-owned; only an already-issued HTTP exchange can outlive it.

use super::*;

pub(super) type DeleteGates = Arc<Mutex<HashMap<String, DeleteGate>>>;
type Generations = Arc<Mutex<HashMap<String, SubjectGeneration>>>;

/// Whether a failed DELETE may have changed the registry. A refusal can
/// itself report a missing target; see the registry code on the source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteDisposition {
    /// The failing attempt was not sent (including queue or OAuth expiry).
    NotSent,
    /// The registry definitively rejected the request.
    Refused,
    /// The registry may have applied the deletion. Inspect before retrying.
    Uncertain,
}

/// The original registry error and the disposition of the failed attempt.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct DeleteError {
    pub disposition: DeleteDisposition,
    pub source: RegistryError,
}

impl DeleteError {
    fn not_sent(source: RegistryError) -> Self {
        Self {
            disposition: DeleteDisposition::NotSent,
            source,
        }
    }
}

// DELETEs for the same subject must stay ordered even when one detaches
// its generation. Readers and registrations never take this gate.
#[derive(Default)]
pub(super) struct DeleteGate {
    mutex: Arc<tokio::sync::Mutex<()>>,
    users: usize,
    #[cfg(test)]
    partial_body: Arc<tokio::sync::Notify>,
}

pub(super) struct DeleteGuard {
    gates: DeleteGates,
    versions: Generations,
    subjects_revision: Arc<AtomicU64>,
    name: String,
    permit: Option<tokio::sync::OwnedMutexGuard<()>>,
    target: Option<Version>,
    disposition: Mutex<DeleteDisposition>,
    /// Status of a refusal, known from its headers before any body arrives.
    refusal: Mutex<Option<StatusCode>>,
    started: Instant,
    deadline: Option<tokio::time::Instant>,
    #[cfg(test)]
    exited: Arc<tokio::sync::Notify>,
}

impl DeleteGuard {
    fn error(&self, source: RegistryError) -> DeleteError {
        DeleteError {
            disposition: *lock(&self.disposition),
            source,
        }
    }

    fn requested(&self) -> Option<i32> {
        match self.target {
            Some(Version::Number(number)) => Some(number),
            _ => None,
        }
    }

    fn cancelled(&self) {
        // A 404 is already a refusal, but its body can still prove that
        // some version (or the entire subject) disappeared.
        if *lock(&self.disposition) == DeleteDisposition::Uncertain {
            self.invalidate(self.requested(), None);
        }
    }

    fn complete(&self, reply: &MutationReply) {
        if refused(reply) {
            match reply {
                Err(_) => *lock(&self.disposition) = DeleteDisposition::NotSent,
                Ok((resp, Some(Ok(bytes)))) if resp.status() == StatusCode::NOT_FOUND => {
                    match api_error_code(bytes) {
                        Some(40401 | 40404) => self.invalidate(None, None),
                        Some(40402 | 40406) => self.invalidate(self.requested(), None),
                        _ => {}
                    }
                }
                _ => {}
            }
            return;
        }
        // A valid latest receipt identifies the affected version. If a
        // numbered receipt disagrees, neither number is safe to reuse.
        let reported = match reply {
            Ok((resp, Some(Ok(body)))) if self.target.is_some() && resp.status().is_success() => {
                serde_json::from_slice::<i32>(body).ok().filter(|n| *n > 0)
            }
            _ => None,
        };
        self.invalidate(self.requested(), reported);
    }

    fn invalidate(&self, requested: Option<i32>, reported: Option<i32>) {
        // Cancellation can detach the original generation before the server
        // applies the DELETE. Revoke any intervening refill at completion.
        let mut versions = lock(&self.versions);
        if let Some(number) = requested.or(reported) {
            if let Some(active) = versions.get(&self.name) {
                let mut slots = lock(&active.versions);
                slots.invalidate(number, VersionChange::Deleted);
                if let Some(other) = reported.filter(|n| *n != number) {
                    slots.invalidate(other, VersionChange::Deleted);
                }
            }
        } else {
            versions.remove(&self.name);
        }
        self.subjects_revision.fetch_add(1, Ordering::Release);
    }
}

impl Drop for DeleteGuard {
    fn drop(&mut self) {
        drop(self.permit.take());
        let mut gates = lock(&self.gates);
        let gate = gates.get_mut(&self.name).expect("registered delete");
        gate.users -= 1;
        if gate.users == 0 {
            gates.remove(&self.name);
        }
    }
}

pub(super) enum Operation<'a> {
    Plain,
    Writer(WriterPost<'a>),
    Delete(&'a Arc<DeleteGuard>),
}

impl Operation<'_> {
    pub(super) fn started(&self) -> Instant {
        match self {
            Self::Delete(guard) => guard.started,
            _ => Instant::now(),
        }
    }

    /// Entering a retry (backoff or token refresh): nothing of the next
    /// attempt is sent yet, and the refusal of the last one is no longer its
    /// state, whichever way the wait ends.
    pub(super) fn retrying(&self) {
        if let Self::Delete(guard) = self {
            *lock(&guard.disposition) = DeleteDisposition::NotSent;
            *lock(&guard.refusal) = None;
        }
    }

    pub(super) async fn dispatch(
        &self,
        client: &RegistryClient,
        req: reqwest::RequestBuilder,
        started: Instant,
    ) -> Result<MutationReply, RegistryError> {
        let mutation = match self {
            Self::Plain => None,
            Self::Delete(guard) => {
                // timeout_at can poll the request first, even after expiry.
                if guard
                    .deadline
                    .is_some_and(|end| tokio::time::Instant::now() >= end)
                {
                    return Err(client.delete_deadline());
                }
                Some(Mutation::Delete(Arc::clone(guard)))
            }
            Self::Writer(post) => {
                post.plan.check(post.binding, post.number)?;
                let subject = post.binding.subject;
                post.registration.as_ref().map(|(schema, pending)| {
                    // Absence evidence belongs to this attempt, not to the
                    // start of preflight or an earlier rate-limited attempt.
                    let mut request = post.binding.request.clone();
                    {
                        let versions = lock(&request.versions);
                        request.publication = versions.publication;
                        request.head_revision = versions.head_revision;
                    }
                    request.owner_revision = request.owners.revision.load(Ordering::Acquire);
                    Mutation::Register(Arc::new(Registration {
                        versions: client.versions.clone(),
                        request,
                        revision: client.subjects_revision_handle(&subject.context),
                        protected_inputs: client.protected_inputs.clone(),
                        subject: subject.clone(),
                        submitted: (*schema).clone(),
                        pending: pending.clone(),
                        cancelled: AtomicBool::new(false),
                        #[cfg(test)]
                        exited: client.detached_exit.clone(),
                    }))
                })
            }
        };
        let req = req.timeout(client.timeout.min(client.remaining(started)?));
        match mutation {
            Some(mutation) => InFlight::dispatch(mutation, req).await,
            None => Ok(req.send().await.map(|response| (response, None))),
        }
    }
}

#[derive(Clone)]
enum Mutation {
    Delete(Arc<DeleteGuard>),
    Register(Arc<Registration>),
}

// Keep the submission with the issued request: the caller may drop its
// plan before we learn the ID, and the reply can omit the entire writer.
struct Registration {
    versions: Generations,
    request: VersionRequest,
    revision: Arc<AtomicU64>,
    protected_inputs: Arc<Mutex<ProtectedInputs>>,
    subject: Subject,
    submitted: NewSchema,
    pending: Arc<PendingNumeric>,
    cancelled: AtomicBool,
    #[cfg(test)]
    exited: Arc<tokio::sync::Notify>,
}

// A registration's HTTP observer runs before the live plan can check its
// own pins. Transfer only the original revision; until then, an early exit
// must retire unresolved observations, not agreeing IDs or renewed claims.
pub(super) struct PendingNumeric {
    inputs: Arc<Mutex<ProtectedInputs>>,
    response: Mutex<Option<PendingPost>>,
}

struct PendingPost {
    revision: u64,
    unresolved: Option<LocalId>,
    slot: Option<(VersionRequest, i32, Weak<()>)>,
}

impl PendingNumeric {
    pub(super) fn new(client: &RegistryClient) -> Self {
        Self {
            inputs: client.protected_inputs.clone(),
            response: Mutex::default(),
        }
    }

    pub(super) fn handoff(&self, revision: u64) -> bool {
        lock(&self.response)
            .take_if(|p| p.revision == revision)
            .is_some()
    }
}

impl Drop for PendingNumeric {
    fn drop(&mut self) {
        let Some(pending) = lock(&self.response).take() else {
            return;
        };
        if let Some((request, number, claim)) = pending.slot {
            let mut store = lock(&request.versions);
            if request.current(&store, number)
                && store
                    .entries
                    .get(&number)
                    .is_some_and(|entry| Arc::downgrade(&entry.claim).ptr_eq(&claim))
            {
                store.invalidate(number, VersionChange::ConflictingGets);
            }
        }
        if let Some(key) = pending.unresolved {
            let mut known = lock(&self.inputs);
            if known.revision(&key) == pending.revision {
                known.expire_numeric(&key);
            }
        }
    }
}

// A spelling change can require the live plan's compiler and imports.
// A detached attempt must not start another registry request to verify it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Disclosure {
    Compatible,
    // Same standalone writer, but potentially different under a parent URI.
    StandaloneOnly,
    Unverified,
    Conflict,
}

impl WriterEvidence<'_> {
    // Compare only registry fields; never use caller fallbacks as evidence
    // against a held writer. A live plan can compile uncertain aliases.
    pub(super) fn compare(
        &self,
        context: &str,
        (kind, text, refs): (SchemaType, &str, &[Reference]),
    ) -> Disclosure {
        if self.kind.is_some_and(|k| k != kind)
            || self
                .references
                .is_some_and(|rs| !same_bindings(context, rs, refs))
        {
            return Disclosure::Conflict;
        }
        let Some(new) = self.text.filter(|s| *s != text) else {
            return Disclosure::Compatible;
        };
        if kind != SchemaType::Protobuf
            && let (Ok(a), Ok(b)) = (
                serde_json::from_str::<Value>(text),
                serde_json::from_str::<Value>(new),
            )
        {
            if a == b {
                return Disclosure::Compatible;
            }
            if kind == SchemaType::Json {
                return if crate::json_schema::same_writer(&a, &b) {
                    Disclosure::StandaloneOnly
                } else {
                    Disclosure::Conflict
                };
            }
        }
        Disclosure::Unverified
    }
}

impl ProtectedInputs {
    pub(super) fn post_numeric(
        &self,
        key: &LocalId,
        reported: &WriterEvidence<'_>,
    ) -> (Option<NumericWriter>, Option<Uuid>, Disclosure) {
        let guid = self
            .cached_guid(key)
            .or_else(|| self.numeric.get(key)?.verified);
        let numeric = self.comparison_writer(key);
        let disclosure = numeric.as_ref().map_or(Disclosure::Compatible, |writer| {
            reported.compare(&key.0, writer.binding())
        });
        (numeric, guid, disclosure)
    }

    // Record a registry spelling on the current revision, independently of
    // whether the caller's submission is accepted or even has a version.
    pub(super) fn note_post(
        &mut self,
        key: &LocalId,
        guid: Option<Uuid>,
        reported: &WriterEvidence<'_>,
        comparison: Disclosure,
    ) {
        let Some(text) = reported.text else { return };
        let kind = reported
            .kind
            .or_else(|| {
                let docs = self.numeric.get(key)?.documents.as_ref()?;
                docs.first
                    .get()
                    .map(|writer| writer.binding().0)
                    .or_else(|| docs.post.get().map(|_| SchemaType::Json))
            })
            .or_else(|| self.global.get(&guid?)?.kind());
        if kind != Some(SchemaType::Json) && comparison != Disclosure::StandaloneOnly {
            return;
        }
        let docs = self
            .numeric
            .entry(key.clone())
            .or_default()
            .documents
            .get_or_insert_default();
        if comparison == Disclosure::StandaloneOnly {
            docs.standalone_only.store(true, Ordering::Release);
        }
        if docs.first.get().is_some() && guid.is_none() {
            return;
        }
        let json = Arc::new(JsonDisclosure {
            context: key.0.as_str().into(),
            text: text.into(),
            references: reported.references.map(Arc::from),
        });
        if docs.first.get().is_none()
            && docs.post.get_or_init(|| json.clone()).restricts_post(&json)
        {
            docs.standalone_only.store(true, Ordering::Release);
        }
        self.note_guid_spelling(guid, &json);
    }
}

impl Registration {
    fn complete(&self, reply: &MutationReply) -> Result<(), RegistryError> {
        let registered = match reply {
            Ok((resp, Some(Ok(bytes)))) if resp.status().is_success() => {
                serde_json::from_slice(bytes).ok()
            }
            _ => None,
        };
        self.finish(registered)
    }

    fn finish(&self, registered: Option<Registered>) -> Result<(), RegistryError> {
        let name = self.subject.qualified();
        let context = &self.subject.context;
        let registered = registered.filter(|r| r.identifies(&name));
        if let Some(r) = &registered {
            let (kind, text, references) = r.writer_binding(&self.submitted);
            let mut evidence = Protection::observed(
                Some(context),
                kind,
                text,
                references,
                r.rule_set.as_ref(),
                r.metadata.as_ref(),
            );
            evidence.merge(&Protection::submitted(context, &self.submitted));
            lock(&self.protected_inputs).observe_local(
                context,
                r.id,
                r.guid.as_deref(),
                r.version.filter(|v| *v > 0).map(|n| (name.clone(), n)),
                evidence,
            );
            if r.deleted
                && let Some(n) = r.version.filter(|n| *n > 0)
            {
                // A history reply is not a new registration. Retire only
                // publications visible to this request, not a later refill:
                // a stale or detached absence applies to nothing, so it must
                // not discard newer owner lookups either.
                if self
                    .request
                    .record_missing_number(&mut lock(&self.request.versions), n)
                    == Some(false)
                {
                    // Cancellation bumps the revision once in finish(None),
                    // before InFlight hands the attempt to the runtime. Allow
                    // that bump, but never retire lists refreshed by another
                    // registration, even one that only returned an ID.
                    let seen = self
                        .request
                        .owner_revision
                        .wrapping_add(u64::from(self.cancelled.load(Ordering::Acquire)));
                    let _ = self.revision.compare_exchange(
                        seen,
                        seen.wrapping_add(1),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
                return Ok(());
            }
        } else if context != DEFAULT_CONTEXT {
            lock(&self.protected_inputs).uncertain_registration(context, &self.submitted);
        }
        // A concurrent whole-subject deletion may have detached the
        // generation captured during registration preflight.
        let result = {
            let generations = lock(&self.versions);
            let mut active = generations.get(&name).map(|g| lock(&g.versions));
            if let Some(versions) = &mut active {
                versions.registration_changed();
            }
            registered.map_or(Ok(()), |r| self.reconcile(&r, active.as_deref_mut()))
        };
        self.revision.fetch_add(1, Ordering::Release);
        result
    }

    // Compare only fields the registry actually supplied. Never substitute
    // the submission for a missing field when disputing another observation.
    fn reconcile(
        &self,
        receipt: &Registered,
        active: Option<&mut VersionStore>,
    ) -> Result<(), RegistryError> {
        let context = &self.subject.context;
        let number = receipt.version.filter(|n| *n > 0);
        let guid = receipt.guid.as_deref().map(Uuid::parse_str).transpose();
        let invalid_guid = guid.is_err();
        let guid = guid.unwrap_or_default();
        let reported = receipt.writer_evidence();
        let slot = number
            .and_then(|n| active.as_ref()?.entries.get(&n))
            .filter(|p| p.id == receipt.id);
        let prior = slot.map(VersionIdentity::observed);
        // A changed owner alone does not contradict the old numeric ID. A
        // different writer for this ID invalidates even an ID-only selector.
        let key = (context.clone(), receipt.id);
        let mut known = lock(&self.protected_inputs);
        let (_, cached_guid, numeric) = known.post_numeric(&key, &reported);
        let mut evidence = numeric;
        let mut slot_unresolved = false;
        if let Some(p) = &prior {
            let against_slot = reported.compare(context, (p.schema_type, &p.schema, &p.references));
            slot_unresolved = against_slot == Disclosure::Unverified;
            evidence = evidence.max(against_slot);
        }
        let guid_conflict = cached_guid.zip(guid).is_some_and(|(a, b)| a != b)
            || prior
                .as_ref()
                .and_then(|p| p.guid)
                .zip(guid)
                .is_some_and(|(a, b)| a != b);
        if guid_conflict {
            evidence = Disclosure::Conflict;
        }
        let detached = self.cancelled.load(Ordering::Acquire);
        if evidence == Disclosure::Conflict {
            if guid_conflict {
                known.invalidate_numeric(&key);
            } else {
                // A contradiction with a mere file spelling is not a dispute.
                let revision = known.revision(&key);
                known.dispute_numeric(&key, revision);
            }
        } else if detached && evidence != Disclosure::Compatible {
            known.expire_numeric(&key);
        } else if !detached {
            *lock(&self.pending.response) = Some(PendingPost {
                revision: known.revision(&key),
                unresolved: (numeric == Disclosure::Unverified).then(|| key.clone()),
                slot: slot
                    .filter(|_| slot_unresolved)
                    .zip(number)
                    .map(|(entry, n)| (self.request.clone(), n, Arc::downgrade(&entry.claim))),
            });
        }
        if evidence != Disclosure::Conflict {
            known.note_post(&key, guid.or(cached_guid), &reported, numeric);
        }
        drop(known);
        if !detached {
            // The caller can still compile compatible aliases. Do not publish
            // a new version after a conclusive dispute against another slot.
            if evidence == Disclosure::Conflict {
                let mut target = self.subject.qualified();
                if let Some(n) = number {
                    target = format!("{target}@{n}");
                    if let Some(versions) = active
                        && self.request.current(versions, n)
                    {
                        versions.invalidate(n, VersionChange::ConflictingPost);
                    }
                }
                return Err(RegistryError::WriterConflict(target));
            }
            return Ok(());
        }
        // The receipt still counts for its ID, but can neither evict nor
        // enrich a replacement version, even if the subject stayed attached.
        if let Some((versions, n)) = active.zip(number)
            && self.request.current(versions, n)
        {
            if invalid_guid || evidence != Disclosure::Compatible || prior.is_none() {
                // Fence cold plans and pending reads too. A fresh GET, never
                // this unverified response, must establish the active writer.
                versions.invalidate(n, VersionChange::ConflictingGets);
            } else if let Some(identity) = versions.entries.get_mut(&n) {
                // Only a disclosed GUID can renew a claim.
                if guid.is_some() {
                    identity.learn_guid(guid);
                    identity.observe_guid(&self.request.attached, context, &self.protected_inputs);
                }
                versions.published(n);
            }
        }
        Ok(())
    }
}

impl Mutation {
    fn invalidate(&self) {
        match self {
            Self::Delete(guard) => guard.cancelled(),
            Self::Register(registration) => {
                registration.cancelled.store(true, Ordering::Release);
                let _ = registration.finish(None);
            }
        }
    }
}

// A 404 DELETE body can contain evidence of removal. Observe it inside
// the attempt, even if the caller cancelled after the headers arrived.
type MutationReply = reqwest::Result<(reqwest::Response, Option<reqwest::Result<Vec<u8>>>)>;

struct InFlight {
    mutation: Mutation,
    pending: Option<futures::future::BoxFuture<'static, Result<MutationReply, RegistryError>>>,
    runtime: tokio::runtime::Handle,
}

fn refusal(status: StatusCode) -> bool {
    matches!(status.as_u16(), 400..=407 | 409..=499)
}

fn refused(reply: &MutationReply) -> bool {
    match reply {
        Err(e) => e.is_connect() || e.is_builder(),
        Ok((resp, _)) => refusal(resp.status()),
    }
}

impl Mutation {
    async fn read_body(&self, resp: &mut reqwest::Response) -> reqwest::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            bytes.extend_from_slice(&chunk);
            #[cfg(test)]
            if let Self::Delete(guard) = self {
                lock(&guard.gates)[&guard.name].partial_body.notify_one();
            }
        }
        Ok(bytes)
    }

    async fn exchange(&self, req: reqwest::RequestBuilder) -> MutationReply {
        if let Self::Delete(guard) = self {
            // One state per attempt: a refusal of an earlier attempt (429,
            // 401 before an OAuth resend) says nothing about this one.
            *lock(&guard.disposition) = DeleteDisposition::Uncertain;
        }
        let mut resp = req.send().await?;
        let status = resp.status();
        let buffer = match self {
            Self::Delete(guard) if refusal(status) => {
                *lock(&guard.disposition) = DeleteDisposition::Refused;
                *lock(&guard.refusal) = Some(status);
                status == StatusCode::NOT_FOUND
            }
            // Preserve header-driven registration retries on server errors.
            Self::Register(_) => !refusal(status) && !status.is_server_error(),
            Self::Delete(_) => true,
        };
        let body = if buffer {
            Some(self.read_body(&mut resp).await)
        } else {
            None
        };
        Ok((resp, body))
    }

    async fn observe(self, req: reqwest::RequestBuilder) -> Result<MutationReply, RegistryError> {
        let reply = self.exchange(req).await;
        match &self {
            Self::Delete(guard) => guard.complete(&reply),
            Self::Register(registration) if !refused(&reply) => registration.complete(&reply)?,
            _ => {}
        }
        Ok(reply)
    }
}

impl InFlight {
    async fn dispatch(
        mutation: Mutation,
        req: reqwest::RequestBuilder,
    ) -> Result<MutationReply, RegistryError> {
        let mut attempt = Self {
            pending: Some(Box::pin(mutation.clone().observe(req))),
            mutation,
            runtime: tokio::runtime::Handle::current(),
        };
        let reply = attempt.pending.as_mut().expect("pending request").await;
        attempt.pending.take();
        reply
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            // Revoke now, then reconcile any refill using the exact same
            // completion routine as the caller. Never resume the retry loop.
            self.mutation.invalidate();
            #[cfg(test)]
            let exited = match &self.mutation {
                Mutation::Delete(guard) => guard.exited.clone(),
                Mutation::Register(registration) => registration.exited.clone(),
            };
            self.runtime.spawn(async move {
                let _ = pending.await;
                #[cfg(test)]
                exited.notify_one();
            });
        }
    }
}

impl RegistryClient {
    async fn begin_delete(
        &self,
        subject: &Subject,
        target: Option<Version>,
    ) -> Result<Arc<DeleteGuard>, RegistryError> {
        let started = Instant::now();
        subject.validate().map_err(RegistryError::Config)?;
        let name = subject.qualified();
        let mutex = {
            let mut gates = lock(&self.delete_gates);
            let gate = gates.entry(name.clone()).or_default();
            gate.users += 1;
            gate.mutex.clone()
        };
        let mut guard = DeleteGuard {
            gates: self.delete_gates.clone(),
            versions: self.versions.clone(),
            subjects_revision: self.subjects_revision_handle(&subject.context),
            name,
            permit: None,
            target,
            disposition: Mutex::new(DeleteDisposition::NotSent),
            refusal: Mutex::new(None),
            started,
            deadline: None,
            #[cfg(test)]
            exited: self.detached_exit.clone(),
        };
        guard.permit = Some(self.within_deadline(started, mutex.lock_owned()).await?);
        Ok(Arc::new(guard))
    }

    fn delete_deadline(&self) -> RegistryError {
        RegistryError::Transport {
            url: self.url(),
            message: "delete deadline expired".into(),
        }
    }

    // Keep the disposition available to the caller even when its deadline
    // interrupts the queue, authorization, a retry wait or an issued request.
    async fn request_delete<T: DeserializeOwned>(
        &self,
        subject: &Subject,
        target: Option<Version>,
        permanent: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<T, DeleteError> {
        let acquire = self.begin_delete(subject, target);
        let mut guard = match deadline {
            Some(end) => tokio::time::timeout_at(end, acquire)
                .await
                .unwrap_or_else(|_| Err(self.delete_deadline())),
            None => acquire.await,
        }
        .map_err(DeleteError::not_sent)?;
        Arc::get_mut(&mut guard).expect("new delete turn").deadline = deadline;
        let mut path = vec!["subjects", guard.name.as_str()];
        let version = target.map(|v| v.as_path());
        if let Some(version) = &version {
            path.extend(["versions", version.as_str()]);
        }
        let query = flag("permanent", permanent);
        let send = self.send_bounded(
            Method::DELETE,
            &path,
            &query,
            None,
            None,
            Operation::Delete(&guard),
        );
        match deadline {
            Some(end) => tokio::time::timeout_at(end, send)
                .await
                .unwrap_or_else(|_| {
                    // A refusal already seen in the headers is the answer,
                    // even if its body had not finished arriving.
                    let refused = *lock(&guard.refusal);
                    Err(refused.map_or_else(
                        || self.delete_deadline(),
                        |status| api_error(&Method::DELETE, status, &[], self.url()),
                    ))
                }),
            None => send.await,
        }
        .map(|(receipt, _)| receipt)
        .map_err(|error| guard.error(error))
    }

    /// Deletes all versions of a subject. Permanent deletion requires a prior soft
    /// delete (registry rule). Returns the deleted versions.
    pub async fn delete_subject(
        &self,
        subject: &Subject,
        permanent: bool,
    ) -> Result<Vec<i32>, RegistryError> {
        self.delete_subject_detailed(subject, permanent)
            .await
            .map_err(|e| e.source)
    }

    /// Like [Self::delete_subject], preserving whether a failed attempt may have applied.
    pub async fn delete_subject_detailed(
        &self,
        subject: &Subject,
        permanent: bool,
    ) -> Result<Vec<i32>, DeleteError> {
        self.delete_subject_detailed_within(subject, permanent, None)
            .await
    }

    /// Apply a caller deadline in addition to the registry operation deadline.
    pub async fn delete_subject_detailed_within(
        &self,
        subject: &Subject,
        permanent: bool,
        deadline: impl Into<Option<tokio::time::Instant>>,
    ) -> Result<Vec<i32>, DeleteError> {
        let deleted: Vec<i32> = self
            .request_delete(subject, None, permanent, deadline.into())
            .await?;
        if deleted.iter().any(|n| *n <= 0) {
            return Err(DeleteError {
                disposition: DeleteDisposition::Uncertain,
                source: RegistryError::InvalidResponse {
                    url: format!("{}/subjects/{}", self.url(), subject.qualified()),
                    message: "expected positive deleted versions; check the subject's versions before retrying".into(),
                },
            });
        }
        Ok(deleted)
    }

    /// Deletes one version of a subject. Returns the deleted version number.
    pub async fn delete_version(
        &self,
        subject: &Subject,
        version: Version,
        permanent: bool,
    ) -> Result<i32, RegistryError> {
        self.delete_version_detailed(subject, version, permanent)
            .await
            .map_err(|e| e.source)
    }

    /// Like [Self::delete_version], preserving whether a failed attempt may have applied.
    pub async fn delete_version_detailed(
        &self,
        subject: &Subject,
        version: Version,
        permanent: bool,
    ) -> Result<i32, DeleteError> {
        self.delete_version_detailed_within(subject, version, permanent, None)
            .await
    }

    /// Apply a caller deadline in addition to the registry operation deadline.
    pub async fn delete_version_detailed_within(
        &self,
        subject: &Subject,
        version: Version,
        permanent: bool,
        deadline: impl Into<Option<tokio::time::Instant>>,
    ) -> Result<i32, DeleteError> {
        if matches!(version, Version::Number(n) if n <= 0) {
            return Err(DeleteError::not_sent(RegistryError::Config(
                "expected a positive version number or latest".into(),
            )));
        }
        let deleted = self
            .request_delete(subject, Some(version), permanent, deadline.into())
            .await?;
        if deleted <= 0 || matches!(version, Version::Number(n) if deleted != n) {
            return Err(DeleteError {
                disposition: DeleteDisposition::Uncertain,
                source: RegistryError::InvalidResponse {
                    url: format!(
                        "{}/subjects/{}/versions/{version}",
                        self.url(),
                        subject.qualified()
                    ),
                    message:
                        "unexpected deleted version; check the subject's versions before retrying"
                            .into(),
                },
            });
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod outcomes;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn delete_turns_are_fifo_and_expired_waiters_never_dispatch() {
        use kaf_testkit::registry::{route, serve};
        let server = serve(vec![route("DELETE", "/subjects/orders", 200, "[1]")]).await;
        let mut config = RegistryConfig::new(&server.url);
        config.deadline = Duration::from_millis(100);
        let client = RegistryClient::new(config).unwrap();
        let subject = Subject::new("orders");
        let binding = client.version_binding(&subject).unwrap();
        let first = client.begin_delete(&subject, None).await.unwrap();
        let mut next = std::pin::pin!(client.begin_delete(&subject, Some(Version::Number(1))));
        assert!(futures::poll!(&mut next).is_pending());
        let mutex = lock(&client.delete_gates)["orders"].mutex.clone();
        assert_eq!(lock(&client.delete_gates)["orders"].users, 2);
        drop(first);
        // Unlike a pending socket connect, a queued waiter already owns
        // the next permit before it gets polled again.
        assert!(mutex.try_lock().is_err());
        let second = next.await.unwrap();
        let (whole, one) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                client.delete_subject_detailed(&subject, false),
                client.delete_version_detailed(&subject, Version::Number(1), false),
            )
        })
        .await
        .expect("queue must share the operation deadline");
        for err in [whole.unwrap_err(), one.unwrap_err()] {
            assert_eq!(err.disposition, DeleteDisposition::NotSent);
            assert!(matches!(err.source, RegistryError::Transport { .. }));
        }
        assert_eq!(lock(&client.delete_gates)["orders"].users, 1);
        drop(second);
        assert!(lock(&client.delete_gates).is_empty());
        assert!(server.recorded.requests.lock().unwrap().is_empty());
        assert_eq!(client.subjects_revision("."), 0);
        binding.check(Some(1)).unwrap();
    }

    #[tokio::test]
    async fn a_cancelled_delete_keeps_its_turn_until_the_response_body_finishes() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        // Number of pins that should expire when the final byte arrives.
        for (status, body, expired) in [
            (200, "[1]", 2),
            (404, r#"{"error_code":40401}"#, 2),
            (404, r#"{"error_code":40404}"#, 2),
            (404, r#"{"error_code":40402}"#, 1),
            (404, r#"{"error_code":40407}"#, 0),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = RegistryConfig::new(&format!("http://{}", listener.local_addr().unwrap()));
            let client = Arc::new(RegistryClient::new(config).unwrap());
            let subject = Subject::new("orders");
            let original = client.version_binding(&subject).unwrap();
            let caller = client.clone();
            let mut task = tokio::spawn(async move {
                let subject = Subject::new("orders");
                if status == 200 {
                    caller.delete_subject(&subject, false).await.map(|_| ())
                } else {
                    caller
                        .delete_version(&subject, Version::Number(1), true)
                        .await
                        .map(|_| ())
                }
            });
            let mut socket = tokio::select! {
                incoming = listener.accept() => BufReader::new(incoming.unwrap().0).lines(),
                result = &mut task => panic!("expected DELETE, got {result:?}"),
            };
            while !socket.next_line().await.unwrap().unwrap().is_empty() {}
            let observed = lock(&client.delete_gates)["orders"].partial_body.clone();
            let (start, end) = body.split_at(body.len() - 1);
            let head = format!(
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{start}",
                body.len()
            );
            socket.get_mut().write_all(head.as_bytes()).await.unwrap();
            // Wait for consumption inside the client, not just a socket write.
            tokio::time::timeout(Duration::from_secs(2), observed.notified())
                .await
                .expect("client never read the partial DELETE body");
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            // A 404 refusal cannot have applied this deletion. Its code may
            // still prove an earlier deletion after the caller has left.
            assert_eq!(original.check(Some(1)).is_err(), status == 200, "{body}");
            let refilled = client.version_binding(&subject).unwrap();
            let mut next = std::pin::pin!(client.begin_delete(&subject, Some(Version::Number(1))));
            assert!(futures::poll!(&mut next).is_pending());
            assert_eq!(lock(&client.delete_gates)["orders"].users, 2);
            refilled.check(Some(1)).unwrap();
            socket.get_mut().write_all(end.as_bytes()).await.unwrap();
            let _turn = tokio::time::timeout(Duration::from_secs(2), next)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(refilled.check(Some(1)).is_err(), expired >= 1, "{body}");
            assert_eq!(refilled.check(Some(2)).is_err(), expired >= 2, "{body}");
            assert_eq!(
                client.subjects_revision("."),
                u64::from(status == 200) + u64::from(expired > 0)
            );
        }
    }

    #[tokio::test]
    async fn subject_delete_validates_receipts_and_preserves_error_dispositions() {
        use DeleteDisposition::{Refused, Uncertain};
        use kaf_testkit::registry::{drop_reply, serve_with, truncated_reply};

        let reply = |status, body: &str| (status, body.to_owned(), vec![]);
        for (response, expected, code) in [
            (reply(200, "[]"), Ok(vec![]), None),
            (reply(200, "[1, 3]"), Ok(vec![1, 3]), None),
            (reply(200, "[1, 0]"), Err(Uncertain), None),
            (reply(200, "[-1]"), Err(Uncertain), None),
            (reply(200, "{}"), Err(Uncertain), None),
            (reply(200, "not json"), Err(Uncertain), None),
            (reply(307, "{}"), Err(Uncertain), None),
            (reply(408, "{}"), Err(Uncertain), None),
            (reply(503, "{}"), Err(Uncertain), None),
            (
                reply(403, r#"{"error_code":40301}"#),
                Err(Refused),
                Some(40301),
            ),
            (
                reply(422, r#"{"error_code":42206}"#),
                Err(Refused),
                Some(42206),
            ),
            (truncated_reply(403, "{"), Err(Refused), None),
            (truncated_reply(404, "{"), Err(Refused), None),
            (drop_reply(), Err(Uncertain), None),
        ] {
            let status = response.0;
            let lost = response == drop_reply();
            let server = serve_with(move |_, _, _, _| response.clone()).await;
            let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let subject = Subject::new("orders");
            let binding = client.version_binding(&subject).unwrap();
            let result = client.delete_subject_detailed(&subject, false).await;
            if let Err(err) = &result {
                if lost {
                    assert!(matches!(err.source, RegistryError::Transport { .. }));
                } else if status == 200 {
                    assert!(matches!(err.source, RegistryError::InvalidResponse { .. }));
                } else {
                    assert_eq!(err.source.status(), Some(status));
                    assert_eq!(err.source.error_code(), code);
                }
            }
            assert_eq!(result.map_err(|e| e.disposition), expected, "HTTP {status}");
            assert_eq!(binding.check(Some(1)).is_ok(), expected == Err(Refused));
        }
    }

    #[tokio::test]
    async fn delete_deadline_includes_waiting_for_oauth() {
        let server = kaf_testkit::registry::serve(vec![]).await;
        let mut config = RegistryConfig::new(&server.url);
        config.deadline = Duration::from_millis(100);
        config.auth = RegistryAuth::OAuth(OAuthConfig {
            token_url: format!("{}/token", server.url),
            client_id: "client".into(),
            client_secret: "test".into(),
            scope: None,
            logical_cluster: None,
            identity_pool: None,
        });
        let client = RegistryClient::new(config).unwrap();
        let subject = Subject::new("orders");
        let binding = client.version_binding(&subject).unwrap();
        let _fetching = client.token.lock().await;
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            client.delete_subject_detailed(&subject, false),
        )
        .await
        .expect("OAuth must share the operation deadline")
        .unwrap_err();
        assert_eq!(result.disposition, DeleteDisposition::NotSent);
        assert!(matches!(result.source, RegistryError::Transport { .. }));
        assert!(server.recorded.requests.lock().unwrap().is_empty());
        assert_eq!(client.subjects_revision("."), 0);
        binding.check(Some(1)).unwrap();
    }
}
