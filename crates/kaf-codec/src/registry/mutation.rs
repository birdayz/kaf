//! Fencing and cancellation for Schema Registry mutations. Keep the retry
//! loop caller-owned; only an already-issued HTTP exchange can outlive it.

use super::*;

pub(super) type DeleteGates = Arc<Mutex<HashMap<String, DeleteGate>>>;
type Generations = Arc<Mutex<HashMap<String, SubjectGeneration>>>;

// DELETEs for the same subject must stay ordered even when one detaches
// its generation. Readers and registrations never take this gate.
#[derive(Default)]
pub(super) struct DeleteGate {
    mutex: Arc<tokio::sync::Mutex<()>>,
    users: usize,
}

pub(super) struct DeleteGuard {
    gates: DeleteGates,
    versions: Generations,
    subjects_revision: Arc<AtomicU64>,
    name: String,
    permit: Option<tokio::sync::OwnedMutexGuard<()>>,
    number: Option<i32>,
    uncertain: AtomicBool,
    started: Instant,
}

impl DeleteGuard {
    fn finish(&self, number: Option<i32>, error: Option<&RegistryError>) {
        // A missing/already deleted target is itself evidence of removal.
        match error {
            Some(RegistryError::Api {
                status: 404,
                code: Some(40401 | 40404),
                ..
            }) => self.invalidate(None),
            Some(RegistryError::Api {
                status: 404,
                code: Some(40402 | 40406),
                ..
            }) => self.invalidate(number),
            _ if self.uncertain.load(Ordering::Relaxed) => self.invalidate(number),
            _ => {}
        }
    }

    fn invalidate(&self, number: Option<i32>) {
        // Cancellation can detach the original generation before the server
        // applies the DELETE. Revoke any intervening refill at completion.
        let mut versions = lock(&self.versions);
        if let Some(number) = number {
            if let Some(active) = versions.get(&self.name) {
                lock(&active.versions).invalidate(number, VersionChange::Deleted);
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

    pub(super) async fn dispatch(
        &self,
        client: &RegistryClient,
        req: reqwest::RequestBuilder,
        started: Instant,
    ) -> Result<MutationReply, RegistryError> {
        let mutation = match self {
            Self::Plain => None,
            Self::Delete(guard) => Some(Mutation::Delete(Arc::clone(guard))),
            Self::Writer(post) => {
                post.plan.check(post.binding, post.number)?;
                let subject = post.binding.subject;
                post.registration.then(|| Mutation::Register {
                    versions: client.versions.clone(),
                    name: subject.qualified(),
                    revision: client.subjects_revision_handle(&subject.context),
                })
            }
        };
        let req = req.timeout(client.timeout.min(client.remaining(started)?));
        Ok(match mutation {
            Some(mutation) => InFlight::dispatch(mutation, req).await,
            None => req.send().await.map(|response| (response, None)),
        })
    }
}

#[derive(Clone)]
enum Mutation {
    Delete(Arc<DeleteGuard>),
    Register {
        versions: Generations,
        name: String,
        revision: Arc<AtomicU64>,
    },
}

impl Mutation {
    fn invalidate(&self) {
        match self {
            Self::Delete(guard) => guard.invalidate(guard.number),
            Self::Register {
                versions,
                name,
                revision,
            } => {
                // A concurrent whole-subject deletion may have detached
                // the generation captured during registration preflight.
                if let Some(active) = lock(versions).get(name) {
                    lock(&active.versions).registrations += 1;
                }
                revision.fetch_add(1, Ordering::Release);
            }
        }
    }
}

// Buffer the mutation response inside the dispatched attempt. A 4xx refusal
// disarms it as soon as the headers arrive, before OAuth refresh or backoff.
type MutationReply = reqwest::Result<(reqwest::Response, Option<reqwest::Result<Vec<u8>>>)>;

struct InFlight {
    mutation: Mutation,
    pending: Option<futures::future::BoxFuture<'static, MutationReply>>,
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

async fn read_body(resp: &mut reqwest::Response) -> reqwest::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

impl InFlight {
    async fn dispatch(mutation: Mutation, req: reqwest::RequestBuilder) -> MutationReply {
        let registration = matches!(mutation, Mutation::Register { .. });
        let mut attempt = Self {
            mutation,
            runtime: tokio::runtime::Handle::current(),
            pending: Some(Box::pin(async move {
                let mut resp = req.send().await?;
                // Preserve header-driven registration retries on 5xx. Those
                // attempts still invalidate before the caller backs off.
                let body = if refusal(resp.status())
                    || (registration && resp.status().is_server_error())
                {
                    None
                } else {
                    Some(read_body(&mut resp).await)
                };
                Ok((resp, body))
            })),
        };
        let reply = attempt.pending.as_mut().expect("pending request").await;
        attempt.pending.take();
        if !refused(&reply) {
            match &attempt.mutation {
                Mutation::Delete(guard) => guard.uncertain.store(true, Ordering::Relaxed),
                Mutation::Register { .. } => attempt.mutation.invalidate(),
            }
        }
        reply
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.take() {
            // Invalidate now, then again at completion in case the registry
            // applies the change after a reader refills the cache. Continue
            // only the already-polled request, never its retries or OAuth.
            self.mutation.invalidate();
            let mutation = self.mutation.clone();
            self.runtime.spawn(async move {
                if !refused(&pending.await) {
                    mutation.invalidate();
                }
            });
        }
    }
}

impl RegistryClient {
    async fn begin_delete(
        &self,
        subject: &Subject,
        number: Option<i32>,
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
            number,
            uncertain: AtomicBool::new(false),
            started,
        };
        guard.permit = Some(self.within_deadline(started, mutex.lock_owned()).await?);
        Ok(Arc::new(guard))
    }

    /// Deletes all versions of a subject. Permanent deletion requires a prior soft
    /// delete (registry rule). Returns the deleted versions.
    pub async fn delete_subject(
        &self,
        subject: &Subject,
        permanent: bool,
    ) -> Result<Vec<i32>, RegistryError> {
        let guard = self.begin_delete(subject, None).await?;
        let r = self
            .send_bounded(
                Method::DELETE,
                &["subjects", &guard.name],
                &flag("permanent", permanent),
                None,
                None,
                Operation::Delete(&guard),
            )
            .await
            .map(|(reply, _)| reply);
        guard.finish(None, r.as_ref().err());
        r
    }

    /// Deletes one version of a subject. Returns the deleted version number.
    pub async fn delete_version(
        &self,
        subject: &Subject,
        version: Version,
        permanent: bool,
    ) -> Result<i32, RegistryError> {
        if matches!(version, Version::Number(n) if n <= 0) {
            return Err(RegistryError::Config(
                "expected a positive version number or latest".into(),
            ));
        }
        let requested = match version {
            Version::Number(n) => Some(n),
            Version::Latest => None,
        };
        let guard = self.begin_delete(subject, requested).await?;
        let r = self
            .send_bounded(
                Method::DELETE,
                &["subjects", &guard.name, "versions", &version.as_path()],
                &flag("permanent", permanent),
                None,
                None,
                Operation::Delete(&guard),
            )
            .await
            .map(|(reply, _)| reply);
        let number = requested.or_else(|| r.as_ref().ok().copied().filter(|n| *n > 0));
        guard.finish(number, r.as_ref().err());
        let deleted = r?;
        if deleted <= 0 || Some(deleted) != number {
            // Neither the requested nor the reported version is safe to reuse.
            if deleted > 0 {
                guard.invalidate(Some(deleted));
            }
            return Err(RegistryError::InvalidResponse {
                url: format!("{}/subjects/{}/versions/{version}", self.url(), guard.name),
                message: "unexpected deleted version; check the subject's versions before retrying"
                    .into(),
            });
        }
        Ok(deleted)
    }
}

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
        let mut next = std::pin::pin!(client.begin_delete(&subject, Some(1)));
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
                client.delete_subject(&subject, false),
                client.delete_version(&subject, Version::Number(1), false),
            )
        })
        .await
        .expect("queue must share the operation deadline");
        assert!(matches!(whole, Err(RegistryError::Transport { .. })));
        assert!(matches!(one, Err(RegistryError::Transport { .. })));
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

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = RegistryConfig::new(&format!("http://{}", listener.local_addr().unwrap()));
        let client = Arc::new(RegistryClient::new(config).unwrap());
        let subject = Subject::new("orders");
        let original = client.version_binding(&subject).unwrap();
        let caller = client.clone();
        let mut task =
            tokio::spawn(
                async move { caller.delete_subject(&Subject::new("orders"), false).await },
            );
        let mut socket = tokio::select! {
            incoming = listener.accept() => BufReader::new(incoming.unwrap().0).lines(),
            result = &mut task => panic!("expected DELETE, got {result:?}"),
        };
        while !socket.next_line().await.unwrap().unwrap().is_empty() {}
        socket
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n[1")
            .await
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(original.check(Some(1)).is_err());
        let refilled = client.version_binding(&subject).unwrap();
        let mut next = std::pin::pin!(client.begin_delete(&subject, Some(1)));
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(lock(&client.delete_gates)["orders"].users, 2);
        socket.get_mut().write_all(b"]").await.unwrap();
        let _turn = tokio::time::timeout(Duration::from_secs(2), next)
            .await
            .unwrap()
            .unwrap();
        assert!(refilled.check(Some(1)).is_err());
        assert_eq!(client.subjects_revision("."), 2);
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
            client.delete_subject(&subject, false),
        )
        .await
        .expect("OAuth must share the operation deadline");
        assert!(matches!(result, Err(RegistryError::Transport { .. })));
        assert!(server.recorded.requests.lock().unwrap().is_empty());
        assert_eq!(client.subjects_revision("."), 0);
        binding.check(Some(1)).unwrap();
    }
}
